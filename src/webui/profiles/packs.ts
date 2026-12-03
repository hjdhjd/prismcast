/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * packs.ts: Service packs: a pack's import from a file, previewed before it is sent, and the export of chosen custom profiles as a pack.
 */
import type { PackImport, ProfileListing } from "../../routes/config/services.shared.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/markup.shared.ts";
import { failureOutcomes, postJson, readAnswer, requestAnswer } from "../kit/answers.ts";
import { pageElement, placeMarkup } from "../kit/dom.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { PROFILE_EXPORT_DIALOG_ID } from "../../routes/config/services.shared.ts";
import { applyProfilePanel } from "./panel.ts";
import { isPlainObject } from "../../utils/plainObject.shared.ts";
import { modalDialog } from "../kit/modal.ts";
import { plural } from "../../utils/words.shared.ts";
import { queueServicesSave } from "../services/saveQueue.ts";
import { readPickedFile } from "../kit/pickedFile.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/**
 * A service pack as a file carries it, each field read only as the import's preview counts and names it.
 */
interface PackFile {

  readonly channels?: object;
  readonly domains?: object;
  readonly name?: string;
  readonly profiles?: object;
}

// The pack import's words, which a file that cannot be read and an import that does not go through each open their sentence with.
const IMPORT_FAILURE = "Import failed";

// The pack the import's preview shows, which its Import sends whole, or null while no preview is open.
let pendingImport: Nullable<PackFile> = null;

/**
 * Reads a pack file's text as a pack, refusing a file whose JSON is no object.
 * @param text - The file's text.
 * @returns The pack.
 * @throws A SyntaxError when the text is no JSON, and an Error when its JSON is no object.
 */
function readPackFile(text: string): PackFile {

  // A pack file is the JSON object a pack export writes, so a parsed value that is no plain object, null among them, is refused here, the one place a file's text
  // becomes a pack, and an object is read as that shape here alone, one of another shape failing as its first read does.
  const parsed: unknown = JSON.parse(text);

  if(!isPlainObject(parsed)) {

    throw new Error("A service pack file holds a JSON object.");
  }

  return parsed;
}

/**
 * Counts the entries a pack field holds, none when the pack carries no such field.
 * @param field - The field.
 * @returns The count.
 */
function countOf(field: object | undefined): number {

  return field ? Object.keys(field).length : 0;
}

/**
 * Previews a pack file's text in the import dialog: the pack's name and counts, with the choice of its channels when it holds any. Only the read of the text as a
 * pack is tried, so a file that is no JSON, or whose JSON is no object, says so, and a throw in the preview reaches the console as itself.
 * @param text - The file's text.
 * @param opener - The control the preview's close gives the focus back to.
 */
function previewPack(text: string, opener?: HTMLElement): void {

  let pack: PackFile;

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
  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty name names nothing, so the pack reads as unnamed as it does with none.
  markup.push(html("<td>", escapeHtml(pack.name || "Unnamed"), "</td></tr>"));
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

  placeMarkup(pageElement("#import-modal-body", HTMLElement), joinMarkup(markup));
  modalDialog.open(pageElement("#import-modal", HTMLDialogElement), { opener });
}

/**
 * Imports a service pack from a file the user picks through the kit's picked-file reader: the pack's name and counts are previewed in the import dialog, with the
 * choice of its channels when it holds any, and nothing is sent until the preview's Import. A file that cannot be read says so with the import's words, and a
 * file that is no JSON, or whose JSON is no object, says so.
 * @param opener - The control the preview's close gives the focus back to.
 */
export function startServiceImport(opener?: HTMLElement): void {

  const input = document.createElement("input");

  input.type = "file";
  input.accept = ".json,application/json";
  input.onchange = (): void => {

    void readPickedFile(input, {

      failure: IMPORT_FAILURE,
      importText: (text) => {

        previewPack(text, opener);
      }
    });
  };

  input.click();
}

/**
 * Closes the import's preview and forgets the pack it showed.
 */
export function closeImportModal(): void {

  modalDialog.close(pageElement("#import-modal", HTMLDialogElement));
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

  const answer = await requestAnswer<ProfileListing>(async () => readAnswer(await fetch("/config/profiles")), { failure: "Failed to load profiles" });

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

  placeMarkup(pageElement("#export-profile-list", HTMLElement), joinMarkup(markup));
  pageElement("#export-select-all", HTMLInputElement).checked = true;
  pageElement("#export-select-all-row", HTMLElement).hidden = profiles.length <= 1;
  pageElement("#export-include-channels", HTMLInputElement).checked = false;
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

  const url = "/config/profiles/export?profile=" + encodeURIComponent(keys.join(",")) + "&domains=1" +
    (pageElement("#export-include-channels", HTMLInputElement).checked ? "&channels=1" : "");

  closeExportModal();
  window.location.href = url;
}

/**
 * Starts the service packs: the actions of the Import and Export controls and of their dialogs.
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

  registerAction(ACTIONS.startServiceExport, (target) => {

    void startServiceExport(target);
  });

  registerAction(ACTIONS.startServiceImport, (target) => {

    startServiceImport(target);
  });

  registerAction(ACTIONS.toggleExportAll, (target) => {

    if(target instanceof HTMLInputElement) {

      toggleExportAll(target);
    }
  });
}
