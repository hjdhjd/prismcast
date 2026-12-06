/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * panel.ts: The Custom Profiles panel: what a profile write's answer places on the page, the read of the custom profiles' listing, and the deletion of a custom
 * profile.
 */

import { CHANNELS_SUBTAB_GROUP, panelIdOf } from "../../routes/root/tabGroups.shared.ts";
import { PROFILE_EXPORT_BUTTON_ID, PROFILE_EXPORT_DIALOG_ID } from "../../routes/config/profiles.shared.ts";
import type { ProfileListing, ProfilePanels, ProfileWrite } from "../../routes/config/profiles.shared.ts";
import type { SuccessEnvelope, UndoableAnswer } from "../../routes/config/http/envelope.shared.ts";
import { UNDO_FAILURE, offerRecordUndo, pressedAction, undoMayFocus } from "../kit/undo.ts";
import { applySavedServiceOrder, queueServicesRestore, queueServicesSave } from "../services/saveQueue.ts";
import { attributeOf, pageElement, placeMarkup } from "../kit/dom.ts";
import { failureOutcomes, landedMessage, requestAnswer, sendBodiless } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { modalDialog } from "../kit/dialogs/modal.ts";
import { processServiceDisplays } from "../kit/render.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/**
 * What a profile write's answer places: the Custom Profiles panel, and the Services panel, its link and the rows the write moved, each where the answer carries it.
 */
export type ProfileLanding = Partial<ProfilePanels> & Pick<SuccessEnvelope, "patch">;

/**
 * Shows the answer a profile write landed with, without a reload: the Custom Profiles panel with its service icons drawn, then the Services panel, its link and the
 * channel rows, whose service tags and labels read the profiles and domain mappings the write changed. The panel this writes holds the import and export dialogs,
 * so every caller closes its dialog first, and the dialog stack reads the page anew once the panel is written, dropping a dialog that left the page with it, so
 * no rewrite leaves the stack serving a dialog off the page. The toolbar's Export stands outside the panel and acts through the panel's export dialog, which the
 * server renders while the user holds a profile of their own, so Export shows exactly while the placed panel holds that dialog.
 * @param answer - The write's answer.
 */
export function applyProfilePanel(answer: ProfileLanding): void {

  if(answer.panelHtml) {

    const panel = pageElement("#" + panelIdOf(CHANNELS_SUBTAB_GROUP, "custom-profiles") + " .section", HTMLElement);

    placeMarkup(panel, answer.panelHtml);
    pageElement("#" + PROFILE_EXPORT_BUTTON_ID, HTMLButtonElement).hidden = panel.querySelector("#" + PROFILE_EXPORT_DIALOG_ID) === null;
    modalDialog.refresh();
    processServiceDisplays();
  }

  applySavedServiceOrder({ linkHtml: answer.linkHtml, panelHtml: answer.servicesPanelHtml, patch: answer.patch });
}

/**
 * Reads the custom profiles afresh from the profiles route, for the profile wizard's Edit and for Export, so a listing that does not load says so in one sentence
 * wherever it was asked for.
 * @returns The listing, or null once a failure or a refusal has shown its toast.
 */
export async function readProfileListing(): Promise<Nullable<ProfileListing & SuccessEnvelope>> {

  return requestAnswer<ProfileListing>(async () => sendBodiless("GET", "/config/profiles"), { failure: "Failed to load the profiles" });
}

/**
 * Puts a deleted profile and the domain mappings its delete removed back, through the Services tab's save queue as its delete went, by the ways out every Undo's
 * restore has. The server refuses the whole restore while a profile holds the name again, so an answer that lands always put the profile back.
 * @param previous - The signed record the delete's answer carried, posted back unread.
 */
function restoreUserProfile(previous: string): void {

  queueServicesRestore<ProfileWrite>("/config/profiles/restore", previous, { count: () => 1, failure: UNDO_FAILURE, land: (answer) => {

    applyProfilePanel(answer);
    showToast("Profile \"" + answer.key + "\" restored.", { type: "info" });
  } });
}

/**
 * Deletes a custom profile and its domain mappings at once, through the Services tab's save queue, because the answer places the Services panel, its toast offering
 * Undo once the panels are placed.
 * @param key - The profile's name.
 */
export async function deleteUserProfile(key: string): Promise<void> {

  await queueServicesSave<ProfileWrite & UndoableAnswer>({

    ...failureOutcomes("Failed to delete profile"),
    land: (answer) => {

      const focus = undoMayFocus(pressedAction(ACTIONS.deleteUserProfile, { "data-profile-key": key }));

      const message = landedMessage(answer, "Profile deleted.");

      applyProfilePanel(answer);
      offerRecordUndo(message, { focus, previous: answer.previous, restore: restoreUserProfile, type: "success" });
    },
    post: async (options) => sendBodiless<ProfileWrite & UndoableAnswer>("DELETE", "/config/profiles/" + encodeURIComponent(key), options)
  });
}

/**
 * Starts the Custom Profiles panel: the action its rows' Delete runs.
 */
export function startProfilePanel(): void {

  registerAction(ACTIONS.deleteUserProfile, (target) => {

    void deleteUserProfile(attributeOf(target, "data-profile-key"));
  });
}
