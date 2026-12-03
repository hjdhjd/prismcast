/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * panel.ts: The Custom Profiles panel: what a profile write's answer places on the page, and the deletion of a custom profile.
 */
import { PROFILE_EXPORT_BUTTON_ID, PROFILE_EXPORT_DIALOG_ID } from "../../routes/config/services.shared.ts";
import { applySavedServiceOrder, queueServicesSave } from "../services/saveQueue.ts";
import { attributeOf, pageElement, placeMarkup } from "../kit/dom.ts";
import { extractErrorMessage, postJson, readAnswer } from "../kit/answers.ts";
import { offerUndo, restoreOutcomes, undoMayFocus } from "../kit/undo.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { ChannelTablePatch } from "../../routes/config/channels/table.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import type { ProfileWrite } from "../../routes/config/services.shared.ts";
import type { UndoableAnswer } from "../../routes/config/http/envelope.shared.ts";
import { modalDialog } from "../kit/modal.ts";
import { processServiceDisplays } from "../kit/render.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/**
 * What a profile write's answer places: the Custom Profiles panel, and the Services panel, its link and the rows the write moved, each where the answer carries it.
 */
export interface ProfileLanding {

  readonly linkHtml?: Markup;
  readonly panelHtml?: Markup;
  readonly patch?: ChannelTablePatch;
  readonly servicesPanelHtml?: Markup;
}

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

    const panel = pageElement("#channels-subtab-custom-profiles .section", HTMLElement);

    placeMarkup(panel, answer.panelHtml);
    pageElement("#" + PROFILE_EXPORT_BUTTON_ID, HTMLButtonElement).hidden = panel.querySelector("#" + PROFILE_EXPORT_DIALOG_ID) === null;
    modalDialog.refresh();
    processServiceDisplays();
  }

  applySavedServiceOrder({ linkHtml: answer.linkHtml, panelHtml: answer.servicesPanelHtml, patch: answer.patch });
}

/**
 * Puts a deleted profile and the domain mappings its delete removed back, through the Services tab's save queue as its delete went, by the ways out every Undo's
 * restore has. The server refuses the whole restore while a profile holds the name again, so an answer that lands always put the profile back.
 * @param previous - The signed record the delete's answer carried, posted back unread.
 */
function restoreUserProfile(previous: string): void {

  void queueServicesSave<ProfileWrite>({

    ...restoreOutcomes<ProfileWrite>({ count: () => 1, failure: "Failed to undo the change", land: (answer) => {

      applyProfilePanel(answer);
      showToast("Profile \"" + answer.key + "\" restored.", { type: "info" });
    } }),
    post: async (options) => postJson<ProfileWrite>("/config/profiles/restore", { previous }, options)
  });
}

/**
 * Deletes a custom profile and its domain mappings at once, through the Services tab's save queue, because the answer places the Services panel, its toast offering
 * Undo once the panels are placed.
 * @param key - The profile's name.
 */
export async function deleteUserProfile(key: string): Promise<void> {

  await queueServicesSave<ProfileWrite & UndoableAnswer>({

    fail: (error) => {

      // eslint-disable-next-line no-console -- The toast says the deletion failed, so the console alone carries why.
      console.error("Profile delete request failed.", error);
      showToast("Failed to delete profile.", { type: "error" });
    },
    land: (answer) => {

      const focus = undoMayFocus((element) => (element.getAttribute("data-click-action") === ACTIONS.deleteUserProfile) &&
        (element.getAttribute("data-profile-key") === key));

      // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message says nothing, so the fallback stands in as it does for an absent one.
      const message = answer.message || "Profile deleted.";
      const { previous } = answer;

      applyProfilePanel(answer);

      if(previous === undefined) {

        showToast(message, { type: "success" });

        return;
      }

      offerUndo(message, { focus, restore: (): void => {

        restoreUserProfile(previous);
      }, type: "success" });
    },
    post: async (options) => readAnswer<ProfileWrite & UndoableAnswer>(await fetch("/config/profiles/" + encodeURIComponent(key), { method: "DELETE", ...options })),
    refuse: (answer) => {

      showToast("Failed to delete profile: " + extractErrorMessage(answer, "Unknown error."), { type: "error" });
    }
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
