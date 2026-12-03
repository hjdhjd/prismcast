/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * prompt.ts: The upgrade prompt, which asks a user who has never saved a list to save one, on the page only while it is owed.
 */
import { ORDER_SAVE_TOASTS, applySavedServiceOrder, postServiceOrder, queueServicesSave, recountLeaveNotice } from "./saveQueue.ts";
import { extractErrorMessage, failureSentence, readAnswer, requestOutcome, showPersistenceWarning, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { ServiceList } from "../kit/serviceList.ts";
import type { ServiceOrderSave } from "../../routes/config/channels/endpoints/service.shared.ts";
import type { SuccessEnvelope } from "../../routes/config/http/envelope.shared.ts";
import { createServiceList } from "../kit/serviceList.ts";
import { modalDialog } from "../kit/modal.ts";
import { pageElement } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showErrorSentence } from "../kit/wizard.ts";
import { showToast } from "../kit/toast.ts";

/* The prompt's list saves nothing until Save My Order, so a change only recounts its notice. Save lands as any list save does and closes the prompt, and a refusal
 * or a failed request stays and says why, for the user to answer again. Keep closes it either way, as skipping the setup wizard does, because a close the server
 * never took only means the next visit asks again. One answer goes out at a time, so a second press never lands a second toast, and the prompt is answerable
 * again once its save's landing resolves: a save that does not go through has said why by then, and a save the page going sent shows nothing. Save goes through
 * the save queue as the list it saves, behind any list the tab still holds.
 */

/**
 * The prompt the page holds and the list its rows make up.
 */
interface ServicesPrompt {

  readonly list: ServiceList;
  readonly modal: HTMLDialogElement;
}

// The prompt, once its start-up has found it on the page, and null while the page holds none.
let prompt: Nullable<ServicesPrompt> = null;

// Whether an answer of the prompt's is out.
let promptAnswering = false;

/**
 * Reads the prompt the page holds.
 * @returns The prompt.
 * @throws An Error when the page holds no prompt.
 */
function shownPrompt(): ServicesPrompt {

  if(!prompt) {

    throw new Error("The page holds no services prompt.");
  }

  return prompt;
}

/**
 * Saves the prompt's list, closing the prompt once it lands, and shows why in the prompt when it does not.
 */
export async function saveServicesPrompt(): Promise<void> {

  if(promptAnswering) {

    return;
  }

  promptAnswering = true;

  const { list, modal } = shownPrompt();
  const error = pageElement("#services-prompt-error", HTMLElement);

  showErrorSentence(error, "");

  const services = list.order();

  await queueServicesSave<ServiceOrderSave>({

    fail: (failure) => {

      // eslint-disable-next-line no-console -- The prompt says the list did not save, so the console alone carries what failed.
      console.error("The service list failed to save.", failure);
      showErrorSentence(error, failureSentence("Failed to save your services", thrownMessage(failure)));
    },
    land: (answer) => {

      modalDialog.close(modal);
      applySavedServiceOrder(answer);
      showToast(ORDER_SAVE_TOASTS.first, { type: "success" });
      showPersistenceWarning(answer);
    },
    post: async (options) => postServiceOrder(services, options),
    refuse: (answer) => {

      showErrorSentence(error, extractErrorMessage(answer, "Failed to save your services."));
    },
    savesList: true
  });

  promptAnswering = false;
}

/**
 * Closes the prompt and has the server mark it answered, whether or not that mark lands.
 */
export async function keepCurrentSetup(): Promise<void> {

  if(promptAnswering) {

    return;
  }

  promptAnswering = true;

  const landed = await requestOutcome<object, Nullable<SuccessEnvelope>>(async () => readAnswer(await fetch("/config/channels/services-prompt-closed",
    { method: "POST" })), {

    fail: (error) => {

      // eslint-disable-next-line no-console -- A close the server never took only means the next visit asks again, so the console alone says it failed.
      console.warn("The prompt close failed to persist.", error);

      return null;
    },
    land: (answer) => answer,
    refuse: () => null
  });

  modalDialog.close(shownPrompt().modal);

  if(landed) {

    showPersistenceWarning(landed);
  }
}

/**
 * Starts the upgrade prompt: its list, when the page holds the prompt, and the actions of its Save and its Keep, then, as its last act, the prompt's open, which
 * never stands over a first visit's setup wizard, because that wizard goes first and its first step's save closes the prompt.
 * @param signal - The page's signal, which owns the list's listeners.
 */
export function startServicesPrompt(signal: AbortSignal): void {

  const modal = document.getElementById("services-prompt");

  if(modal instanceof HTMLDialogElement) {

    prompt = { list: createServiceList(modal, { onChange: (_change, services) => {

      recountLeaveNotice(modal, services);
    }, signal }), modal };
  }

  registerAction(ACTIONS.keepCurrentSetup, () => {

    void keepCurrentSetup();
  });

  registerAction(ACTIONS.saveServicesPrompt, () => {

    void saveServicesPrompt();
  });

  if((modal instanceof HTMLDialogElement) && (document.getElementById("setup-modal")?.getAttribute("data-setup-completed") !== "false")) {

    modalDialog.open(modal);
  }
}
