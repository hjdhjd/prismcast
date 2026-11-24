/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * reset.ts: The reset of every channel's own order from the Services tab, with the Undo that puts those orders back.
 */
import type { SourceOrdersReset, SourceOrdersRestore } from "../../routes/config/channels/endpoints/service.shared.ts";
import { applySavedServiceOrder, queueServicesSave } from "./saveQueue.ts";
import { extractErrorMessage, postJson, readAnswer, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

// How long the reset's toast, and the Undo it offers, stands.
const UNDO_TOAST_MS = 10000;

/**
 * Puts the channels a reset cleared back as they were, through the save queue. The list is untouched, and the answer's panel and patch are what moved.
 * @param channelSources - What each channel held, as the reset's answer carried it.
 */
function restoreSourceOrders(channelSources: Readonly<Record<string, unknown>>): void {

  void queueServicesSave<SourceOrdersRestore>({

    fail: (error) => {

      // eslint-disable-next-line no-console -- The toast says the orders did not come back, so the console alone carries what failed.
      console.error("The channel orders failed to restore.", error);
      showToast("Failed to restore the channel orders: " + thrownMessage(error), { type: "error" });
    },
    land: (answer) => {

      applySavedServiceOrder(answer);
      showToast(answer.message ?? "", { type: "success" });
    },
    post: async (options) => postJson<SourceOrdersRestore>("/config/channels/restore-sources", { channelSources }, options),
    refuse: (answer) => {

      showToast(extractErrorMessage(answer, "Failed to restore the channel orders."), { type: "error" });
    }
  });
}

/**
 * Clears every channel's own order through the save queue, offering to put them back for as long as the toast shows. The page is the only place that knows an Undo
 * was asked, so what each channel held lives in this closure and dies with the toast. The Undo takes the focus, since the button that started this goes with its
 * card, but only while the focus still stands on that button or on nothing: a reset waiting behind another save lands later, and by then the user may be on another
 * control. The focus is read before the answer's panel is placed, because placing it moves a focus off the button to the list.
 */
export function resetSourceOrders(): void {

  void queueServicesSave<SourceOrdersReset>({

    fail: (error) => {

      // eslint-disable-next-line no-console -- The toast says the orders did not reset, so the console alone carries what failed.
      console.error("The channel orders failed to reset.", error);
      showToast("Failed to reset the channel orders: " + thrownMessage(error), { type: "error" });
    },
    land: (answer) => {

      const focus = document.activeElement;
      const isFocusFree = !focus || (focus === document.body) || focus.matches("[data-click-action=\"" + ACTIONS.resetSourceOrders + "\"]");

      applySavedServiceOrder(answer);

      const toast = showToast(answer.message ?? "", { action: (answer.count > 0) ? { label: "Undo", onclick: (): void => {

        restoreSourceOrders(answer.previous);
      } } : undefined, duration: UNDO_TOAST_MS, type: "success" });

      if(isFocusFree) {

        toast?.querySelector<HTMLElement>(".toast-action")?.focus();
      }
    },
    post: async (options) => readAnswer<SourceOrdersReset>(await fetch("/config/channels/reset-sources", { method: "POST", ...options })),
    refuse: (answer) => {

      showToast(extractErrorMessage(answer, "Failed to reset the channel orders."), { type: "error" });
    }
  });
}

/**
 * Starts the reset of the channels' own orders: its action.
 */
export function startSourceOrderReset(): void {

  registerAction(ACTIONS.resetSourceOrders, () => {

    resetSourceOrders();
  });
}
