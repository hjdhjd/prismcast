/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * reset.ts: The reset of every channel's own order from the Services tab, with the Undo that puts those orders back.
 */

import type { SourceOrdersReset, SourceOrdersRestore } from "../../routes/config/channels/endpoints/service.shared.ts";
import { applySavedServiceOrder, queueServicesRestore, queueServicesSave } from "./saveQueue.ts";
import { failureOutcomes, landedMessage, sendBodiless } from "../kit/answers.ts";
import { offerRecordUndo, pressedAction, undoMayFocus } from "../kit/undo.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/**
 * Puts the channels a reset cleared back as they were, through the save queue, by the ways out every Undo's restore has. The list is untouched, and the answer's
 * panel and patch are what moved.
 * @param previous - The signed record of what the reset cleared, as the reset's answer carried it, posted back unread.
 */
function restoreSourceOrders(previous: string): void {

  queueServicesRestore<SourceOrdersRestore>("/config/channels/restore-sources", previous, { count: (answer) => answer.count,
    failure: "Failed to restore the channel orders", land: (answer) => {

      applySavedServiceOrder(answer);
      showToast(landedMessage(answer, ""), { type: "success" });
    } });
}

/**
 * Clears every channel's own order through the save queue, offering to put them back for as long as the toast shows. The page is the only place that knows an Undo
 * was asked, so what each channel held lives in this closure and dies with the toast. The Undo takes the focus, since the button that started this goes with its
 * card, but only while the focus still stands on that button or on nothing: a reset waiting behind another save lands later, and by then the user may be on another
 * control. The focus is read before the answer's panel is placed, because placing it moves a focus off the button to the list.
 */
export function resetSourceOrders(): void {

  void queueServicesSave<SourceOrdersReset>({

    ...failureOutcomes("Failed to reset the channel orders"),
    land: (answer) => {

      const focus = undoMayFocus(pressedAction(ACTIONS.resetSourceOrders));

      applySavedServiceOrder(answer);

      // A reset that cleared no order has nothing to put back, whatever record its answer carries.
      offerRecordUndo(landedMessage(answer, ""), { focus, previous: (answer.count === 0) ? undefined : answer.previous, restore: restoreSourceOrders,
        type: "success" });
    },
    post: async (options) => sendBodiless<SourceOrdersReset>("POST", "/config/channels/reset-sources", options)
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
