/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * restart.ts: The server's restart as the page follows it: the dialog a restart deferred for running streams waits in, the restart that dialog starts or forces,
 * and the wait for the server to come back.
 */
import { dismissToast, showToast } from "../kit/toast.ts";
import { failureSentence, readAnswer, refusalSentence, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { ToastType } from "../kit/toast.ts";
import { modalDialog } from "../kit/modal.ts";
import { pageElement } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { settingsData } from "../settings/data.ts";
import { showToastAfterReload } from "./pendingToast.ts";

/* A restart settles through its opener's step: a save's and an upgrade's in place, an import's by a reload carrying its toast, because an import can change every
 * field, the grey-outs and the channel table at once. The dialog's pending restart, which is the opener's settle step while the dialog is open and null otherwise,
 * and the restart wait are state of their own, since they can stand at once. The dialog's cancel, its forced restart and the automatic restart at zero streams
 * each end the pending restart before acting, so every way the dialog ends settles as its opener would. The wait holds its Restarting toast, which stays until it
 * is closed, and every end of the wait dismisses it: the server back, the give-up, and a wait that takes its place.
 *
 * The stream count is the status display's, which the dialog and the upgrade read through the reader the status display registers here as its start-up ends,
 * because the status display stands above them. Its read throws by name until the status display has started, so an unknown count never reads as zero: zero is
 * the count that starts a deferred restart, and the throw leaves the restart waiting in its dialog for the user's own answer.
 */

/**
 * The step that settles a restart's opener with a message and its kind.
 */
export type RestartSettle = (message: string, type: ToastType) => void;

// How many polls the restart wait makes before it gives up, one a second.
const RESTART_WAIT_TRIES = 30;

// How often the restart wait polls the server's health, in milliseconds.
const RESTART_POLL_MS = 1000;

// The settle step of the restart the dialog holds, or null while the dialog is closed.
let pendingRestart: Nullable<RestartSettle> = null;

// The restart wait: its poll and the Restarting toast it holds, or null while no wait runs.
let restartWait: Nullable<{ readonly poll: number; readonly toast: Nullable<HTMLElement> }> = null;

// The reader of the status display's stream count, or null until the page registers it.
let streamCountReader: Nullable<() => number> = null;

/**
 * Registers the reader of the status display's stream count.
 * @param read - The reader, which throws by name while the count is unknown.
 */
export function registerStreamCount(read: () => number): void {

  streamCountReader = read;
}

/**
 * Reads how many streams are running.
 * @returns The stream count.
 * @throws An Error naming the count when the page has registered no reader for it, and whatever the reader throws while the count is unknown.
 */
export function readStreamCount(): number {

  if(!streamCountReader) {

    throw new Error("The page holds no stream count reader.");
  }

  return streamCountReader();
}

/**
 * Settles a restart's opener in place, with a toast.
 * @param message - The toast's message.
 * @param type - The toast's kind.
 */
export function settleInPlace(message: string, type: ToastType): void {

  showToast(message, { type });
}

// Ends the dialog's pending restart: closes the dialog and hands back the opener's settle step, or null when no restart is pending.
function endPendingRestart(): Nullable<RestartSettle> {

  const settle = pendingRestart;

  if(settle === null) {

    return null;
  }

  pendingRestart = null;
  modalDialog.close(pageElement("#restart-dialog", HTMLDialogElement));

  return settle;
}

// Ends the restart wait: stops its poll and dismisses its toast.
function endRestartWait(): void {

  if(restartWait === null) {

    return;
  }

  window.clearInterval(restartWait.poll);

  if(restartWait.toast) {

    dismissToast(restartWait.toast);
  }

  restartWait = null;
}

/**
 * Waits for the server to come back by polling its health once a second, then reloads the page carrying a toast that says so. A wait that gives up dismisses its
 * Restarting toast and settles through its opener's step, and a wait started while another polls replaces it, that wait's toast dismissed.
 * @param settle - The opener's settle step.
 */
export function waitForServerRestart(settle: RestartSettle): void {

  let attempts = 0;

  endRestartWait();

  const poll = async (): Promise<void> => {

    attempts++;

    try {

      const response = await fetch("/health");

      if(response.ok) {

        endRestartWait();
        showToastAfterReload("Server restarted.", "success");

        return;
      }
    } catch {

      // A request that throws is a server still down, and it counts as a try below as an unhealthy answer does.
    }

    if(attempts >= RESTART_WAIT_TRIES) {

      endRestartWait();
      settle("Server did not restart within 30 seconds. Please check the server manually.", "error");
    }
  };

  const toast = showToast("Restarting server...", { busy: true, duration: 0, type: "info" });

  restartWait = { poll: window.setInterval(() => {

    void poll();
  }, RESTART_POLL_MS), toast };
}

// Settles the dialog's restart when it did not start: the sentence saying why, then the advice to restart by hand, the first sentence closed where it ends open.
function settleUnstartedRestart(settle: RestartSettle, sentence: string): void {

  settle(sentence + (sentence.endsWith(".") ? "" : ".") + " Please restart manually.", "error");
}

// Starts the restart the dialog held once the last stream has ended. A refused request settles as a failed one does, each saying why, so the user learns the
// restart did not happen.
async function triggerRestart(settle: RestartSettle): Promise<void> {

  const failure = "Failed to trigger restart";

  try {

    const answer = await readAnswer(await fetch("/config/restart-now", { method: "POST" }));

    if(!answer.success) {

      settleUnstartedRestart(settle, refusalSentence(failure, answer));

      return;
    }

    waitForServerRestart(settle);
  } catch(error) {

    // eslint-disable-next-line no-console -- The settle step says why the restart did not start, so the console alone carries the whole error.
    console.error("Restart request failed.", error);
    settleUnstartedRestart(settle, failureSentence(failure, thrownMessage(error)));
  }
}

/**
 * Brings the restart dialog up to the running streams: shows their count, and once none is left starts the restart it holds.
 * @throws An Error naming the stream count while the count is unknown, which leaves the dialog waiting for the user's own answer.
 */
export function updateRestartDialogStatus(): void {

  const count = readStreamCount();

  pageElement("#restart-stream-count", HTMLElement).textContent = String(count);

  if(count !== 0) {

    return;
  }

  const settle = endPendingRestart();

  if(settle) {

    void triggerRestart(settle);
  }
}

/**
 * Opens the restart dialog for a restart the server deferred for running streams, holding the opener's settle step for whichever way the dialog ends. The dialog
 * goes on the page's dialog stack with no opener, since a save or an import that has finished opens it, and its Escape is its Cancel.
 * @param streamCount - The streams the server counted running.
 * @param settle - The opener's settle step.
 */
export function showPendingRestartDialog(streamCount: number, settle: RestartSettle): void {

  pendingRestart = settle;
  pageElement("#restart-stream-count", HTMLElement).textContent = String(streamCount);
  modalDialog.open(pageElement("#restart-dialog", HTMLDialogElement));
  updateRestartDialogStatus();
}

/**
 * Cancels the pending restart. The settings marked Restart wait for the next restart, and the opener's settle step carries the sentence that says so.
 */
export function cancelPendingRestart(): void {

  const settle = endPendingRestart();

  if(settle) {

    settle("Restart cancelled. " + settingsData().restartSentence, "info");
  }
}

/**
 * Restarts the server now, whatever streams are running, and waits for it to come back.
 */
export async function forceRestart(): Promise<void> {

  const settle = endPendingRestart();

  if(!settle) {

    return;
  }

  const failure = "Failed to restart";

  try {

    const answer = await readAnswer(await fetch("/config/restart-now", { method: "POST" }));

    if(!answer.success) {

      settle(refusalSentence(failure, answer), "error");

      return;
    }

    waitForServerRestart(settle);
  } catch(error) {

    // eslint-disable-next-line no-console -- The settle step says why the restart failed, so the console alone carries the whole error.
    console.error("Forced restart request failed.", error);
    settle(failureSentence(failure, thrownMessage(error)), "error");
  }
}

/**
 * Starts the restart dialog: the actions of its Cancel and its Restart Now.
 */
export function startRestartDialog(): void {

  registerAction(ACTIONS.cancelPendingRestart, () => {

    cancelPendingRestart();
  });

  registerAction(ACTIONS.forceRestart, () => {

    void forceRestart();
  });
}
