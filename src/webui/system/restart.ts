/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * restart.ts: The server's restart as the page follows it: the dialog a restart deferred for running streams waits in, the restart that dialog starts or forces,
 * the Overview's Restart, and the wait for the server to come back.
 */
import { dismissToast, showToast } from "../kit/toast.ts";
import { failureSentence, readAnswer, refusalSentence, requestAnswer, requestOutcome, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Answer } from "../kit/answers.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { RESTART_OPENINGS } from "../../routes/config/vocabulary.shared.ts";
import type { ToastType } from "../kit/toast.ts";
import { askQuestion } from "../kit/question.ts";
import { modalDialog } from "../kit/modal.ts";
import { pageElement } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { settingsData } from "../settings/data.ts";
import { showToastAfterReload } from "./pendingToast.ts";

/* A restart settles through its opener's step: a save's, an upgrade's and the Overview's in place, an import's by a reload carrying its toast, because an import
 * can change every field, the grey-outs and the channel table at once. The dialog's pending restart, which is the opener's settle step while the dialog is open
 * and null otherwise, and the restart wait are state of their own, since they can stand at once. The dialog's cancel, its forced restart and the automatic
 * restart at zero streams each end the pending restart before acting, so every way the dialog ends settles as its opener would. The wait holds its Restarting
 * toast, which stays until it is closed, and every end of the wait dismisses it: the server back, the give-up, and a wait that takes its place.
 *
 * The stream count is the status display's, which the dialog and the upgrade read through the reader the status display registers here as its start-up ends,
 * because the status display stands above them. Its read throws by name until the status display has started and its status stream's next snapshot has
 * landed, a lost status stream marking the count unknown again, so an unknown count never reads as zero: zero is the count that starts a deferred restart, and
 * the throw leaves the restart waiting in its dialog, for the user's own answer or for a snapshot that shows no stream. The Overview's Restart and the upgrade
 * each ask first through that throw, in a question that names no number and opens on the one sentence they share.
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
 * The sentence a question asked while the stream count is unknown opens with, ahead of what the act it asks about would interrupt.
 */
export const UNKNOWN_STREAM_COUNT_OPENING = "The active stream count is unavailable.";

/**
 * Registers the reader of the status display's stream count.
 * @param read - The reader, which throws by name while the count is unknown, until the status stream's next snapshot has landed.
 */
export function registerStreamCount(read: () => number): void {

  streamCountReader = read;
}

/**
 * Reads how many streams are running.
 * @returns The stream count.
 * @throws An Error naming the count when the page has registered no reader for it, as before the status display has started, and the reader's own while the
 *   status stream's next snapshot has not landed.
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

/**
 * Asks the server to restart at once, the request every restart the page starts sends.
 * @returns The server's answer.
 */
async function requestRestart(): Promise<Answer> {

  return readAnswer(await fetch("/config/restart-now", { method: "POST" }));
}

// Starts the restart the dialog held once the last stream has ended. A refused request settles as a failed one does, each saying why, so the user learns the
// restart did not happen.
async function triggerRestart(settle: RestartSettle): Promise<void> {

  const failure = "Failed to trigger restart";

  await requestOutcome(requestRestart, {

    fail: (error) => {

      // eslint-disable-next-line no-console -- The settle step says why the restart did not start, so the console alone carries the whole error.
      console.error("Restart request failed.", error);
      settleUnstartedRestart(settle, failureSentence(failure, thrownMessage(error)));
    },
    land: () => {

      waitForServerRestart(settle);
    },
    refuse: (answer) => {

      settleUnstartedRestart(settle, refusalSentence(failure, answer));
    }
  });
}

/**
 * Brings the restart dialog up to the running streams: shows their count, and once none is left starts the restart it holds. A stream's removal and a snapshot
 * each call it, so a restart that waited while the count was unknown starts once the next snapshot shows no stream.
 * @throws An Error naming the stream count while the count is unknown, before the status display has started or its status stream's next snapshot has landed,
 *   which leaves the dialog waiting for the user's own answer.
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
 * How the restart dialog opens: the sentence it opens with and the control its close gives the focus back to.
 */
export interface PendingRestartOptions {

  // The control the dialog's close gives the focus back to, none for a save or an import that has finished, which leaves no control to return to.
  readonly opener?: Nullable<HTMLElement>;

  // The sentence the dialog opens with, which says why the restart waits: a save's, that the save landed, when absent.
  readonly opening?: string;
}

/**
 * Opens the restart dialog for a restart that waits for running streams, holding the opener's settle step for whichever way the dialog ends. The dialog opens with
 * its opener's sentence and goes on the page's dialog stack with its opener's control, and its Escape is its Cancel.
 * @param streamCount - The streams counted running.
 * @param settle - The opener's settle step.
 * @param options - The sentence the dialog opens with and the control its close gives the focus back to.
 */
export function showPendingRestartDialog(streamCount: number, settle: RestartSettle,
  { opener = null, opening = RESTART_OPENINGS.saved }: PendingRestartOptions = {}): void {

  pendingRestart = settle;
  pageElement("#restart-opening", HTMLElement).textContent = opening;
  pageElement("#restart-stream-count", HTMLElement).textContent = String(streamCount);
  modalDialog.open(pageElement("#restart-dialog", HTMLDialogElement), { opener });
  updateRestartDialogStatus();
}

/**
 * Restarts PrismCast from the Overview's Restart, which shows where PrismCast runs as a service and saved settings wait on a restart. With a stream running it
 * opens Restart Required, whose opening says those settings wait on a restart, so the restart waits for the last stream to end or for Restart Now; with none it
 * restarts at once and waits for the server to come back. A refused or failed request says why in one toast. The stream count throws by name while it is unknown,
 * before the status display has started or its status stream's next snapshot has landed, so a press then asks first, in the upgrade question's look and naming
 * no number, as an unknown count never reads as zero, and an answer of Restart restarts at once as a count of zero does.
 * @param opener - The Restart pressed, which the dialog's close and the question's give the focus back to.
 */
export async function restartFromOverview(opener: HTMLElement): Promise<void> {

  let count: number;

  try {

    count = readStreamCount();
  } catch {

    if(!(await askQuestion({ act: "Restart", opener, sentence: UNKNOWN_STREAM_COUNT_OPENING + " Restarting will interrupt any streams that are running.",
      title: "Restart PrismCast?", variant: "success", wayOut: "Cancel" }).answer)) {

      return;
    }

    count = 0;
  }

  if(count > 0) {

    showPendingRestartDialog(count, settleInPlace, { opener, opening: RESTART_OPENINGS.waiting });

    return;
  }

  const answer = await requestAnswer(requestRestart, { failure: "Failed to restart" });

  if(answer) {

    waitForServerRestart(settleInPlace);
  }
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

  await requestOutcome(requestRestart, {

    fail: (error) => {

      // eslint-disable-next-line no-console -- The settle step says why the restart failed, so the console alone carries the whole error.
      console.error("Forced restart request failed.", error);
      settle(failureSentence(failure, thrownMessage(error)), "error");
    },
    land: () => {

      waitForServerRestart(settle);
    },
    refuse: (answer) => {

      settle(refusalSentence(failure, answer), "error");
    }
  });
}

/**
 * Starts the restart dialog: the actions of its Cancel and its Restart Now, and of the Overview's Restart, which opens it while a stream runs.
 */
export function startRestartDialog(): void {

  registerAction(ACTIONS.cancelPendingRestart, () => {

    cancelPendingRestart();
  });

  registerAction(ACTIONS.forceRestart, () => {

    void forceRestart();
  });

  registerAction(ACTIONS.restartFromOverview, (target) => {

    void restartFromOverview(target);
  });
}
