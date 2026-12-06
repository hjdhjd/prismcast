/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * restart.ts: The server's restart as the page follows it: the dialog a restart deferred for running streams waits in, the restart that dialog starts or forces,
 * the Overview's Restart, and the wait for the server to come back.
 */

import { dismissToast, showToast } from "../kit/toast.ts";
import { failedRequestSentence, refusalSentence, requestAnswer, requestOutcome, sendBodiless } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import type { Answer } from "../kit/answers.ts";
import type { DialogOpenOptions } from "../kit/dialogs/modal.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { RESTART_DIALOG_IDS } from "../../routes/root/restartDialog.shared.ts";
import { RESTART_OPENINGS } from "../../routes/config/vocabulary.shared.ts";
import type { ToastType } from "../../routes/kit/components.shared.ts";
import { askQuestion } from "../kit/dialogs/question.ts";
import { modalDialog } from "../kit/dialogs/modal.ts";
import { pageElement } from "../kit/dom.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { settingsData } from "../settings/data.ts";
import { showToastAfterReload } from "./pendingToast.ts";
import { startPolling } from "./poll.ts";

/* A restart settles through its opener's step: a save's, an upgrade's and the Overview's in place, an import's by a reload carrying its toast, because an import
 * can change every field, the grey-outs and the channel table at once. The dialog's pending restart, which is the opener's settle step while the dialog is open
 * and null otherwise, and the restart wait are state of their own, since they can stand at once. The dialog's cancel, its forced restart and the automatic
 * restart at zero streams each end the pending restart before acting, so every way the dialog ends settles as its opener would. The wait holds its Restarting
 * toast, which stays until it is closed, and gives up once RESTART_WAIT_MS has passed since it started, through a time limit of the platform's that no health
 * request moves. Every end of the wait, the server back, the give-up and a wait that takes its place, dismisses the toast, removes the give-up and aborts a
 * health request still waiting on its answer, which then settles nothing.
 *
 * The stream count is the status display's, which the dialog and the upgrade read through the reader the status display registers here as its start-up ends,
 * because the status display stands above them. Its read throws by name until the status display has started and its status stream's next snapshot has
 * landed, a lost status stream marking the count unknown again, so an unknown count never reads as zero: zero is the count that starts a deferred restart, and
 * the throw leaves the restart waiting in its dialog, for the user's own answer or for a snapshot that shows no stream. The Overview's Restart and the upgrade
 * each ask first through that throw, in one question that names no number and opens on the one sentence they share.
 */

/**
 * The step that settles a restart's opener with a message and its kind.
 */
export type RestartSettle = (message: string, type: ToastType) => void;

// How long the restart wait runs before it gives up, in milliseconds, which its give-up sentence states in seconds.
const RESTART_WAIT_MS = 30000;

// How often the restart wait polls the server's health, in milliseconds.
const RESTART_POLL_MS = 1000;

// The words a failed or refused restart request opens with, whichever restart the page sent it for.
const RESTART_FAILURE = "Failed to restart";

// The sentence a question asked while the stream count is unknown opens with, ahead of what the act it asks about would interrupt.
const UNKNOWN_STREAM_COUNT_OPENING = "The active stream count is unavailable.";

// The settle step of the restart the dialog holds, or null while the dialog is closed.
let pendingRestart: Nullable<RestartSettle> = null;

// The restart wait: the controller whose abort ends its give-up and its health request, the step that stops its poll and the Restarting toast it holds, or null
// while no wait runs.
let restartWait: Nullable<{ readonly controller: AbortController; readonly stopPolling: () => void; readonly toast: Nullable<HTMLElement> }> = null;

// The reader of the status display's stream count, or null until the page registers it.
let streamCountReader: Nullable<() => number> = null;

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
  modalDialog.close(pageElement("#" + RESTART_DIALOG_IDS.dialog, HTMLDialogElement));

  return settle;
}

// Ends the restart wait: stops its poll, aborts its controller, which removes its give-up and aborts a health request still out, and dismisses its toast.
function endRestartWait(): void {

  if(restartWait === null) {

    return;
  }

  restartWait.stopPolling();
  restartWait.controller.abort();

  if(restartWait.toast) {

    dismissToast(restartWait.toast);
  }

  restartWait = null;
}

/**
 * Waits for the server to come back by polling its health every RESTART_POLL_MS, one request at a time, then reloads the page carrying a toast that says so. The
 * wait gives up once RESTART_WAIT_MS has passed since it started, however long a health request takes: it dismisses its Restarting toast, aborts the request
 * still out and settles through its opener's step. Each request carries the wait's own signal, so whichever way the wait ends, a request still out settles
 * nothing, and a wait started while another runs replaces it, that wait's toast dismissed and its give-up removed.
 * @param settle - The opener's settle step.
 */
export function waitForServerRestart(settle: RestartSettle): void {

  endRestartWait();

  const controller = new AbortController();

  const poll = async (): Promise<void> => {

    let healthy = false;

    // Only the health request is tried, so a throw ending the wait reaches the console as itself rather than as a server still down.
    try {

      healthy = (await fetch("/health", { signal: controller.signal })).ok;
    } catch {

      // A request that throws is a server still down, and so is one the wait's end aborted.
    }

    if(healthy) {

      endRestartWait();
      showToastAfterReload("Server restarted.", "success");
    }
  };

  // The give-up listens for the limit's run-out under the wait's own signal, so every end of the wait removes it as it aborts the request still out.
  AbortSignal.timeout(RESTART_WAIT_MS).addEventListener("abort", () => {

    endRestartWait();
    settle("Server did not restart within " + String(RESTART_WAIT_MS / 1000) + " seconds. Please check the server manually.", "error");
  }, { once: true, signal: controller.signal });

  const toast = showToast("Restarting server...", { busy: true, type: "info" });

  restartWait = { controller, stopPolling: startPolling(poll, RESTART_POLL_MS), toast };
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

  return sendBodiless("POST", "/config/restart-now");
}

// Starts the restart the dialog held once the last stream has ended. A refused request settles as a failed one does, each saying why, so the user learns the
// restart did not happen.
async function triggerRestart(settle: RestartSettle): Promise<void> {

  await requestOutcome(requestRestart, {

    fail: (error) => {

      settleUnstartedRestart(settle, failedRequestSentence(RESTART_FAILURE, error));
    },
    land: () => {

      waitForServerRestart(settle);
    },
    refuse: (answer) => {

      settleUnstartedRestart(settle, refusalSentence(RESTART_FAILURE, answer));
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

  pageElement("#" + RESTART_DIALOG_IDS.count, HTMLElement).textContent = String(count);

  if(count !== 0) {

    return;
  }

  const settle = endPendingRestart();

  if(settle) {

    void triggerRestart(settle);
  }
}

/**
 * How the restart dialog opens: the sentence it opens with and the control its close gives the focus back to, none for a save or an import that has finished,
 * which leaves no control to return to.
 */
export interface PendingRestartOptions extends Pick<DialogOpenOptions, "opener"> {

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
  pageElement("#" + RESTART_DIALOG_IDS.opening, HTMLElement).textContent = opening;
  pageElement("#" + RESTART_DIALOG_IDS.count, HTMLElement).textContent = String(streamCount);
  modalDialog.open(pageElement("#" + RESTART_DIALOG_IDS.dialog, HTMLDialogElement), { opener });
  updateRestartDialogStatus();
}

/**
 * Asks whether an act that would interrupt running streams goes ahead, in the one question the Overview's Restart and the upgrade ask: titled for the act, with
 * the act's button and Cancel as its way out.
 * @param act - The act's name, such as "Restart", which titles the question and labels its act's button.
 * @param sentence - The question's sentence.
 * @param opener - The control the question's close gives the focus back to, none when absent.
 * @returns Whether the user agreed.
 */
export async function askToInterrupt(act: string, sentence: string, opener: Nullable<HTMLElement>): Promise<boolean> {

  return askQuestion({ act, opener, sentence, title: act + " PrismCast?", variant: "success", wayOut: "Cancel" }).answer;
}

/**
 * Reads how many streams are running ahead of an act that would interrupt them, asking first while the count is unknown. That question names no number and opens
 * on UNKNOWN_STREAM_COUNT_OPENING, because an unknown count never reads as zero, and its yes reads as a count of zero, so the act goes ahead as with no stream.
 * @param options - The act and the control its question gives the focus back to.
 * @param options.act - The act's name, such as "Restart".
 * @param options.gerund - The act's gerund, such as "Restarting", which the question's sentence says would interrupt the streams.
 * @param options.opener - The control the question's close gives the focus back to, none when absent.
 * @returns The stream count, zero when the count is unknown and the user agrees, or null when the user declines.
 */
export async function streamCountOrAsk({ act, gerund, opener }: { readonly act: string; readonly gerund: string;
  readonly opener: Nullable<HTMLElement>;
}): Promise<Nullable<number>> {

  try {

    return readStreamCount();
  } catch {

    return (await askToInterrupt(act, UNKNOWN_STREAM_COUNT_OPENING + " " + gerund + " will interrupt any streams that are running.", opener)) ? 0 : null;
  }
}

/**
 * Restarts PrismCast from the Overview's Restart, which shows where PrismCast runs as a service and saved settings wait on a restart. With a stream running it
 * opens Restart Required, whose opening says those settings wait on a restart, so the restart waits for the last stream to end or for Restart Now; with none it
 * restarts at once and waits for the server to come back. A refused or failed request says why in one toast. The stream count throws by name while it is unknown,
 * before the status display has started or its status stream's next snapshot has landed, so a press then asks first through streamCountOrAsk, naming no number,
 * as an unknown count never reads as zero, and an answer of Restart restarts at once as a count of zero does.
 * @param opener - The Restart pressed, which the dialog's close and the question's give the focus back to.
 */
export async function restartFromOverview(opener: HTMLElement): Promise<void> {

  const count = await streamCountOrAsk({ act: "Restart", gerund: "Restarting", opener });

  if(count === null) {

    return;
  }

  if(count > 0) {

    showPendingRestartDialog(count, settleInPlace, { opener, opening: RESTART_OPENINGS.waiting });

    return;
  }

  const answer = await requestAnswer(requestRestart, { failure: RESTART_FAILURE });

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

  await requestOutcome(requestRestart, {

    fail: (error) => {

      settle(failedRequestSentence(RESTART_FAILURE, error), "error");
    },
    land: () => {

      waitForServerRestart(settle);
    },
    refuse: (answer) => {

      settle(refusalSentence(RESTART_FAILURE, answer), "error");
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
