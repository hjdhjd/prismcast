/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * question.ts: The page's one question dialog, which asks before an act that cannot be undone and answers a promise, and the sentence its Discard Changes? says
 * about unsaved edits to something saved.
 */

import { DIALOG_CLOSE_CLASS, buttonClass } from "../../../routes/kit/components.shared.ts";
import { ACTIONS } from "../../../routes/kit/clientActions.shared.ts";
import type { ButtonVariant } from "../../../routes/kit/components.shared.ts";
import type { DialogOpenOptions } from "./modal.ts";
import type { Nullable } from "../../../types/common.shared.ts";
import { QUESTION_IDS } from "../../../routes/root/question.shared.ts";
import { modalDialog } from "./modal.ts";
import { pageElement } from "../dom.ts";
import { registerAction } from "../actions/actionRegistry.ts";

/* The page asks in a dialog of its own, rendered once at page level, rather than in the browser's confirm box, which Safari drops when a key opens it and which the page
 * cannot word or style. A question stands only before an act that cannot be undone, since every other act runs at once and offers Undo. Each ask writes the dialog's
 * title, the sentence it is described by, the words of its way out and its act's button, and that button's class whole from the look its caller states, so no
 * question keeps the look of the one before it. It opens the dialog on the stack, as the asking dialog's own where a dialog asks, and starts the focus on the way
 * out, so a stray key loses nothing. The promise answers true for the act and false for the way out, its X and its Escape, a close from outside, the asking dialog's
 * close and a second question asked over it. One question is pending at a time, asked and not yet settled whatever its dialog shows, so a second ask settles the
 * first as its way out, its entry leaving the stack, before the new one opens.
 */

/**
 * What a question asks, with the control its close gives the focus back to and the dialog that asks it, as the dialog stack opens any dialog.
 */
export interface QuestionOptions extends Pick<DialogOpenOptions, "opener" | "owner"> {

  // The act's own word, its button's label.
  readonly act: string;

  // The one sentence the dialog is described by.
  readonly sentence: string;

  // The question, the dialog's title.
  readonly title: string;

  // The look of the act's button, which names its class.
  readonly variant: Extract<ButtonVariant, "danger" | "success">;

  // The way out's label.
  readonly wayOut: string;
}

/**
 * A question asked: its answer, true for the act, and its close, which settles a question still pending as its way out.
 */
export interface Question {

  readonly answer: Promise<boolean>;
  readonly close: () => void;
}

// The pending question's settle, null with none pending.
let pending: Nullable<(answer: boolean) => void> = null;

// The question dialog.
function questionDialog(): HTMLDialogElement {

  return pageElement("#" + QUESTION_IDS.dialog, HTMLDialogElement);
}

// Settle the pending question and close its dialog. Each question's settle answers once and clears the pending mark, so the close's own way out finds it settled.
function settle(answer: boolean): void {

  pending?.(answer);
  modalDialog.close(questionDialog());
}

/**
 * Asks a question in the page's question dialog, its way out focused, settling a question still pending as its way out first.
 * @param options - What the question asks, its opener and the dialog that asks it.
 * @returns The question, its answer and its close.
 */
export function askQuestion({ act, opener, owner, sentence, title, variant, wayOut }: QuestionOptions): Question {

  if(pending) {

    settle(false);
  }

  const { promise, resolve } = Promise.withResolvers<boolean>();
  const ownSettle = (answer: boolean): void => {

    if(pending === ownSettle) {

      pending = null;
      resolve(answer);
    }
  };

  pageElement("#" + QUESTION_IDS.title, HTMLElement).textContent = title;
  pageElement("#" + QUESTION_IDS.sentence, HTMLElement).textContent = sentence;
  pageElement("#" + QUESTION_IDS.wayOut, HTMLElement).textContent = wayOut;
  pageElement("#" + QUESTION_IDS.act, HTMLElement).textContent = act;
  pageElement("#" + QUESTION_IDS.act, HTMLElement).className = buttonClass(variant);
  pending = ownSettle;
  modalDialog.open(questionDialog(), { onLeave: () => { ownSettle(false); }, opener, owner });
  pageElement("#" + QUESTION_IDS.wayOut, HTMLElement).focus();

  return {

    answer: promise,
    close: (): void => {

      if(pending === ownSettle) {

        settle(false);
      }
    }
  };
}

/**
 * Reads the sentence Discard Changes? says about edits to something saved, which every editor that asks it over a saved thing words alike.
 * @param name - What the edits change, as the editor names it.
 * @returns The sentence.
 */
export function unsavedChangesSentence(name: string): string {

  return "Your changes to " + name + " have not been saved.";
}

/**
 * Asks Discard Changes? over a dialog holding work its close would lose, as the dialog's own question, so it shows only while the dialog does. It starts on Keep
 * Editing, so a second stray key still loses nothing, and its close gives the focus back to what held it in the dialog, or with nothing there, as a Safari click on
 * the X leaves it, to the dialog's X.
 * @param dialog - The dialog.
 * @param sentence - The sentence saying what has not been saved.
 * @returns The question, whose answer is true for Discard.
 */
export function askDiscardChanges(dialog: HTMLDialogElement, sentence: string): Question {

  const active = document.activeElement;

  return askQuestion({ act: "Discard",
    opener: ((active instanceof HTMLElement) && dialog.contains(active)) ? active : dialog.querySelector<HTMLElement>("." + DIALOG_CLOSE_CLASS), owner: dialog,
    sentence, title: "Discard Changes?", variant: "danger", wayOut: "Keep Editing" });
}

/**
 * Starts the question dialog: its act's button and its way out, which its X and its Escape press.
 */
export function startQuestion(): void {

  registerAction(ACTIONS.acceptQuestion, () => {

    settle(true);
  });

  registerAction(ACTIONS.declineQuestion, () => {

    settle(false);
  });
}
