/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * undo.ts: The Undo a toast offers after an act that runs at once, the page's one way to take such an act back.
 */

import { failureOutcomes, landedMessage, postJson, requestAnswer } from "./answers.ts";
import { ACTION_ATTRIBUTES } from "../../routes/kit/clientActions.shared.ts";
import type { ActionName } from "../../routes/kit/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { RequestSteps } from "./answers.ts";
import type { RestoreBody } from "../../routes/config/http/signedRecord.shared.ts";
import type { SuccessEnvelope } from "../../routes/config/http/envelope.shared.ts";
import { TOAST_ACTION_CLASS } from "../../routes/kit/components.shared.ts";
import type { ToastType } from "../../routes/kit/components.shared.ts";
import { focusOnNothing } from "./focus.ts";
import { showToast } from "./toast.ts";

/* An act that runs at once offers its Undo on the toast that says it ran, while the toast stands. The page alone knows an Undo was asked, so what the act changed lives
 * in the toast's closure, a record the server signed or the values the page kept, and goes with the toast. The Undo takes the focus only while the focus stands on the
 * control the person pressed or on nothing, since an answer that lands late finds the person elsewhere. A focus on the body or on a dialog element reads as
 * nothing, because a Safari press leaves the focus on the body, or inside a dialog on the dialog itself. That is read as the answer lands, before its caller moves
 * anything, because placing a patch or a section moves a focus off the pressed control. A press runs the restore once, as a toast runs any action it offers.
 *
 * A restore the server answers has one set of ways out for every act. A refusal, a record whose signature the server refuses among them, and a failed request each show
 * as an error, and an answer that put nothing back shows its own sentence as a warning, never the act's restored words, which would claim what did not happen. Only an
 * answer that put something back reaches its caller, which places what it carries and says what came back.
 */

/**
 * The words a failed restore of an Undo's record opens its sentence with, for an act whose Undo has no words of its own.
 */
export const UNDO_FAILURE = "Failed to undo the change";

/**
 * An Undo a toast offers.
 */
export interface UndoOffer {

  // Whether the Undo takes the focus, as undoMayFocus read it when the act's answer landed.
  readonly focus: boolean;

  // Puts the act back, on the first press of a toast still standing.
  readonly restore: () => void;

  // The toast's kind, the kind the act's own toast has.
  readonly type: ToastType;
}

/**
 * Reads whether an element is the control a press ran an action from: the control carrying the action as its click action and each of the action's arguments
 * with its value. Each value is compared through its attribute and never built into a selector, because a value such as a tag's name can hold a quote.
 * @param action - The click action.
 * @param args - Each argument's attribute and the value the pressed control carries in it.
 * @returns The test of whether an element is that control, which undoMayFocus reads the focus with.
 */
export function pressedAction(action: ActionName, args: Readonly<Record<string, string>> = {}): (element: Element) => boolean {

  return (element) => (element.getAttribute(ACTION_ATTRIBUTES.click) === action) && Object.entries(args).every(([ name, value ]) => element.getAttribute(name) === value);
}

/**
 * Reads whether an Undo may take the focus: while the focus stands on the control the person pressed or on nothing, as focusOnNothing reads it, or inside a
 * dialog on the dialog element, where a Safari press inside a dialog leaves it. A caller reads it as the act's answer lands, before it moves anything.
 * @param pressed - Whether an element is the control the person pressed.
 * @returns Whether the Undo may take the focus.
 */
export function undoMayFocus(pressed: (element: Element) => boolean): boolean {

  const focus = document.activeElement;

  return focusOnNothing() || (focus instanceof HTMLDialogElement) || ((focus !== null) && pressed(focus));
}

/**
 * Shows a toast offering Undo for as long as a toast offering a button stands, its button taking the focus where the offer allows it.
 * @param message - The toast's message, the act's own words.
 * @param offer - The Undo.
 * @returns The toast, or null when the page holds no toast container.
 */
export function offerUndo(message: string, { focus, restore, type }: UndoOffer): Nullable<HTMLElement> {

  const toast = showToast(message, { action: { label: "Undo", onclick: restore }, type });

  if(focus) {

    toast?.querySelector<HTMLElement>("." + TOAST_ACTION_CLASS)?.focus();
  }

  return toast;
}

/**
 * The Undo of an act whose answer may carry a signed record of what it changed: whether the Undo takes the focus, the toast's kind, the record, and the restore
 * that posts it back.
 */
export interface RecordUndoOffer extends Omit<UndoOffer, "restore"> {

  // The signed record the act's answer carried, absent from an answer that wrote nothing.
  readonly previous: string | undefined;

  // Puts the act back from its record, on the first press of a toast still standing.
  readonly restore: (previous: string) => void;
}

/**
 * Shows the toast that says an act ran, offering Undo while its answer carried a record and standing for its kind's own time with no Undo when none came, since
 * an act that wrote nothing has nothing to take back.
 * @param message - The toast's message, the act's own words.
 * @param offer - The Undo, its record and its restore.
 */
export function offerRecordUndo(message: string, { focus, previous, restore, type }: RecordUndoOffer): void {

  if(previous === undefined) {

    showToast(message, { type });

    return;
  }

  offerUndo(message, { focus, restore: (): void => {

    restore(previous);
  }, type });
}

/**
 * How an Undo's restore lands, which its caller states.
 */
export interface RestoreLanding<Fields extends object> {

  // How many entries an answer put back, zero for an answer that put nothing back.
  readonly count: (answer: Fields & SuccessEnvelope) => number;

  // The act's words, which a refusal's and a failed request's sentence opens with.
  readonly failure: string;

  // Places an answer that put something back and says what came back.
  readonly land: RequestSteps<Fields, void>["land"];
}

/**
 * The ways out of an Undo's restore, as a save queue's entry and a post each hand them on: a request's steps for each way it ends.
 */
export type RestoreOutcomes<Fields extends object> = RequestSteps<Fields, void>;

// Land a restore's answer: one that put nothing back shows its own sentence as a warning, and one that put something back goes to its caller.
function landRestore<Fields extends object>({ count, land }: RestoreLanding<Fields>, answer: Fields & SuccessEnvelope): void {

  if(count(answer) === 0) {

    showToast(landedMessage(answer, ""), { type: "warning" });

    return;
  }

  land(answer);
}

/**
 * Answers each way out of an Undo's restore: a refusal and a failed request by failureOutcomes, an answer that put nothing back as its own sentence in a warning,
 * and an answer that put something back through its caller.
 * @param landing - How the restore lands.
 * @returns The ways out.
 */
export function restoreOutcomes<Fields extends object>(landing: RestoreLanding<Fields>): RestoreOutcomes<Fields> {

  return {

    ...failureOutcomes(landing.failure),
    land: (answer): void => {

      landRestore(landing, answer);
    }
  };
}

/**
 * Posts an Undo's record back to the restore route of its act through requestAnswer and lands an answer that went through as restoreOutcomes does.
 * @param route - The restore route.
 * @param previous - The signed record the act's answer carried, posted back unread.
 * @param landing - How the restore lands.
 */
export async function postRestore<Fields extends object>(route: string, previous: string, landing: RestoreLanding<Fields>): Promise<void> {

  const answer = await requestAnswer<Fields>(async () => postJson(route, { previous } satisfies RestoreBody), { failure: landing.failure });

  if(answer) {

    landRestore(landing, answer);
  }
}
