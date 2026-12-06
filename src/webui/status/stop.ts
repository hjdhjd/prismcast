/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * stop.ts: Stop stream, the control on each stream's row of the Overview: the question it asks first and the stop it sends.
 */

import { agreeing, plural } from "../../utils/rules/words.shared.ts";
import { failureOutcomes, requestAnswer, sendBodiless } from "../kit/answers.ts";
import type { ErrorAnswer } from "../kit/answers.ts";
import { askQuestion } from "../kit/dialogs/question.ts";

// The status the streams route answers a stop with when the stream it names has already ended.
const STREAM_GONE_STATUS = 404;

/**
 * The stream Stop stream asks about.
 */
export interface StopTarget {

  // How many clients the stream serves, which the question counts.
  readonly clients: number;

  // The stream's id, which the stop's route names.
  readonly id: string;

  // The stream's name, as its row shows it.
  readonly name: string;

  // The control pressed, which the question's close hands the focus back to.
  readonly opener: HTMLElement;
}

/**
 * Asks before stopping a stream, then stops it through the streams route. A stopped stream ends any recording that uses it and cannot be brought back from the
 * page, so the question asks in the danger's look and names the clients watching. A landed stop says nothing of its own, because the stream's row leaves as the
 * status stream reports the stream removed, and neither does the answer that the stream had already ended, a stream that ends while the question stands among
 * them, since it meets the person's aim as a landed stop does. Every other refusal and a failed request show one toast saying why.
 * @param target - The stream, and the control pressed.
 */
export async function stopStream({ clients, id, name, opener }: StopTarget): Promise<void> {

  const watching = (clients > 0) ? (plural(clients, "client") + " " + agreeing(clients, "is", "are") + " watching. ") : "";
  const stop = await askQuestion({ act: "Stop Stream", opener, sentence: watching + "Stopping the stream ends any recording that uses it, and there is no Undo.",
    title: "Stop " + name + "?", variant: "danger", wayOut: "Cancel" }).answer;

  if(!stop) {

    return;
  }

  const failure = "Failed to stop stream";
  const refuse = (answer: ErrorAnswer): void => {

    if(answer.status !== STREAM_GONE_STATUS) {

      failureOutcomes(failure).refuse(answer);
    }
  };

  await requestAnswer(async () => sendBodiless("DELETE", "/streams/" + encodeURIComponent(id)), { failure, refuse });
}
