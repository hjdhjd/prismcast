/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * answers.ts: The page's one JSON post to a route, its one reading of a route's body and of a route's answer, and of the sentence an answer that failed carries
 * or a request that failed rejected with, its one request that says why it did not go through, and its one warning of a write the settings file did not take.
 */
import type { ErrorEnvelope, SuccessEnvelope } from "../../routes/config/http/envelope.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { showToast } from "./toast.ts";

/**
 * The fields a failed answer carries its sentences in: a form's sentences keyed by the form's input names, or one sentence as its error or its message.
 */
export interface FailureSentences {

  readonly error?: string;
  readonly errors?: Readonly<Record<string, string>>;
  readonly message?: string;
}

/**
 * How a JSON post's request goes out.
 */
export interface PostOptions {

  // Whether the request outlives the page, for a save sent as the page goes.
  readonly keepalive?: boolean;

  // The signal that cancels the request.
  readonly signal?: AbortSignal;
}

/**
 * A route's error answer as the page reads it: the envelope's error, with the status of the response that carried it, a member the page adds and the wire never
 * holds, which tells a server failure from a refusal.
 */
export type ErrorAnswer = ErrorEnvelope & { readonly status: number };

/**
 * A route's answer: the envelope's error, or its success carrying the fields the route adds of its own, which a wire type beside the route declares.
 */
export type Answer<Fields extends object = object> = ErrorAnswer | (Fields & SuccessEnvelope);

/**
 * The status a route answers a conflict with: a request the server's present state refuses, as an act already under way.
 */
export const CONFLICT_STATUS = 409;

// The lowest status a route answers a server failure with, an exception it met, whose sentence the route composed whole.
const SERVER_FAILURE_STATUS = 500;

/**
 * Reads a route's JSON body as the wire type a shared file beside the route declares for it, the one reading of a fetched body every typed reader goes through.
 * @param response - The route's response.
 * @returns The body.
 */
export async function readBody<Body>(response: Response): Promise<Body> {

  // Each route writes its body as the wire type its shared file declares, so the parsed body is read as that type here and nowhere else.
  return await response.json() as Body;
}

/**
 * Reads a route's answer. A route answers through the response envelope, so its body is one of the envelope's shapes, a success or an error told apart by its
 * success flag, the success carrying the route's own fields and the error the response's status. A read whose success is no envelope, a file or bare data,
 * checks the response's status first and reads one that is not ok here with never for its fields, an answer that can only be the error.
 * @param response - The route's response.
 * @returns The answer.
 */
export async function readAnswer<Fields extends object = object>(response: Response): Promise<Answer<Fields>> {

  const body = await readBody<ErrorEnvelope | (Fields & SuccessEnvelope)>(response);

  return body.success ? body : { ...body, status: response.status };
}

/**
 * Posts a body to a route as JSON and reads its answer, whatever the response's status, because a route that refuses a change answers why through the envelope
 * as a success does. A request that never answers, or an answer that is no JSON, rejects.
 * @param url - The route.
 * @param body - The body, serialized as JSON.
 * @param options - How the request goes out, a plain request when absent.
 * @returns The answer.
 */
export async function postJson<Fields extends object = object>(url: string, body: unknown, options: PostOptions = {}): Promise<Answer<Fields>> {

  return await readAnswer<Fields>(await fetch(url, { body: JSON.stringify(body), headers: { "Content-Type": "application/json" }, method: "POST", ...options }));
}

/**
 * Reads the sentence a failed answer carries for the user: a form's field sentences, each a complete sentence naming its own field, joined with a space between
 * them, then its error, then its message, so every field the envelope carries is consulted. Every failure the page shows reads its sentence here, so the reading
 * lives in one place.
 * @param response - The answer, or none.
 * @param fallback - The sentence shown when the answer carries none.
 * @returns The sentence.
 */
export function extractErrorMessage(response: Nullable<FailureSentences>, fallback: string): string {

  const messages = Object.values(response?.errors ?? {});

  if(messages.length > 0) {

    return messages.join(" ");
  }

  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty sentence is no sentence, so it falls through as an absent one does.
  return response?.error || response?.message || fallback;
}

/**
 * Reads the sentence a request that failed rejected with, which a failure the page shows names after its own words. A request rejects with an error, whose message
 * is the sentence, and the message is read off the value itself rather than through its class, because an error the platform raises can come from another realm.
 * @param error - What the request rejected with.
 * @param fallback - The sentence for a value that carries no message, the value itself as text when absent, which is read only for such a value.
 * @returns The sentence.
 */
export function thrownMessage(error: unknown, fallback?: string): string {

  return ((typeof error === "object") && (error !== null) && ("message" in error)) ? String(error.message) : (fallback ?? String(error));
}

/**
 * Composes the sentence an act that did not go through shows: the act's words, then ": " and the reason, the sentence a refusal carries or a failed request
 * rejected with, so every failure the page shows says why in one form. With no reason the words stand alone as the sentence.
 * @param failure - The act's words, as "Failed to delete tag".
 * @param reason - The reason, empty when none was given.
 * @returns The sentence.
 */
export function failureSentence(failure: string, reason: string): string {

  if(reason === "") {

    return failure + ".";
  }

  return failure + ": " + reason;
}

/**
 * Composes the sentence an error answer shows for an act. A route that meets an exception answers at a server failure's status with a sentence it composed whole
 * from its own name for the act and the details, which shows as it came. Every other error answer is a refusal whose sentence says why alone, which shows after
 * the act's words as failureSentence composes it. The status tells the two apart, so no route's name for an act needs to match the page's words for it.
 * @param failure - The act's words, as "Failed to delete tag".
 * @param answer - The error answer.
 * @returns The sentence.
 */
export function refusalSentence(failure: string, answer: ErrorAnswer): string {

  const reason = extractErrorMessage(answer, "");

  return (answer.status >= SERVER_FAILURE_STATUS) ? reason : failureSentence(failure, reason);
}

/**
 * What a request that does not go through does, as a save queue's entry and an Undo's restore hand each way on.
 */
export interface FailureOutcomes {

  // What a request that fails does.
  readonly fail: (error: unknown) => void;

  // What a refusal does.
  readonly refuse: (answer: ErrorAnswer) => void;
}

/**
 * Answers each way a request does not go through with the act's words: a refusal and a failed request each show one error toast, the sentence refusalSentence
 * and failureSentence compose, and a failed request's whole error goes to the console beside it.
 * @param failure - The act's words, as "Failed to delete tag".
 * @returns The ways out.
 */
export function failureOutcomes(failure: string): FailureOutcomes {

  return {

    fail: (error): void => {

      // eslint-disable-next-line no-console -- The toast says why the request failed, so the console alone carries the whole error.
      console.error(failure + ".", error);
      showToast(failureSentence(failure, thrownMessage(error)), { type: "error" });
    },
    refuse: (answer): void => {

      showToast(refusalSentence(failure, answer), { type: "error" });
    }
  };
}

/**
 * How a request says why it did not go through.
 */
export interface RequestOptions {

  // The act's words, as "Failed to delete tag", which a failure's sentence opens with.
  readonly failure: string;

  // What a refusal does in place of its toast, for a site that shows a refusal beside its own controls, the toast when absent.
  readonly refuse?: (answer: ErrorAnswer) => void;
}

/**
 * Sends a request and reads its answer, the page's one request that says why it did not go through. A refusal and a failed request each show one error toast by
 * failureOutcomes, unless the site shows a refusal itself, and each answers none, so the caller acts on a landed answer alone. Only the request is tried, so a
 * throw in what the caller does with a landed answer reaches the console as itself rather than as a toast saying that a request which landed failed. The route's
 * own fields are named on the call and never inferred from the request, because an answer that adds no fields of its own reads as the bare success envelope,
 * which inference cannot tell apart from the error envelope's members.
 * @param send - Sends the request and reads its answer: a JSON post through postJson, or another method's answer through readAnswer.
 * @param options - The act's words, and the refusal's own handler where the site shows a refusal itself.
 * @returns The landed answer, or null for a refusal or a failed request.
 */
export async function requestAnswer<Fields extends object = object>(send: () => Promise<Answer<NoInfer<Fields>>>,
  { failure, refuse }: RequestOptions): Promise<Nullable<Fields & SuccessEnvelope>> {

  const outcomes = failureOutcomes(failure);
  let answer: Answer<Fields>;

  try {

    answer = await send();
  } catch(error) {

    outcomes.fail(error);

    return null;
  }

  if(answer.success) {

    return answer;
  }

  (refuse ?? outcomes.refuse)(answer);

  return null;
}

/**
 * Shows the warning a landed answer carries when the settings file did not take its write, which the change still made for the running server, as a warning
 * toast. Every landing that may carry the warning shows it here, so it reads as one warning in one look wherever a write lands.
 * @param answer - The landed answer.
 */
export function showPersistenceWarning(answer: SuccessEnvelope): void {

  if(answer.persistenceWarning) {

    showToast(answer.persistenceWarning, { type: "warning" });
  }
}
