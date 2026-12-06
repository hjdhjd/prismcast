/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * answers.ts: The page's one send of a request to a route, with a JSON body or with none, its one reading of a route's body and of a route's answer, an answer
 * whose success is no envelope among them, of the message a landed answer carries, of a refusal's field sentences and of the sentence an answer that failed
 * carries or a request that failed rejected with, its one try of a request with a step for each way it ends, its one request that says why it did not go
 * through, which answers through that try, and its one warning of a write the settings file did not take.
 */

import type { ErrorEnvelope, ErrorPayload, FormRefusal, SuccessEnvelope } from "../../routes/config/http/envelope.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { SERVER_FAILURE_STATUS } from "../../routes/config/http/envelope.shared.ts";
import { showToast } from "./toast.ts";

/**
 * The fields a failed answer carries its sentences in, each typed as the envelope declares it: a form refusal's sentences keyed by the form's input names, or
 * one sentence as its error, or as its message, the member a success carries its sentence in.
 */
export type FailureSentences = Partial<FormRefusal & Pick<ErrorPayload, "error"> & Pick<SuccessEnvelope, "message">>;

/**
 * How a request goes out.
 */
export interface SendOptions {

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
 * success flag, the success carrying the route's own fields and the error the response's status. Every request sendJson and sendBodiless send is read here, and
 * a read whose success is no envelope, a file or bare data, goes through readBareAnswer, which reads a response that is not ok here.
 * @param response - The route's response.
 * @returns The answer.
 */
async function readAnswer<Fields extends object = object>(response: Response): Promise<Answer<Fields>> {

  const body = await readBody<ErrorEnvelope | (Fields & SuccessEnvelope)>(response);

  return body.success ? body : { ...body, status: response.status };
}

/**
 * A route's answer whose success is no envelope: what the success's reader read from it, a file or bare data, or the envelope's error a route answers in its place.
 */
export type BareAnswer<Body> = { readonly body: Body } | { readonly refusal: ErrorAnswer };

/**
 * Reads the answer of a route whose success is no envelope, a file or bare data, which carries no success flag to tell it from the envelope's error. The response's
 * status tells the two apart instead: an ok response is the success, read by the reader given, and any other is the envelope's error, read with never for its
 * fields, an answer that can only be the error. A body that cannot be read, an error answer that is no JSON among them, rejects.
 * @param response - The route's response.
 * @param readBodyOf - Reads an ok response's body.
 * @returns What the success's reader read, or the refusal.
 */
export async function readBareAnswer<Body>(response: Response, readBodyOf: (response: Response) => Promise<Body>): Promise<BareAnswer<Body>> {

  return response.ok ? { body: await readBodyOf(response) } : { refusal: await readAnswer<never>(response) };
}

/**
 * Sends a body to a route as JSON by the method given and reads its answer, whatever the response's status, because a route that refuses a change answers why
 * through the envelope as a success does. A request that never answers, or an answer that is no JSON, rejects. Every JSON body the page sends goes out here.
 * @param method - The request's method.
 * @param url - The route.
 * @param body - The body, serialized as JSON.
 * @param options - How the request goes out, a plain request when absent.
 * @returns The answer.
 */
export async function sendJson<Fields extends object = object>(method: "PATCH" | "POST" | "PUT", url: string, body: unknown,
  options: SendOptions = {}): Promise<Answer<Fields>> {

  return await readAnswer<Fields>(await fetch(url, { body: JSON.stringify(body), headers: { "Content-Type": "application/json" }, method, ...options }));
}

/**
 * Posts a body to a route as JSON and reads its answer, as sendJson sends it.
 * @param url - The route.
 * @param body - The body, serialized as JSON.
 * @param options - How the request goes out, a plain request when absent.
 * @returns The answer.
 */
export async function postJson<Fields extends object = object>(url: string, body: unknown, options: SendOptions = {}): Promise<Answer<Fields>> {

  return sendJson<Fields>("POST", url, body, options);
}

/**
 * Sends a request with no body to a route by the method given and reads its answer as sendJson reads one. It sends no header, because a request with no body
 * has no content type to name and no route reads any other header. A request that never answers, or an answer that is no JSON, rejects. A request the page
 * sends to a route that answers through the envelope with nothing to send goes out here, unless it reads the answer's fields whatever the answer, as the
 * version check does.
 * @param method - The request's method.
 * @param url - The route.
 * @param options - How the request goes out, a plain request when absent.
 * @returns The answer.
 */
export async function sendBodiless<Fields extends object = object>(method: "DELETE" | "GET" | "POST", url: string,
  options: SendOptions = {}): Promise<Answer<Fields>> {

  return await readAnswer<Fields>(await fetch(url, { method, ...options }));
}

/**
 * Reads the message a landed answer carries for its toast or its settle line, or the act's own words when it carries none. An empty message is no message, so
 * it falls back as an absent one does. Every landing that shows a route's message reads it here.
 * @param answer - The landed answer.
 * @param fallback - The act's own words, empty for a landing that has none of its own.
 * @returns The message.
 */
export function landedMessage(answer: Pick<SuccessEnvelope, "message">, fallback: string): string {

  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message is no message, so the fallback stands in as it does for an absent one.
  return answer.message || fallback;
}

/**
 * Reads the sentences a form refusal carries for its fields, keyed by the form's input names, the one reading of a refusal's field-keyed member. A refusal that
 * names no field answers none, so its caller says why in the refusal's one sentence instead.
 * @param answer - The failed answer.
 * @returns The field sentences, or null for a refusal that names no field.
 */
export function fieldSentencesOf(answer: FailureSentences): Nullable<FormRefusal["errors"]> {

  return answer.errors ?? null;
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

  const messages = Object.values((response ? fieldSentencesOf(response) : null) ?? {});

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
function failureSentence(failure: string, reason: string): string {

  if(reason === "") {

    return failure + ".";
  }

  return failure + ": " + reason;
}

/**
 * Composes the sentence a failed request shows for an act, as failureSentence composes it from the sentence the request rejected with, and writes the act's words
 * and the whole error to the console, because the sentence carries only the error's message. Every failed request the page says why for goes through here,
 * whichever surface its sentence shows on: a toast, a dialog's own line or a settle step.
 * @param failure - The act's words, as "Failed to delete tag".
 * @param error - What the request rejected with.
 * @returns The sentence.
 */
export function failedRequestSentence(failure: string, error: unknown): string {

  // eslint-disable-next-line no-console -- The sentence says why the request failed, so the console alone carries the whole error.
  console.error(failure + ".", error);

  return failureSentence(failure, thrownMessage(error));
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
 * What each way a request ends does, each step answering what the site answers for that way.
 */
export interface RequestSteps<Fields extends object, Outcome> {

  // What a request that fails does, with the error it rejected with.
  readonly fail: (error: unknown) => Outcome;

  // What the landed answer does.
  readonly land: (answer: Fields & SuccessEnvelope) => Outcome;

  // What a refusal does.
  readonly refuse: (answer: ErrorAnswer) => Outcome;
}

/**
 * What a request that does not go through does, as a save queue's entry and an Undo's restore hand each way on: a request's steps for a failure and a refusal.
 */
export type FailureOutcomes = Pick<RequestSteps<object, void>, "fail" | "refuse">;

/**
 * Answers each way a request does not go through with the act's words: a refusal and a failed request each show one error toast, the sentence refusalSentence
 * and failedRequestSentence compose, and a failed request's whole error goes to the console beside it.
 * @param failure - The act's words, as "Failed to delete tag".
 * @returns The ways out.
 */
export function failureOutcomes(failure: string): FailureOutcomes {

  return {

    fail: (error): void => {

      showToast(failedRequestSentence(failure, error), { type: "error" });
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
 * Sends a request and reads its answer, the page's one request that says why it did not go through, for a site that takes the page's own failure toast, and its
 * refusal toast unless it shows a refusal itself, and goes on with a landed answer: a refusal and a failed request each show one error toast by failureOutcomes,
 * and each answers none, so the caller acts on a landed answer alone. A site that answers each way with steps of its own goes through requestOutcome, which this
 * answers through, so the page tries a request in one place. Only the request is tried, so a throw in what the caller does with a landed answer reaches the
 * console as itself rather than as a toast saying that a request which landed failed. The route's own fields are named on the call and never inferred from the
 * request, because an answer that adds no fields of its own reads as the bare success envelope, which inference cannot tell apart from the error envelope's
 * members.
 * @param send - Sends the request and reads its answer: a JSON body through sendJson or postJson, or a request with no body through sendBodiless.
 * @param options - The act's words, and the refusal's own handler where the site shows a refusal itself.
 * @returns The landed answer, or null for a refusal or a failed request.
 */
export async function requestAnswer<Fields extends object = object>(send: () => Promise<Answer<NoInfer<Fields>>>,
  { failure, refuse }: RequestOptions): Promise<Nullable<Fields & SuccessEnvelope>> {

  const outcomes = failureOutcomes(failure);

  return requestOutcome<Fields, Nullable<Fields & SuccessEnvelope>>(send, {

    fail: (error) => {

      outcomes.fail(error);

      return null;
    },
    land: (answer) => answer,
    refuse: (answer) => {

      (refuse ?? outcomes.refuse)(answer);

      return null;
    }
  });
}

/**
 * Sends a request and answers what the site's step for the way it ended answers, the request for a site that answers each way with steps of its own: a sentence
 * on a surface of its own, a silence, or a value its caller reads. A site that takes the page's own failure toast goes through requestAnswer. Only the request is
 * tried, so a throw in a step reaches the console as itself. The route's own fields are named on the call, as requestAnswer names them, and a site whose steps
 * answer nothing names no outcome.
 * @param send - Sends the request and reads its answer: a JSON body through sendJson or postJson, or a request with no body through sendBodiless.
 * @param steps - What each way the request ends does.
 * @returns What the step for the way it ended answers.
 */
export async function requestOutcome<Fields extends object = object, Outcome = void>(send: () => Promise<Answer<NoInfer<Fields>>>,
  { fail, land, refuse }: RequestSteps<NoInfer<Fields>, Outcome>): Promise<Outcome> {

  let answer: Answer<Fields>;

  try {

    answer = await send();
  } catch(error) {

    return fail(error);
  }

  return answer.success ? land(answer) : refuse(answer);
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
