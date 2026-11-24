/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * answers.ts: The page's one JSON post to a route, its one reading of a route's body and of a route's answer, and of the sentence an answer that failed carries
 * or a request that failed rejected with.
 */
import type { ErrorEnvelope, SuccessEnvelope } from "../../routes/config/http/envelope.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";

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
 * A route's answer: the envelope's error, or its success carrying the fields the route adds of its own, which a wire type beside the route declares.
 */
export type Answer<Fields extends object = object> = ErrorEnvelope | (Fields & SuccessEnvelope);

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
 * success flag, the success carrying the route's own fields.
 * @param response - The route's response.
 * @returns The answer.
 */
export async function readAnswer<Fields extends object = object>(response: Response): Promise<Answer<Fields>> {

  return await readBody<Answer<Fields>>(response);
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
