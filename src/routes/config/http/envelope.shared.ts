/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * envelope.shared.ts: The response envelope of PrismCast's HTTP routes as it crosses the wire, and the statuses that tell a conflict and a server failure apart,
 * which the routes send and the page reads.
 */

import type { ChannelTablePatch } from "../channels/table.shared.ts";
import type { Markup } from "../../../utils/rules/markup.shared.ts";
import type { TagRegistry } from "../../../config/channels/userChannels.shared.ts";

/**
 * Rich error payload shape: a required `error` message plus arbitrary extension fields the endpoint wants to attach (e.g., `validTags`, `validFields`,
 * `entries`, etc.). The simple `{ error: string }` envelope is a special case of this shape when no extensions are present, so the polymorphic helpers in
 * envelope.ts unify both under one mental model. Wire format on the response is `{ ...payload, success: false }`, with the envelope marker always winning on
 * collision so a caller cannot accidentally override it.
 */
export interface ErrorPayload {

  readonly error: string;

  // Extension fields the endpoint wants to attach. Any key other than `error` (and the reserved envelope marker `success`) is passed through verbatim. Reserved
  // marker collisions are resolved in favor of the envelope - see sendError in envelope.ts.
  readonly [extension: string]: unknown;
}

/**
 * A form submission's refusal: a sentence for each field it refuses, keyed by the form's input names, each a complete sentence naming its own field.
 */
export interface FormRefusal {

  readonly errors: Readonly<Record<string, string>>;
}

/**
 * Body shape accepted by sendError. Either a rich error payload (with optional extensions) for top-level errors, or a form refusal's field-keyed `errors` map
 * (for form submissions that report multiple field errors at once). Every error response envelope.ts produces takes one of these shapes.
 */
export type ErrorBody = ErrorPayload | FormRefusal;

/**
 * The status a route answers a conflict with: a request the server's present state refuses, as an act already under way.
 */
export const CONFLICT_STATUS = 409;

/**
 * The status a route answers a failure of its own with, an exception it met, whose sentence the route composes whole. The page reads this status and any above
 * it as such a failure, so it shows the sentence as it came.
 */
export const SERVER_FAILURE_STATUS = 500;

/**
 * The warning a save answers beside its success when it leaves a channel on a service off the list, which the page shows as a toast with an Add action.
 */
export interface ServiceWarning {

  readonly serviceLabel: string;
  readonly serviceTag: string;
}

/**
 * The tag UI bundle a tag management answer carries: the active tag vocabulary, the markup of the tag filter's menu, of the tag manager and of the inline tag
 * menu's boxes, and the registry they render.
 */
export interface TagBundle {

  readonly active: readonly string[];
  readonly filterContent: Markup;
  readonly modalBody: Markup;
  readonly registry: TagRegistry;
  readonly rowMenuContent: Markup;
}

/**
 * What an answer to a change an Undo can put back carries: the signed record of what the change wrote, which the page posts back unread to the change's restore
 * route, absent from an answer that wrote nothing.
 */
export interface UndoableAnswer {

  readonly previous?: string;
}

/**
 * A success answer as it crosses the wire: the success flag, the message, the channel table patch, the tag bundle and the warnings, each present only when the
 * answer carries it, written over the fields an endpoint adds of its own.
 */
export interface SuccessEnvelope extends Partial<TagBundle> {

  readonly [field: string]: unknown;
  readonly message?: string;
  readonly patch?: ChannelTablePatch;
  readonly persistenceWarning?: string;
  readonly serviceWarning?: ServiceWarning;
  readonly success: true;
}

/**
 * An error answer as it crosses the wire: its body, with the success flag written last so no body can claim success.
 */
export type ErrorEnvelope = ErrorBody & { readonly success: false };

/**
 * Every answer a route sends through the envelope, the success flag telling a success from an error.
 */
export type ResponseEnvelope = ErrorEnvelope | SuccessEnvelope;
