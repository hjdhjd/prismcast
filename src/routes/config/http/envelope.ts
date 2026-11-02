/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * envelope.ts: Response envelope helpers for PrismCast's HTTP routes.
 *
 * Every mutating /config/* endpoint returns the same shape: success/failure flag, optional message, optional channel table patch, plus endpoint-specific fields.
 * This module is the single source of truth for that envelope across the entire /config tree (settings, profiles, channels). Endpoint handlers construct a typed
 * SuccessPayload or call one of the sendXError helpers, and this module handles the JSON serialization, patch construction, and tag-bundle attachment. Keeping
 * this logic in one place ensures every endpoint agrees on the response shape and that future additions (new bundle fields, new patch variants) require a change
 * in one file.
 *
 * The envelope reaches beyond /config. The auth routes answer through it, and the request pipeline installs this module's client error handler for every route, so a
 * request the router or the body parsers refuse is answered in the same envelope at its own status. The pipeline also hands the parsers this module's recorder, which
 * keeps a record of each request whose body they read as zero bytes for as long as the request is held. Every route that reads a body, the auth and debug routes
 * among them, takes it through this module's reader, which reads that record, so a request with no body to act on is answered here before any handler acts on it.
 * A route reads a free-text field of a body or a query through this module's text reader, and a route whose store write finds the record it names gone throws this
 * module's not-found refusal from inside the write, which writes nothing and answers 404 through sendErrorResponse.
 */
import type { ChannelTableCounts, ChannelTablePatch } from "../channels/table.ts";
import type { IncomingMessage, ServerResponse } from "node:http";
import { LOG, formatError } from "../../../utils/index.ts";
import type { NextFunction, Request, Response } from "express";
import { buildChannelTablePatch, generateTagFilterContent, generateTagManagerBody } from "../channels/table.ts";
import { getActiveTagVocabulary, getTagRegistry } from "../../../config/userChannels.ts";
import { ConfigurationRejectedError } from "../../../config/index.ts";
import { FileStoreRefusalError } from "../../../config/persistence.ts";
import type { Nullable } from "../../../types/index.ts";
import { PLAYLIST_HINT } from "../channels/http/playlistHint.ts";

// Shape of a counts-only patch returned when a mutation affects summary counts but not specific rows. Used by service-filter and setup-completed where CSS-level
// visibility changes are applied client-side and only the header counters need server-side values.
export interface ChannelTableCountsOnlyPatch {

  counts: ChannelTableCounts;
  rows: readonly never[];
  scopeCounts: ChannelTablePatch["scopeCounts"];
}

// The sentence a route answers beside a success when a process write it made applies to the running configuration but the file refused it.
export const UNSAVED_CHANGE_WARNING = "This change is in effect, but the configuration file could not be saved, so it will revert when PrismCast restarts.";

/**
 * Input to sendSuccess describing the response payload. Fields not provided are omitted from the response.
 *
 * Field precedence: reserved envelope fields always win over `data`. Callers may put any keys in `data`; if a key collides with a reserved field, the reserved
 * value is written last and overrides. This protects the envelope contract from accidental `data: { success: false }` style collisions.
 */
export interface SuccessPayload {

  // Channel keys affected by this mutation. When present and non-empty, sendSuccess calls buildChannelTablePatch and attaches the result under `patch`. Use `patch`
  // directly when the caller already has a patch in hand or needs a counts-only variant.
  affectedKeys?: readonly string[];

  // Additional endpoint-specific fields merged into the response body before the reserved envelope fields. Reserved fields (success, message, patch, active,
  // filterContent, modalBody, registry, serviceWarning, persistenceWarning) always win if keys collide, so this is safe to pass arbitrary extras through.
  data?: Record<string, unknown>;

  // User-facing success message. Appended with PLAYLIST_HINT when `playlistHint` is true.
  message?: string;

  // Pre-built patch. Use this when affectedKeys isn't the right input (e.g., counts-only patches from service-filter, or a patch the caller built directly).
  patch?: ChannelTablePatch | ChannelTableCountsOnlyPatch;

  // The unsaved-change sentence, UNSAVED_CHANGE_WARNING, which a route sets when the file refused a process write it made. The client shows it as a warning
  // toast after its own success handling.
  persistenceWarning?: string;

  // When true, the response message has PLAYLIST_HINT appended. Ignored when message is absent.
  playlistHint?: boolean;

  // Warning when the new channel's service isn't in the active filter. The client shows this as a toast with a one-click enable action.
  serviceWarning?: { serviceLabel: string; serviceTag: string };

  // When true, the response includes the tag UI bundle (active, filterContent, modalBody, registry) used by tag management endpoints to refresh the filter
  // dropdown and tag manager modal after a tag vocabulary change.
  tags?: boolean;
}

/**
 * Sends a success response with the standardized envelope. Derives the channel table patch from affectedKeys when provided, attaches the tag UI bundle when
 * requested, and merges endpoint-specific data into the response body. Reserved envelope fields are written last so they always win over data-field collisions.
 * @param res - The Express response object.
 * @param payload - The fields to include in the response.
 */
export function sendSuccess(res: Response, payload: SuccessPayload = {}): void {

  // Start with data so reserved fields written below always win on collision. This protects the envelope contract from accidental overrides by caller-provided
  // data keys that happen to collide with reserved names.
  const body: Record<string, unknown> = (payload.data !== undefined) ? { ...payload.data } : {};

  body["success"] = true;

  if(payload.message !== undefined) {

    body["message"] = payload.playlistHint ? (payload.message + PLAYLIST_HINT) : payload.message;
  }

  // Patch derivation: an explicit patch wins; otherwise compute from affectedKeys. An empty or absent affectedKeys array produces no patch since there's nothing
  // to update (`?.length` is undefined for absent, 0 for empty - both falsy).
  if(payload.patch !== undefined) {

    body["patch"] = payload.patch;
  } else if(payload.affectedKeys?.length) {

    body["patch"] = buildChannelTablePatch(payload.affectedKeys);
  }

  // The tag UI bundle is attached verbatim to match the existing tag-endpoint contract the client expects.
  if(payload.tags) {

    body["active"] = getActiveTagVocabulary();
    body["filterContent"] = generateTagFilterContent();
    body["modalBody"] = generateTagManagerBody();
    body["registry"] = getTagRegistry();
  }

  if(payload.serviceWarning !== undefined) {

    body["serviceWarning"] = payload.serviceWarning;
  }

  if(payload.persistenceWarning !== undefined) {

    body["persistenceWarning"] = payload.persistenceWarning;
  }

  res.json(body);
}

/**
 * Rich error payload shape: a required `error` message plus arbitrary extension fields the endpoint wants to attach (e.g., `validTags`, `validFields`,
 * `entries`, etc.). The simple `{ error: string }` envelope is a special case of this shape when no extensions are present, so the polymorphic helpers below
 * unify both under one mental model. Wire format on the response is `{ ...payload, success: false }`, with the envelope marker always winning on collision so
 * a caller cannot accidentally override it.
 */
export interface ErrorPayload {

  readonly error: string;

  // Extension fields the endpoint wants to attach. Any key other than `error` (and the reserved envelope marker `success`) is passed through verbatim. Reserved
  // marker collisions are resolved in favor of the envelope - see sendError.
  readonly [extension: string]: unknown;
}

/**
 * The polymorphic input accepted by sendValidationError and the rich-payload overload of sendErrorResponse. A bare string is the simple case (treated as
 * `{ error: input }`); an ErrorPayload is the rich case (extensions attached verbatim). The simple case is a true special case of the rich case under one helper.
 */
export type ErrorInput = ErrorPayload | string;

/**
 * Body shape accepted by sendError. Either a rich error payload (with optional extensions) for top-level errors, or a field-keyed `errors` map (for form
 * submissions that report multiple field errors at once). Every error response produced by this module uses one of these two shapes.
 */
export type ErrorBody = ErrorPayload | { errors: Record<string, string> };

/**
 * Sends an error response at the given status code with the given body. This is the single source of truth for non-success response shapes - every sendXError
 * helper below delegates here, ensuring every error path produces an envelope of the form `{ ...body, success: false }`. The spread order writes body first and
 * the reserved envelope marker last so a caller cannot accidentally override `success` from inside body.
 * @param res - The Express response object.
 * @param status - HTTP status code to send.
 * @param body - Either an ErrorPayload (with optional extension fields) for top-level errors or `{ errors: Record<string, string> }` for field-level form errors.
 */
export function sendError(res: Response, status: number, body: ErrorBody): void {

  res.status(status).json({ ...body, success: false });
}

/**
 * Sends a 400 Bad Request response with a validation error. Polymorphic in input: a bare string becomes `{ error: input }` (the simple case) and an
 * ErrorPayload is shipped verbatim with its extension fields preserved (the rich case for endpoints that want to attach diagnostic context like `validTags` or
 * `validFields`). The simple case and the rich case produce byte-identical wire formats when the rich payload contains only `{ error }`, so the polymorphic
 * signature subsumes both forms under one helper - the simple case is a true special case of the rich case.
 * @param res - The Express response object.
 * @param input - Either a validation message string or a rich ErrorPayload with extension fields.
 */
export function sendValidationError(res: Response, input: ErrorInput): void {

  sendError(res, 400, (typeof input === "string") ? { error: input } : input);
}

/**
 * Sends a 404 Not Found response. Use when the requested resource (channel, tag, etc.) does not exist.
 * @param res - The Express response object.
 * @param message - The error to surface.
 */
export function sendNotFoundError(res: Response, message: string): void {

  sendError(res, 404, { error: message });
}

/**
 * Sends a 409 Conflict response. Use when the request conflicts with current state (duplicate key, already exists, etc.).
 * @param res - The Express response object.
 * @param message - The error to surface.
 */
export function sendConflictError(res: Response, message: string): void {

  sendError(res, 409, { error: message });
}

/**
 * Sends a 400 Bad Request response with field-level error messages. Used by form-submission endpoints that surface multiple field errors at once.
 * @param res - The Express response object.
 * @param errors - Map of field name to validation error message.
 */
export function sendFormErrors(res: Response, errors: Record<string, string>): void {

  sendError(res, 400, { errors });
}

/**
 * The refusal a route throws inside a store mutation when the record its request names is not in the data the mutation reads: the mutation throws, so the store
 * writes nothing, and sendErrorResponse answers 404 with the message. The check belongs inside the mutation because the store's queue runs each write against the
 * file as the writes queued before it left it, so a record a concurrent request removed is already gone from that data, while a check made before the write can
 * still read it as held. Its message is the sentence the response carries.
 */
export class NotFoundRefusalError extends Error {

  override name = "NotFoundRefusalError";
}

/**
 * Sends an error response. Two call shapes:
 *
 *   1. `sendErrorResponse(res, error, action)` - caught-exception form. The error (anything thrown, typed `unknown` to accept the result of `catch(error)`)
 *      is logged via LOG.error and shipped as `{ error: "Failed to <action>: <details>", success: false }` at 500. The refusals ship their own message instead,
 *      each without a log: a FileStoreRefusalError (the store refused to write over a file it could not parse or read) answers 409, a
 *      ConfigurationRejectedError (a save refusing a configuration that fails validation) answers 400, and a NotFoundRefusalError (a store mutation refusing a
 *      record the data it reads does not hold) answers 404. This is the form used by the route wrapper in handler.ts so every endpoint handles exceptions
 *      uniformly.
 *
 *   2. `sendErrorResponse(res, payload, status)` - rich-payload form. The payload is shipped verbatim at the given status with `success: false` appended.
 *      No log is emitted - the caller has already decided what message and status to ship. Use this when an endpoint needs to attach extension fields
 *      (e.g., `entries: [], filtered, mode, total` for /logs's read-failure response) that don't fit the simple `{ error }` envelope.
 *
 * The form is chosen by the third argument: a string third arg selects form 1 (action label), a number third arg selects form 2 (HTTP status). The two forms
 * are distinct in semantic - form 1 is "I caught an exception, log + envelope it"; form 2 is "I have a structured payload, ship it" - and TypeScript's
 * overload resolution surfaces the correct call shape at every call site.
 * @param res - The Express response object.
 * @param input - For form 1: the caught error. For form 2: a rich ErrorPayload to ship verbatim.
 * @param actionOrStatus - For form 1: a human-readable action label for the log message. For form 2: the HTTP status code to ship at.
 */
export function sendErrorResponse(res: Response, error: unknown, action: string): void;
export function sendErrorResponse(res: Response, payload: ErrorPayload, status: number): void;
export function sendErrorResponse(res: Response, input: unknown, actionOrStatus: number | string): void {

  // Form 2 (rich-payload): a numeric third arg means the caller is shipping a structured payload at a specific status. No logging - the caller controls the
  // message and status, the helper just appends the envelope marker.
  if(typeof actionOrStatus === "number") {

    sendError(res, actionOrStatus, input as ErrorPayload);

    return;
  }

  /* Form 1 (caught-exception). A store refusal is a conflict with the file's current state: the request is valid, the file is unusable until someone repairs
   * it, and whichever read failed the answer is the same, so it ships at 409 carrying the refusal's message. It logs nothing here, because the store's read has
   * already warned once for the file. A ConfigurationRejectedError is the validation error it is - a save refused the configuration it would have written - so
   * its reason ships at 400 as the message. A NotFoundRefusalError is the not-found answer a route would have sent had the record been gone when it checked, so
   * it ships at 404 with its message and, like a not-found answer, logs nothing. All other throwables route through formatError and ship at 500 with the action
   * label embedded for log correlation.
   */
  if(input instanceof FileStoreRefusalError) {

    sendConflictError(res, input.message);

    return;
  }

  if(input instanceof ConfigurationRejectedError) {

    sendValidationError(res, input.message);

    return;
  }

  if(input instanceof NotFoundRefusalError) {

    sendNotFoundError(res, input.message);

    return;
  }

  LOG.error("Failed to %s: %s.", actionOrStatus, formatError(input));
  sendError(res, 500, { error: "Failed to " + actionOrStatus + ": " + formatError(input) });
}

/* The requests whose body the body parsers read as zero bytes. A parser makes an empty object of zero bytes however the request was framed, with a declared
 * length of zero or chunked with no chunk, and no header tells a chunked request with no chunk from an explicit empty object sent chunked, so the record is
 * taken from the bytes the parser read. Those are the bytes after any decompression, so a compressed body that decodes to nothing counts as well. A WeakSet
 * holds a request only while the request itself is held, so each record ends with its request.
 */
const emptyRequestBodies = new WeakSet<IncomingMessage>();

/**
 * Records a request whose body the body parsers read as zero bytes, so the body reader refuses it as a request with no body. The request pipeline hands this to
 * each parser as its verify callback, which the parser calls with the bytes it read, an empty buffer included, after the read and before the parse; the parser
 * passes the bytes third, so the unused response stays in the signature. It only records, and the reader stays the one place that answers the request.
 * @param req - The request the parser read.
 * @param _res - The response, unused.
 * @param body - The bytes the parser read.
 */
export function recordEmptyRequestBody(req: IncomingMessage, _res: ServerResponse, body: Buffer): void {

  if(body.length === 0) {

    emptyRequestBodies.add(req);
  }
}

/**
 * Reads the body of a request to a route that takes one, answering 400 itself when there is no body to act on. A request no parser reads - one with no content
 * type or another one, or one that declares neither a length nor chunking - reaches a route with no parsed body at all, and one whose body is zero bytes
 * reaches it as the empty object the parsers make of zero bytes, however it was framed, so a request the parsers recorded as zero bytes counts as no body:
 * neither may reach a handler as a command, because an empty object is a valid one to the imports and the bulk routes. An explicit empty object carries its two
 * bytes, goes unrecorded and is read. A body of any shape other than an object - an array, a string, a number - is refused with its own sentence. Every route
 * that reads a body calls this as its handler's first statement and returns when it answers null, and like sendValidationError it logs nothing.
 * @param req - The request.
 * @param res - The response a refusal is answered on.
 * @returns The body, typed as the route reads it, or null when the request has been answered.
 */
export function readRequestBody<T>(req: Request, res: Response): Nullable<T> {

  const body: unknown = req.body;

  if((body === undefined) || (body === null) || emptyRequestBodies.has(req)) {

    sendValidationError(res, "A JSON request body is required.");

    return null;
  }

  if((typeof body !== "object") || Array.isArray(body)) {

    sendValidationError(res, "The request body must be a JSON object.");

    return null;
  }

  return body as T;
}

/**
 * Reads one text field of a request body or query, trimmed. A field the client sent as anything but a string - a number, a boolean, null, an array, an object -
 * reads as the empty string, as an absent field does, so a route that reads the field only through here answers it as it answers an empty field: a required
 * field with its required sentence, an optional one as absent. A route that sanitizes the text wraps this in sanitizeString.
 * @param value - The field as the request carries it.
 * @returns The trimmed text, or the empty string when the field is not a string.
 */
export function readTextField(value: unknown): string {

  return (typeof value === "string") ? value.trim() : "";
}

/**
 * Names a client error in a sentence by the type the body parsers mark it with. A client error with no parser type, the router's undecodable route parameter
 * among them, reads as a request that could not be read.
 * @param type - The error's type, as the body parsers mark it.
 * @returns The sentence the error answers with.
 */
function describeClientError(type: unknown): string {

  switch(type) {

    case "entity.parse.failed": {

      return "The request body is not valid JSON.";
    }

    case "entity.too.large":
    case "parameters.too.many": {

      return "The request body is too large.";
    }

    case "charset.unsupported":
    case "encoding.unsupported": {

      return "The request body's encoding is not supported.";
    }

    default: {

      return "The request could not be read.";
    }
  }
}

/**
 * Answers a client error the router or the body parsers raise with its own status in the error envelope. The parsers mark each error they raise with its HTTP
 * status and a type naming what failed, and the router marks a route parameter it cannot decode with a 400, so an error carrying a 4xx status is the client's
 * and answers with the sentence for its type, while every other error goes on to the request error handler the pipeline installs after this one. A client
 * error that arrives once the response has started goes on too, as the request error handler hands one on: a response already started cannot take the envelope,
 * and the request error handler then logs the route's own error rather than the headers-sent error an answer would raise. It logs nothing, as
 * sendValidationError does not, and the request logger records the request at its status. Express recognizes an error handler by its four declared
 * parameters, so the unused request stays in the signature and no parameter takes a default, which would shorten the count Express reads.
 * @param error - The error the router, a parser or a route raised.
 * @param _req - The request, unused.
 * @param res - The response to answer on.
 * @param next - Express's next function, handed every error this handler does not answer.
 */
export function handleClientRequestError(error: unknown, _req: Request, res: Response, next: NextFunction): void {

  const { status, type } = (error instanceof Error) ? (error as Error & { status?: unknown; type?: unknown }) : { status: undefined, type: undefined };

  if(res.headersSent || (typeof status !== "number") || (status < 400) || (status > 499)) {

    next(error);

    return;
  }

  sendError(res, status, { error: describeClientError(type) });
}
