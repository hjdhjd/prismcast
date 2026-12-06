/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * envelope.test.ts: Unit tests for the response envelope helpers. The envelope is the SSOT for the /config/* endpoint response shape - every endpoint
 * routes its success/failure path through here, so the tests assert the contract: success bodies always carry success: true, error bodies always carry
 * success: false, reserved fields override caller-supplied data on collision, the playlistHint append fires only when both message and the flag are present,
 * every store refusal answers 409 with its own message and no log, a configuration the validation rejects answers 400 rather than a generic 500, a not-found
 * refusal thrown inside a store mutation answers 404 with its message and no log, the request body reader hands back an object body and answers 400 for a
 * missing, empty or non-object one, and a client error the router or the body parsers raise answers its own status with the sentence for its type while every
 * other error, and a client error arriving once the response has started, goes on to the next handler.
 */

import { FileStoreParseError, FileStoreReadError } from "../../../config/persistence.ts";
import { NotFoundRefusalError, UNSAVED_CHANGE_WARNING, handleClientRequestError, readRequestBody, recordEmptyRequestBody, sendConflictError, sendError,
  sendErrorResponse, sendFormErrors, sendNotFoundError, sendSuccess, sendValidationError } from "./envelope.ts";
import { describe, mock, test } from "node:test";
import type { ChannelTablePatch } from "../channels/table.shared.ts";
import { ConfigurationRejectedError } from "../../../config/settings/configuration.ts";
import { LOG } from "../../../utils/index.ts";
import { PLAYLIST_HINT } from "../channels/http/playlistHint.shared.ts";
import assert from "node:assert/strict";
import { makeReqRes } from "../../http/express.helpers.ts";
import { subscribeToStatus } from "../../../streaming/statusEmitter.ts";

/* The envelope tests use the canonical makeReqRes helper; they only inspect res / status / json from the returned tuple - the req side is unused.
 */

describe("sendSuccess", () => {

  test("sends a body with success: true and no other fields when called with an empty payload", () => {

    const { json, res, status } = makeReqRes();

    sendSuccess(res);

    assert.equal(json.mock.callCount(), 1, "json should be called exactly once");
    assert.equal(status.mock.callCount(), 0, "status should not be called for success (defaults to 200)");
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { success: true });
  });

  test("includes the message verbatim when no playlistHint flag is set", () => {

    const { json, res } = makeReqRes();

    sendSuccess(res, { message: "Channel saved." });

    assert.deepEqual(json.mock.calls[0]?.arguments[0], { message: "Channel saved.", success: true });
  });

  test("appends PLAYLIST_HINT when playlistHint is true and a message is present", () => {

    const { json, res } = makeReqRes();

    sendSuccess(res, { message: "Channel saved.", playlistHint: true });

    const body = json.mock.calls[0]?.arguments[0] as { message: string };

    assert.equal(body.message, "Channel saved." + PLAYLIST_HINT, "hint must be appended directly");
  });

  test("ignores playlistHint when no message is provided (no message means no append target)", () => {

    // Boundary: the playlistHint flag is silently dropped when there's no message - the helper appends to the message, not as a separate field. This protects
    // against a regression where the flag would somehow surface a hint with no preceding text.
    const { json, res } = makeReqRes();

    sendSuccess(res, { playlistHint: true });

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["message"], undefined, "no message should be set when none was provided");
  });

  test("merges data fields into the body before reserved envelope fields", () => {

    const { json, res } = makeReqRes();

    sendSuccess(res, { data: { extra: "value", isNew: true } });

    assert.deepEqual(json.mock.calls[0]?.arguments[0], { extra: "value", isNew: true, success: true });
  });

  test("reserved envelope fields override caller-supplied data on key collision (success cannot be hijacked)", () => {

    // The envelope contract guarantees success is always true on the success path regardless of what the caller passes. The body construction order writes
    // data first, then the reserved fields, so any collision resolves in favor of the reserved value.
    const { json, res } = makeReqRes();

    sendSuccess(res, { data: { message: "spoofed", success: false as unknown as boolean } });

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true, "reserved success must win over data.success");
  });

  test("attaches a serviceWarning verbatim when provided", () => {

    const { json, res } = makeReqRes();

    sendSuccess(res, { serviceWarning: { serviceLabel: "Hulu", serviceTag: "hulu" } });

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.deepEqual(body["serviceWarning"], { serviceLabel: "Hulu", serviceTag: "hulu" });
  });

  test("attaches the unsaved-change sentence as persistenceWarning when provided, and no such field when it is absent", () => {

    const warned = makeReqRes();
    const plain = makeReqRes();

    sendSuccess(warned.res, { persistenceWarning: UNSAVED_CHANGE_WARNING });
    sendSuccess(plain.res, { persistenceWarning: undefined });

    assert.deepEqual(warned.json.mock.calls[0]?.arguments[0], { persistenceWarning: UNSAVED_CHANGE_WARNING, success: true });
    assert.deepEqual(plain.json.mock.calls[0]?.arguments[0], { success: true });
  });

  test("uses an explicit patch when provided rather than computing from affectedKeys", () => {

    // When the caller supplies a pre-built patch (e.g., the patch of no rows setup-completed answers), the envelope must pass it through verbatim and skip the
    // buildChannelTablePatch derivation path. We mark it with a distinguishable shape so the test can verify pass-through.
    const { json, res } = makeReqRes();
    const patch: ChannelTablePatch = { counts: { disabled: 0, enabled: 1, ownOrders: 0, predefined: 0, total: 1, user: 1 }, hdhrCounts: { enabled: 0, total: 1 },
      render: { order: 1, run: "explicit-patch" }, rows: [], scopeCounts: { all: { enabled: 1, total: 1 }, east: { enabled: 0, total: 0 },
        pacific: { enabled: 0, total: 0 } } };

    sendSuccess(res, { patch });

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["patch"], patch, "explicit patch must pass through by reference");
  });

  test("an answer carrying a patch sends that patch to every open page's status stream once, after the answer, and one carrying none sends nothing", () => {

    // A subscriber to the status stream hears what every open page receives, and the steps record the answer's write and each event in the order they happen.
    const steps: string[] = [];
    const sent: unknown[] = [];
    const unsubscribe = subscribeToStatus((event, data) => {

      if(event === "channelUpdate") {

        steps.push("event");
        sent.push(data);
      }
    });

    try {

      const patch: ChannelTablePatch = { counts: { disabled: 0, enabled: 1, ownOrders: 0, predefined: 0, total: 1, user: 1 }, hdhrCounts: { enabled: 0, total: 1 },
        render: { order: 1, run: "broadcast-patch" }, rows: [], scopeCounts: { all: { enabled: 1, total: 1 }, east: { enabled: 0, total: 0 },
          pacific: { enabled: 0, total: 0 } } };
      const patched = makeReqRes();

      patched.json.mock.mockImplementation((): undefined => {

        steps.push("answer");

        return undefined;
      });
      sendSuccess(patched.res, { patch });

      assert.deepEqual({ sent, steps }, { sent: [patch], steps: [ "answer", "event" ] }, "the answer's own patch goes out once, after the answer is written");

      steps.length = 0;
      sent.length = 0;

      const plain = makeReqRes();

      plain.json.mock.mockImplementation((): undefined => {

        steps.push("answer");

        return undefined;
      });
      sendSuccess(plain.res, { message: "Saved." });

      assert.deepEqual({ sent, steps }, { sent: [], steps: ["answer"] }, "an answer carrying no patch sends nothing");
    } finally {

      unsubscribe();
    }
  });

  test("does not attach a patch when affectedKeys is absent or empty (no rows to update)", () => {

    // Boundary: an empty or absent affectedKeys array produces no patch since there's nothing to update. The envelope guards with `?.length`, which is undefined
    // for absent and 0 for empty - both falsy, both correctly skip the derivation path.
    const { json, res } = makeReqRes();

    sendSuccess(res, { affectedKeys: [] });

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal("patch" in body, false, "empty affectedKeys must not produce a patch field");

    // Sanity check: also test the absent case.
    const { json: json2, res: res2 } = makeReqRes();

    sendSuccess(res2, {});

    const body2 = json2.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal("patch" in body2, false, "absent affectedKeys must not produce a patch field");
  });
});

describe("sendError", () => {

  test("sends a 500 status with success: false and the error string", () => {

    const { json, res, status } = makeReqRes();

    sendError(res, 500, { error: "boom" });

    assert.equal(status.mock.callCount(), 1);
    assert.equal(status.mock.calls[0]?.arguments[0], 500, "status code passed through");
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "boom", success: false });
  });

  test("sends a field-keyed errors map when provided", () => {

    const { json, res, status } = makeReqRes();

    sendError(res, 400, { errors: { name: "Required.", url: "Invalid." } });

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { errors: { name: "Required.", url: "Invalid." }, success: false });
  });

  test("attaches success: false even if the body somehow already declared success: true (reserved field wins)", () => {

    // The spread order writes `...body` first then `success: false` last, so a malformed caller cannot override the failure flag. Lock that contract. ErrorPayload's
    // open index signature `[extension: string]: unknown` makes `success: true` structurally valid as a payload key, so no cast is required to construct the
    // hostile input - the envelope marker still wins.
    const { json, res } = makeReqRes();

    sendError(res, 500, { error: "x", success: true });

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], false, "reserved success: false must win on collision");
  });
});

describe("sendValidationError", () => {

  test("sends a 400 with the validation message when called with a bare string (simple case)", () => {

    const { json, res, status } = makeReqRes();

    sendValidationError(res, "Channel key is required.");

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "Channel key is required.", success: false });
  });

  test("sends a 400 with extension fields preserved when called with an ErrorPayload (rich case)", () => {

    // The polymorphic helper accepts a string or a rich ErrorPayload. An endpoint with diagnostic context, such as a refusal that lists the values it
    // accepts, passes the rich form; the extension fields are shipped verbatim alongside `error` and the envelope marker.
    const { json, res, status } = makeReqRes();

    sendValidationError(res, { error: "The value must be one of the listed values.", validValues: [ "alpha", "beta", "gamma" ] });

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.deepEqual(json.mock.calls[0]?.arguments[0],
      { error: "The value must be one of the listed values.", success: false, validValues: [ "alpha", "beta", "gamma" ] });
  });

  test("string and ErrorPayload forms produce byte-identical responses when the payload contains only { error }", () => {

    // The unifying guarantee: the simple case is a true special case of the rich case. A string argument and a `{ error: <string> }` payload must produce the
    // same wire format, so callers can adopt either form without affecting clients. This assertion protects the polymorphic refactor from drifting into two
    // divergent code paths.
    const { json: jsonString, res: resString } = makeReqRes();

    sendValidationError(resString, "Bad input.");

    const { json: jsonPayload, res: resPayload } = makeReqRes();

    sendValidationError(resPayload, { error: "Bad input." });

    assert.deepEqual(jsonString.mock.calls[0]?.arguments[0], jsonPayload.mock.calls[0]?.arguments[0],
      "string and { error } payload must produce byte-identical responses");
  });

  test("envelope-enforced success: false wins over a caller-supplied success: true (envelope marker cannot be hijacked)", () => {

    /* The spread order in sendError writes the body first and `success: false` last, so a payload that somehow declared `success: true` cannot override the
     * failure flag. Lock that guarantee against accidental overrides via the polymorphic input.
     */
    const { json, res } = makeReqRes();

    sendValidationError(res, { error: "Bad.", success: true });

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], false, "reserved success: false must win over caller-supplied success: true");
  });
});

describe("sendNotFoundError", () => {

  test("sends a 404 with the not-found message", () => {

    const { json, res, status } = makeReqRes();

    sendNotFoundError(res, "Channel 'abc' not found.");

    assert.equal(status.mock.calls[0]?.arguments[0], 404);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "Channel 'abc' not found.", success: false });
  });
});

describe("sendConflictError", () => {

  test("sends a 409 with the conflict message", () => {

    const { json, res, status } = makeReqRes();

    sendConflictError(res, "Tag already exists.");

    assert.equal(status.mock.calls[0]?.arguments[0], 409);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "Tag already exists.", success: false });
  });
});

describe("sendFormErrors", () => {

  test("sends a 400 with the field-keyed errors map", () => {

    const { json, res, status } = makeReqRes();

    sendFormErrors(res, { name: "Required.", url: "Invalid URL." });

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { errors: { name: "Required.", url: "Invalid URL." }, success: false });
  });

  test("accepts an empty errors map (caller's choice; envelope does not validate count)", () => {

    // Boundary: passing {} produces a 400 with an empty errors map. The envelope's job is to wrap, not to validate that callers supplied at least one error -
    // that's the caller's responsibility upstream.
    const { json, res } = makeReqRes();

    sendFormErrors(res, {});

    assert.deepEqual(json.mock.calls[0]?.arguments[0], { errors: {}, success: false });
  });
});

describe("sendErrorResponse", () => {

  /* sendErrorResponse calls LOG.error on its 500 branch. The rows on that branch accept that the production logger will emit to stderr - the noise is harmless
   * to the assertions. The refusal rows replace LOG.error with a recorder, because logging nothing is part of what they assert: the store's read has already warned
   * once for the file.
   */

  test("answers a parse refusal 409 with its message, carrying the parse details, and logs nothing", (t) => {

    const error = t.mock.method(LOG, "error", () => undefined);
    const { json, res, status } = makeReqRes();
    const err = new FileStoreParseError("channels", "/tmp/channels.json", "Unexpected token");

    sendErrorResponse(res, err, "save channel");

    assert.equal(status.mock.calls[0]?.arguments[0], 409, "a store refusal is a conflict with the file's state");

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /channels/, "body should include the parse error message");
    assert.match(body["error"] as string, /Unexpected token/, "body should preserve the underlying parse detail");
    assert.deepEqual(body, { error: err.message, success: false });
    assert.equal(error.mock.callCount(), 0, "the refusal is not logged again");
  });

  test("answers a read refusal 409 with its message, carrying the read's reason, and logs nothing", (t) => {

    const error = t.mock.method(LOG, "error", () => undefined);
    const { json, res, status } = makeReqRes();
    const err = new FileStoreReadError("channels", "/tmp/channels.json", new Error("EACCES: permission denied"));

    sendErrorResponse(res, err, "save channel");

    assert.equal(status.mock.calls[0]?.arguments[0], 409, "a read refusal answers the status a parse refusal does");
    assert.deepEqual(json.mock.calls[0]?.arguments[0],
      { error: "The channels file /tmp/channels.json could not be read (EACCES: permission denied), so nothing was written.", success: false });
    assert.equal(error.mock.callCount(), 0, "the refusal is not logged again");
  });

  test("answers a configuration the validation rejects 400 with its reason", () => {

    const { json, res, status } = makeReqRes();

    sendErrorResponse(res, new ConfigurationRejectedError("PORT must be at least 1."), "save configuration");

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "PORT must be at least 1.", success: false });
  });

  test("answers a not-found refusal 404 with its message and logs nothing", (t) => {

    const error = t.mock.method(LOG, "error", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const { json, res, status } = makeReqRes();

    sendErrorResponse(res, new NotFoundRefusalError("Only a channel in the channel list can be changed."), "save channel");

    assert.equal(status.mock.calls[0]?.arguments[0], 404, "the record the request names is not held");
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "Only a channel in the channel list can be changed.", success: false });
    assert.equal(error.mock.callCount(), 0, "a not-found answer is not logged");
    assert.equal(warn.mock.callCount(), 0, "a not-found answer is not logged at warn");
  });

  test("returns a 500 with a formatted error message for a non-parse Error", () => {

    const { json, res, status } = makeReqRes();

    sendErrorResponse(res, new Error("disk full"), "save channel");

    assert.equal(status.mock.calls[0]?.arguments[0], 500);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], false);
    assert.match(body["error"] as string, /save channel/, "error message should include the action label");
    assert.match(body["error"] as string, /disk full/, "error message should include the underlying message");
  });

  test("returns a 500 with the formatted error for non-Error throwables (e.g., a thrown string)", () => {

    // Boundary: code that throws a non-Error value (rare, but legal in JS) flows through formatError. The envelope must still produce a 500 rather than crash
    // on an instanceof check failure.
    const { json, res, status } = makeReqRes();

    sendErrorResponse(res, "string-thrown", "save channel");

    assert.equal(status.mock.calls[0]?.arguments[0], 500);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], false);
    assert.match(body["error"] as string, /save channel/);
  });

  test("rich-payload form: ships the payload verbatim at the given status without logging or message rewriting", () => {

    /* Form 2 of the polymorphic signature: a numeric third arg selects the rich-payload mode. The helper attaches `success: false` and ships at the given
     * status; the caller's `error` text is preserved verbatim (no "Failed to <action>" wrapping) and extension fields pass through. This is the form used by
     * GET /logs's read-failure response, which needs to preserve the `entries: [], filtered, mode, total` shape that clients consume on success.
     */
    const { json, res, status } = makeReqRes();

    sendErrorResponse(res, { entries: [], error: "Failed to read log file.", filtered: 0, mode: "file", total: 0 }, 500);

    assert.equal(status.mock.calls[0]?.arguments[0], 500);
    assert.deepEqual(json.mock.calls[0]?.arguments[0],
      { entries: [], error: "Failed to read log file.", filtered: 0, mode: "file", success: false, total: 0 });
  });

  test("rich-payload form: caller-supplied success: true is overridden by the envelope marker", () => {

    // Mirror of the sendValidationError guarantee. The rich-payload form must also enforce success: false regardless of what the caller passes - the envelope
    // marker is reserved.
    const { json, res } = makeReqRes();

    sendErrorResponse(res, { error: "Bad.", success: true } as unknown as { error: string }, 500);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], false, "reserved success: false must win over caller-supplied success: true");
  });

  test("rich-payload form: simple-case-as-special-case-of-rich-case is symmetric across both helpers", () => {

    /* The unifying guarantee for sendErrorResponse: a `{ error: "X" }` rich payload at status 500 produces the same wire format as a sendValidationError-style
     * single-line error envelope at status 500 would, modulo the envelope's status logic. This is the same special-case-of-rich-case relationship that
     * sendValidationError tests, but applied to the form-2 path. Together with the sendValidationError assertion, both helpers are byte-symmetric on the simple case.
     */
    const { json, res } = makeReqRes();

    sendErrorResponse(res, { error: "boom" }, 500);

    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "boom", success: false },
      "rich payload with only { error } must produce the same wire format as the legacy ad-hoc shape");
  });
});

/* The reader answers for every route that reads a body, so each row reads which outcome it took: the body handed back with nothing sent, or null with the 400
 * sent. makeReqRes turns a missing body into an empty object, so a row about a body the parsers leave unset sets req.body itself after construction, and a row
 * about the bytes the parsers read hands them to recordEmptyRequestBody, as each parser does before it parses them, since that record is all the reader reads
 * to tell a body of zero bytes from an explicit empty object.
 */
describe("readRequestBody", () => {

  test("hands back an object body and sends nothing", () => {

    const { json, req, res, status } = makeReqRes({ body: { key: "value" } });

    assert.deepEqual(readRequestBody(req, res), { key: "value" }, "the body is handed back");
    assert.equal(status.mock.callCount(), 0, "no status is set");
    assert.equal(json.mock.callCount(), 0, "no body is sent");
  });

  test("hands back an explicit empty object, whose two bytes the parsers read", () => {

    const { json, req, res } = makeReqRes({ body: {} });

    recordEmptyRequestBody(req, res, Buffer.from("{}"));

    assert.deepEqual(readRequestBody(req, res), {}, "an explicit empty object is a body");
    assert.equal(json.mock.callCount(), 0, "no body is sent");
  });

  for(const [ description, body ] of [

    [ "a missing body", undefined ],
    [ "a null body", null ]
  ] as const) {

    test("answers " + description + " with 400 and the required-body sentence, returning null", () => {

      const { json, req, res, status } = makeReqRes();

      req.body = body;

      assert.equal(readRequestBody(req, res), null, "nothing is handed back");
      assert.equal(status.mock.calls[0]?.arguments[0], 400);
      assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "A JSON request body is required.", success: false });
    });
  }

  test("answers a body the parsers read as zero bytes, which they hand on as an empty object, with 400 and the required-body sentence, returning null", () => {

    const { json, req, res, status } = makeReqRes({ body: {} });

    recordEmptyRequestBody(req, res, Buffer.alloc(0));

    assert.equal(readRequestBody(req, res), null, "nothing is handed back");
    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "A JSON request body is required.", success: false });
  });

  for(const [ description, body ] of [

    [ "an array", [ 1, 2 ] ],
    [ "a string", "text" ],
    [ "a number", 5 ]
  ] as const) {

    test("answers " + description + " with 400 and the object sentence, returning null", () => {

      const { json, req, res, status } = makeReqRes();

      req.body = body;

      assert.equal(readRequestBody(req, res), null, "nothing is handed back");
      assert.equal(status.mock.calls[0]?.arguments[0], 400);
      assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "The request body must be a JSON object.", success: false });
    });
  }
});

/* The client error handler reads the marks the body parsers and the router put on an error: its HTTP status, and for a parser error a type naming what failed.
 * Each row builds an error carrying the marks as the real raiser does, so the rows read the handler's mapping without a server, and every row reads which way
 * the handler's one decision went: whether it answers or hands the error on.
 */
describe("handleClientRequestError", () => {

  // An error marked as the body parsers mark one, with its HTTP status and its type.
  const marked = (status: number, type: string): Error => Object.assign(new Error("The request failed."), { status, type });

  for(const [ status, type, sentence ] of [

    [ 400, "entity.parse.failed", "The request body is not valid JSON." ],
    [ 413, "entity.too.large", "The request body is too large." ],
    [ 413, "parameters.too.many", "The request body is too large." ],
    [ 415, "charset.unsupported", "The request body's encoding is not supported." ],
    [ 415, "encoding.unsupported", "The request body's encoding is not supported." ],
    [ 400, "request.aborted", "The request could not be read." ]
  ] as const) {

    test("answers a " + type + " error with its status " + String(status) + " and the sentence for its type", () => {

      const { json, req, res, status: statusSpy } = makeReqRes();
      const next = mock.fn();

      handleClientRequestError(marked(status, type), req, res, next);

      assert.equal(statusSpy.mock.calls[0]?.arguments[0], status, "the error's own status is answered");
      assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: sentence, success: false }, "the sentence for the type is answered in the envelope");
      assert.equal(next.mock.callCount(), 0, "an answered error goes no further");
    });
  }

  test("answers the router's undecodable route parameter, a 400 with no type, with the could-not-read sentence", () => {

    // The router marks a URIError from decoding a route parameter with status 400 and no type, so the type-less fallback is the sentence it answers with.
    const { json, req, res, status } = makeReqRes();
    const next = mock.fn();
    const error = Object.assign(new URIError("Failed to decode param '%E0%A4%A'"), { status: 400 });

    handleClientRequestError(error, req, res, next);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "The request could not be read.", success: false });
    assert.equal(next.mock.callCount(), 0);
  });

  for(const [ description, error ] of [

    [ "an error with no status", new Error("The route failed.") ],
    [ "a parser error marked with a server status", marked(500, "stream.encoding.set") ],
    [ "a thrown value that is not an Error", "The route failed." ]
  ] as const) {

    test("hands " + description + " on to the next handler without answering", () => {

      const { json, req, res, status } = makeReqRes();
      const next = mock.fn();

      handleClientRequestError(error, req, res, next);

      assert.equal(next.mock.callCount(), 1, "the error goes on to the request error handler");
      assert.equal(next.mock.calls[0]?.arguments[0], error, "the error is handed on as it arrived");
      assert.equal(status.mock.callCount(), 0, "no status is set");
      assert.equal(json.mock.callCount(), 0, "no body is sent");
    });
  }

  test("hands a client error on without answering once the response has started", () => {

    const { json, req, res, status } = makeReqRes();
    const next = mock.fn();
    const error = marked(400, "entity.parse.failed");

    Object.assign(res, { headersSent: true });

    handleClientRequestError(error, req, res, next);

    assert.equal(next.mock.callCount(), 1, "the error goes on to the request error handler");
    assert.equal(next.mock.calls[0]?.arguments[0], error, "the error is handed on as it arrived");
    assert.equal(status.mock.callCount(), 0, "no status is set");
    assert.equal(json.mock.callCount(), 0, "no body is sent");
  });
});
