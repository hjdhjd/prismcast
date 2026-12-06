/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * refusals.test.ts: Unit tests for the answers a refused request gets in refusals.ts: the validation error's response (sendValidationError) and the setup failure's
 * description and response (describeSetupFailure, sendSetupFailure).
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import { describeSetupFailure, sendSetupFailure, sendValidationError } from "./refusals.ts";
import type { Response } from "express";
import { StreamSetupError } from "../setup/setupFailure.ts";
import assert from "node:assert/strict";
import { makeReqRes } from "../../routes/http/express.helpers.ts";
import { resetSourceDemotion } from "../../config/services/demotion.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

describe("sendValidationError", () => {

  test("uses res.send for plain-string body", () => {

    // The handler dispatches based on typeof body. A string body must go through res.send, not res.json.
    const { res, send, status } = makeReqRes();

    sendValidationError({ body: "Channel is disabled.", statusCode: 404 }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 404);
    assert.equal(send.mock.calls[0]?.arguments[0], "Channel is disabled.");
  });

  test("uses res.json for object body", () => {

    // Login-mode rejection bodies are objects. They must go through res.json so Channels DVR clients can parse the structured error.
    const { json, res, status } = makeReqRes();
    const body = { error: "Login in progress", message: "Please finish logging in before starting new streams." };

    sendValidationError({ body, statusCode: 503 }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 503);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], body);
  });

  test("forwards the statusCode from the validation result verbatim", () => {

    const { res, status } = makeReqRes();

    sendValidationError({ body: "Forbidden.", statusCode: 403 }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 403);
  });

  test("does NOT crash when the response double is non-fluent (does not return self)", () => {

    // Defensive: verify sendValidationError tolerates a response whose terminal setters return undefined. This minimal inline double chains through status()
    // and type(), where sendValidationError chains, and returns undefined from the terminal json() and send(), so the row checks that nothing reads the terminal
    // result.
    const captured = { body: undefined as unknown, status: 0 };

    const res = {

      json: (b: unknown) => { captured.body = b; },
      send: (b: unknown) => { captured.body = b; },
      status: (s: number) => {

        captured.status = s;

        return res;
      },
      type: () => res
    } as unknown as Response;

    assert.doesNotThrow(() => {

      sendValidationError({ body: "x", statusCode: 418 }, res);
    });

    assert.equal(captured.status, 418);
    assert.equal(captured.body, "x");
  });
});

describe("describeSetupFailure", () => {

  test("a StreamSetupError answers with its own status and user-facing message, whatever the status", () => {

    /* The setup paths assign a failure its meaning by choosing the status and the message a client should read, so the description must carry both through
     * untouched. The rows walk the statuses the setup paths actually produce - a capacity or recovery refusal, an upstream failure, and a flat rejection - because
     * a description that special-cased one status would collapse the others onto it.
     */
    assert.deepEqual(describeSetupFailure(new StreamSetupError("Chrome temporarily unavailable.", 503, "The capture system is recovering. Please retry shortly.")),
      { statusCode: 503, userMessage: "The capture system is recovering. Please retry shortly." });

    assert.deepEqual(describeSetupFailure(new StreamSetupError("Upstream refused.", 502, "The service is not responding.")),
      { statusCode: 502, userMessage: "The service is not responding." });

    assert.deepEqual(describeSetupFailure(new StreamSetupError("Setup rejected.", 500, "This channel could not be tuned.")),
      { statusCode: 500, userMessage: "This channel could not be tuned." });
  });

  test("anything else is a 500 that tells the client nothing about the failure", () => {

    // An unexpected error's message was written for an operator reading logs, never for a client, so the description substitutes the generic text.
    assert.deepEqual(describeSetupFailure(new Error("ECONNREFUSED 127.0.0.1:9222")), { statusCode: 500, userMessage: "Internal server error." });
  });
});

describe("sendSetupFailure", () => {

  test("a 503 carries both back-off headers along with the status and message", () => {

    /* The pair of headers is what makes a 503 useful to the clients this server has: Channels DVR waits on Retry-After rather than retrying immediately, and an
     * HDHomeRun client reads X-HDHomeRun-Error to tell a busy tuner apart from a broken one. Both are asserted here because the responder is the only place
     * either is written.
     */
    const { res, send, setHeader, status } = makeReqRes();

    sendSetupFailure({ statusCode: 503, userMessage: "Maximum concurrent streams (4) reached. Try again later." }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 503);
    assert.equal(send.mock.calls[0]?.arguments[0], "Maximum concurrent streams (4) reached. Try again later.");
    assert.ok(setHeader.mock.calls.some((call) => (call.arguments[0] === "Retry-After") && (call.arguments[1] === "10")), "the back-off interval is set");
    assert.ok(setHeader.mock.calls.some((call) => (call.arguments[0] === "X-HDHomeRun-Error") && (call.arguments[1] === "All Tuners In Use")),
      "and the HDHomeRun tuner-busy header with it");
  });

  test("a status other than 503 carries neither header", () => {

    // The headers mean "come back later", which is false of a failure that will not resolve on its own, so nothing but a 503 may carry them.
    const { res, send, setHeader, status } = makeReqRes();

    sendSetupFailure({ statusCode: 500, userMessage: "Internal server error." }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 500);
    assert.equal(send.mock.calls[0]?.arguments[0], "Internal server error.");
    assert.equal(setHeader.mock.calls.length, 0, "a non-503 sets no back-off headers");
  });

  test("a response whose headers are already flushed is ended rather than given a status", () => {

    /* The MPEG-TS route flushes a 200 before setup runs, so by the time a failure arrives there is no status left to send - writing one would throw and the
     * client would be left holding an open socket. Ending the response is the whole answer available on that route.
     */
    const { res, end, send, status } = makeReqRes();

    Object.assign(res, { headersSent: true });

    sendSetupFailure({ statusCode: 503, userMessage: "The capture system is recovering. Please retry shortly." }, res);

    assert.equal(end.mock.calls.length, 1, "the connection is closed");
    assert.equal(status.mock.calls.length, 0, "and no status is written onto a flushed response");
    assert.equal(send.mock.calls.length, 0);
  });
});
