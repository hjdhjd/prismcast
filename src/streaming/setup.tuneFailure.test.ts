/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.tuneFailure.test.ts: Unit tests for classifyTuneFailure, the one reading a walk over a channel's sources takes of a source's failed tune. Each row hands
 * the reading a setup failure shaped as setupStream raises it, a StreamSetupError carrying the establishment's failure as its cause, or a failure setupStream did
 * not shape, and reads its answers: whether the walk stops, whether the failure counts against the source tried or is excused, the phrase that follows the source's
 * label, and the failure the phrase was read from.
 */
import { BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError, CaptureLaunchError } from "../browser/index.ts";
import { CaptureDeadlineError, CaptureTurnTimeoutError } from "./captureLock.ts";
import { PageClosedRetriesExhaustedError, StreamSetupError, TIME_LIMIT_READING, classifyTuneFailure } from "./setup.ts";
import { describe, test } from "node:test";
import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE } from "../types/index.ts";
import { ProfilePickerError } from "../browser/profilePicker.ts";
import { StreamLimitError } from "../browser/streamLimit.ts";
import { TimeLimitError } from "../utils/index.ts";
import { TuneFailureError } from "../browser/tuneFailure.ts";
import assert from "node:assert/strict";

/**
 * Builds a setup failure as setupStream's establishment catch raises one, carrying the establishment's failure as its cause.
 * @param cause - The establishment's failure.
 * @param statusCode - The status the failure answers with.
 * @returns The setup failure.
 */
function setupFailure(cause: unknown, statusCode = 500): StreamSetupError {

  return new StreamSetupError("Stream error.", statusCode, "Failed to start stream.", { cause });
}

/**
 * Builds an error as Puppeteer raises one, carrying the name the browser layer reads its class by.
 * @param name - The error's name.
 * @param message - The error's message.
 * @returns The error.
 */
function namedError(name: string, message: string): Error {

  return Object.assign(new Error(message), { name });
}

describe("classifyTuneFailure - the failures that end the walk", () => {

  test("a failure setupStream did not shape ends the walk, excused and counting against no source, named as one that did not start playing", () => {

    for(const failure of [ new TypeError("Cannot read properties of undefined (reading 'page')"), "a thrown string" ]) {

      assert.deepEqual(classifyTuneFailure(failure), { excused: true, kind: "stop", marks: false, phrase: "did not start playing", reason: "unplayed" },
        "an untyped failure stands as the error it is");
    }
  });

  test("each browser refusal ends the walk, excused and counting against no source, because the source did nothing", () => {

    const refusals = [ new BrowserCaptureImpairedError({ reason: "capture initialization wedged past the recovery bound", since: 0 }),
      new BrowserSupersededError(), new BrowserUnavailableError(5) ];

    for(const refusal of refusals) {

      assert.deepEqual(classifyTuneFailure(setupFailure(refusal, 503)), { excused: true, kind: "stop", marks: false, phrase: "did not start playing",
        reason: "unplayed" }, refusal.name);
    }
  });

  test("each capture-system failure and a page closed at every turn end the walk, excused and counting against no source, the next source meeting the same " +
    "browser", () => {

    const failures = [ new CaptureTurnTimeoutError(), new CaptureDeadlineError("Stream initialization timed out."),
      new CaptureLaunchError("Capture system verification failed after 3 attempts: The page reported no video dimensions."), new PageClosedRetriesExhaustedError(),
      new Error(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE + ".") ];

    for(const failure of failures) {

      assert.deepEqual(classifyTuneFailure(setupFailure(failure, 503)), { excused: true, kind: "stop", marks: false, phrase: "did not start playing",
        reason: "unplayed" }, failure.message);
    }
  });

  test("the closed-page exhaustion ends the walk by its type, so the same words on an untyped failure try the next source", () => {

    const exhausted = new PageClosedRetriesExhaustedError();

    assert.equal(classifyTuneFailure(setupFailure(exhausted)).kind, "stop", "the typed exhaustion ends the walk");
    assert.equal(classifyTuneFailure(setupFailure(new Error(exhausted.message))).kind, "next", "its message alone decides nothing");
  });

  test("a navigation that failed because this machine's network is down or changing ends the walk, excused and counting against no source, named as the " +
    "network being down", () => {

    for(const code of [ "net::ERR_INTERNET_DISCONNECTED", "net::ERR_NETWORK_CHANGED", "net::ERR_NETWORK_IO_SUSPENDED" ]) {

      assert.deepEqual(classifyTuneFailure(setupFailure(new Error(code + " at https://stub.example/live"))), { excused: true, kind: "stop", marks: false,
        phrase: "could not load because the network is down", reason: "network" }, code);
    }
  });
});

describe("classifyTuneFailure - the failures that try the next source", () => {

  test("each reason a source's page shows tries the next source, counts against the source and is named by its own phrase", () => {

    // Each failure's reason is the kind its page showed, so a playback wall, whose phrase is the wall's own, reads as refused.
    const reasons: [ TuneFailureError, string ][] = [
      [ new TuneFailureError({ kind: "signIn" }, "Tune failed: Stub TV needs you to log in (a login form is present)."), "needs login" ],
      [ new TuneFailureError({ kind: "refused", phrase: "plays this channel only on the account's home network" }, "Tune failed: Stub TV plays this channel only " +
        "on the account's home network."), "plays this channel only on the account's home network" ],
      [ new TuneFailureError({ kind: "consent" }, "This site is displaying a consent or cookie prompt that is blocking playback."), "showed a consent prompt" ],
      [ new TuneFailureError({ kind: "notFound" }, "Channel selection failed: Station code FBN not found."), "did not find the channel" ],
      [ new TuneFailureError({ kind: "playerPage" }, "Tune failed: Stub TV did not open its player page."), "did not open its player page" ]
    ];

    for(const [ failure, phrase ] of reasons) {

      assert.deepEqual(classifyTuneFailure(setupFailure(failure)), { excused: false, kind: "next", marks: true, phrase, reason: failure.reason.kind },
        failure.reason.kind);
    }
  });

  test("a service's stream limit tries the next source, excused and counting against no source, because the service is busy rather than failing", () => {

    assert.deepEqual(classifyTuneFailure(setupFailure(new StreamLimitError("Stub TV"), 503)), { excused: true, kind: "next", marks: false,
      phrase: "is at its stream limit", reason: "limit" });
  });

  test("a profile selection screen the pass could not answer tries the next source, named by the screen", () => {

    const screen = new ProfilePickerError("Stub TV's profile selection screen stayed open after its first profile was chosen.");

    assert.deepEqual(classifyTuneFailure(setupFailure(screen)), { excused: false, kind: "next", marks: true, phrase: "stayed on its profile selection screen",
      reason: "profilePicker" });
  });

  test("the tune check and an invalid URL try the next source, each named by the status setupStream raises it with", () => {

    const verification = new StreamSetupError("Tune verification failed: the manifest named another channel.", 502, "Tune verification failed for Stub.");
    const invalid = new StreamSetupError("Invalid URL: Invalid URL format.", 400, "Invalid URL format.");

    assert.deepEqual(classifyTuneFailure(verification), { excused: false, kind: "next", marks: true, phrase: "failed tune verification", reason: "verification" },
      "the 502 tune check");
    assert.deepEqual(classifyTuneFailure(invalid), { excused: false, kind: "next", marks: true, phrase: "has an invalid URL", reason: "invalidUrl" },
      "the 400 bad URL");
  });

  test("any other establishment failure tries the next source, named as one that did not start playing", () => {

    for(const failure of [ new Error("Waiting for selector `video` failed: Waiting failed: 30000ms exceeded"), new Error("The site returned an unexpected page.") ]) {

      assert.deepEqual(classifyTuneFailure(setupFailure(failure)), { excused: false, kind: "next", marks: true, phrase: "did not start playing", reason: "unplayed" },
        failure.message);
    }
  });

  test("a failed name lookup tries the next source, excused and counting against no source, named as one that did not start playing", () => {

    assert.deepEqual(classifyTuneFailure(setupFailure(new Error("net::ERR_NAME_RESOLUTION_FAILED at https://stub.example/live"))), { excused: true,
      kind: "next", marks: false, phrase: "did not start playing", reason: "unplayed" });
  });

  test("a browser that stopped answering tries the next source, excused and counting against no source, as the failure itself and one cause deeper", () => {

    const unanswered = [
      namedError("ProtocolError", "Runtime.callFunctionOn timed out. Increase the 'protocolTimeout' setting in launch/connect calls for a higher timeout " +
        "if needed."),
      namedError("TargetCloseError", "Protocol error (Runtime.callFunctionOn): Target closed"),
      namedError("TargetCloseError", "Protocol error (DOM.describeNode): Session closed. Most likely the page has been closed.")
    ];

    for(const failure of unanswered) {

      for(const [ depth, cause ] of [ [ "as the cause", failure ], [ "one cause deeper", new Error("Channel selection failed.", { cause: failure }) ] ] as const) {

        assert.deepEqual(classifyTuneFailure(setupFailure(cause, 503)), { excused: true, kind: "next", marks: false, phrase: "did not start playing",
          reason: "unplayed" }, failure.message + ", " + depth);
      }
    }
  });

  test("a host name that does not exist, a refused or timed-out connection, a page wait's timeout and PrismCast's own time limit each try the next source " +
    "and count against the source, named as one that did not start playing", () => {

    const failures = [ new Error("net::ERR_NAME_NOT_RESOLVED at https://stub.example/live"), new Error("net::ERR_CONNECTION_REFUSED at https://stub.example/live"),
      new Error("net::ERR_TIMED_OUT at https://stub.example/live"), namedError("TimeoutError", "Navigation timeout of 10000 ms exceeded"),
      new TimeLimitError("Playback did not start within 45 seconds.") ];

    for(const failure of failures) {

      assert.deepEqual(classifyTuneFailure(setupFailure(failure)), { excused: false, kind: "next", marks: true, phrase: "did not start playing", reason: "unplayed" },
        failure.message);
    }
  });

  test("the walk's own time limit reads as a tune that did not start playing, excused and counting against no source", () => {

    assert.deepEqual(TIME_LIMIT_READING, { excused: true, kind: "next", marks: false, phrase: "did not start playing", reason: "unplayed" });
  });
});

describe("classifyTuneFailure - a TV provider plan's refusal of a channel", () => {

  test("a channel the TV provider's plan refuses tries the next source and counts against the source, named by the plan's refusal", () => {

    const phrase = "is linked, but your TV provider's plan doesn't include this channel";
    const refusal = new TuneFailureError({ kind: "refused", phrase }, "Tune failed: Stub Network " + phrase + ".");

    assert.deepEqual(classifyTuneFailure(setupFailure(refusal)), { excused: false, kind: "next", marks: true, phrase, reason: "refused" });
  });
});
