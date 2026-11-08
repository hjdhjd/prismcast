/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.tuneFailure.test.ts: Unit tests for classifyTuneFailure, the one reading a walk over a channel's sources takes of a source's failed tune. Each row hands
 * the reading a setup failure shaped as setupStream raises it, a StreamSetupError carrying the establishment's failure as its cause, or a failure setupStream did
 * not shape, and reads its answers: whether the walk stops, whether the failure marks the channel, the phrase that follows the source's label, and the failure the
 * phrase was read from.
 */
import { BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError, CaptureLaunchError } from "../browser/index.ts";
import { CaptureDeadlineError, CaptureTurnTimeoutError } from "./captureLock.ts";
import { PageClosedRetriesExhaustedError, StreamSetupError, classifyTuneFailure } from "./setup.ts";
import { describe, test } from "node:test";
import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE } from "../types/index.ts";
import { ProfilePickerError } from "../browser/profilePicker.ts";
import { StreamLimitError } from "../browser/streamLimit.ts";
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

describe("classifyTuneFailure - the failures that end the walk", () => {

  test("a failure setupStream did not shape ends the walk and marks the channel, named as one that did not start playing", () => {

    for(const failure of [ new TypeError("Cannot read properties of undefined (reading 'page')"), "a thrown string" ]) {

      assert.deepEqual(classifyTuneFailure(failure), { kind: "stop", marks: true, phrase: "did not start playing", reason: "unplayed" },
        "an untyped failure stands as the error it is");
    }
  });

  test("each browser refusal ends the walk and marks nothing, because the channel did nothing", () => {

    const refusals = [ new BrowserCaptureImpairedError({ reason: "capture initialization wedged past the recovery bound", since: 0 }),
      new BrowserSupersededError(), new BrowserUnavailableError(5) ];

    for(const refusal of refusals) {

      assert.deepEqual(classifyTuneFailure(setupFailure(refusal, 503)), { kind: "stop", marks: false, phrase: "did not start playing", reason: "unplayed" },
        refusal.name);
    }
  });

  test("each capture-system failure ends the walk and marks the channel, the next source meeting the same browser", () => {

    const failures = [ new CaptureTurnTimeoutError(), new CaptureDeadlineError("Stream initialization timed out."),
      new CaptureLaunchError("Capture system verification failed after 3 attempts: The page reported no video dimensions."), new PageClosedRetriesExhaustedError(),
      new Error(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE + ".") ];

    for(const failure of failures) {

      assert.deepEqual(classifyTuneFailure(setupFailure(failure, 503)), { kind: "stop", marks: true, phrase: "did not start playing", reason: "unplayed" },
        failure.message);
    }
  });

  test("the closed-page exhaustion ends the walk by its type, so the same words on an untyped failure try the next source", () => {

    const exhausted = new PageClosedRetriesExhaustedError();

    assert.equal(classifyTuneFailure(setupFailure(exhausted)).kind, "stop", "the typed exhaustion ends the walk");
    assert.equal(classifyTuneFailure(setupFailure(new Error(exhausted.message))).kind, "next", "its message alone decides nothing");
  });
});

describe("classifyTuneFailure - the failures that try the next source", () => {

  test("each reason a source's page shows tries the next source, marks the channel and is named by its own phrase", () => {

    // Each failure's reason is the kind its page showed, so a playback wall, whose phrase is the wall's own, reads as refused.
    const reasons: [ TuneFailureError, string ][] = [
      [ new TuneFailureError({ kind: "signIn" }, "Tune failed: Stub TV needs you to log in (a login form is present)."), "needs login" ],
      [ new TuneFailureError({ kind: "refused", wall: "plays this channel only on the account's home network" }, "Tune failed: Stub TV plays this channel only " +
        "on the account's home network."), "plays this channel only on the account's home network" ],
      [ new TuneFailureError({ kind: "consent" }, "This site is displaying a consent or cookie prompt that is blocking playback."), "showed a consent prompt" ],
      [ new TuneFailureError({ kind: "notFound" }, "Channel selection failed: Station code FBN not found."), "did not find the channel" ],
      [ new TuneFailureError({ kind: "playerPage" }, "Tune failed: Stub TV did not open its player page."), "did not open its player page" ]
    ];

    for(const [ failure, phrase ] of reasons) {

      assert.deepEqual(classifyTuneFailure(setupFailure(failure)), { kind: "next", marks: true, phrase, reason: failure.reason.kind }, failure.reason.kind);
    }
  });

  test("a service's stream limit tries the next source and marks nothing, because the service is busy rather than the channel failing", () => {

    assert.deepEqual(classifyTuneFailure(setupFailure(new StreamLimitError("Stub TV"), 503)), { kind: "next", marks: false, phrase: "is at its stream limit",
      reason: "limit" });
  });

  test("a profile selection screen the pass could not answer tries the next source, named by the screen", () => {

    const screen = new ProfilePickerError("Stub TV's profile selection screen stayed open after its first profile was chosen.");

    assert.deepEqual(classifyTuneFailure(setupFailure(screen)), { kind: "next", marks: true, phrase: "stayed on its profile selection screen",
      reason: "profilePicker" });
  });

  test("the tune check and an invalid URL try the next source, each named by the status setupStream raises it with", () => {

    const verification = new StreamSetupError("Tune verification failed: the manifest named another channel.", 502, "Tune verification failed for Stub.");
    const invalid = new StreamSetupError("Invalid URL: Invalid URL format.", 400, "Invalid URL format.");

    assert.deepEqual(classifyTuneFailure(verification), { kind: "next", marks: true, phrase: "failed tune verification", reason: "verification" },
      "the 502 tune check");
    assert.deepEqual(classifyTuneFailure(invalid), { kind: "next", marks: true, phrase: "has an invalid URL", reason: "invalidUrl" }, "the 400 bad URL");
  });

  test("any other establishment failure tries the next source, named as one that did not start playing", () => {

    for(const failure of [ new Error("Waiting for selector `video` failed: Waiting failed: 30000ms exceeded"), new Error("The site returned an unexpected page.") ]) {

      assert.deepEqual(classifyTuneFailure(setupFailure(failure)), { kind: "next", marks: true, phrase: "did not start playing", reason: "unplayed" },
        failure.message);
    }
  });
});
