/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setupFailure.test.ts: Unit tests for classifyTuneFailure, the one reading a walk over a channel's sources takes of a source's failed tune. Each row hands
 * the reading a setup failure shaped as setupStream raises it, a StreamSetupError carrying the establishment's failure as its cause, or a failure setupStream did
 * not shape, and reads its answers: whether the walk stops, whether the failure counts against the source tried or is excused, the phrase that follows the source's
 * label, and the failure the phrase was read from.
 *
 * The StreamSetupError, isBrowserRefusal and withSignInGuidance blocks below them cover the setup's typed failure, the predicate that tells the browser's
 * refusal of a tune from a failure the channel can be judged by, and the sign-in guidance a failure carries.
 */

import { BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError } from "../../browser/chrome/browserSupervisor.ts";
import { CaptureDeadlineError, CaptureTurnTimeoutError } from "./captureLock.ts";
import { PageClosedRetriesExhaustedError, StreamSetupError, TIME_LIMIT_READING, classifyTuneFailure, isBrowserRefusal, withSignInGuidance } from "./setupFailure.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { markSignInNeedsLogin, markSignInVerified } from "../../config/services/health/signInHealth.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE } from "../../types/index.ts";
import { CaptureLaunchError } from "../../browser/chrome/browserAdapter.ts";
import { ProfilePickerError } from "../../browser/page/profilePicker.ts";
import { StreamLimitError } from "../../browser/page/streamLimit.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import { TimeLimitError } from "../../utils/index.ts";
import { TuneFailureError } from "../../browser/playback/tuneFailure.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../config/paths.ts";
import { initializeUserChannels } from "../../config/channels/store/loadedChannels.ts";
import { loadHealthState } from "../../config/services/health/healthFile.ts";
import os from "node:os";
import path from "node:path";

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

describe("StreamSetupError", () => {

  test("constructs with message, statusCode, and userMessage exposed as readonly fields", () => {

    const err = new StreamSetupError("internal log message", 503, "user-facing message");

    assert.equal(err.message, "internal log message");
    assert.equal(err.statusCode, 503);
    assert.equal(err.userMessage, "user-facing message");
    assert.equal(err.name, "StreamSetupError", "name set so error logs identify the class");
  });

  test("is an instance of Error (so try/catch with instanceof works as expected)", () => {

    const err = new StreamSetupError("x", 500, "y");

    assert.ok(err instanceof Error);
    assert.ok(err instanceof StreamSetupError);
  });

  test("preserves a 400-class statusCode for client errors", () => {

    const err = new StreamSetupError("bad URL", 400, "Invalid URL.");

    assert.equal(err.statusCode, 400);
  });

  test("preserves a 503-class statusCode for capacity errors", () => {

    // 503 is the documented status for capacity-reached and capture-infrastructure errors. Locks the contract that callers can branch on err.statusCode.
    const err = new StreamSetupError("capacity reached", 503, "Maximum streams reached.");

    assert.equal(err.statusCode, 503);
  });
});

describe("isBrowserRefusal", () => {

  // The refusals setupStream's catch builds ahead of its classifier, each wrapped as the cause of the setup error the client reads.
  const refusal = (cause: unknown): StreamSetupError => new StreamSetupError("Chrome temporarily unavailable.", 503, "Please retry shortly.", { cause });

  test("reads true for a setup error whose cause is each of the browser's refusals", () => {

    assert.equal(isBrowserRefusal(refusal(new BrowserUnavailableError(0))), true, "a browser unavailable while its governor cools or shutdown begins");
    assert.equal(isBrowserRefusal(refusal(new BrowserSupersededError())), true, "a launch superseded by a readiness loss");
    assert.equal(isBrowserRefusal(refusal(new BrowserCaptureImpairedError({ reason: "Could not start video source", since: 0 }))), true,
      "a browser marked unable to start captures");
  });

  test("reads false for a setup error with another cause or none, and for a plain error", () => {

    assert.equal(isBrowserRefusal(refusal(new Error("navigation refused"))), false, "another cause is a failure the channel can be judged by");
    assert.equal(isBrowserRefusal(new StreamSetupError("Stream error.", 500, "Failed to start stream.")), false, "a setup error with no cause");
    assert.equal(isBrowserRefusal(new BrowserCaptureImpairedError({ reason: "Could not start video source", since: 0 })), false,
      "a refusal that never became a setup error");
    assert.equal(isBrowserRefusal(new Error("Chrome temporarily unavailable.")), false, "a plain error");
  });
});

describe("withSignInGuidance", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-guidance-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    /* Reload health state from the fresh (empty) data dir so sign-in state residue from other test files cannot leak into the guidance decision. The load takes a
     * clock, which is what stamps the marks below at a fixed instant and puts their debounced flush on virtual time rather than a two-second platform timer.
     */
    await loadHealthState(null, new TestClock(1700000000000));
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("leads the message with sign-in guidance naming the service when the source's site is marked needs-sign-in", () => {

    /* Traced path: the key of the source the attempt tuned, the predefined "abc" channel's own, resolves to that channel, whose URL resolves to the site
     * abc.com, its sign-in subject; the flagged entry satisfies the needsLogin status check, so the guidance sentence is prepended. Dropping the prepend (or the
     * state read) would return the message unchanged and the leading-guidance assertion below would fail. The underlying error must remain identifiable at the
     * end of the message.
     */
    markSignInNeedsLogin({ domain: "abc.com", kind: "site" });

    const message = withSignInGuidance("Failed to start stream.", "abc", "ABC");

    assert.equal(message, "ABC needs login. Log in from the alert at the top of PrismCast's web page, or from this channel's login icon in the channel table. " +
      "Failed to start stream.");
  });

  test("returns the message unchanged when the site is verified", () => {

    // Traced path: the needsLogin status comparison - a verified entry must not trigger guidance.
    markSignInVerified({ domain: "abc.com", kind: "site" });

    assert.equal(withSignInGuidance("Failed to start stream.", "abc", "ABC"), "Failed to start stream.");
  });

  test("returns the message unchanged when the site has no sign-in state", () => {

    assert.equal(withSignInGuidance("Failed to start stream.", "abc", "ABC"), "Failed to start stream.");
  });

  test("returns the message unchanged for ad-hoc URL streams with no channel identity", () => {

    // Traced path: the falsy channelKey early return - ad-hoc /play streams pass undefined and must never consult sign-in state.
    assert.equal(withSignInGuidance("Failed to start stream.", undefined, "Example"), "Failed to start stream.");
    assert.equal(withSignInGuidance("Failed to start stream.", null, "Example"), "Failed to start stream.");
  });

  test("returns the message unchanged when the channel key resolves to no channel (no-subject guard)", () => {

    /* Traced path: getSourceSignInSubject answers null for a key no channel holds, and the guard returns the message before any state read, which would have
     * no subject to read.
     */
    assert.equal(withSignInGuidance("Failed to start stream.", "definitely-not-a-channel-key", "Example"), "Failed to start stream.");
  });
});
