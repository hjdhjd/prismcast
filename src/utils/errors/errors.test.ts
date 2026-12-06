/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * errors.test.ts: Unit tests for the error formatting helpers in errors.ts. Every export in this module is a pure function; the tests cover the sentence-ending
 * rule stripTrailingPunctuation states, the input-shape branches in formatError (Error instance, duck-typed message, fallback to String()), the cause chain
 * formatErrorChain joins (its named links, its skipped empty links, a cause that is no Error and a time limit written without its class name), the chain
 * someInErrorChain walks, the pass-through and the cause toError keeps, the documented unrecoverable patterns in
 * isSessionClosedError, the exact-phrase matching in isPageDeathError - including the errors carrying a page-death word in an unrelated sense, which are
 * what prove the phrase matching is not a word search - the error names isNavigationTimeoutError and isAbortError read, and the class and message
 * isProtocolTimeoutError reads together, against Puppeteer's own protocol timeout and the look-alikes that carry only one of the two.
 */

import { describe, test } from "node:test";
import { formatError, formatErrorChain, isAbortError, isNavigationTimeoutError, isPageDeathError, isProtocolTimeoutError, isSessionClosedError,
  someInErrorChain, stripTrailingPunctuation, toError } from "./errors.ts";
import { EvaluateTimeoutError } from "../evaluate.ts";
import { ProtocolError } from "puppeteer-core";
import { TimeLimitError } from "../waits/delay.ts";
import assert from "node:assert/strict";
import { driveProtocolTimeout } from "../../testing.helpers.ts";

describe("stripTrailingPunctuation", () => {

  test("strips a trailing run of periods, exclamation marks and question marks", () => {

    assert.equal(stripTrailingPunctuation("Leave this page."), "Leave this page");
    assert.equal(stripTrailingPunctuation("Are you still watching?!."), "Are you still watching");
  });

  test("keeps interior punctuation and a text whose last character is no sentence punctuation", () => {

    assert.equal(stripTrailingPunctuation("Step 1. Open the file."), "Step 1. Open the file", "only the trailing run goes");
    assert.equal(stripTrailingPunctuation("Press OK, then wait"), "Press OK, then wait", "a text with no sentence ending stands as it is");
    assert.equal(stripTrailingPunctuation("It said \"Done.\""), "It said \"Done.\"", "and so does one ending in a closing quote");
  });

  test("returns the empty string for a text that is all punctuation, or empty", () => {

    assert.equal(stripTrailingPunctuation("?!"), "");
    assert.equal(stripTrailingPunctuation(""), "");
  });
});

describe("formatError", () => {

  test("extracts the message from an Error instance", () => {

    assert.equal(formatError(new Error("boom")), "boom");
  });

  test("extracts the message from a custom Error subclass", () => {

    class CustomError extends Error {

      constructor(message: string) {

        super(message);

        this.name = "CustomError";
      }
    }

    assert.equal(formatError(new CustomError("custom failure")), "custom failure");
  });

  test("extracts the message from a duck-typed object with a string message field", () => {

    // The implementation handles non-Error objects that quack like errors (e.g., DOMException-like objects from the browser context). The check guards against
    // null/undefined and requires `typeof message === "string"` before reading.
    assert.equal(formatError({ message: "duck typed" }), "duck typed");
  });

  test("falls back to String() coercion for plain primitives", () => {

    assert.equal(formatError("just a string"), "just a string");
    assert.equal(formatError(42), "42");
    assert.equal(formatError(true), "true");
  });

  test("falls back to String() coercion for null and undefined", () => {

    // Negative test: the duck-type branch guards `error && (typeof ... === "string")`, so null/undefined skip the message extraction and land on String() instead.
    assert.equal(formatError(null), "null");
    assert.equal(formatError(undefined), "undefined");
  });

  test("falls back to String() when the message field is non-string", () => {

    // Negative test: a `message` field that isn't a string is rejected by the typeof check and the function falls through to String() coercion. The result is
    // the [object Object] of String() coercion - we lock that as the documented behavior.
    const result = formatError({ message: 123 });

    assert.equal(result, "[object Object]");
  });

  test("strips a single trailing period", () => {

    assert.equal(formatError(new Error("boom.")), "boom");
  });

  test("strips multiple consecutive trailing punctuation marks", () => {

    // The regex /[.!?]+$/ greedily strips a run of trailing punctuation, not just the final character.
    assert.equal(formatError(new Error("boom!?.")), "boom");
    assert.equal(formatError(new Error("really??")), "really");
  });

  test("preserves interior punctuation", () => {

    // Negative test: the strip pattern is anchored to end-of-string, so a period in the middle must survive.
    assert.equal(formatError(new Error("Step 1. Open the file.")), "Step 1. Open the file");
  });

  test("returns the empty string for an Error with an empty message", () => {

    // Boundary: an Error("") has message "", which the strip pattern leaves alone.
    assert.equal(formatError(new Error("")), "");
  });

  test("returns the empty string for the empty string input", () => {

    assert.equal(formatError(""), "");
  });
});

describe("formatErrorChain", () => {

  test("joins the texts of an error and each cause behind it, in order, with their trailing punctuation dropped", () => {

    const chain = new Error("The capture extension did not connect.", { cause: new Error("The handshake failed.", { cause: new Error("The worker stopped.") }) });

    assert.equal(formatErrorChain(chain), "The capture extension did not connect: The handshake failed: The worker stopped");
  });

  test("writes a link that is an Error named anything but Error as its name ahead of its text", () => {

    // Puppeteer names an exception thrown in the browser after its own class, which is the part of the text that says what kind of failure it was.
    const thrown = new Error("connectHost is not defined");

    thrown.name = "ReferenceError";

    assert.equal(formatErrorChain(new Error("The handshake failed.", { cause: thrown })), "The handshake failed: ReferenceError: connectHost is not defined");
    assert.equal(formatErrorChain(thrown), "ReferenceError: connectHost is not defined", "the error handed over is named the same way as a cause");
  });

  test("skips a link whose text is empty", () => {

    // Puppeteer's closed-target error carries a cause with no message, which would otherwise leave the chain ending in a separator with nothing after it.
    const closed = new Error("Protocol error (Extensions.uninstall): Target closed", { cause: new Error("") });

    assert.equal(formatErrorChain(new Error("The capture extension could not be installed.", { cause: closed })),
      "The capture extension could not be installed: Protocol error (Extensions.uninstall): Target closed");
  });

  test("reads a cause that is no Error by its formatError text, and follows no cause behind it", () => {

    const carrier = { cause: new Error("A cause behind a carrier that is no Error."), message: "The extension refused." };

    assert.equal(formatErrorChain(new Error("The launch failed.", { cause: carrier })), "The launch failed: The extension refused");
    assert.equal(formatErrorChain(new Error("The launch failed.", { cause: "capture failed" })), "The launch failed: capture failed");
  });

  test("reads an error with no cause as its own text", () => {

    assert.equal(formatErrorChain(new Error("The capture extension did not connect.")), "The capture extension did not connect");
  });

  test("writes a time limit of PrismCast's own as its text alone, whichever class of limit it is", () => {

    // A TimeLimitError's sentence already says what ran out, so a launch failure naming one, as its handshake's lapse or an evaluate bound's, reads in
    // PrismCast's voice with no class name in it.
    assert.equal(formatErrorChain(new Error("The capture extension did not connect.", { cause: new TimeLimitError("The handshake ran past its limit.") })),
      "The capture extension did not connect: The handshake ran past its limit");
    assert.equal(formatErrorChain(new EvaluateTimeoutError(15000)), formatError(new EvaluateTimeoutError(15000)), "and a subclass of one reads the same way");
  });
});

describe("someInErrorChain", () => {

  test("answers true when the error itself, or any cause behind it, meets the predicate", () => {

    const lapse = new TimeLimitError("The wait ran out.");
    const isLimit = (link: unknown): boolean => link instanceof TimeLimitError;

    assert.equal(someInErrorChain(lapse, isLimit), true, "the error itself");
    assert.equal(someInErrorChain(new Error("The tune failed.", { cause: lapse }), isLimit), true, "one link down");
    assert.equal(someInErrorChain(new Error("The setup failed.", { cause: new Error("The tune failed.", { cause: lapse }) }), isLimit), true, "two links down");
  });

  test("answers false when no link meets the predicate, and asks a cause that is no Error once without following it", () => {

    const asked: unknown[] = [];
    const carrier = { cause: new TimeLimitError("A limit behind a carrier that is no Error."), message: "The extension refused." };

    assert.equal(someInErrorChain(new Error("The launch failed.", { cause: carrier }), (link) => {

      asked.push(link);

      return link instanceof TimeLimitError;
    }), false, "a limit behind a carrier that is no Error is not followed");
    assert.equal(asked.length, 2, "the error and its carrier were each asked once");
    assert.equal(someInErrorChain("a bare string", (link) => link instanceof Error), false, "a value that is no Error is asked as itself and nothing more");
  });
});

describe("toError", () => {

  test("passes an Error through as the same object", () => {

    // The identity is the point: a caller branching on the error's class or reading its own fields needs the instance that was thrown, not a copy of its text.
    const original = new TypeError("The value was not a function.");

    assert.equal(toError(original), original);
  });

  test("wraps an object or a string in an Error carrying the formatted message and the original value as its cause", () => {

    // A duck-typed object yields its message rather than the [object Object] of String() coercion, and the formatted text drops its trailing punctuation. The
    // original value travels as the cause, so nothing the thrower handed over is lost.
    const thrownObject = { code: 7, message: "The extension refused." };
    const fromObject = toError(thrownObject);

    assert.ok(fromObject instanceof Error, "an object becomes an Error");
    assert.equal(fromObject.message, "The extension refused", "its message is the object's formatted message");
    assert.equal(fromObject.cause, thrownObject, "and the object itself is the cause");

    const fromString = toError("capture failed");

    assert.ok(fromString instanceof Error, "a string becomes an Error");
    assert.equal(fromString.message, "capture failed", "its message is the string");
    assert.equal(fromString.cause, "capture failed", "and the string itself is the cause");
  });
});

describe("isSessionClosedError", () => {

  test("returns true for 'Target closed' errors", () => {

    assert.equal(isSessionClosedError(new Error("Target closed")), true);
    assert.equal(isSessionClosedError(new Error("Protocol error: Target closed.")), true, "phrase embedded in larger message also matches");
  });

  test("returns true for 'Session closed' errors", () => {

    assert.equal(isSessionClosedError(new Error("Session closed.")), true);
    assert.equal(isSessionClosedError(new Error("Most likely the page has been closed. Session closed mid-call.")), true);
  });

  test("returns true for 'detached Frame' errors", () => {

    assert.equal(isSessionClosedError(new Error("Attempted to use detached Frame")), true);
  });

  test("returns false for unrelated error messages", () => {

    // Negative test: ordinary errors should pass straight through without false positives.
    assert.equal(isSessionClosedError(new Error("Network request failed")), false);
    assert.equal(isSessionClosedError(new Error("HTTP 500")), false);
  });

  test("returns false for the empty string", () => {

    // Boundary: empty input cannot match any pattern.
    assert.equal(isSessionClosedError(""), false);
  });

  test("matching ignores case (target closed == TARGET CLOSED)", () => {

    // Locking the contract: the same dead state reaches callers with different capitalization depending on which browser surface raised it, and every
    // capitalization means the target is equally gone.
    assert.equal(isSessionClosedError(new Error("target closed")), true, "lowercase variant matches");
    assert.equal(isSessionClosedError(new Error("TARGET CLOSED")), true, "uppercase variant matches");
    assert.equal(isSessionClosedError(new Error("session CLOSED unexpectedly")), true, "mixed-case variant matches");
  });

  test("returns true for non-Error inputs that contain a matching string", () => {

    // The function delegates message extraction to formatError, which handles non-Error inputs. A plain string carrying the marker still matches.
    assert.equal(isSessionClosedError("Target closed"), true);
    assert.equal(isSessionClosedError({ message: "detached Frame in evaluator" }), true);
  });

  test("returns false for null and undefined inputs", () => {

    // Negative test: nullish inputs are coerced to the strings "null"/"undefined", neither of which contains any pattern.
    assert.equal(isSessionClosedError(null), false);
    assert.equal(isSessionClosedError(undefined), false);
  });
});

describe("isPageDeathError", () => {

  test("returns true for each execution-context and frame phrasing, in any capitalization", () => {

    // The CDP family this predicate exists to catch. Capitalization varies by the surface that raised the error, so every phrase is asserted in a different case.
    assert.equal(isPageDeathError(new Error("Execution context was destroyed")), true);
    assert.equal(isPageDeathError(new Error("EXECUTION CONTEXT IS NOT AVAILABLE")), true);
    assert.equal(isPageDeathError(new Error("Cannot find context with specified id")), true);
    assert.equal(isPageDeathError(new Error("Frame got detached")), true);
    assert.equal(isPageDeathError(new Error("frame was detached")), true);
  });

  test("returns true for the session-closed family it composes, in any capitalization", () => {

    // The union's other half. These reach the predicate through isSessionClosedError, so the composition is what this asserts.
    assert.equal(isPageDeathError(new Error("TARGET CLOSED")), true);
    assert.equal(isPageDeathError(new Error("session closed")), true);
    assert.equal(isPageDeathError(new Error("Attempted to use detached Frame '5D2393C3BF7A9BFEAB6C38D638EA01D8'")), true);
  });

  test("returns false for errors carrying a page-death word in an unrelated sense", () => {

    // These are the cases that prove the matching is by phrase, not by word: each carries "destroyed", "detached", or "context" describing something that is
    // not a dead page. Treating them as page death would route ordinary failures into page-death handling, where they suppress real signal.
    assert.equal(isPageDeathError(new Error("The object was destroyed elsewhere")), false, "an unrelated destruction is not page death");
    assert.equal(isPageDeathError(new Error("detached observer callback")), false, "a detached callback is not page death");
    assert.equal(isPageDeathError(new Error("browsing context lost")), false, "a lost browsing context is not one of the CDP phrasings");
  });

  test("returns false for a message holding every page-death word without any of the phrases", () => {

    // Rules out a word-pair implementation: "frame", "context", and "detached" are all present, and no exact phrase is.
    assert.equal(isPageDeathError(new Error("iframe context was unexpectedly detached during navigation")), false);
  });

  test("returns false for ordinary tune and timeout failures", () => {

    // The failures that ARE evidence about their own subject. A cached-URL tune that fails this way must still evict the entry, so a false positive here would
    // reintroduce exactly the eviction the classifier exists to prevent - in the opposite direction.
    assert.equal(isPageDeathError(new Error("Waiting for selector `video` failed")), false);
    assert.equal(isPageDeathError(new EvaluateTimeoutError(15000)), false, "a timeout says the page is slow, not gone");
  });

  test("returns false for the empty string, null, and undefined", () => {

    // Boundary: nothing to match against, and the nullish inputs coerce to "null"/"undefined" through formatError.
    assert.equal(isPageDeathError(""), false);
    assert.equal(isPageDeathError(null), false);
    assert.equal(isPageDeathError(undefined), false);
  });

  test("classifies non-Error inputs through formatError", () => {

    // The predicate takes unknown and delegates message extraction, so a bare string or a duck-typed carrier classifies the same as an Error would.
    assert.equal(isPageDeathError("Execution context was destroyed"), true);
    assert.equal(isPageDeathError({ message: "Frame was detached during evaluation" }), true);
  });
});

describe("isNavigationTimeoutError", () => {

  test("reads true for an error named TimeoutError and false for a plain error and for a non-error value", () => {

    // Puppeteer carries a wait's timeout in the error's name rather than its message, so the name decides: the same wording on a plain error is not a timeout,
    // and neither is a value that only spells the name.
    assert.equal(isNavigationTimeoutError(Object.assign(new Error("Navigation timeout of 10000 ms exceeded"), { name: "TimeoutError" })), true,
      "an error named TimeoutError is a navigation timeout");
    assert.equal(isNavigationTimeoutError(new Error("Navigation timeout of 10000 ms exceeded")), false, "a plain error is not, whatever its message says");
    assert.equal(isNavigationTimeoutError("TimeoutError"), false, "a string that spells the name is not");
    assert.equal(isNavigationTimeoutError(null), false, "null is not");
    assert.equal(isNavigationTimeoutError(undefined), false, "undefined is not");
  });
});

describe("isAbortError", () => {

  test("reads true for the reason an aborted signal carries and any error named AbortError, and false for a lapse, a timeout and a non-error value", () => {

    // A signal aborted with no reason carries a DOMException named AbortError, and a library's own cancellation carries the name on an Error, so the name decides.
    // A wait's own lapse and a Puppeteer timeout are verdicts on the page, and neither carries the name.
    const aborted = new AbortController();

    aborted.abort();

    assert.equal(isAbortError(aborted.signal.reason), true, "an aborted signal's own reason is a cancellation");
    assert.equal(isAbortError(Object.assign(new Error("The operation was aborted."), { name: "AbortError" })), true, "so is an error named AbortError");
    assert.equal(isAbortError(Object.assign(new Error("Navigation timeout of 10000 ms exceeded"), { name: "TimeoutError" })), false, "a timeout is not");
    assert.equal(isAbortError(Object.assign(new Error("The wait reached its ceiling."), { name: "PageWaitError" })), false, "nor is a page wait's give-up");
    assert.equal(isAbortError("AbortError"), false, "nor a string that spells the name");
    assert.equal(isAbortError(null), false, "nor null");
  });
});

describe("isProtocolTimeoutError", () => {

  // The words Puppeteer's protocol timeout writes after the command's method name, copied here only to build the look-alikes the predicate must refuse.
  const LAPSE_TEXT = "timed out. Increase the 'protocolTimeout' setting in launch/connect calls for a higher timeout if needed.";

  test("reads true for Puppeteer's own lapse, driven through its callback registry with no Chrome, and for the library's class carrying its words", async () => {

    // The predicate reads the class by its name, so each error here comes from Puppeteer itself: the lapse its registry rejects with, and its own class.
    const lapse = await driveProtocolTimeout("Runtime.evaluate");

    assert.equal(isProtocolTimeoutError(lapse), true, "a command that ran past the protocol timeout is one");
    assert.equal(isProtocolTimeoutError(new ProtocolError("Runtime.evaluate " + LAPSE_TEXT)), true, "the library's class with the lapse's words is one");
  });

  test("reads false for a ProtocolError with any other message, the class alone deciding nothing", () => {

    // A target that closed, a connection that closed, and every error reply Chrome sends share the class, so the class alone would read each as a lapse.
    assert.equal(isProtocolTimeoutError(new ProtocolError("Protocol error (Page.navigate): Target closed")), false, "a closed target is not");
    assert.equal(isProtocolTimeoutError(new ProtocolError("Protocol error (Page.navigate): Cannot navigate to invalid URL")), false, "an error reply is not");
  });

  test("reads false for a plain error carrying a lapse's text inside its own message, the message alone deciding nothing", () => {

    // A launch failure that names its cause carries the lapse's words without being one.
    assert.equal(isProtocolTimeoutError(new Error("Failed to launch browser: Runtime.evaluate " + LAPSE_TEXT)), false, "a wrapper naming a lapse is not one");
    assert.equal(isProtocolTimeoutError("Runtime.evaluate " + LAPSE_TEXT), false, "nor is the text on its own");
    assert.equal(isProtocolTimeoutError({ message: "Runtime.evaluate " + LAPSE_TEXT, name: "ProtocolError" }), false, "nor an object that is no Error, named alike");
  });
});
