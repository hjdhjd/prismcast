/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * observer.test.ts: Unit tests for tellObserver in observer.ts, the one call that tells an observer of an event. The rows hand it a mock observer, none, or one
 * that throws, with LOG.warn mocked to record the format string and each argument apart, so a row reads exactly what was called and logged.
 */

import { describe, test } from "node:test";
import { LOG } from "./logging/logger.ts";
import assert from "node:assert/strict";
import { formatError } from "./errors/errors.ts";
import { tellObserver } from "./observer.ts";

describe("tellObserver", () => {

  test("an observer set is called once with the arguments handed it, and nothing is logged", (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const observer = t.mock.fn<(service: string, enabled: boolean) => void>();

    tellObserver("automatic login list", observer, "hulu", true);

    assert.deepEqual(observer.mock.calls.map((call) => call.arguments), [[ "hulu", true ]], "the observer is told once, with every argument");
    assert.equal(warn.mock.callCount(), 0, "and nothing is logged");
  });

  test("no observer set does nothing and logs nothing", (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    tellObserver("service list", null);

    assert.equal(warn.mock.callCount(), 0, "nothing is logged");
  });

  test("a throwing observer is contained: the call returns, and one warning names the observer and its error as formatError writes it", (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const thrown = new Error("The observer broke.");

    assert.doesNotThrow(() => {

      tellObserver("login-end", (): void => {

        throw thrown;
      });
    }, "the throw is contained");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "The %s observer failed: %s.", "login-end", formatError(thrown) ]],
      "one warning, handed the format, the observer's name and its error");
  });
});
