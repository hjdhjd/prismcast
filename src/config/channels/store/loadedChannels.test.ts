/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loadedChannels.test.ts: Direct unit tests for the thin state and delegation wrappers hasChannelsParseError and getChannelsParseErrorMessage of loadedChannels.ts and
 * getUserChannelsFilePath of channelsFile.ts, contract-tested directly here: their shape (boolean, string-or-undefined, and throw-or-resolve) holds regardless of
 * bring-up state, so we assert the contract without standing up the bootstrap.
 */

import { describe, test } from "node:test";
import { getChannelsParseErrorMessage, hasChannelsParseError } from "./loadedChannels.ts";
import assert from "node:assert/strict";
import { getUserChannelsFilePath } from "./channelsFile.ts";

describe("hasChannelsParseError / getChannelsParseErrorMessage / getUserChannelsFilePath", () => {

  /* Accessor wrappers exposing module-level state. Without runtime initialization, the parse-error flag is the default false / undefined and the file path
   * resolves via the paths module to whatever default is in effect. Tests assert contract shape rather than specific values.
   */

  test("hasChannelsParseError returns a boolean", () => {

    /* The flag's contract is boolean; the value depends on whether initializeUserChannels has run with a parseable file. Asserting type-only keeps the test
     * unit-shaped without depending on bring-up state.
     */
    assert.equal(typeof hasChannelsParseError(), "boolean");
  });

  test("getChannelsParseErrorMessage returns string-or-undefined matching the parse-error flag", () => {

    /* Contract: when hasChannelsParseError() is false, getChannelsParseErrorMessage() returns undefined. When true, it returns a string. Asserting the relationship
     * between the two getters captures the rule linking them without depending on a specific value.
     */
    const message = getChannelsParseErrorMessage();
    const hasError = hasChannelsParseError();

    if(hasError) {

      assert.equal(typeof message, "string");
    } else {

      assert.equal(message, undefined);
    }
  });

  test("getUserChannelsFilePath delegates to the paths module (throws when data dir not initialized; resolves when initialized)", () => {

    /* The wrapper delegates to getChannelsFilePath in the paths module. Without a prior initializeDataDir call the resolver throws "Data directory not
     * initialized". We assert the throw-or-resolve contract: either the call resolves to a non-empty string (when run under an integration harness that initialized
     * the dir) or it throws. Both are valid documented states for this thin wrapper. Document the structural delegation here without taking on the bring-up cost
     * of paths.ts initialization just to assert a wrapped getter.
     */
    try {

      const path = getUserChannelsFilePath();

      assert.equal(typeof path, "string");
      assert.ok(path.length > 0, "path must be non-empty when data dir is initialized");
    } catch(error) {

      /* The expected error from getDataDir() before initializeDataDir() runs. Asserting the message anchors the contract.
       */
      assert.match((error as Error).message, /Data directory not initialized/, "delegates to paths.getDataDir which throws this exact message pre-init");
    }
  });
});
