/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userProfiles.accessors.test.ts: Unit tests for the user-profile module's snapshot accessors. Asserts the shallow-copy contract for getUserProfiles / getUserDomains
 * (callers can mutate the returned record without affecting module-internal state), the boolean shape of hasProfilesParseError, and getUserProfile's read of
 * an own entry only, the last on a temporary data directory.
 */
import { describe, test } from "node:test";
import { getUserDomains, getUserProfile, getUserProfiles, hasProfilesParseError, mutateProfiles } from "./userProfiles.ts";
import { mkdtemp, rm } from "node:fs/promises";
import assert from "node:assert/strict";
import { initializeDataDir } from "./paths.ts";
import os from "node:os";
import path from "node:path";

describe("getUserProfiles", () => {

  test("returns a fresh object that does not leak module-internal state", () => {

    const a = getUserProfiles();
    const b = getUserProfiles();

    assert.notEqual(a, b, "two calls return distinct references");
  });

  test("mutating the returned record (adding a key) does not affect a subsequent call's result", () => {

    /* Asserts the shallow-copy contract: callers can mutate the returned record freely without affecting module state. Adding a key on the first snapshot must
     * not surface in the second snapshot. A regression to a returned-by-reference implementation would fail here.
     */
    const a = getUserProfiles();

    (a as Record<string, unknown>)["__test-injected-key"] = { extends: "fullscreenApi" };

    const b = getUserProfiles();

    assert.equal("__test-injected-key" in b, false, "second snapshot does not see the injected key");
  });
});

describe("getUserDomains", () => {

  test("returns a fresh object that does not leak module-internal state", () => {

    const a = getUserDomains();
    const b = getUserDomains();

    assert.notEqual(a, b);
  });

  test("mutating the returned record (adding a domain) does not affect a subsequent call's result", () => {

    const a = getUserDomains();

    (a as Record<string, unknown>)["injected.example"] = { profile: "fullscreenApi" };

    const b = getUserDomains();

    assert.equal("injected.example" in b, false, "second snapshot does not see the injected domain");
  });
});

describe("hasProfilesParseError", () => {

  test("returns a boolean reflecting the current parse-error state", () => {

    const result = hasProfilesParseError();

    assert.equal(typeof result, "boolean", "always boolean even before initialization");
  });
});

describe("getUserProfile", () => {

  test("answers no profile for a name every object inherits, and a held profile's stored entry", async () => {

    // A bare read of the empty store would answer an inherited member, a function, for each of these names.
    assert.deepEqual(getUserProfiles(), {}, "precondition: the store holds no profile");
    assert.equal(getUserProfile("toString"), undefined, "toString names no profile");
    assert.equal(getUserProfile("constructor"), undefined, "constructor names no profile");

    // This row loads a profile into the module's store and points the data directory at a removed one, so it runs last.
    const dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-profile-accessor-test-"));

    try {

      initializeDataDir(dir);

      await mutateProfiles((data) => {

        data.profiles["held-profile"] = { extends: "fullscreenApi" };
      });

      const held = getUserProfile("held-profile");

      assert.deepEqual(held, { extends: "fullscreenApi" }, "a held profile answers its stored entry");
      assert.equal(held, getUserProfiles()["held-profile"], "the entry is the object the store holds");
    } finally {

      await rm(dir, { force: true, recursive: true });
    }
  });
});
