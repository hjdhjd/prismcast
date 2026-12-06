/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * paths.dataDirectory.test.ts: Unit tests for the data directory config/paths.ts prepares at startup, run on a temp data directory of their own, because a
 * row of paths.test.ts leaves the data directory at the home default and the legacy-artifact purge must never run there:
 *
 *   - ensureDataDirectory (the data directory's creation and the purge of the artifacts earlier releases wrote)
 */

import { after, before, describe, test } from "node:test";
import { ensureDataDirectory, initializeDataDir } from "./paths.ts";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import assert from "node:assert/strict";
import os from "node:os";
import path from "node:path";

/* The data directory must be initialized before ensureDataDirectory runs, because it creates the directory getDataDir() names, and a test must never create the home
 * default. We create a temp directory once for the whole file, point initializeDataDir at it, and clean it up after every test has run. The path is unique per test file
 * via mkdtemp's random suffix.
 */
const tempDataDir = mkdtempSync(path.join(os.tmpdir(), "prismcast-browser-index-test-"));

before(() => {

  initializeDataDir(tempDataDir);
});

// The runner's own hook removes the temp directory once every test in the file has run, so no run leaves it behind.
after(() => {

  rmSync(tempDataDir, { force: true, recursive: true });
});

describe("ensureDataDirectory legacy-artifact purge", () => {

  test("removes a pre-existing chrome.pid file (legacy artifact from PrismCast < 1.10.3)", async () => {

    // Simulate an upgraded install: the user has a stale chrome.pid file from a previous version. We create one in the tempDataDir, run ensureDataDirectory,
    // and assert the file is gone. This is the masterclass test for "don't litter on upgrade" - the purge happens transparently as part of normal startup.
    const legacyChromePid = path.join(tempDataDir, "chrome.pid");

    writeFileSync(legacyChromePid, "12345");

    assert.equal(existsSync(legacyChromePid), true, "sentinel chrome.pid is in place before ensureDataDirectory runs");

    await ensureDataDirectory();

    assert.equal(existsSync(legacyChromePid), false, "ensureDataDirectory purged the legacy chrome.pid file");
  });

  test("is a no-op when chrome.pid is absent (steady state)", async () => {

    // The common case after the first purge: ensureDataDirectory runs cleanly with no chrome.pid to remove. ENOENT is silenced inside the purge helper, so
    // there is nothing to assert beyond "does not throw."
    const legacyChromePid = path.join(tempDataDir, "chrome.pid");

    if(existsSync(legacyChromePid)) {

      rmSync(legacyChromePid, { force: true });
    }

    await assert.doesNotReject(async () => ensureDataDirectory());
  });
});
