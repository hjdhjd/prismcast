/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * instanceSlot.test.ts: Unit tests for the server instance slot. releaseInstanceSlot is exercised on its ownership path, the critical-correctness case: a process
 * that does NOT own the identity file must leave it alone. The ownership check is structural (release() reads the file record and refuses to remove a file whose
 * PID does not match this process), and that guarantee holds no matter how the module graph was loaded. claimInstanceSlot is not run here, because a refused
 * claim ends the process.
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import { existsSync, writeFileSync } from "node:fs";
import { getServerPidFilePath, initializeDataDir } from "./config/paths.ts";
import assert from "node:assert/strict";
import { releaseInstanceSlot } from "./instanceSlot.ts";
import { serializeRecord } from "./utils/index.ts";
import { withTempDir } from "./testing.helpers.ts";

/* The hooks clear the PRISMCAST_DATA_DIR env var before each test and restore the surrounding value after it, so the suite leaves the variable exactly as it
 * found it. The data directory config/paths.ts resolves is module-level and deliberately persists across rows: the row after the ownership row relies on the
 * resolution that row left behind. Only the ownership row scopes its own data directory, via withTempDir + initializeDataDir.
 */
const ORIGINAL_ENV = process.env["PRISMCAST_DATA_DIR"];

beforeEach(() => {

  delete process.env["PRISMCAST_DATA_DIR"];
});

afterEach(() => {

  if(ORIGINAL_ENV === undefined) {

    delete process.env["PRISMCAST_DATA_DIR"];
  } else {

    process.env["PRISMCAST_DATA_DIR"] = ORIGINAL_ENV;
  }
});

describe("releaseInstanceSlot", () => {

  test("is exported as a callable function", () => {

    assert.equal(typeof releaseInstanceSlot, "function", "releaseInstanceSlot should be exported");
  });

  test("does not throw when there is no identity file on disk", () => {

    // This is the first call to releaseInstanceSlot() in the process, before initializeDataDir() has ever run, so getServerPidFilePath() throws while
    // resolving the data directory. releaseInstanceSlot()'s own try/catch in instanceSlot.ts, not release()'s internal file-state handling, swallows that throw
    // and lets the exit handler return cleanly.
    assert.doesNotThrow(() => {

      releaseInstanceSlot();
    }, "releaseInstanceSlot should be a safe no-op when no identity file exists");
  });

  test("is a no-op on repeated calls", () => {

    // Repeated invocation is the realistic scenario: the process exit handler may run after an exit sequence that already called releaseInstanceSlot, and the
    // function must not throw or otherwise misbehave on the second pass.
    assert.doesNotThrow(() => {

      releaseInstanceSlot();
      releaseInstanceSlot();
      releaseInstanceSlot();
    }, "three back-to-back calls should all be silent no-ops");
  });

  test("does NOT delete a pre-existing identity file owned by another live process (rejected-duplicate safety)", async () => {

    // Sentinel test: the ownership check exists specifically so that a duplicate-instance rejection cannot delete the running instance's identity file via its
    // exit handler. We write a well-formed record at the server identity path that does not identify this process - simulating the legitimate holder's
    // record - then call releaseInstanceSlot from this process. release() classifies the record as not ours (its boot session or PID does not match) and
    // leaves the file untouched.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      const pidPath = getServerPidFilePath();
      const otherPid = process.pid === 99999 ? 99998 : 99999;

      // The fixed bootId "any-boot" never equals this process's real boot session id, so release() classifies the record as not ours - a boot-session or PID
      // mismatch - and leaves the file untouched regardless of which branch of the state machine the record lands in. The fixed sentinel PID (99999, or
      // 99998 when this process happens to be 99999) keeps the record unambiguously not-this-process on the PID axis as well.
      writeFileSync(pidPath, serializeRecord({ bootId: "any-boot", commandFingerprint: null, commandHash: null, pid: otherPid, startedAt: "2026-05-17T00:00:00Z",
        version: "1.10.3" }), "utf-8");

      assert.equal(existsSync(pidPath), true, "sentinel record exists before the call");

      releaseInstanceSlot();

      assert.equal(existsSync(pidPath), true, "sentinel record must still exist after releaseInstanceSlot (ownership check held)");

      return Promise.resolve();
    });
  });

  test("does NOT throw when invoked before initializeDataDir has been called for this test", () => {

    // By this point in the file, the prior test's initializeDataDir() call already set config/paths.ts's resolved data directory; withTempDir removed that
    // temp directory afterward but left the module-level resolution in place, so the path this test resolves to no longer exists on disk. release() reads
    // that missing file and inspect() treats the resulting ENOENT as kind: "free", short-circuiting before the unlink path the same way a genuinely
    // unconfigured data directory would.
    assert.doesNotThrow(() => {

      releaseInstanceSlot();
    }, "the call must not depend on initializeDataDir being called first");
  });
});
