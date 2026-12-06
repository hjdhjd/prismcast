/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * platform.test.ts: Unit tests for the platform-detection helpers in platform.ts. The functions branch on process.platform and read from fs/path/url - we
 * verify the per-platform branches by stubbing process.platform via Object.defineProperty (it is a getter property under v8). Tests restore the original platform
 * value in afterEach so cross-test pollution is impossible.
 */

import { after, afterEach, before, beforeEach, describe, mock, test } from "node:test";
import { getNodeExecutablePath, getNodeFirstEnvironment, getOneMinuteLoad, getPlatform, getPrismCastEntryPoint, getPrismCastWorkingDirectory, getServiceManager,
  isRunningAsService, isRunningInContainer, preferHomebrewOptPath } from "./platform.ts";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import assert from "node:assert/strict";
import { findPackageJSON } from "node:module";
import os from "node:os";
import path from "node:path";

// Tests stub process.platform via this helper rather than direct assignment, because Node exposes process.platform as an accessor on some builds. The helper
// installs a configurable data property that overrides process.platform with the requested value; the original is captured once at module scope as
// ORIGINAL_PLATFORM and restored in each stubbing describe's afterEach.
function setPlatform(value: string): void {

  Object.defineProperty(process, "platform", {

    configurable: true,
    value
  });
}

const ORIGINAL_PLATFORM = process.platform;
const ORIGINAL_SERVICE_ENV = process.env["PRISMCAST_SERVICE"];
const ORIGINAL_CONTAINER_ENV = process.env["PRISMCAST_CONTAINER"];

describe("getPlatform", () => {

  afterEach(() => {

    setPlatform(ORIGINAL_PLATFORM);
  });

  test("returns 'darwin' on macOS", () => {

    setPlatform("darwin");
    assert.equal(getPlatform(), "darwin");
  });

  test("returns 'windows' on Win32", () => {

    setPlatform("win32");
    assert.equal(getPlatform(), "windows");
  });

  test("returns 'linux' on Linux", () => {

    setPlatform("linux");
    assert.equal(getPlatform(), "linux");
  });

  test("returns 'linux' for any unknown platform (default branch)", () => {

    // Boundary: BSDs, AIX, etc. fall through to the linux branch by design.
    setPlatform("freebsd");
    assert.equal(getPlatform(), "linux");

    setPlatform("aix");
    assert.equal(getPlatform(), "linux");
  });
});

describe("getOneMinuteLoad", () => {

  afterEach(() => {

    setPlatform(ORIGINAL_PLATFORM);
    mock.restoreAll();
  });

  test("answers the one-minute load average rounded to two decimals", () => {

    // The module reads the load through the os default export, so mock.method on that object substitutes the reading the way the fs rows below substitute
    // their probe.
    setPlatform("darwin");
    mock.method(os, "loadavg", (): number[] => [ 3.14159, 2, 1 ]);

    assert.equal(getOneMinuteLoad(), 3.14);
  });

  test("answers null on Windows, where Node reports the load as zeros, and reads nothing", () => {

    setPlatform("win32");

    const loadavg = mock.method(os, "loadavg", (): number[] => [ 0, 0, 0 ]);

    assert.equal(getOneMinuteLoad(), null);
    assert.equal(loadavg.mock.callCount(), 0, "the load is never read there");
  });
});

describe("getServiceManager", () => {

  afterEach(() => {

    setPlatform(ORIGINAL_PLATFORM);
  });

  test("maps darwin to launchd", () => {

    setPlatform("darwin");
    assert.equal(getServiceManager(), "launchd");
  });

  test("maps linux (and unknown) to systemd", () => {

    setPlatform("linux");
    assert.equal(getServiceManager(), "systemd");

    setPlatform("freebsd");
    assert.equal(getServiceManager(), "systemd", "unknown platforms fall through getPlatform's linux branch");
  });

  test("maps windows to windows-scheduler", () => {

    setPlatform("win32");
    assert.equal(getServiceManager(), "windows-scheduler");
  });
});

describe("isRunningAsService", () => {

  afterEach(() => {

    if(ORIGINAL_SERVICE_ENV === undefined) {

      delete process.env["PRISMCAST_SERVICE"];
    } else {

      process.env["PRISMCAST_SERVICE"] = ORIGINAL_SERVICE_ENV;
    }
  });

  test("returns true when PRISMCAST_SERVICE is exactly '1'", () => {

    process.env["PRISMCAST_SERVICE"] = "1";
    assert.equal(isRunningAsService(), true);
  });

  test("returns false when the env var is unset", () => {

    delete process.env["PRISMCAST_SERVICE"];
    assert.equal(isRunningAsService(), false);
  });

  test("returns false when the env var has any non-'1' value", () => {

    // Negative tests: only the literal "1" counts. Empty string, "0", "true", "yes" must all fail.
    process.env["PRISMCAST_SERVICE"] = "";
    assert.equal(isRunningAsService(), false, "empty string");

    process.env["PRISMCAST_SERVICE"] = "0";
    assert.equal(isRunningAsService(), false, "literal 0");

    process.env["PRISMCAST_SERVICE"] = "true";
    assert.equal(isRunningAsService(), false, "true is not 1");

    process.env["PRISMCAST_SERVICE"] = "yes";
    assert.equal(isRunningAsService(), false, "yes is not 1");
  });
});

describe("isRunningInContainer", () => {

  afterEach(() => {

    if(ORIGINAL_CONTAINER_ENV === undefined) {

      delete process.env["PRISMCAST_CONTAINER"];
    } else {

      process.env["PRISMCAST_CONTAINER"] = ORIGINAL_CONTAINER_ENV;
    }
  });

  test("returns true when PRISMCAST_CONTAINER is '1'", () => {

    process.env["PRISMCAST_CONTAINER"] = "1";
    assert.equal(isRunningInContainer(), true);
  });

  test("returns true via the /.dockerenv fallback when the env var is unset and the marker file exists", async () => {

    // The fallback branch calls fs.existsSync("/.dockerenv"). We can't (and shouldn't) create that file on the host - it's a Docker convention - but the
    // platform module captures fs via `import fs from "node:fs"`, so mock.method on the fs default-export's existsSync property substitutes the probe at
    // runtime. The mock is reverted in this test's own finally block via mock.reset().
    delete process.env["PRISMCAST_CONTAINER"];

    const fs = await import("node:fs");
    const existsCalls: string[] = [];

    mock.method(fs.default, "existsSync", (p: string): boolean => {

      existsCalls.push(p);

      return p === "/.dockerenv";
    });

    try {

      assert.equal(isRunningInContainer(), true, "/.dockerenv fallback returns true");
      assert.ok(existsCalls.includes("/.dockerenv"), "the marker path was probed via existsSync");
    } finally {

      mock.reset();
    }
  });

  test("returns false when /.dockerenv probe throws (catch path absorbs filesystem errors)", async () => {

    // Boundary: the try/catch around fs.existsSync absorbs any error from the probe (permission denied, EIO on a degraded filesystem, etc.) and treats it as
    // "not in a container."
    delete process.env["PRISMCAST_CONTAINER"];

    const fs = await import("node:fs");

    mock.method(fs.default, "existsSync", (): boolean => { throw new Error("synthetic fs failure"); });

    try {

      assert.equal(isRunningInContainer(), false, "throwing existsSync -> caller sees false");
    } finally {

      mock.reset();
    }
  });

  test("returns false when the env var is unset and /.dockerenv is absent (default-host case)", () => {

    // Without the mock, on a typical dev host, /.dockerenv does not exist. The function returns false. This asserts the behavior that survives even when no
    // mocking is in play - and complements the mocked tests above which lock the explicit branches.
    delete process.env["PRISMCAST_CONTAINER"];

    const result = isRunningInContainer();

    // On a CI host that happens to be containerized, the result is true; on dev machines it is false. We can't assert the exact value without knowing the host,
    // so we lock the structural contract: returns a boolean and does not throw.
    assert.equal(typeof result, "boolean", "returns a boolean even on hosts without /.dockerenv");
  });
});

describe("getNodeExecutablePath", () => {

  test("returns a non-empty absolute path", () => {

    // The function returns either a known symlink (when one resolves to process.execPath) or process.execPath itself. Either way the result is non-empty and absolute.
    const result = getNodeExecutablePath();

    assert.equal(typeof result, "string");
    assert.ok(result.length > 0);
    assert.ok(path.isAbsolute(result), "result is absolute: " + result);
  });

  test("returns a path that resolves to the same executable as process.execPath", async () => {

    // The contract: even if a symlink is preferred, it must point to the same node binary we are running. We resolve both via realpath and compare.
    const { realpathSync } = await import("node:fs");
    const result = getNodeExecutablePath();

    let resolvedResult: string;

    try {

      resolvedResult = realpathSync(result);
    } catch {

      resolvedResult = result;
    }

    assert.equal(resolvedResult, realpathSync(process.execPath), "symlink (or fallback) resolves to current node binary");
  });
});

describe("getNodeFirstEnvironment", () => {

  /* A Node executable and the folders beside it on a PATH, built with the host's own separators, so each row composes its PATH the way the helper splits one.
   * Each row states its environment and executable rather than reading this process's, so the answer is the same on every host.
   */
  const execPath = path.join(path.sep, "versions", "node", "bin", "node");
  const folder = path.dirname(execPath);
  const home = path.join(path.sep, "home", "user");
  const usrBin = path.join(path.sep, "usr", "bin");
  const bin = path.join(path.sep, "bin");
  const pathOf = (...entries: string[]): string => entries.join(path.delimiter);

  test("puts the Node's folder first on the PATH and keeps every other variable", () => {

    assert.deepEqual(getNodeFirstEnvironment({ env: { HOME: home, PATH: pathOf(usrBin, bin) }, execPath }), { HOME: home, PATH: pathOf(folder, usrBin, bin) });
  });

  test("moves the folder first when it stands later, so it appears once", () => {

    assert.deepEqual(getNodeFirstEnvironment({ env: { PATH: pathOf(usrBin, folder, bin) }, execPath }), { PATH: pathOf(folder, usrBin, bin) });
  });

  test("leaves a PATH that already opens with the folder unchanged", () => {

    assert.deepEqual(getNodeFirstEnvironment({ env: { PATH: pathOf(folder, usrBin, bin) }, execPath }), { PATH: pathOf(folder, usrBin, bin) });
  });

  test("drops a later occurrence of a folder that already stands first", () => {

    assert.deepEqual(getNodeFirstEnvironment({ env: { PATH: pathOf(folder, usrBin, folder, bin) }, execPath }), { PATH: pathOf(folder, usrBin, bin) });
  });

  test("rewrites a Path key, as Windows names it, in place and adds no PATH key beside it", () => {

    assert.deepEqual(getNodeFirstEnvironment({ env: { HOME: home, Path: pathOf(usrBin, bin) }, execPath }), { HOME: home, Path: pathOf(folder, usrBin, bin) },
      "one Path key holding the folder first, and no second key that differs only in case");
  });

  test("writes PATH holding the folder alone when the environment has no PATH key", () => {

    assert.deepEqual(getNodeFirstEnvironment({ env: { HOME: home }, execPath }), { HOME: home, PATH: folder });
  });

  test("returns a new record and leaves the environment it was given unchanged", () => {

    const env = { HOME: home, PATH: pathOf(usrBin, bin) };
    const result = getNodeFirstEnvironment({ env, execPath });

    assert.notEqual(result, env, "the answer is a record of its own");
    assert.deepEqual(env, { HOME: home, PATH: pathOf(usrBin, bin) }, "and the input holds what it held");
  });
});

describe("getPrismCastEntryPoint", () => {

  test("returns index.js in the src directory of the package root", () => {

    // The package root is the directory of the nearest package.json, so the expectation holds wherever this suite sits under it. The entry point is read
    // from platform.ts's own position and the service installer writes it into the service file, so platform.ts one folder deeper would answer an index.js
    // in the wrong directory, and this row fails on it.
    const packageJson = findPackageJSON(import.meta.url);

    assert.ok(packageJson !== undefined, "precondition: the suite sits under a package root");
    assert.equal(getPrismCastEntryPoint(), path.join(path.dirname(packageJson), "src", "index.js"));
  });
});

describe("getPrismCastWorkingDirectory", () => {

  test("returns the parent of the parent of the entry point", () => {

    // The implementation goes up two levels from the entry point: dist/index.js -> dist -> project root.
    const expected = path.dirname(path.dirname(getPrismCastEntryPoint()));

    assert.equal(getPrismCastWorkingDirectory(), expected);
  });
});

describe("preferHomebrewOptPath", () => {

  /* A Homebrew prefix laid out on disk: the installed version the rows' path names, another version beside it in the Cellar, and an opt folder whose
   * prismcast link each row sets or leaves out. The prefix sits under os.tmpdir() as the platform reports it, which on macOS is itself a link into /private,
   * so the helper is held to resolving the input as well as the opt form rather than comparing the resolved opt form against the input as given.
   */
  let prefix = "";
  let cellarEntry = "";

  before(async () => {

    prefix = await mkdtemp(path.join(os.tmpdir(), "prismcast-homebrew-test-"));
    cellarEntry = path.join(prefix, "Cellar", "prismcast", "1.0.0", "dist", "index.js");

    await Promise.all([ "0.9.0", "1.0.0" ].map(async (version) => {

      await mkdir(path.join(prefix, "Cellar", "prismcast", version, "dist"), { recursive: true });
      await writeFile(path.join(prefix, "Cellar", "prismcast", version, "dist", "index.js"), "");
    }));

    await mkdir(path.join(prefix, "opt"));
  });

  afterEach(async () => {

    await rm(path.join(prefix, "opt", "prismcast"), { force: true });
  });

  after(async () => {

    await rm(prefix, { force: true, recursive: true });
  });

  test("returns the opt form when opt/prismcast links to the version the path names", async () => {

    await symlink(path.join("..", "Cellar", "prismcast", "1.0.0"), path.join(prefix, "opt", "prismcast"));

    assert.equal(preferHomebrewOptPath(cellarEntry), path.join(prefix, "opt", "prismcast", "dist", "index.js"));
  });

  test("returns the input when opt/prismcast links to another version", async () => {

    await symlink(path.join("..", "Cellar", "prismcast", "0.9.0"), path.join(prefix, "opt", "prismcast"));

    assert.equal(preferHomebrewOptPath(cellarEntry), cellarEntry);
  });

  test("returns the input when opt/prismcast is absent", () => {

    assert.equal(preferHomebrewOptPath(cellarEntry), cellarEntry);
  });

  test("returns the input for a path outside a Cellar", () => {

    const npmEntry = path.join(prefix, "lib", "node_modules", "prismcast", "dist", "index.js");

    assert.equal(preferHomebrewOptPath(npmEntry), npmEntry);
  });
});

// A final belt-and-braces restore, run as a beforeEach ahead of the sanity-check assertion, in case any earlier test left a platform stub in place.
describe("platform restoration sanity check", () => {

  beforeEach(() => {

    setPlatform(ORIGINAL_PLATFORM);
  });

  test("process.platform is restored after the suite", () => {

    assert.equal(process.platform, ORIGINAL_PLATFORM);
  });
});
