/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * paths.test.ts: Unit tests for the centralized filesystem path resolution module. The module is the single source of truth for every path the application
 * touches; an unverified change would silently relocate user data, so we exercise each data-directory getter it imports against a tmp-scoped data directory
 * and lock the path-builder contract for the Config-derived getters.
 */
import type * as PathsModule from "./paths.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getChannelsFilePath, getChromeDataDir, getConfigFilePath, getDataDir, getDebugEnv, getDefaultLogFilePath, getHealthFilePath, getLogFilePath,
  getLogsDirectory, getProfilesFilePath, getRestartLogPath, getResumeFilePath, getServerPidFilePath, getServiceFileDirectory, getServiceFilePath,
  getStartupLogFilePath, getUpgradeLogPath, initializeDataDir, serviceFileExists } from "./paths.ts";
import type { Config } from "../types/index.ts";
import { SERVICE_ID } from "../identity.ts";
import assert from "node:assert/strict";
import os from "node:os";
import path from "node:path";
import { withTempDir } from "../testing.helpers.ts";

/**
 * Stubs process.platform via the `value` configurable property override. process.platform is a getter on some Node builds; defineProperty handles both the
 * accessor and data-property cases. Tests pair this with the captured ORIGINAL_PLATFORM for restoration in afterEach.
 */
function setPlatform(value: string): void {

  Object.defineProperty(process, "platform", {

    configurable: true,
    value
  });
}

const ORIGINAL_PLATFORM = process.platform;

/* The data-dir state is module-level and paths.ts offers no way to reset it, so the suite restores only the PRISMCAST_DATA_DIR environment variable. The
 * module-level data directory keeps whatever the last test set, which is harmless because each test file runs in its own process.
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

/**
 * Builds a minimal Config-shape stub with the path overrides under test. The full Config type is large; tests in this file only read config.paths, so we
 * cast a partial literal rather than constructing the entire DEFAULTS tree.
 */
function makeConfig(paths: Partial<Config["paths"]> = {}): Config {

  return {

    paths: {

      chromeDataDir: null,
      logFile: null,
      ...paths
    }
  } as Config;
}

describe("initializeDataDir", () => {

  test("CLI flag takes precedence over env var and default", async () => {

    await withTempDir(async (cliDir) => {

      process.env["PRISMCAST_DATA_DIR"] = "/tmp/should-not-be-used";
      initializeDataDir(cliDir);

      assert.equal(getDataDir(), cliDir, "CLI value wins regardless of env var");
    });
  });

  test("env var is used when CLI flag is absent", async () => {

    await withTempDir(async (envDir) => {

      process.env["PRISMCAST_DATA_DIR"] = envDir;
      initializeDataDir();

      assert.equal(getDataDir(), envDir);
    });
  });

  test("falls back to ~/.prismcast when neither CLI nor env var is set", () => {

    initializeDataDir();

    // Locking the suffix is enough; the home dir varies per platform/CI and we don't want to hardcode it.
    assert.match(getDataDir(), /\.prismcast$/, "default path ends with .prismcast");
  });

  test("CLI flag of empty string falls through to env var (truthy check)", async () => {

    // Boundary: the implementation tests `if(cliDataDir)`, so an empty string is falsy and the env var path is taken.
    await withTempDir(async (envDir) => {

      process.env["PRISMCAST_DATA_DIR"] = envDir;
      initializeDataDir("");

      assert.equal(getDataDir(), envDir, "empty string CLI value should be ignored");
    });
  });

  test("can be called twice to override the initial resolution", async () => {

    await withTempDir(async (firstDir) => {

      await withTempDir(async (secondDir) => {

        initializeDataDir(firstDir);
        assert.equal(getDataDir(), firstDir);

        initializeDataDir(secondDir);
        assert.equal(getDataDir(), secondDir, "second call should replace the first resolution");
      });
    });
  });

  test("rejects a non-absolute env var with a process.exit (boundary)", () => {

    // The function calls process.exit(1) on a non-absolute env var. We stub exit to throw a sentinel so the test observes the exit attempt without ending
    // the test runner. process.exit is read once via .bind to keep the unbound-method linter quiet without changing the underlying contract.
    const originalExit = process.exit.bind(process);
    // eslint-disable-next-line no-console
    const originalConsoleError = console.error.bind(console);

    let consoleMessage = "";

    process.exit = ((code?: number): never => {

      throw new Error("process.exit called with " + String(code));
    });

    // eslint-disable-next-line no-console
    console.error = (msg: string): void => {

      consoleMessage = msg;
    };

    try {

      process.env["PRISMCAST_DATA_DIR"] = "relative/path";

      assert.throws(() => { initializeDataDir(); }, /process\.exit called with 1/, "non-absolute env var triggers process.exit(1)");
      assert.match(consoleMessage, /must be an absolute path/, "error message describes the failure");
    } finally {

      process.exit = originalExit;
      // eslint-disable-next-line no-console
      console.error = originalConsoleError;
    }
  });
});

describe("getDataDir", () => {

  test("throws a descriptive error when called before initializeDataDir", async () => {

    /* The resolved data directory is module-level state, and earlier rows in this file have set it, so the row reaches the unset state through a fresh instance
     * of the module: a query-suffixed specifier loads a copy of its own, whose directory nothing has initialized. The specifier is computed because the type
     * checker refuses a literal query-suffixed one, and the copy is typed as the module it is.
     */
    const fresh = await import(new URL("./paths.ts?fresh", import.meta.url).href) as typeof PathsModule;

    assert.throws(() => fresh.getDataDir(), { message: "Data directory not initialized. Call initializeDataDir() first." }, "the unset directory throws");
    assert.doesNotThrow(() => getDataDir(), "the instance the rest of the file uses still answers the directory its rows set");
  });

  test("returns the value last set by initializeDataDir", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getDataDir(), dir);

      return Promise.resolve();
    });
  });
});

describe("getConfigFilePath", () => {

  test("returns dataDir + config.json", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getConfigFilePath(), path.join(dir, "config.json"));

      return Promise.resolve();
    });
  });
});

describe("getChannelsFilePath", () => {

  test("returns dataDir + channels.json", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getChannelsFilePath(), path.join(dir, "channels.json"));

      return Promise.resolve();
    });
  });
});

describe("getHealthFilePath", () => {

  test("returns dataDir + health.json", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getHealthFilePath(), path.join(dir, "health.json"));

      return Promise.resolve();
    });
  });
});

describe("getProfilesFilePath", () => {

  test("returns dataDir + profiles.json", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getProfilesFilePath(), path.join(dir, "profiles.json"));

      return Promise.resolve();
    });
  });
});

describe("getResumeFilePath", () => {

  test("returns dataDir + hls-resume.json", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getResumeFilePath(), path.join(dir, "hls-resume.json"));

      return Promise.resolve();
    });
  });
});


describe("getServerPidFilePath", () => {

  test("returns dataDir + prismcast.pid", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getServerPidFilePath(), path.join(dir, "prismcast.pid"));

      return Promise.resolve();
    });
  });
});

describe("getUpgradeLogPath", () => {

  test("returns dataDir + upgrade.log", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getUpgradeLogPath(), path.join(dir, "upgrade.log"));

      return Promise.resolve();
    });
  });
});

describe("getRestartLogPath", () => {

  test("returns dataDir + restart.log", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getRestartLogPath(), path.join(dir, "restart.log"));

      return Promise.resolve();
    });
  });
});

describe("getChromeDataDir", () => {

  test("returns the config override when set (absolute path passes through verbatim)", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      const config = makeConfig({ chromeDataDir: "/explicit/chrome/dir" });

      assert.equal(getChromeDataDir(config), "/explicit/chrome/dir", "override path wins");

      return Promise.resolve();
    });
  });

  test("falls back to dataDir + chromedata when override is null", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      const config = makeConfig();

      assert.equal(getChromeDataDir(config), path.join(dir, "chromedata"));

      return Promise.resolve();
    });
  });

  test("the fallback name is fixed, so the path follows only the data directory", async () => {

    await withTempDir((dir) => {

      initializeDataDir(path.join(dir, "elsewhere"));

      const config = makeConfig();

      assert.equal(getChromeDataDir(config), path.join(dir, "elsewhere", "chromedata"));

      return Promise.resolve();
    });
  });
});

describe("getLogFilePath", () => {

  test("returns the config override when set", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      const config = makeConfig({ logFile: "/var/log/prismcast.log" });

      assert.equal(getLogFilePath(config), "/var/log/prismcast.log");

      return Promise.resolve();
    });
  });

  test("falls back to dataDir + prismcast.log when override is null", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      const config = makeConfig();

      assert.equal(getLogFilePath(config), path.join(dir, "prismcast.log"));

      return Promise.resolve();
    });
  });
});

describe("getDefaultLogFilePath", () => {

  test("returns prismcast.log inside the data directory", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      assert.equal(getDefaultLogFilePath(), path.join(dir, "prismcast.log"));

      return Promise.resolve();
    });
  });
});

describe("getStartupLogFilePath", () => {

  /* The precedence the configuration merge applies, asked before the configuration file has been read: the command line over the environment over the
   * default. The environment argument arrives already parsed, so null stands for a variable set to an empty value and undefined for one that is unset,
   * and neither displaces the default.
   */

  test("takes the command line's log file over an environment value", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      assert.equal(getStartupLogFilePath("/cli/prismcast.log", "/env/prismcast.log"), "/cli/prismcast.log");

      return Promise.resolve();
    });
  });

  test("takes an environment value over the default when the command line supplied none", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      assert.equal(getStartupLogFilePath(undefined, "/env/prismcast.log"), "/env/prismcast.log");

      return Promise.resolve();
    });
  });

  test("falls back to the data directory's default for a cleared or an unset environment variable", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      assert.equal(getStartupLogFilePath(undefined, null), path.join(dir, "prismcast.log"), "a cleared variable leaves the default in place");
      assert.equal(getStartupLogFilePath(undefined, undefined), path.join(dir, "prismcast.log"), "an unset variable leaves the default in place");

      return Promise.resolve();
    });
  });
});

describe("getDebugEnv", () => {

  test("returns the value of PRISMCAST_DEBUG when set", () => {

    const original = process.env["PRISMCAST_DEBUG"];

    try {

      process.env["PRISMCAST_DEBUG"] = "tuning:hulu";
      assert.equal(getDebugEnv(), "tuning:hulu");
    } finally {

      if(original === undefined) {

        delete process.env["PRISMCAST_DEBUG"];
      } else {

        process.env["PRISMCAST_DEBUG"] = original;
      }
    }
  });

  test("returns undefined when PRISMCAST_DEBUG is unset", () => {

    const original = process.env["PRISMCAST_DEBUG"];

    try {

      delete process.env["PRISMCAST_DEBUG"];
      assert.equal(getDebugEnv(), undefined);
    } finally {

      if(original !== undefined) {

        process.env["PRISMCAST_DEBUG"] = original;
      }
    }
  });

  test("returns the empty string when PRISMCAST_DEBUG is set to empty (boundary)", () => {

    // Boundary: the function returns the value verbatim. An explicitly empty env var is distinct from undefined and the contract returns it unchanged.
    const original = process.env["PRISMCAST_DEBUG"];

    try {

      process.env["PRISMCAST_DEBUG"] = "";
      assert.equal(getDebugEnv(), "");
    } finally {

      if(original === undefined) {

        delete process.env["PRISMCAST_DEBUG"];
      } else {

        process.env["PRISMCAST_DEBUG"] = original;
      }
    }
  });
});

describe("getLogsDirectory", () => {

  test("returns the same path as getDataDir (logs co-located with data)", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      assert.equal(getLogsDirectory(), getDataDir());

      return Promise.resolve();
    });
  });
});

describe("getServiceFilePath", () => {

  afterEach(() => {

    setPlatform(ORIGINAL_PLATFORM);
  });

  test("on darwin uses ~/Library/LaunchAgents/<id>.plist", () => {

    setPlatform("darwin");
    const expected = path.join(os.homedir(), "Library", "LaunchAgents", SERVICE_ID + ".plist");

    assert.equal(getServiceFilePath(), expected);
  });

  test("on linux uses ~/.config/systemd/user/prismcast.service", () => {

    setPlatform("linux");
    const expected = path.join(os.homedir(), ".config", "systemd", "user", "prismcast.service");

    assert.equal(getServiceFilePath(), expected);
  });

  test("on windows points at <data-dir>/prismcast-service.ps1", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);
      setPlatform("win32");

      assert.match(getServiceFilePath(), /prismcast-service\.ps1$/, "ends with the PowerShell launcher filename");

      return Promise.resolve();
    });
  });
});

describe("getServiceFileDirectory", () => {

  afterEach(() => {

    setPlatform(ORIGINAL_PLATFORM);
  });

  test("returns the parent directory of getServiceFilePath()", () => {

    setPlatform("darwin");
    assert.equal(getServiceFileDirectory(), path.dirname(getServiceFilePath()));
  });
});

describe("serviceFileExists", () => {

  test("returns a boolean (existence check via fs.existsSync)", () => {

    // No platform override - the function reads whatever the live process platform reports, so on a clean dev box we just lock the boolean shape rather than
    // mocking the filesystem. The cross-platform branches are covered by getServiceFilePath above.
    assert.equal(typeof serviceFileExists(), "boolean");
  });
});
