/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * generators.paths.test.ts: Unit tests for readInstalledService (happy paths + null/error branches + injected-IO variants + the saved environment read back
 * from a file each generator writes) and detectStalePaths (default + injected-IO variants). Pure leaves (collectServiceEnvironment, buildServiceDefinition,
 * getServiceGenerator dispatch, ServiceDefinition shape contract) live in generators.test.ts; platform-specific generators live in generators.launchAgent.test.ts /
 * generators.systemd.test.ts / generators.windowsTask.test.ts.
 */

import type { InstalledService, ServicePaths } from "./generators.ts";
import { afterEach, before, describe, mock, test } from "node:test";
import { definitionFixture, makeFakeIO } from "./generators.helpers.ts";
import { detectStalePaths, getServiceGenerator, readInstalledService } from "./generators.ts";
import { execFileAlwaysSucceeds, firstOf } from "../testing.helpers.ts";
import type { Nullable } from "../types/index.ts";
import type { Platform } from "../utils/platform.ts";
import assert from "node:assert/strict";
import fs from "node:fs";
import { initializeDataDir } from "../config/paths.ts";
import os from "node:os";
import path from "node:path";

const ORIGINAL_PLATFORM = process.platform;

function setPlatform(value: string): void {

  Object.defineProperty(process, "platform", {

    configurable: true,
    value
  });
}

/* withParserStubs runs the callback with mock.method-stubbed fs.existsSync and fs.readFileSync. null content means existsSync should report false (file missing).
 * An Error means readFileSync should throw it. A string is the file body.
 */
function withParserStubs<T>(content: string | Error | null, run: () => T): T {

  const exists = (content !== null);
  const existsStub = mock.method(fs, "existsSync", () => exists);
  let readStub: ReturnType<typeof mock.method> | null = null;

  if(exists) {

    readStub = mock.method(fs, "readFileSync", () => {

      if(content instanceof Error) {

        throw content;
      }

      return content;
    });
  }

  try {

    return run();
  } finally {

    existsStub.mock.restore();
    readStub?.mock.restore();
  }
}

const FAKE_PLIST = [
  "<?xml version=\"1.0\" encoding=\"UTF-8\"?>",
  "<plist version=\"1.0\">",
  "<dict>",
  "  <key>Label</key>",
  "  <string>com.github.hjdhjd.prismcast</string>",
  "  <key>ProgramArguments</key>",
  "  <array>",
  "    <string>/opt/homebrew/bin/node</string>",
  "    <string>/opt/homebrew/lib/node_modules/prismcast/dist/index.js</string>",
  "  </array>",
  "</dict>",
  "</plist>"
].join("\n");

const FAKE_UNIT = [
  "[Unit]",
  "Description=PrismCast Streaming Server",
  "[Service]",
  "Type=simple",
  "ExecStart=/usr/bin/node /opt/prismcast/dist/index.js",
  "WorkingDirectory=/opt/prismcast",
  ""
].join("\n");

const FAKE_LAUNCHER = [
  "\u{FEFF}# PrismCast service launcher.",
  "# node: C:\\Program Files\\nodejs\\node.exe",
  "# entry: C:\\Users\\test\\AppData\\Roaming\\npm\\node_modules\\prismcast\\dist\\index.js",
  "",
  "$env:PRISMCAST_SERVICE = '1'",
  "Start-Process node.exe"
].join("\r\n");

before(() => {

  initializeDataDir(path.join(os.tmpdir(), "prismcast-generators-paths-test"));
});

describe("readInstalledService happy paths (per platform)", () => {

  afterEach(() => {

    setPlatform(ORIGINAL_PLATFORM);
  });

  test("darwin: extracts the first two ProgramArguments strings as node and entry point", () => {

    setPlatform("darwin");

    const result = withParserStubs(FAKE_PLIST, () => readInstalledService());

    assert.ok(result, "parser should produce a non-null result");
    assert.equal(result.nodePath, "/opt/homebrew/bin/node");
    assert.equal(result.entryPoint, "/opt/homebrew/lib/node_modules/prismcast/dist/index.js");
  });

  test("linux: extracts node and entry-point paths from ExecStart", () => {

    setPlatform("linux");

    const result = withParserStubs(FAKE_UNIT, () => readInstalledService());

    assert.ok(result, "parser should produce a non-null result");
    assert.equal(result.nodePath, "/usr/bin/node");
    assert.equal(result.entryPoint, "/opt/prismcast/dist/index.js");
  });

  test("linux: extracts both paths from a quoted ExecStart whose node path contains a space", () => {

    // The other half of the two-grammar contract the test above asserts: a quoted line is what the unit writer emits, and quoting is what lets a path containing a
    // space survive a field grammar that otherwise splits on spaces.
    setPlatform("linux");

    const quotedUnit = [
      "[Unit]",
      "Description=PrismCast Streaming Server",
      "[Service]",
      "ExecStart=\"/opt/My Apps/node\" \"/opt/prismcast/dist/index.js\"",
      "Restart=always"
    ].join("\n");
    const result = withParserStubs(quotedUnit, () => readInstalledService());

    assert.ok(result, "parser should produce a non-null result");
    assert.equal(result.nodePath, "/opt/My Apps/node");
    assert.equal(result.entryPoint, "/opt/prismcast/dist/index.js");
  });

  test("windows: extracts node and entry from the # node: and # entry: comment metadata", () => {

    setPlatform("win32");

    const result = withParserStubs(FAKE_LAUNCHER, () => readInstalledService());

    assert.ok(result, "parser should produce a non-null result");
    assert.equal(result.nodePath, "C:\\Program Files\\nodejs\\node.exe");
    assert.equal(result.entryPoint, "C:\\Users\\test\\AppData\\Roaming\\npm\\node_modules\\prismcast\\dist\\index.js");
  });
});

describe("readInstalledService null/error branches (per platform)", () => {

  afterEach(() => {

    setPlatform(ORIGINAL_PLATFORM);
  });

  test("darwin: returns null when ProgramArguments key is absent", () => {

    setPlatform("darwin");
    assert.equal(withParserStubs("<?xml version=\"1.0\"?><plist><dict></dict></plist>", () => readInstalledService()), null);
  });

  test("linux: returns null when ExecStart is absent (malformed unit)", () => {

    setPlatform("linux");
    assert.equal(withParserStubs("[Unit]\nDescription=Broken\n", () => readInstalledService()), null);
  });

  test("linux: returns null when a bare ExecStart carries more than two fields", () => {

    /* A bare line holding three tokens is a spaced path written without quotes, and nothing in the line says where the real boundary was: "/opt/My" and
     * "Apps/node" are just as plausible a pair as "/opt/My Apps/node" and the entry point. Answering null hands both callers an outcome they already handle -
     * the restart path regenerates the unit, and the status path stays quiet rather than warning about paths it read wrong.
     */
    setPlatform("linux");
    assert.equal(withParserStubs("ExecStart=/opt/My Apps/node /opt/prismcast/dist/index.js\n", () => readInstalledService()), null);
  });

  test("linux: returns null when a quoted ExecStart field is never closed", () => {

    // An unterminated quote leaves every character after it ambiguous, so the value is malformed rather than partially readable.
    setPlatform("linux");
    assert.equal(withParserStubs("ExecStart=\"/opt/My Apps/node /opt/prismcast/dist/index.js\n", () => readInstalledService()), null);
  });

  test("windows: returns null when both metadata comments are absent", () => {

    setPlatform("win32");
    assert.equal(withParserStubs("# Some other comment\nStart-Process node.exe", () => readInstalledService()), null);
  });

  test("windows: returns null when only one of the two metadata lines is present", () => {

    // Boundary: the parser requires both # node: and # entry: lines - either alone is a malformed launcher.
    setPlatform("win32");
    assert.equal(withParserStubs("# node: C:\\node.exe\nStart-Process node.exe", () => readInstalledService()), null);
  });

  test("returns null when the service file does not exist (existsSync=false)", () => {

    setPlatform("linux");
    assert.equal(withParserStubs(null, () => readInstalledService()), null);
  });

  test("returns null when readFileSync throws (e.g., permission denied)", () => {

    setPlatform("linux");
    assert.equal(withParserStubs(new Error("EACCES: permission denied"), () => readInstalledService()), null, "read failure must produce null, not throw");
  });
});

/* withStaleStubs orchestrates the multi-call existsSync sequence detectStalePaths needs. The first existsSync call inside readInstalledService checks the service file
 * itself; the next two calls check the nodePath and entryPoint extracted from it. We script the three boolean returns so each test can assert a specific stale
 * topology (both stale, neither stale, only entry stale, etc.).
 */

function withStaleStubs<T>(unit: string, existsResults: boolean[], run: () => T): T {

  let callCount = 0;
  const existsStub = mock.method(fs, "existsSync", () => existsResults[callCount++] ?? false);
  const readStub = mock.method(fs, "readFileSync", () => unit);

  try {

    return run();
  } finally {

    existsStub.mock.restore();
    readStub.mock.restore();
  }
}

describe("detectStalePaths", () => {

  afterEach(() => {

    setPlatform(ORIGINAL_PLATFORM);
  });

  test("returns null when the service file does not exist", () => {

    setPlatform("linux");

    const existsStub = mock.method(fs, "existsSync", () => false);

    try {

      assert.equal(detectStalePaths(), null);
    } finally {

      existsStub.mock.restore();
    }
  });

  test("reports stale=true when both node and entry are missing on disk", () => {

    setPlatform("linux");

    // existsSync calls: [service file=true, nodePath=false, entryPoint=false].
    const result = withStaleStubs("ExecStart=/missing/node /missing/index.js\n", [ true, false, false ], () => detectStalePaths());

    assert.ok(result, "stale detection should produce a non-null result");
    assert.equal(result.stale, true);
    assert.equal(result.nodePath, "/missing/node");
    assert.equal(result.entryPoint, "/missing/index.js");
  });

  test("reports stale=false when both paths exist on disk", () => {

    setPlatform("linux");

    const result = withStaleStubs("ExecStart=/present/node /present/index.js\n", [ true, true, true ], () => detectStalePaths());

    assert.ok(result, "stale detection should produce a non-null result");
    assert.equal(result.stale, false);
    assert.equal(result.nodePath, undefined, "nodePath only present when stale");
    assert.equal(result.entryPoint, undefined, "entryPoint only present when stale");
  });

  test("reports only the entryPoint as stale when node exists but entry does not", () => {

    setPlatform("linux");

    // existsSync calls: [service file=true, nodePath=true, entryPoint=false].
    const result = withStaleStubs("ExecStart=/present/node /missing/index.js\n", [ true, true, false ], () => detectStalePaths());

    assert.ok(result, "stale detection should produce a non-null result");
    assert.equal(result.stale, true);
    assert.equal(result.nodePath, undefined, "node was present, so nodePath field is undefined");
    assert.equal(result.entryPoint, "/missing/index.js", "entry was missing, so it surfaces");
  });
});

describe("readInstalledService - with injected IO", () => {

  test("returns null when the service file does not exist", () => {

    const { io } = makeFakeIO({ existing: {}, platform: "darwin" });

    assert.equal(readInstalledService(io), null);
  });

  test("parses the launchd plist and returns nodePath + entryPoint with an empty environment when it sets none", () => {

    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const plist = [
      "<?xml version=\"1.0\"?>",
      "<plist>",
      "<dict>",
      "  <key>ProgramArguments</key>",
      "  <array>",
      "    <string>/opt/homebrew/bin/node</string>",
      "    <string>/opt/homebrew/lib/prismcast/dist/index.js</string>",
      "  </array>",
      "</dict>",
      "</plist>"
    ].join("\n");
    const { io } = makeFakeIO({

      existing: { [installPath]: true },
      files: { [installPath]: plist },
      platform: "darwin",
      serviceFilePath: installPath
    });

    const result = readInstalledService(io);

    assert.deepEqual(result, {

      entryPoint: "/opt/homebrew/lib/prismcast/dist/index.js",
      envVars: {},
      nodePath: "/opt/homebrew/bin/node"
    });
  });

  test("returns null when a launchd plist lacks the ProgramArguments block", () => {

    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const { io } = makeFakeIO({

      existing: { [installPath]: true },
      files: { [installPath]: "<?xml version=\"1.0\"?><plist><dict></dict></plist>" },
      platform: "darwin",
      serviceFilePath: installPath
    });

    assert.equal(readInstalledService(io), null);
  });

  test("parses the systemd unit's ExecStart line with an empty environment when it sets none", () => {

    const installPath = "/Users/test/.config/systemd/user/prismcast.service";
    const unit = [
      "[Unit]",
      "Description=PrismCast",
      "[Service]",
      "ExecStart=/usr/local/bin/node /usr/local/lib/prismcast/dist/index.js",
      "Restart=always"
    ].join("\n");
    const { io } = makeFakeIO({

      existing: { [installPath]: true },
      files: { [installPath]: unit },
      platform: "linux",
      serviceFilePath: installPath
    });

    const result = readInstalledService(io);

    assert.deepEqual(result, {

      entryPoint: "/usr/local/lib/prismcast/dist/index.js",
      envVars: {},
      nodePath: "/usr/local/bin/node"
    });
  });

  test("parses the Windows launcher's '# node:' and '# entry:' metadata comments and its $env: assignment", () => {

    const launcherPath = "C:\\ProgramData\\PrismCast\\prismcast-service.ps1";
    const launcher = [
      "# PrismCast service launcher.",
      "# node: C:\\Program Files\\nodejs\\node.exe",
      "# entry: C:\\Users\\test\\AppData\\Roaming\\npm\\node_modules\\prismcast\\dist\\index.js",
      "$env:PRISMCAST_SERVICE = '1'",
      "$startArgs = @{}",
      "Start-Process @startArgs"
    ].join("\r\n");
    const { io } = makeFakeIO({

      existing: { [launcherPath]: true },
      files: { [launcherPath]: launcher },
      platform: "windows",
      serviceFilePath: launcherPath
    });

    const result = readInstalledService(io);

    assert.deepEqual(result, {

      entryPoint: "C:\\Users\\test\\AppData\\Roaming\\npm\\node_modules\\prismcast\\dist\\index.js",
      envVars: { PRISMCAST_SERVICE: "1" },
      nodePath: "C:\\Program Files\\nodejs\\node.exe"
    });
  });
});

/* The environment corpus every platform's file is written from and read back as. It holds variables a service commonly carries (PATH, PORT), a value with a
 * space in it, one holding equals signs of its own, an empty value, each character XML gives meaning to, and entity text a value holds literally, which the
 * plist writer escapes again on the way out. The plist and launcher rows add a double quote, which the unit's quoting carries unescaped and systemd would read
 * as the value's end.
 */
const ENVIRONMENT_CORPUS: Readonly<Record<string, string>> = {

  AMPERSAND: "Tom & Jerry",
  AMP_ENTITY_TEXT: "&amp;",
  APOSTROPHE: "it's",
  CHROME_BIN: "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  EMPTY: "",
  EQUALS_SIGNS: "a=b=c",
  GREATER_THAN: "a > b",
  LESS_THAN: "a < b",
  LT_ENTITY_TEXT: "&lt;",
  PATH: "/opt/homebrew/bin:/usr/bin:/bin",
  PORT: "5589"
};

const QUOTED_CORPUS: Readonly<Record<string, string>> = { ...ENVIRONMENT_CORPUS, DOUBLE_QUOTE: "say \"hi\"" };

// One platform's service file, the paths written into it, and the environment written beside them.
interface RoundTripCase {

  envVars: Readonly<Record<string, string>>;
  label: string;
  paths: ServicePaths;
  platform: Platform;
  serviceFilePath: string;
}

// The plist row's entry point carries an ampersand and an apostrophe, so its paths are read back through the same decoding its environment is.
const ROUND_TRIP_CASES: readonly RoundTripCase[] = [

  {

    envVars: QUOTED_CORPUS,
    label: "darwin plist",
    paths: { entryPoint: "/Users/test/Tom & Jerry's/prismcast/dist/index.js", nodePath: "/opt/homebrew/bin/node" },
    platform: "darwin",
    serviceFilePath: "/Users/test/Library/LaunchAgents/com.prismcast.plist"
  },
  {

    envVars: ENVIRONMENT_CORPUS,
    label: "linux unit",
    paths: { entryPoint: "/opt/My Apps/prismcast/dist/index.js", nodePath: "/usr/bin/node" },
    platform: "linux",
    serviceFilePath: "/home/test/.config/systemd/user/prismcast.service"
  },
  {

    envVars: QUOTED_CORPUS,
    label: "windows launcher",
    paths: { entryPoint: "C:\\Users\\test\\AppData\\Roaming\\npm\\node_modules\\prismcast\\dist\\index.js", nodePath: "C:\\Program Files\\nodejs\\node.exe" },
    platform: "windows",
    serviceFilePath: "C:\\Users\\test\\.prismcast\\prismcast-service.ps1"
  }
];

/**
 * Installs a definition through the platform's generator on a fake IO, then reads the file it wrote back through readInstalledService.
 * @param item - The platform row: its service file path, its paths and its platform.
 * @param envVars - The environment the definition carries.
 * @returns What readInstalledService reads from the written file.
 */
async function writeThenRead(item: RoundTripCase, envVars: Readonly<Record<string, string>>): Promise<Nullable<InstalledService>> {

  const { io, writes } = makeFakeIO({ execFile: execFileAlwaysSucceeds(), platform: item.platform, serviceFilePath: item.serviceFilePath });

  await getServiceGenerator(io)?.install(definitionFixture({ ...item.paths, envVars }));

  const { io: readerIo } = makeFakeIO({

    existing: { [item.serviceFilePath]: true },
    files: { [item.serviceFilePath]: firstOf(writes, "service file write").content },
    platform: item.platform,
    serviceFilePath: item.serviceFilePath
  });

  return readInstalledService(readerIo);
}

describe("readInstalledService - the saved environment read back from a written file", () => {

  for(const item of ROUND_TRIP_CASES) {

    test(item.label + ": reads back the paths and every variable it was written with", async () => {

      assert.deepEqual(await writeThenRead(item, item.envVars), { ...item.paths, envVars: item.envVars }, "write-then-read identity");
    });

    test(item.label + ": reads back an empty environment from a file that sets no variables", async () => {

      assert.deepEqual((await writeThenRead(item, {}))?.envVars, {});
    });
  }
});

describe("detectStalePaths - with injected IO", () => {

  test("returns null when there is no service file", () => {

    const { io } = makeFakeIO({ existing: {}, platform: "darwin" });

    assert.equal(detectStalePaths(io), null);
  });

  test("returns stale: false when both paths still exist", () => {

    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const nodePath = "/usr/local/bin/node";
    const entryPoint = "/usr/local/lib/prismcast/dist/index.js";
    const plist = "<key>ProgramArguments</key><array><string>" + nodePath + "</string><string>" + entryPoint + "</string></array>";
    const { io } = makeFakeIO({

      existing: { [entryPoint]: true, [installPath]: true, [nodePath]: true },
      files: { [installPath]: plist },
      platform: "darwin",
      serviceFilePath: installPath
    });

    const result = detectStalePaths(io);

    assert.ok(result, "detectStalePaths returned a result");
    assert.equal(result.stale, false);
    assert.equal(result.entryPoint, undefined, "no stale entryPoint surfaced when path exists");
    assert.equal(result.nodePath, undefined, "no stale nodePath surfaced when path exists");
  });

  test("returns stale: true with the nodePath surfaced when the node binary is gone", () => {

    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const nodePath = "/old/node";
    const entryPoint = "/usr/local/lib/prismcast/dist/index.js";
    const plist = "<key>ProgramArguments</key><array><string>" + nodePath + "</string><string>" + entryPoint + "</string></array>";
    const { io } = makeFakeIO({

      existing: { [entryPoint]: true, [installPath]: true },
      files: { [installPath]: plist },
      platform: "darwin",
      serviceFilePath: installPath
    });

    const result = detectStalePaths(io);

    assert.ok(result, "detectStalePaths should return a result when paths are stale");
    assert.equal(result.stale, true);
    assert.equal(result.nodePath, nodePath, "stale node path is reported");
    assert.equal(result.entryPoint, undefined, "live entry point is not flagged");
  });
});
