/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * generators.launchAgent.test.ts: Unit tests for createLaunchdGenerator (the macOS LaunchAgent generator) under the GeneratorIO adapter pattern. Pure leaves
 * (collectServiceEnvironment, buildServiceDefinition, getServiceGenerator dispatch, ServiceDefinition shape contract) live in generators.test.ts; readInstalledService
 * and detectStalePaths variants live in generators.paths.test.ts; Linux-systemd lives in generators.systemd.test.ts; Windows scheduler lives in
 * generators.windowsTask.test.ts.
 */

import { definitionFixture, makeFakeIO } from "./generators.helpers.ts";
import { describe, test } from "node:test";
import { execFileFromMap, firstOf, nthOf } from "../testing.helpers.ts";
import assert from "node:assert/strict";
import { getServiceGenerator } from "./generators.ts";

describe("createLaunchdGenerator (via getServiceGenerator on darwin)", () => {

  test("install: ensures directories, writes a plist, and reloads it via launchctl", async () => {

    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const installDir = "/Users/test/Library/LaunchAgents";
    const { calls, io, writes } = makeFakeIO({

      execFile: execFileFromMap({

        "launchctl load -w /Users/test/Library/LaunchAgents/com.prismcast.plist": { stdout: "" },
        "launchctl unload /Users/test/Library/LaunchAgents/com.prismcast.plist": { stdout: "" }
      }),
      platform: "darwin",
      serviceFileDirectory: installDir,
      serviceFilePath: installPath
    });
    const generator = getServiceGenerator(io);

    assert.notEqual(generator, null);

    await generator?.install(definitionFixture());

    // Verify mkdir for both the install dir and the logs dir.
    const mkdirCalls = calls.filter((c) => c.method === "mkdir").map((c) => c.args[0]);

    assert.ok(mkdirCalls.includes(installDir), "install dir was created");
    assert.ok(mkdirCalls.includes("/Users/test/.prismcast"), "logs dir was created");

    // Exactly one writeFile to the install path; content should be a valid-looking plist.
    assert.equal(writes.length, 1);

    const written = firstOf(writes, "plist write");

    assert.equal(written.path, installPath);
    assert.match(written.content, /<\?xml version="1\.0" encoding="UTF-8"\?>/);
    assert.match(written.content, /<key>Label<\/key>/);
    assert.match(written.content, /<string>com\.github\.hjdhjd\.prismcast<\/string>/, "Label value is the SERVICE_ID");
    assert.match(written.content, /<string>\/usr\/local\/bin\/node<\/string>/, "node path embedded in plist");
    assert.match(written.content, /<key>RunAtLoad<\/key>\s*<true\/>/, "RunAtLoad set");
    assert.match(written.content, /<key>KeepAlive<\/key>\s*<true\/>/, "KeepAlive set");

    // The ProcessType pair sits at the top-level dict's indentation, so it configures the job rather than an environment variable.
    assert.match(written.content, /^ {2}<key>ProcessType<\/key>\n {2}<string>Interactive<\/string>$/m, "ProcessType set to Interactive in the top-level dict");

    // The unload runs ahead of the load, so a reinstall replaces a definition already loaded with the plist just written.
    const sequence = calls.filter((c) => c.method === "execFile").map((c) => c.args);

    assert.deepEqual(sequence, [
      [ "launchctl", "unload", installPath ],
      [ "launchctl", "load", "-w", installPath ]
    ]);
  });

  test("install: loads the plist when the unload fails because no definition is loaded (first install)", async () => {

    // A first install has nothing loaded, so launchctl unload fails. The install ignores that failure, the load succeeds, and the install resolves.
    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const { calls, io } = makeFakeIO({

      execFile: execFileFromMap({

        "launchctl load -w /Users/test/Library/LaunchAgents/com.prismcast.plist": { stdout: "" },
        "launchctl unload /Users/test/Library/LaunchAgents/com.prismcast.plist": { shouldThrow: true }
      }),
      platform: "darwin",
      serviceFilePath: installPath
    });

    await assert.doesNotReject(() => getServiceGenerator(io)?.install(definitionFixture()) ?? Promise.resolve());

    const sequence = calls.filter((c) => c.method === "execFile").map((c) => c.args);

    assert.deepEqual(sequence, [
      [ "launchctl", "unload", installPath ],
      [ "launchctl", "load", "-w", installPath ]
    ]);
  });

  test("install: rejects with \"launchctl load failed\" when the load fails", async () => {

    /* The load is keyed shouldThrow. runAndSurfaceStderr reads .stderr off the thrown Error, falling back to error.message when it is empty, attaches the original
     * Error as the rethrown error's .cause, and surfaces it as "launchctl load failed: <message>", which the assertion below matches. The load runs once.
     */
    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const { calls, io } = makeFakeIO({

      execFile: execFileFromMap({

        "launchctl load -w /Users/test/Library/LaunchAgents/com.prismcast.plist": { shouldThrow: true },
        "launchctl unload /Users/test/Library/LaunchAgents/com.prismcast.plist": { stdout: "" }
      }),
      platform: "darwin",
      serviceFilePath: installPath
    });

    await assert.rejects(() => getServiceGenerator(io)?.install(definitionFixture()) ?? Promise.resolve(), /^Error: launchctl load failed: /);

    const sequence = calls.filter((c) => c.method === "execFile").map((c) => c.args.slice(0, 2).join(" "));

    assert.deepEqual(sequence, [
      "launchctl unload",
      "launchctl load"
    ]);
  });

  test("start: unloads, loads and starts the service, in that order", async () => {

    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const { calls, io } = makeFakeIO({

      execFile: execFileFromMap({

        "launchctl load -w /Users/test/Library/LaunchAgents/com.prismcast.plist": { stdout: "" },
        "launchctl start com.github.hjdhjd.prismcast": { stdout: "" },
        "launchctl unload /Users/test/Library/LaunchAgents/com.prismcast.plist": { stdout: "" }
      }),
      platform: "darwin",
      serviceFilePath: installPath
    });

    await getServiceGenerator(io)?.start();

    const sequence = calls.filter((c) => c.method === "execFile").map((c) => c.args);

    assert.deepEqual(sequence, [
      [ "launchctl", "unload", installPath ],
      [ "launchctl", "load", "-w", installPath ],
      [ "launchctl", "start", "com.github.hjdhjd.prismcast" ]
    ]);
  });

  test("isInstalled: returns true when the service file exists and false otherwise", async () => {

    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const installed = makeFakeIO({ existing: { [installPath]: true }, platform: "darwin", serviceFilePath: installPath });
    const notInstalled = makeFakeIO({ existing: {}, platform: "darwin", serviceFilePath: installPath });

    assert.equal(await getServiceGenerator(installed.io)?.isInstalled(), true);
    assert.equal(await getServiceGenerator(notInstalled.io)?.isInstalled(), false);
  });

  test("isRunning: parses launchctl list output and returns true when the PID column is numeric", async () => {

    // launchctl list emits "PID\tStatus\tLabel" rows. The generator finds the row containing the SERVICE_ID and parses the PID.
    const { io } = makeFakeIO({

      execFile: execFileFromMap({

        "launchctl list": { stdout: "PID\tStatus\tLabel\n12345\t0\tcom.github.hjdhjd.prismcast\nother-row\n" }
      }),
      platform: "darwin"
    });

    assert.equal(await getServiceGenerator(io)?.isRunning(), true);
  });

  test("isRunning: returns false when the row's PID column is '-' (loaded but not running)", async () => {

    const { io } = makeFakeIO({

      execFile: execFileFromMap({

        "launchctl list": { stdout: "PID\tStatus\tLabel\n-\t0\tcom.github.hjdhjd.prismcast\n" }
      }),
      platform: "darwin"
    });

    assert.equal(await getServiceGenerator(io)?.isRunning(), false);
  });

  test("isRunning: returns false when the SERVICE_ID is not present in the list output", async () => {

    const { io } = makeFakeIO({

      execFile: execFileFromMap({

        "launchctl list": { stdout: "PID\tStatus\tLabel\n12345\t0\tcom.other.service\n" }
      }),
      platform: "darwin"
    });

    assert.equal(await getServiceGenerator(io)?.isRunning(), false);
  });

  test("uninstall: unloads then removes the plist", async () => {

    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const { calls, io } = makeFakeIO({

      execFile: execFileFromMap({

        "launchctl unload /Users/test/Library/LaunchAgents/com.prismcast.plist": { stdout: "" }
      }),
      platform: "darwin",
      serviceFilePath: installPath
    });

    await getServiceGenerator(io)?.uninstall();

    const sequence = calls.filter((c) => (c.method === "execFile") || (c.method === "rm")).map((c) => ({ args: c.args, method: c.method }));
    const unload = nthOf(sequence, 0, "uninstall step");
    const removePlist = nthOf(sequence, 1, "uninstall step");

    assert.equal(unload.method, "execFile", "first call is launchctl unload");
    assert.deepEqual(unload.args, [ "launchctl", "unload", installPath ]);
    assert.equal(removePlist.method, "rm", "second call removes the plist file");
    assert.deepEqual(removePlist.args, [ installPath, { force: true } ]);
  });

  test("uninstall: ignores errors from launchctl unload (service may not be loaded)", async () => {

    // The unload throws (e.g., service was never loaded). The generator silently absorbs it and continues to the rm step.
    const installPath = "/Users/test/Library/LaunchAgents/com.prismcast.plist";
    const { calls, io } = makeFakeIO({

      execFile: execFileFromMap({

        "launchctl unload /Users/test/Library/LaunchAgents/com.prismcast.plist": { shouldThrow: true }
      }),
      platform: "darwin",
      serviceFilePath: installPath
    });

    await assert.doesNotReject(() => getServiceGenerator(io)?.uninstall() ?? Promise.resolve());

    // The rm call still happened.
    assert.ok(calls.some((c) => (c.method === "rm") && (c.args[0] === installPath)));
  });
});
