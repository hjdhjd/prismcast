/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * lifecycle.context.test.ts: Unit tests for the default UpgradeLifecycleContext adapter: its command runner and its wiring. The strategies in lifecycle.ts are
 * pure functions over the context and are covered by lifecycle.test.ts against a stubbed runCommand; the runner itself - the spawn, the deadline that kills a
 * stalled command, and the disposal that deadline owes on either exit - has no coverage there, because a stub is exactly what those tests replace it with.
 *
 * The deadline arms on the clock the context is built with, so each deadline row reads it as a value: one armed entry while a command runs, none once it has
 * settled, and a kill that arrives when virtual time crosses the deadline rather than after a real wait. Each row builds its context inside a temporary data
 * directory, because the adapter resolves the upgrade log's path from the data directory as it is constructed.
 *
 * The adapter's detached spawn is read by identity against the PowerShell module's, and its upgrade log against the paths module's getter, so a context wired
 * to a spawn of its own or a log elsewhere fails here. The service-process row sets the service marker for its own span and reads the listing answer null
 * without looking for the service file.
 */
import { describe, test } from "node:test";
import { getServiceFilePath, getUpgradeLogPath, initializeDataDir } from "../config/paths.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { createDefaultLifecycleContext } from "./lifecycle.context.ts";
import fs from "node:fs";
import { spawnDetached } from "../service/powershell.ts";
import { withTempDir } from "../testing.helpers.ts";

// The deadline these rows give their commands. Nothing waits it out in real time: the killed command's row crosses it on the clock, and the fast command's row
// never reaches it.
const COMMAND_TIMEOUT_MS = 30000;

describe("createDefaultLifecycleContext - the command runner's deadline", () => {

  test("kills a command that outlives its deadline and reports the failure", async (t) => {

    /* The deadline exists so a stalled package manager cannot hold an HTTP request open indefinitely. The row starts a command that would otherwise outlast the
     * test, crosses the deadline on the clock, and reads the outcome: SIGTERM ends the child, the exit that follows carries a signal rather than a zero code, and
     * the runner reports failure through its ordinary path.
     */
    if(process.platform === "win32") {

      t.skip("The row drives a POSIX sleep, which the Windows shell has no equivalent of.");

      return;
    }

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      const clock = new TestClock();
      const ctx = createDefaultLifecycleContext({ clock, commandTimeoutMs: COMMAND_TIMEOUT_MS });
      const run = ctx.runCommand("sleep 5", { timeoutMs: ctx.commandTimeoutMs });

      // The deadline is armed before the runner returns its promise, so it is on the clock the instant the command starts. A deadline left on the platform's
      // timer registers nothing here.
      assert.equal(clock.pending, 1, "the deadline is armed on the clock the context was built with");

      clock.advance(COMMAND_TIMEOUT_MS);

      assert.deepEqual(await run, { success: false }, "the killed command reports failure");
      assert.equal(clock.pending, 0, "and the deadline was disposed on the way out");
    });
  });

  test("resolves a command that finishes first and leaves no deadline armed", async () => {

    // The other exit: the command settles well inside its deadline, and the disposal the settle owes is what keeps the handle from outliving the run.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      const clock = new TestClock();
      const ctx = createDefaultLifecycleContext({ clock, commandTimeoutMs: COMMAND_TIMEOUT_MS });

      assert.deepEqual(await ctx.runCommand("exit 0", { timeoutMs: ctx.commandTimeoutMs }), { success: true }, "a command that exits zero reports success");
      assert.equal(clock.pending, 0, "and its deadline was disposed rather than left armed");
    });
  });
});

describe("createDefaultLifecycleContext - the detached spawn and the upgrade log", () => {

  test("the detached spawn is the PowerShell module's own, and the upgrade log is the paths module's inside the data directory", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      const ctx = createDefaultLifecycleContext();

      assert.equal(ctx.spawnDetached, spawnDetached, "the spawn is the PowerShell module's detached spawn");
      assert.equal(ctx.upgradeLogPath, getUpgradeLogPath(), "the upgrade log is the paths module's, inside the temporary data directory");

      return Promise.resolve();
    });
  });
});

describe("createDefaultLifecycleContext - the running service's processes", () => {

  test("answers null in a process running as the service", async (t) => {

    // A process running as the service is the server itself, on a web upgrade, whose helper stops the task only after the server has exited, so the context
    // hands the helper no PIDs. The marker is set for this row alone and the process's own value is restored after it.
    const previous = process.env["PRISMCAST_SERVICE"];

    process.env["PRISMCAST_SERVICE"] = "1";

    try {

      await withTempDir((dir) => {

        initializeDataDir(dir);

        const ctx = createDefaultLifecycleContext();

        // The gate answers before any listing, which the null alone cannot show on a host running no Windows service, where the listing answers null as well. The
        // spy reads it, because the default generator I/O reads fs.existsSync when the listing builds it, and the listing's first step looks for the service file.
        const existsSync = t.mock.method(fs, "existsSync");

        assert.equal(ctx.serviceProcesses(), null, "a process running as the service finds no service to ask");
        assert.ok(existsSync.mock.calls.every((call) => call.arguments[0] !== getServiceFilePath()), "and it never looks for the service file");

        return Promise.resolve();
      });
    } finally {

      if(previous === undefined) {

        delete process.env["PRISMCAST_SERVICE"];
      } else {

        process.env["PRISMCAST_SERVICE"] = previous;
      }
    }
  });
});
