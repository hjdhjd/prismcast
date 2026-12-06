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
 * The environment rows read the PATH each command the adapter starts receives, the upgrade run's through the shell and the handoff helper's through the
 * detached spawn, each child writing it to a file in the row's temporary directory; a further row reads the handoff's spawn options through a recording spawn
 * the context is built with, so a handoff that stops starting detached fails here. Each row sets this process's PATH for its own span to a folder no Node
 * lives in, so a child's PATH cannot open with the running Node's folder unless the adapter put it there, and the PATH is restored after it. The adapter's
 * upgrade log is read against the paths module's getter, so a context wired to a log elsewhere fails here. The service-process row sets the service marker for
 * its own span and reads the listing answer null without looking for the service file.
 */

import type { SpawnOptions, spawn } from "node:child_process";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getServiceFilePath, getUpgradeLogPath, initializeDataDir } from "../config/paths.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { createDefaultLifecycleContext } from "./lifecycle.context.ts";
import fs from "node:fs";
import path from "node:path";
import { setInterval as ticks } from "node:timers/promises";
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

describe("createDefaultLifecycleContext - the environment its commands start with", () => {

  // The PATH each row's span holds: a folder no Node lives in, which a child's PATH carries after the running Node's folder.
  const stale = path.join(path.sep, "stale-node", "bin");
  const nodeFirst = [ path.dirname(process.execPath), stale ].join(path.delimiter);

  // How long the handoff row waits for its detached child to write the file, and how often it looks. A Node child starts and writes well inside the bound.
  const CHILD_BOUND_MS = 10000;
  const CHILD_POLL_MS = 20;

  let previous: string | undefined;

  beforeEach(() => {

    previous = process.env["PATH"];
    process.env["PATH"] = stale;
  });

  afterEach(() => {

    if(previous === undefined) {

      Reflect.deleteProperty(process.env, "PATH");
    } else {

      process.env["PATH"] = previous;
    }
  });

  test("runs the upgrade command with the running Node's folder first on its PATH and leaves this process's PATH as it was", async (t) => {

    if(process.platform === "win32") {

      t.skip("The row writes the PATH through a POSIX shell, which the Windows shell has no equivalent of.");

      return;
    }

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      const file = path.join(dir, "run-path.txt");

      assert.deepEqual(await createDefaultLifecycleContext().runCommand("echo \"$PATH\" > \"" + file + "\"", {}), { success: true }, "the command ran");
      assert.equal(fs.readFileSync(file, "utf8").trim(), nodeFirst, "its PATH opens with the running Node's folder, then holds this process's PATH");
      assert.equal(process.env["PATH"], stale, "and this process's own PATH is unchanged");
    });
  });

  test("starts the handoff helper detached, its streams ignored and its window hidden, through the spawn the context is built with", async () => {

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      const calls: { command: string; options: SpawnOptions }[] = [];
      const recordingSpawn = (command: string, _args: readonly string[], options: SpawnOptions): { on: () => void; unref: () => void } => {

        calls.push({ command, options });

        return { on: (): void => { /* Nothing fails to start here. */ }, unref: (): void => { /* Nothing holds the event loop here. */ } };
      };

      createDefaultLifecycleContext({ spawnImpl: recordingSpawn as unknown as typeof spawn }).spawnDetached("powershell.exe", [ "-Command", "x" ]);

      assert.deepEqual(calls.map(({ command, options }) => ({ command, detached: options.detached, path: options.env?.["PATH"], stdio: options.stdio,
        windowsHide: options.windowsHide })), [{ command: "powershell.exe", detached: true, path: nodeFirst, stdio: "ignore", windowsHide: true }],
      "one spawn for the helper, detached with its streams ignored and its window hidden, the running Node's folder first on its PATH");
    });
  });

  test("starts the handoff helper with the running Node's folder first on its PATH", async () => {

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      const file = path.join(dir, "handoff-path.txt");

      createDefaultLifecycleContext().spawnDetached(process.execPath,
        [ "--input-type=module", "--eval", "import { writeFileSync } from \"node:fs\"; writeFileSync(process.argv[1], process.env.PATH);", file ]);

      // The child is detached with its streams ignored, so nothing reports its exit: the row reads the file it writes, in short steps up to the bound, and a
      // child that never writes it fails the row when the bound aborts the steps.
      for await(const _tick of ticks(CHILD_POLL_MS, null, { signal: AbortSignal.timeout(CHILD_BOUND_MS) })) {

        const written = fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "";

        if(written !== "") {

          assert.equal(written, nodeFirst, "the helper's PATH opens with the running Node's folder, then holds this process's PATH");

          return;
        }
      }
    });
  });
});

describe("createDefaultLifecycleContext - the upgrade log", () => {

  test("the upgrade log is the paths module's inside the data directory", async () => {

    await withTempDir((dir) => {

      initializeDataDir(dir);

      const ctx = createDefaultLifecycleContext();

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
