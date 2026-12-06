/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * powershell.test.ts: Unit tests for the PowerShell module. The quoting rows read a value with no quote, a value whose quote is doubled and an empty value; the
 * composition row reads the script block and the literals after it; the invocation row reads the hidden-window flags, -Command and the command in order; the
 * indent row reads each depth's prefix; and the spawn rows hand the detached spawn a recording stand-in for Node's spawn, reading the options, the environment
 * the child starts with, the unref and the warning a failed start logs, without starting a process. Each fragment row reads the fragment's lines by exact
 * equality against lines written out here or, for the console break's source, the graceful task stop and the service stop, in powershell.helpers.ts, and the
 * exit wait's bound and the task stop's ceiling are each read as their value.
 */

import { CONSOLE_BREAK_SOURCE, EXIT_WAIT_SECONDS, GRACEFUL_TASK_STOP, HELPER_LOG_FUNCTION, POWERSHELL_HIDDEN_FLAGS, SERVICE_STOP, TASK_STOP_AND_POLL,
  TASK_STOP_SECONDS, WAIT_FOR_PARENT, composePowerShellCommand, indent, powerShellInvocation, powerShellLiteral, spawnDetached } from "./powershell.ts";
import { CONSOLE_BREAK_SOURCE_LINES, GRACEFUL_TASK_STOP_LINES } from "./powershell.helpers.ts";
import type { SpawnOptions, spawn } from "node:child_process";
import { describe, test } from "node:test";
import { EventEmitter } from "node:events";
import { LOG } from "../utils/index.ts";
import assert from "node:assert/strict";

describe("powerShellLiteral", () => {

  test("wraps a value with no quote in single quotes", () => {

    assert.equal(powerShellLiteral("C:\\Program Files\\PrismCast"), "'C:\\Program Files\\PrismCast'");
  });

  test("doubles a single quote inside the value", () => {

    assert.equal(powerShellLiteral("it's"), "'it''s'", "the one quote is written as two");
  });

  test("renders an empty value as an empty literal rather than dropping it", () => {

    assert.equal(powerShellLiteral(""), "''");
  });
});

describe("composePowerShellCommand", () => {

  test("wraps the body in a script block invoked with the call operator and appends each argument as a literal, in order", () => {

    assert.equal(composePowerShellCommand("param($First, $Second)\nWrite-Output $First", [ "one", "it's" ]),
      "& { param($First, $Second)\nWrite-Output $First } 'one' 'it''s'");
  });
});

describe("powerShellInvocation", () => {

  test("passes the hidden-window flags, then -Command, then the command", () => {

    const argv = powerShellInvocation("& { param($A) } 'a'");

    assert.deepEqual(argv, [ "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-WindowStyle", "Hidden", "-Command", "& { param($A) } 'a'" ]);
    assert.equal(argv.length, 8, "the flags, -Command and the command, and nothing else");
    assert.deepEqual(POWERSHELL_HIDDEN_FLAGS, argv.slice(0, 6), "the flags ahead of -Command are the exported list");
  });
});

describe("indent", () => {

  test("prefixes each line with two spaces per level and leaves the lines untouched at depth zero", () => {

    assert.deepEqual(indent([ "if($a) {", "  $b", "}" ], 2), [ "    if($a) {", "      $b", "    }" ]);
    assert.deepEqual(indent([ "a", "b" ], 0), [ "a", "b" ]);
  });
});

describe("spawnDetached", () => {

  // One call the recording spawn below was handed.
  interface SpawnCall {

    readonly args: readonly string[];
    readonly command: string;
    readonly options: SpawnOptions;
  }

  // A recording stand-in for Node's spawn: it records each call and returns a child whose unref is counted, so no process starts.
  function makeRecordingSpawn(): { calls: SpawnCall[]; spawnImpl: typeof spawn; unrefs: () => number } {

    const calls: SpawnCall[] = [];

    let unrefs = 0;

    const recordingSpawn = (command: string, args: readonly string[], options: SpawnOptions): { on: () => void; unref: () => void } => {

      calls.push({ args, command, options });

      return {

        on: (): void => { /* The error row reads the listener. */ },
        unref: (): void => {

          unrefs++;
        }
      };
    };

    return { calls, spawnImpl: recordingSpawn as unknown as typeof spawn, unrefs: (): number => unrefs };
  }

  test("starts the child detached, with this process's environment, its streams ignored and its window hidden, and unreferences it", () => {

    const recording = makeRecordingSpawn();

    spawnDetached("powershell.exe", [ "-Command", "x" ], { spawnImpl: recording.spawnImpl });

    assert.deepEqual(recording.calls, [{ args: [ "-Command", "x" ], command: "powershell.exe",
      options: { detached: true, env: process.env, stdio: "ignore", windowsHide: true } }], "one spawn with the command, its arguments and the detached options");
    assert.equal(recording.calls[0]?.options.env, process.env, "the environment is this process's own when the caller states none");
    assert.equal(recording.unrefs(), 1, "the child was unreferenced once");
  });

  test("starts the child with the environment the caller states", () => {

    const recording = makeRecordingSpawn();
    const env = { Path: "C:\\nodejs" };

    spawnDetached("powershell.exe", [ "-Command", "x" ], { env, spawnImpl: recording.spawnImpl });

    assert.equal(recording.calls[0]?.options.env, env, "the spawn receives the stated environment itself");
  });

  test("logs a child that fails to start as one warning carrying the error, rather than raising it", (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // The stand-in's child is an event emitter, so the row emits the failure after the call returns, as Node's spawn does for an executable it cannot find. An
    // error event with no listener throws from the emit, so a spawn that attached none fails this row.
    const child = Object.assign(new EventEmitter(), { unref: (): void => { /* Nothing holds the loop. */ } });

    spawnDetached("powershell.exe", [ "-Command", "x" ], { spawnImpl: ((): EventEmitter => child) as unknown as typeof spawn });
    child.emit("error", new Error("spawn powershell.exe ENOENT"));

    assert.deepEqual(warn.mock.calls.map((call) => call.arguments),
      [[ "The PowerShell helper that completes the restart or upgrade could not be started: %s.", "spawn powershell.exe ENOENT" ]],
      "one warning, with the spawn's error in the sentence");
  });
});

describe("the script fragments", () => {

  test("HELPER_LOG_FUNCTION defines Write-HelperLog over $LogPath", () => {

    assert.deepEqual(HELPER_LOG_FUNCTION, [
      "function Write-HelperLog($message) {",
      "  $stamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'",
      "  try { Add-Content -Path $LogPath -Value ('[' + $stamp + '] ' + $message) -Encoding utf8 -ErrorAction SilentlyContinue } catch {}",
      "}"
    ]);
  });

  test("WAIT_FOR_PARENT logs around a bounded wait on $ParentPid and gives up with exit 1 when the parent is still running", () => {

    assert.deepEqual(WAIT_FOR_PARENT, [
      "Write-HelperLog ('Helper started; waiting for parent PID ' + $ParentPid + ' to exit.')",
      "try { Wait-Process -Id $ParentPid -Timeout 120 -ErrorAction SilentlyContinue } catch {}",
      "if(Get-Process -Id $ParentPid -ErrorAction SilentlyContinue) {",
      "  Write-HelperLog 'Parent did not exit within 120 seconds; giving up.'",
      "  exit 1",
      "}",
      "Write-HelperLog 'Parent exited.'"
    ]);
  });

  test("the exit wait's bound is 120 seconds", () => {

    assert.equal(EXIT_WAIT_SECONDS, 120);
  });

  test("the task stop's ceiling is 30 seconds", () => {

    assert.equal(TASK_STOP_SECONDS, 30);
  });

  test("TASK_STOP_AND_POLL stops the task and polls until it leaves Running", () => {

    assert.deepEqual(TASK_STOP_AND_POLL, [
      "Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
      "$deadline = (Get-Date).AddSeconds(30)",
      "while((Get-Date) -lt $deadline) {",
      "  $state = (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue).State",
      "  if(($null -eq $state) -or ($state -ne 'Running')) { break }",
      "  Start-Sleep -Milliseconds 250",
      "}"
    ]);
  });

  test("CONSOLE_BREAK_SOURCE attaches to the server's console, registers its own handler after the attach and raises CTRL_BREAK for every process on it", () => {

    // Exact equality holds the steps the script's survival rests on: the handler registered after AttachConsole, which resets the handler table, nothing freed
    // after the send, and the CTRL_BREAK event rather than CTRL_C.
    assert.deepEqual(CONSOLE_BREAK_SOURCE, CONSOLE_BREAK_SOURCE_LINES);
  });

  test("GRACEFUL_TASK_STOP breaks a live server and waits for it, stops and polls the task, and waits for the launcher, each wait bounded", () => {

    assert.deepEqual(GRACEFUL_TASK_STOP, GRACEFUL_TASK_STOP_LINES);
  });

  test("SERVICE_STOP disables the task ahead of the graceful stop", () => {

    assert.deepEqual(SERVICE_STOP, [ "Disable-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null", ...GRACEFUL_TASK_STOP_LINES ]);
  });
});
