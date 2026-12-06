/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * relaunch.test.ts: Unit tests for the restart helper. scheduleRelaunch is driven on recording ports: the platform, the service probe, the parent's process ID,
 * the task name and the log path are values a row hands in, and the spawn records what it is handed, so no row starts a process or reaches PowerShell. On
 * Windows under the service one spawn of powershell.exe is read by exact equality against the helper script's lines written out here, the reads of the
 * task's enabled flag among them, and its literals in order, and the INFO line is read with its log path; on macOS and Linux under the service, and on Windows
 * outside it, nothing is spawned or logged. The default ports are read by identity against the functions their modules export, and by value for the ports
 * that read the process, the platform port again with the process reporting Windows, so a port that answers the host's platform outright fails on any host.
 */

import { LOG, isRunningAsService } from "../utils/index.ts";
import { defaultRelaunchDeps, scheduleRelaunch } from "./relaunch.ts";
import { describe, test } from "node:test";
import type { RelaunchDeps } from "./relaunch.ts";
import { SERVICE_NAME } from "../identity.ts";
import assert from "node:assert/strict";
import { getRestartLogPath } from "../config/paths.ts";
import { spawnDetached } from "./powershell.ts";

// The values every row's ports answer with, apart from the platform and the service probe, which a row varies.
const PARENT_PID = 4242;
const LOG_PATH = "C:\\Users\\jp\\.prismcast\\restart.log";

// The INFO line a spawn is announced with.
const SPAWN_LINE = "The restart helper will start the service task once this process has exited, logging to %s.";

/* The restart helper's lines, written out here rather than composed from the shared fragments, so the exact-equality row reads the command the relaunch
 * composes against a text that does not come from the module composing it.
 */
const RESTART_SCRIPT_LINES = [
  "param($ParentPid, $TaskName, $LogPath)",
  "function Write-HelperLog($message) {",
  "  $stamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'",
  "  try { Add-Content -Path $LogPath -Value ('[' + $stamp + '] ' + $message) -Encoding utf8 -ErrorAction SilentlyContinue } catch {}",
  "}",
  "Write-HelperLog ('Helper started; waiting for parent PID ' + $ParentPid + ' to exit.')",
  "try { Wait-Process -Id $ParentPid -Timeout 120 -ErrorAction SilentlyContinue } catch {}",
  "if(Get-Process -Id $ParentPid -ErrorAction SilentlyContinue) {",
  "  Write-HelperLog 'Parent did not exit within 120 seconds; giving up.'",
  "  exit 1",
  "}",
  "Write-HelperLog 'Parent exited.'",
  "if($TaskName) {",
  "  $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue",
  "  if($existing) {",
  "    if(-not $existing.Settings.Enabled) {",
  "      Write-HelperLog ('Task ' + $TaskName + ' is disabled; leaving it stopped.')",
  "      exit 0",
  "    }",
  "    Write-HelperLog ('Stopping task ' + $TaskName + ' so its launcher ends, then starting it.')",
  "    Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  "    $deadline = (Get-Date).AddSeconds(30)",
  "    while((Get-Date) -lt $deadline) {",
  "      $state = (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue).State",
  "      if(($null -eq $state) -or ($state -ne 'Running')) { break }",
  "      Start-Sleep -Milliseconds 250",
  "    }",
  "    Write-HelperLog ('Task state before start: ' + $state + '.')",
  "    $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue",
  "    if(($null -eq $existing) -or (-not $existing.Settings.Enabled)) {",
  "      Write-HelperLog ('Task ' + $TaskName + ' was disabled or removed before the start; leaving it stopped.')",
  "      exit 0",
  "    }",
  "    Start-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  "  } else {",
  "    Write-HelperLog 'No matching scheduled task found; nothing to start.'",
  "  }",
  "}",
  "Write-HelperLog 'Helper finished.'",
  "exit 0"
];

/**
 * What a row hands scheduleRelaunch and reads back: the ports, and each spawn they recorded.
 */
interface RelaunchRig {

  // The ports the row passes to the relaunch.
  readonly deps: RelaunchDeps;

  // Each spawn the ports were handed, in order.
  readonly spawns: { readonly args: readonly string[]; readonly command: string }[];
}

/**
 * Builds ports that answer with the row's platform and service probe and the fixed values above, and a spawn that records what it is handed.
 * @param options - The rig's options.
 * @param options.platform - The platform the ports report.
 * @param options.service - Whether the service probe answers true.
 * @returns The rig a row drives the relaunch through.
 */
function makeRelaunchRig({ platform, service }: { platform: NodeJS.Platform; service: boolean }): RelaunchRig {

  const spawns: { args: readonly string[]; command: string }[] = [];

  return {

    deps: {

      isRunningAsService: (): boolean => service,
      parentPid: (): number => PARENT_PID,
      platform: (): NodeJS.Platform => platform,
      restartLogPath: (): string => LOG_PATH,
      serviceTaskName: (): string => "PrismCast",
      spawnDetached: (command: string, args: readonly string[]): void => {

        spawns.push({ args, command });
      }
    },
    spawns
  };
}

describe("scheduleRelaunch", () => {

  test("on Windows under the service, spawns powershell.exe once with the hidden invocation of the helper's lines and its literals in order", (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const rig = makeRelaunchRig({ platform: "win32", service: true });

    scheduleRelaunch(rig.deps);

    // The exact-equality row: an enabled-flag read before the stop, the stop before the poll, a second read after the poll and before the start, no enable
    // and no disable, and the literals in parameter order.
    assert.deepEqual(rig.spawns, [{

      args: [ "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-WindowStyle", "Hidden", "-Command",
        "& { " + RESTART_SCRIPT_LINES.join("\n") + " } '4242' 'PrismCast' 'C:\\Users\\jp\\.prismcast\\restart.log'" ],
      command: "powershell.exe"
    }], "one spawn of the helper, exactly");
  });

  test("on Windows under the service, announces the spawn with the helper's log path", (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    scheduleRelaunch(makeRelaunchRig({ platform: "win32", service: true }).deps);

    assert.deepEqual(info.mock.calls.map((call) => call.arguments), [[ SPAWN_LINE, LOG_PATH ]], "one INFO line, carrying the log path");
  });

  for(const platform of [ "darwin", "linux" ] as const) {

    test("on " + platform + " under the service, spawns nothing and logs nothing, because the service manager starts the process again", (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const rig = makeRelaunchRig({ platform, service: true });

      scheduleRelaunch(rig.deps);

      assert.deepEqual(rig.spawns, [], "no helper on a platform whose service manager relaunches on any exit");
      assert.equal(info.mock.callCount(), 0, "nothing is announced");
    });
  }

  test("on Windows outside the service, spawns nothing and logs nothing, because there is no task to start", (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const rig = makeRelaunchRig({ platform: "win32", service: false });

    scheduleRelaunch(rig.deps);

    assert.deepEqual(rig.spawns, [], "no helper for a manual run");
    assert.equal(info.mock.callCount(), 0, "nothing is announced");
  });
});

describe("defaultRelaunchDeps", () => {

  test("the default ports are the functions their modules export, and the ports that read the process answer this process's values", () => {

    assert.equal(defaultRelaunchDeps.isRunningAsService, isRunningAsService, "the service probe is the platform utilities' own");
    assert.equal(defaultRelaunchDeps.restartLogPath, getRestartLogPath, "the log path is the paths module's getter, wired by reference");
    assert.equal(defaultRelaunchDeps.spawnDetached, spawnDetached, "the spawn is the PowerShell module's detached spawn");
    assert.equal(defaultRelaunchDeps.parentPid(), process.pid, "the helper waits on this process");
    assert.equal(defaultRelaunchDeps.platform(), process.platform, "the platform is this process's");
    assert.equal(defaultRelaunchDeps.serviceTaskName(), SERVICE_NAME, "the task is the service's own");
  });

  test("the platform port answers the platform the process reports when it is read, Windows among them", () => {

    /* On a macOS or Linux host the row above cannot tell the port from one that answers that host's platform outright, so this row has the process report
     * Windows. The platform is a configurable property of the process, a getter on some builds and a value on others, so the row redefines it as a value and
     * restores the saved descriptor whatever the read does, and no later row reads the redefined platform.
     */
    const saved = Object.getOwnPropertyDescriptor(process, "platform");

    assert.ok(saved, "precondition: the process carries its platform as an own property");

    try {

      Object.defineProperty(process, "platform", { configurable: true, value: "win32" });

      assert.equal(defaultRelaunchDeps.platform(), "win32", "the port answered the platform the process reports");
    } finally {

      Object.defineProperty(process, "platform", saved);
    }
  });
});
