/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * relaunch.ts: The helper that starts the Windows service task again once a restart's exit has ended the process, for PrismCast.
 */

import { HELPER_LOG_FUNCTION, TASK_STOP_AND_POLL, WAIT_FOR_PARENT, composePowerShellCommand, indent, powerShellInvocation, spawnDetached } from "./powershell.ts";
import { LOG, isRunningAsService } from "../utils/index.ts";
import { SERVICE_NAME } from "../identity.ts";
import { getRestartLogPath } from "../config/paths.ts";

/* launchd and systemd start PrismCast again whenever its process exits, so a restart on macOS or Linux is an exit and nothing more. Task Scheduler does not: the
 * task restarts only on failure and ignores a start while it runs, and its launcher runs node through Start-Process -Wait, which keeps the launcher, and so the
 * task, running while any descendant of node lives. A restart on Windows under the service therefore spawns a detached helper before the exit drains, and the
 * helper waits for this process to exit, stops the task so the waiting launcher ends, waits for the task to leave its running state, and starts it. Node has
 * already exited when the stop comes, so the stop ends only the launcher. The helper never enables the task: a user's service stop disables it, so the helper
 * reads the task's own enabled flag before it stops anything and again just before it starts, and leaves a disabled task stopped at each read, which keeps that
 * stop standing whether it lands before the helper's stop or during its poll. Outside the service there is nothing to come back through, so a manual run's
 * restart is an exit alone.
 */

/**
 * The PowerShell helper a restart on Windows spawns. Reads its positional parameters in order: the parent process ID, the service task name, and the log path
 * the helper appends its progress to. It waits for the parent to exit and gives up when the parent is hung. Then, when the task exists, it reads the task's
 * enabled flag twice. The first read comes before the stop, so a task already disabled is left stopped and never stopped or polled at all. An enabled task it
 * stops, waits for it to leave Running and logs the state it read; the second read comes after that poll, just before the start, so a task disabled or removed
 * meanwhile is left stopped too. Each read that leaves the task alone logs why. A missing task is logged and left alone. It never enables or disables the task.
 */
export const WINDOWS_RESTART_SCRIPT = [

  "param($ParentPid, $TaskName, $LogPath)",
  ...HELPER_LOG_FUNCTION,
  ...WAIT_FOR_PARENT,
  "if($TaskName) {",
  "  $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue",
  "  if($existing) {",
  "    if(-not $existing.Settings.Enabled) {",
  "      Write-HelperLog ('Task ' + $TaskName + ' is disabled; leaving it stopped.')",
  "      exit 0",
  "    }",
  "    Write-HelperLog ('Stopping task ' + $TaskName + ' so its launcher ends, then starting it.')",
  ...indent(TASK_STOP_AND_POLL, 2),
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
].join("\n");

/**
 * RelaunchDeps is the boundary the relaunch acts through: the platform and the service probe that decide whether a helper is needed, the values the helper is
 * handed, and the spawn that starts it. Every member is a function, so nothing is read until a relaunch asks, and the data directory's getter in particular is
 * never called while the module loads. It is injected as a default parameter so a suite drives the Windows branch on any host with a recording spawn.
 */
export interface RelaunchDeps {

  // Whether the process runs under the service.
  readonly isRunningAsService: () => boolean;

  // The process ID the helper waits on.
  readonly parentPid: () => number;

  // The platform the process runs on.
  readonly platform: () => NodeJS.Platform;

  // The log the helper appends its progress to.
  readonly restartLogPath: () => string;

  // The name of the scheduled task the helper stops and starts.
  readonly serviceTaskName: () => string;

  // Starts the helper detached from this process.
  readonly spawnDetached: (command: string, args: readonly string[]) => void;
}

// The production ports, exported so a suite reads their wiring by identity.
export const defaultRelaunchDeps: RelaunchDeps = {

  isRunningAsService,
  parentPid: (): number => process.pid,
  platform: (): NodeJS.Platform => process.platform,
  restartLogPath: getRestartLogPath,
  serviceTaskName: (): string => SERVICE_NAME,
  spawnDetached
};

/**
 * Spawns the restart helper when the platform's service layer needs one to start PrismCast again: on Windows under the service. On any other platform, or
 * outside the service, it returns at once, because launchd and systemd start the process again on any exit and a manual run has nothing to come back through.
 * The exit sequence calls it after its latch and before its drain, so one exit spawns at most one helper, and the helper is waiting on this process's ID
 * before the process ends.
 * @param deps - The ports the relaunch acts through; defaults to defaultRelaunchDeps, injectable so a suite reads the spawn without starting a process.
 */
export function scheduleRelaunch(deps: RelaunchDeps = defaultRelaunchDeps): void {

  if((deps.platform() !== "win32") || !deps.isRunningAsService()) {

    return;
  }

  const logPath = deps.restartLogPath();
  const command = composePowerShellCommand(WINDOWS_RESTART_SCRIPT, [ String(deps.parentPid()), deps.serviceTaskName(), logPath ]);

  deps.spawnDetached("powershell.exe", powerShellInvocation(command));

  LOG.info("The restart helper will start the service task once this process has exited, logging to %s.", logPath);
}
