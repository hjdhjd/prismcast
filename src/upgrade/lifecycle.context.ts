/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * lifecycle.context.ts: The default adapter that produces an UpgradeLifecycleContext from real runtime I/O. The strategies in lifecycle.ts are pure functions
 * over the context; this file is the only place in the upgrade-lifecycle module that spawns a process, lists the running service's processes, reads the
 * upgrade log's path, or reads process.pid / process.platform. lifecycle.test.ts drives the strategies through UpgradeLifecycleContext literals, and
 * lifecycle.context.test.ts covers this adapter.
 */

import type { UpgradeLifecycleContext, UpgradeRunResult } from "./lifecycle.ts";
import { getNodeFirstEnvironment, isRunningAsService } from "../utils/platform.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import { SERVICE_NAME } from "../identity.ts";
import type { ServiceProcesses } from "../service/generators.ts";
import { findWindowsServiceProcesses } from "../service/generators.ts";
import { getUpgradeLogPath } from "../config/paths.ts";
import { spawn } from "node:child_process";
import { spawnDetached } from "../service/powershell.ts";
import { systemClock } from "homebridge-plugin-utils";

/**
 * Options the caller uses to shape the context it gets back. The only knob is the command deadline, because that is the one policy the two callers disagree
 * about: the CLI runs unbounded with a user watching the terminal, while the web UI bounds the command so a stalled install cannot hold an HTTP request open
 * indefinitely.
 */
export interface LifecycleContextOptions {

  // The clock the in-process command deadline arms on. Omitted takes the system clock, whose timer is the platform's.
  readonly clock?: Clock;

  // The deadline, in milliseconds, applied to the in-process upgrade command. Omitted runs the command unbounded.
  readonly commandTimeoutMs?: number;

  // The spawn the Windows handoff helper starts through. Omitted takes Node's, which the PowerShell module's detached spawn defaults to.
  readonly spawnImpl?: typeof spawn;
}

/**
 * Runs a shell command to completion, inheriting the caller's stdio so npm and brew output flows live, and resolves with nothing but the success verdict.
 *
 * The command arrives as a shell-style line ("npm install -g prismcast@latest", "brew update && brew upgrade prismcast"), so it runs through the platform shell
 * rather than being split into an argv. Inheriting stdio is why this uses spawn rather than a promisified exec: exec captures output into buffers it hands back
 * at the end, which would hide a long install's progress from the user entirely.
 *
 * The command starts with the running Node's folder first on its PATH, through getNodeFirstEnvironment() in utils/platform.ts, so the npm it runs is this
 * Node's own even where a service's saved PATH names another Node's folder first.
 *
 * The optional deadline kills a command that stops making progress. SIGTERM gives the package manager a chance to unwind; the exit that follows carries a signal
 * rather than a zero code, so the killed command reports failure through the normal path with no special case.
 *
 * @param cmd - The shell command line to run.
 * @param options.cwd - The working directory for the command, when the install method has one.
 * @param options.timeoutMs - The deadline in milliseconds, or undefined to run unbounded.
 * @param clock - The clock the deadline arms on.
 * @returns Promise resolving to the run outcome.
 */
async function runShellCommand(cmd: string, options: { readonly cwd?: string; readonly timeoutMs?: number }, clock: Clock): Promise<UpgradeRunResult> {

  const { promise, resolve } = Promise.withResolvers<UpgradeRunResult>();
  const child = spawn(cmd, { cwd: options.cwd, env: getNodeFirstEnvironment(), shell: true, stdio: "inherit" });
  const deadline = (options.timeoutMs === undefined) ? undefined : clock.schedule(() => { child.kill("SIGTERM"); }, options.timeoutMs);

  // Both terminal events route through one settle so the deadline timer is always cleared, whichever way the command ends. A second call is harmless: the first
  // resolution wins and the rest are dropped by the promise itself.
  const settle = (success: boolean): void => {

    deadline?.[Symbol.dispose]();
    resolve({ success });
  };

  // A spawn error (no shell, permission denied) is a failed upgrade like any other. The user sees the package manager's own diagnostics on the inherited stdio,
  // so the outcome carries only the verdict.
  child.on("error", () => { settle(false); });
  child.on("exit", (code) => { settle(code === 0); });

  return promise;
}

/**
 * Builds the default UpgradeLifecycleContext from real runtime I/O.
 *
 * runCommand inherits the user's terminal so npm/brew output flows live; it captures only the exit outcome, not the captured stdio. spawnDetached starts its
 * child through the detached spawn in service/powershell.ts, whose doc states the options that let the child outlive the parent, with the environment runCommand
 * gives its command, so the npm the helper runs is the running Node's own as well. The Windows handoff strategy is the sole caller; on POSIX the strategy never
 * invokes it.
 *
 * serviceTaskName resolves to the documented PrismCast service identifier when running on Windows. It is the empty string on other platforms because the field
 * is only consumed by the Windows handoff helper. We always send the identifier (rather than gating on isRunningAsService) because the helper itself probes
 * Get-ScheduledTask for the running task and skips the stop/start steps cleanly when none is registered...the user may be running a global npm install of
 * prismcast on Windows without having registered a service yet, and the upgrade flow must still work.
 *
 * serviceProcesses is findWindowsServiceProcesses() from service/generators.ts, the running service's server and launcher read from the process table, except in
 * a process running as the service, where it answers null. That process is the server itself, on a web upgrade, whose helper stops the task only after the
 * server has exited, so it asks nobody and never blocks the server on a process listing.
 *
 * upgradeLogPath is getUpgradeLogPath(), `upgrade.log` inside the PrismCast data directory. The helper appends timestamped lines and the upgrade command's
 * captured stdout to this file; the user is told its location in the "handed-off" UpgradeStep so they can tail or read it.
 *
 * @param options - Caller policy for the context; today only the in-process command deadline.
 * @returns An UpgradeLifecycleContext populated from the live process.
 */
export function createDefaultLifecycleContext(options: LifecycleContextOptions = {}): UpgradeLifecycleContext {

  const clock = options.clock ?? systemClock;

  return {

    commandTimeoutMs: options.commandTimeoutMs,
    parentPid: process.pid,
    platform: process.platform,

    // The port's runCommand takes the command and its options only, so the clock is closed over here rather than added to a type the strategies would have to
    // carry through every call.
    runCommand: async (cmd, commandOptions) => runShellCommand(cmd, commandOptions, clock),
    serviceProcesses: (): Nullable<ServiceProcesses> => (isRunningAsService() ? null : findWindowsServiceProcesses()),
    serviceTaskName: (process.platform === "win32") ? SERVICE_NAME : "",
    spawnDetached: (command, args): void => { spawnDetached(command, args, { env: getNodeFirstEnvironment(), spawnImpl: options.spawnImpl }); },
    upgradeLogPath: getUpgradeLogPath()
  };
}
