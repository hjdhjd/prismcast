/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * powershell.ts: The PowerShell quoting, command composition, detached spawn and Task Scheduler script fragments for PrismCast.
 */
import { LOG, formatError } from "../utils/index.ts";
import { spawn } from "node:child_process";

/* Every PowerShell script PrismCast composes reads its inputs from a param() clause and takes them as single-quoted literals appended after the script block,
 * so a value never reaches a script through interpolation. This module holds that one escape and that one composition, the argument list a detached helper's
 * powershell.exe takes, the detached spawn itself, and the fragments of script text that more than one script runs, so each is written once. A fragment is a
 * list of lines at zero indentation, and a script nests one inside a block through indent(). Its one import from the rest of PrismCast is the logging
 * utilities, whose own imports reach no module that composes from this one, so any module can compose from it without closing a cycle.
 */

/**
 * Wraps a value in a PowerShell single-quoted string literal. A single-quoted string is fully literal: there is no interpolation, no backslash escape, no
 * subshell and no variable expansion inside one, so the single quote itself is the one character with meaning, and it is written as two consecutive single
 * quotes. That one rule is total, which makes this the only escape a value needs on its way into a script. Windows filesystem rules forbid the double-quote
 * character in a path, so a path wrapped in literal double quotes inside one of these literals cannot break out of the double quotes or the literal.
 * @param value - The value to quote.
 * @returns The literal, its surrounding quotes included.
 */
export function powerShellLiteral(value: string): string {

  return "'" + value.replaceAll("'", "''") + "'";
}

/**
 * Composes the command powershell.exe runs through -Command: the script body inside a script block invoked with the call operator, followed by each argument
 * as a single-quoted literal, so PowerShell's own parser binds the arguments to the param() clause the body opens with, in order. Node hands the composed
 * command to powershell.exe as a single argv element, so no shell parses it on the way.
 * @param scriptBody - The script, opening with its param() clause.
 * @param args - The values for the script's parameters, in declaration order.
 * @returns The composed command.
 */
export function composePowerShellCommand(scriptBody: string, args: readonly string[]): string {

  return "& { " + scriptBody + " } " + args.map((value) => powerShellLiteral(value)).join(" ");
}

/* The arguments a detached helper's powershell.exe takes ahead of its command: -NoProfile and -NonInteractive for a clean shell that never waits on input,
 * -ExecutionPolicy Bypass so the machine's interactive-use policy does not gate a script PrismCast composed itself, and -WindowStyle Hidden so no console window
 * appears.
 */
export const POWERSHELL_HIDDEN_FLAGS: readonly string[] = [ "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-WindowStyle", "Hidden" ];

/**
 * Builds the argument list for powershell.exe running a composed command in a hidden window.
 * @param command - The command, as composePowerShellCommand composes it.
 * @returns The hidden-window flags, then -Command, then the command.
 */
export function powerShellInvocation(command: string): string[] {

  return [ ...POWERSHELL_HIDDEN_FLAGS, "-Command", command ];
}

/**
 * Spawns a child that outlives this process: detached from it, with its standard streams ignored so it holds no pipe back to the parent, its console window
 * hidden, and unreferenced so this process's event loop never waits on it. Nothing reads the child's exit, because a helper spawned this way does its work
 * after the parent has gone and reports through a log of its own. A child that fails to start is reported in this process's log.
 * @param command - The executable to run.
 * @param args - Its arguments.
 * @param spawnImpl - The spawn the child starts through; defaults to Node's, injectable so a suite reads the options without starting a process.
 */
export function spawnDetached(command: string, args: readonly string[], spawnImpl: typeof spawn = spawn): void {

  const child = spawnImpl(command, [...args], {

    detached: true,
    stdio: "ignore",
    windowsHide: true
  });

  // A spawn that fails, an executable missing from the path among them, arrives as an error event after this call has returned. Nothing awaits a detached
  // child, so the failure is reported in the log rather than raised as an uncaught exception.
  child.on("error", (error: Error): void => {

    LOG.warn("The PowerShell helper that completes the restart or upgrade could not be started: %s.", formatError(error));
  });

  child.unref();
}

/**
 * Indents script lines so a fragment written at zero indentation nests inside a block.
 * @param lines - The lines to indent.
 * @param depth - The block depth, each level two spaces.
 * @returns Each line prefixed with the depth's indentation.
 */
export function indent(lines: readonly string[], depth: number): string[] {

  const prefix = "  ".repeat(depth);

  return lines.map((line) => prefix + line);
}

/* Defines Write-HelperLog, which appends its message to the file $LogPath names behind a timestamp. The append is best-effort: a write that fails, to a
 * directory that does not exist among them, is swallowed, so a script that cannot log still does its work.
 */
export const HELPER_LOG_FUNCTION: readonly string[] = [
  "function Write-HelperLog($message) {",
  "  $stamp = Get-Date -Format 'yyyy-MM-dd HH:mm:ss'",
  "  try { Add-Content -Path $LogPath -Value ('[' + $stamp + '] ' + $message) -Encoding utf8 -ErrorAction SilentlyContinue } catch {}",
  "}"
];

/* How long a helper waits for its parent to exit, in seconds. It sits well above the exit sequence's worst-case drain and the response's flush delay together,
 * so a parent still running when it lapses is hung rather than slow.
 */
export const PARENT_WAIT_SECONDS = 120;

/* Waits up to PARENT_WAIT_SECONDS for the process $ParentPid names to exit, logging through Write-HelperLog as the wait begins and once it ends. -ErrorAction
 * SilentlyContinue and the catch absorb the error Wait-Process reports for a parent that had already exited when the wait began, and the one it reports when
 * the timeout lapses. A parent still running once the wait ends is hung, and the script logs that it gave up and exits 1 before any later line runs, because
 * a hung parent still holds its port and its task is still running.
 */
export const WAIT_FOR_PARENT: readonly string[] = [
  "Write-HelperLog ('Helper started; waiting for parent PID ' + $ParentPid + ' to exit.')",
  "try { Wait-Process -Id $ParentPid -Timeout " + String(PARENT_WAIT_SECONDS) + " -ErrorAction SilentlyContinue } catch {}",
  "if(Get-Process -Id $ParentPid -ErrorAction SilentlyContinue) {",
  "  Write-HelperLog 'Parent did not exit within " + String(PARENT_WAIT_SECONDS) + " seconds; giving up.'",
  "  exit 1",
  "}",
  "Write-HelperLog 'Parent exited.'"
];

/* Stops the scheduled task $TaskName names and waits for it to leave the Running state, leaving the last state it read in $state. Stop-ScheduledTask begins
 * the stop and returns before the task's process has exited, with no switch to wait and no completion primitive to wait on, so the poll reads the task's state
 * every 250 ms against a 30-second ceiling. A null state, a task unregistered while the poll runs, counts as stopped. The ceiling is a fallback for a process
 * that is stuck, which Task Scheduler's own termination path cleans up later.
 */
export const TASK_STOP_AND_POLL: readonly string[] = [
  "Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  "$deadline = (Get-Date).AddSeconds(30)",
  "while((Get-Date) -lt $deadline) {",
  "  $state = (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue).State",
  "  if(($null -eq $state) -or ($state -ne 'Running')) { break }",
  "  Start-Sleep -Milliseconds 250",
  "}"
];
