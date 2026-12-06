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
 * @param options - How the child starts.
 * @param options.env - The environment the child starts with, this process's unless a caller states one.
 * @param options.spawnImpl - The spawn the child starts through; defaults to Node's, injectable so a suite reads the options without starting a process.
 */
export function spawnDetached(command: string, args: readonly string[], { env = process.env, spawnImpl = spawn }: { readonly env?: NodeJS.ProcessEnv;
  readonly spawnImpl?: typeof spawn; } = {}): void {

  const child = spawnImpl(command, [...args], {

    detached: true,
    env,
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

/* How long a script waits for a PrismCast process to run its exit sequence and exit, in seconds: it bounds every such wait, a helper's on its parent and the
 * graceful stop's on the server it has asked to shut down. It sits well above the exit sequence's worst-case drain and the response's flush delay together, so
 * a process still running when it lapses is hung rather than slow.
 */
export const EXIT_WAIT_SECONDS = 120;

/* Waits up to EXIT_WAIT_SECONDS for the process $ParentPid names to exit, logging through Write-HelperLog as the wait begins and once it ends. -ErrorAction
 * SilentlyContinue and the catch absorb the error Wait-Process reports for a parent that had already exited when the wait began, and the one it reports when
 * the timeout lapses. A parent still running once the wait ends is hung, and the script logs that it gave up and exits 1 before any later line runs, because
 * a hung parent still holds its port and its task is still running.
 */
export const WAIT_FOR_PARENT: readonly string[] = [
  "Write-HelperLog ('Helper started; waiting for parent PID ' + $ParentPid + ' to exit.')",
  "try { Wait-Process -Id $ParentPid -Timeout " + String(EXIT_WAIT_SECONDS) + " -ErrorAction SilentlyContinue } catch {}",
  "if(Get-Process -Id $ParentPid -ErrorAction SilentlyContinue) {",
  "  Write-HelperLog 'Parent did not exit within " + String(EXIT_WAIT_SECONDS) + " seconds; giving up.'",
  "  exit 1",
  "}",
  "Write-HelperLog 'Parent exited.'"
];

/* How long a script waits on Task Scheduler's own stop, in seconds: the ceiling on the poll for the task to leave the Running state, and on the wait for the
 * task's launcher to exit once the poll has ended.
 */
export const TASK_STOP_SECONDS = 30;

/* Stops the scheduled task $TaskName names and waits for it to leave the Running state, leaving the last state it read in $state. Stop-ScheduledTask begins
 * the stop and returns before the task's process has exited, with no switch to wait and no completion primitive to wait on, so the poll reads the task's state
 * every 250 ms against the TASK_STOP_SECONDS ceiling. A null state, a task unregistered while the poll runs, counts as stopped. The ceiling is a fallback for a
 * process that is stuck, which Task Scheduler's own termination path cleans up later.
 */
export const TASK_STOP_AND_POLL: readonly string[] = [
  "Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  "$deadline = (Get-Date).AddSeconds(" + String(TASK_STOP_SECONDS) + ")",
  "while((Get-Date) -lt $deadline) {",
  "  $state = (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue).State",
  "  if(($null -eq $state) -or ($state -ne 'Running')) { break }",
  "  Start-Sleep -Milliseconds 250",
  "}"
];

/* The C# source of PrismCastConsoleBreak, whose Send raises a console break on the console of the process it names, which node's libuv delivers to PrismCast
 * as SIGBREAK. The graceful stop compiles it with Add-Type, the one way a PowerShell script reaches the console API. Send frees any console the script holds,
 * because AttachConsole refuses a caller that already has one, attaches to the server's console and raises the break for every process on it, the script
 * among them. The event is CTRL_BREAK rather than CTRL_C because a process can inherit an attribute that ignores CTRL_C, while a CTRL_BREAK always reaches its
 * handlers. The handler that keeps the break from ending the script is registered after the attach, because attaching resets the handler table to its initial
 * state, and nothing is freed after the send, because a FreeConsole there would reset the table again before the thread the system creates to run the handlers
 * has run. The lines carry no line comment, because the graceful stop joins them into one literal, where a line comment would run to the literal's end.
 */
export const CONSOLE_BREAK_SOURCE: readonly string[] = [
  "using System.Runtime.InteropServices;",
  "public static class PrismCastConsoleBreak {",
  "  private const uint AllConsoleProcesses = 0;",
  "  private const uint CtrlBreakEvent = 1;",
  "  private delegate bool ConsoleCtrlHandler(uint ctrlType);",
  "  [DllImport(\"kernel32.dll\")] private static extern bool AttachConsole(uint processId);",
  "  [DllImport(\"kernel32.dll\")] private static extern bool FreeConsole();",
  "  [DllImport(\"kernel32.dll\")] private static extern bool GenerateConsoleCtrlEvent(uint ctrlEvent, uint processGroupId);",
  "  [DllImport(\"kernel32.dll\")] private static extern bool SetConsoleCtrlHandler(ConsoleCtrlHandler handler, bool add);",
  "  private static readonly ConsoleCtrlHandler IgnoreBreak = ctrlType => true;",
  "  public static bool Send(uint processId) {",
  "    FreeConsole();",
  "    if(!AttachConsole(processId) || !SetConsoleCtrlHandler(IgnoreBreak, true)) { return false; }",
  "    return GenerateConsoleCtrlEvent(CtrlBreakEvent, AllConsoleProcesses);",
  "  }",
  "}"
];

/* Asks the PrismCast server $ServerPid names to shut down, then stops the task: while the server is alive, it compiles CONSOLE_BREAK_SOURCE, sends the server
 * a console break and waits up to EXIT_WAIT_SECONDS for it to exit, then runs TASK_STOP_AND_POLL and waits up to TASK_STOP_SECONDS for the launcher
 * $LauncherPid names to exit. Each PID may be empty, when the Node side found no launcher with a server as its child. The server's parent is read again from the
 * process table just before the send, so a PID reused since the Node side's listing, or a server whose launcher is not the one found, is never sent the break and
 * is left to the task stop alone, and an empty launcher PID never matches. An Add-Type that is refused, under Constrained Language Mode among others, a send that
 * fails and a server still running past the bound each fall through to the task stop alone. The launcher wait is what proves the stop has finished, because the
 * State a disabled task reports need not read Running while its launcher lives, so the poll can end on its first read, and a start that lands on a launcher still
 * running is dropped under the IgnoreNew policy. A script composes this fragment only where a PrismCast server can still be running; a helper whose own server
 * has already exited stops the task through TASK_STOP_AND_POLL alone.
 */
export const GRACEFUL_TASK_STOP: readonly string[] = [
  "if($ServerPid -and (Get-Process -Id $ServerPid -ErrorAction SilentlyContinue)) {",
  "  try {",
  "    Add-Type -TypeDefinition " + powerShellLiteral(CONSOLE_BREAK_SOURCE.join(" ")) + " -ErrorAction Stop",
  "    $serverParent = (Get-CimInstance Win32_Process -Filter ('ProcessId = ' + $ServerPid) -ErrorAction SilentlyContinue).ParentProcessId",
  "    if(($serverParent -eq $LauncherPid) -and [PrismCastConsoleBreak]::Send([uint32]$ServerPid)) {",
  "      try { Wait-Process -Id $ServerPid -Timeout " + String(EXIT_WAIT_SECONDS) + " -ErrorAction SilentlyContinue } catch {}",
  "    }",
  "  } catch {}",
  "}",
  ...TASK_STOP_AND_POLL,
  "if($LauncherPid) {",
  "  try { Wait-Process -Id $LauncherPid -Timeout " + String(TASK_STOP_SECONDS) + " -ErrorAction SilentlyContinue } catch {}",
  "}"
];

/* The stop of a user's intent: disables the task, so neither its restart-on-failure policy nor its logon trigger brings PrismCast back, then stops it through
 * GRACEFUL_TASK_STOP.
 */
export const SERVICE_STOP: readonly string[] = [
  "Disable-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  ...GRACEFUL_TASK_STOP
];
