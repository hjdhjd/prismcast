/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * powershell.helpers.ts: The console break's C# source and the graceful task stop's lines, written out once in test code for every ledger that reads a script
 * composing them, so each ledger reads its command against a text that does not come from the module composing it. The graceful stop's Add-Type line is built
 * by concatenation from the written-out source lines joined with spaces inside single quotes, so no line passes the width.
 */

// The console break's C# source, line for line.
export const CONSOLE_BREAK_SOURCE_LINES: readonly string[] = [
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

// The graceful task stop's lines at zero indentation: the break's compile, the parent re-check, the break's send and the server's bounded wait, the task stop
// and its poll, and the launcher's bounded wait.
export const GRACEFUL_TASK_STOP_LINES: readonly string[] = [
  "if($ServerPid -and (Get-Process -Id $ServerPid -ErrorAction SilentlyContinue)) {",
  "  try {",
  "    Add-Type -TypeDefinition '" + CONSOLE_BREAK_SOURCE_LINES.join(" ") + "' -ErrorAction Stop",
  "    $serverParent = (Get-CimInstance Win32_Process -Filter ('ProcessId = ' + $ServerPid) -ErrorAction SilentlyContinue).ParentProcessId",
  "    if(($serverParent -eq $LauncherPid) -and [PrismCastConsoleBreak]::Send([uint32]$ServerPid)) {",
  "      try { Wait-Process -Id $ServerPid -Timeout 120 -ErrorAction SilentlyContinue } catch {}",
  "    }",
  "  } catch {}",
  "}",
  "Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  "$deadline = (Get-Date).AddSeconds(30)",
  "while((Get-Date) -lt $deadline) {",
  "  $state = (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue).State",
  "  if(($null -eq $state) -or ($state -ne 'Running')) { break }",
  "  Start-Sleep -Milliseconds 250",
  "}",
  "if($LauncherPid) {",
  "  try { Wait-Process -Id $LauncherPid -Timeout 30 -ErrorAction SilentlyContinue } catch {}",
  "}"
];
