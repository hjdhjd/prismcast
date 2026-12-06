/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * generators.windowsTask.test.ts: Unit tests for createWindowsSchedulerGenerator (the Windows Task Scheduler generator). Pure leaves live in generators.test.ts;
 * readInstalledService and detectStalePaths variants live in generators.paths.test.ts; macOS LaunchAgent lives in generators.launchAgent.test.ts; Linux systemd lives
 * in generators.systemd.test.ts. The register, stop and uninstall ledger rows read each command by exact equality against the script's lines written out in
 * this file and in powershell.helpers.ts, the stop and uninstall rows once with a running service's PIDs and once with empty literals; the matcher rows read
 * findWindowsServiceProcesses over process tables written out here; an install row reads, in the fake's call log, the installed launcher's read ahead of the
 * new launcher's write; and the launcher's ArgumentList line is read by exact equality for an entry point with a space in it.
 */

import { definitionFixture, makeFakeIO } from "./generators.helpers.ts";
import { describe, test } from "node:test";
import { execFileAlwaysSucceeds, firstOf, makeExecFileError, nthOf } from "../testing.helpers.ts";
import { findWindowsServiceProcesses, getServiceGenerator } from "./generators.ts";
import type { FakeIOHarness } from "./generators.helpers.ts";
import { GRACEFUL_TASK_STOP_LINES } from "./powershell.helpers.ts";
import type { ProcessInfo } from "../utils/index.ts";
import assert from "node:assert/strict";

// The installed launcher and the entry point its metadata records, with a launcher text carrying the metadata lines the matcher reads the entry point from.
const LAUNCHER_PATH = "C:\\Users\\test\\.prismcast\\prismcast-service.ps1";
const ENTRY_POINT = "C:\\Users\\test\\AppData\\Roaming\\npm\\node_modules\\prismcast\\dist\\index.js";
const LAUNCHER_TEXT = "\uFEFF# PrismCast service launcher.\r\n# node: C:\\Program Files\\nodejs\\node.exe\r\n# entry: " + ENTRY_POINT + "\r\n";

/* A running service as the process table shows it: the launcher Task Scheduler started, the launcher's console host and the node it started. The console host
 * is the launcher's child ahead of node, so a matcher that took the launcher's first child would answer it.
 */
const LAUNCHER_ROW: ProcessInfo = {

  commandLine: "powershell.exe -NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File \"" + LAUNCHER_PATH + "\"",
  pid: 5100,
  ppid: 900
};
const CONSOLE_HOST_ROW: ProcessInfo = { commandLine: "\\??\\C:\\Windows\\system32\\conhost.exe 0xffffffff -ForceV1", pid: 5101, ppid: 5100 };
const SERVER_ROW: ProcessInfo = { commandLine: "\"C:\\Program Files\\nodejs\\node.exe\" \"" + ENTRY_POINT + "\"", pid: 5200, ppid: 5100 };
const SERVICE_TABLE: readonly ProcessInfo[] = [ LAUNCHER_ROW, CONSOLE_HOST_ROW, SERVER_ROW ];

// The argv each PowerShell invocation opens with, ahead of its composed command.
const POWERSHELL_PREFIX = [ "powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command" ];

/**
 * Builds a Windows fake whose service file is the launcher above, on disk with its metadata, and whose process table is the one handed in.
 * @param processes - The process table the fake's listing answers.
 * @returns The fake IO harness.
 */
function makeServiceIO(processes: readonly ProcessInfo[]): FakeIOHarness {

  return makeFakeIO({

    execFile: execFileAlwaysSucceeds(),
    existing: { [LAUNCHER_PATH]: true },
    files: { [LAUNCHER_PATH]: LAUNCHER_TEXT },
    platform: "windows",
    processes,
    serviceFileDirectory: "C:\\Users\\test\\.prismcast",
    serviceFilePath: LAUNCHER_PATH
  });
}

/* The register, stop and unregister scripts' lines, written out here and in powershell.helpers.ts rather than composed from the module's fragments, so each
 * ledger row reads the command a generator runs against a text that does not come from the module composing it.
 */
const REGISTER_SCRIPT_LINES = [
  "param($TaskName, $Launcher, $ServerPid, $LauncherPid)",
  "$existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue",
  "if($existing) {",
  ...GRACEFUL_TASK_STOP_LINES.map((line) => "  " + line),
  "}",
  "$userId = $env:USERDOMAIN + '\\' + $env:USERNAME",
  "if(-not $env:USERDOMAIN) { $userId = $env:COMPUTERNAME + '\\' + $env:USERNAME }",
  "$taskArg = '-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File \"' + $Launcher + '\"'",
  "$action = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument $taskArg",
  "$trigger = New-ScheduledTaskTrigger -AtLogOn -User $userId",
  "$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Seconds 0) " +
    "-MultipleInstances IgnoreNew -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) -Priority 4",
  "$principal = New-ScheduledTaskPrincipal -UserId $userId -LogonType Interactive -RunLevel Limited",
  "Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null"
];
const STOP_SCRIPT_LINES = [
  "param($TaskName, $ServerPid, $LauncherPid)",
  "Disable-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  ...GRACEFUL_TASK_STOP_LINES
];
const UNREGISTER_SCRIPT_LINES = [
  "param($TaskName, $ServerPid, $LauncherPid)",
  "Disable-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  ...GRACEFUL_TASK_STOP_LINES,
  "Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue | Out-Null"
];

describe("findWindowsServiceProcesses", () => {

  test("finds the launcher's node child in a table holding the launcher, its console host and node", () => {

    const { io } = makeServiceIO(SERVICE_TABLE);

    assert.deepEqual(findWindowsServiceProcesses(io), { launcherPid: 5100, serverPid: 5200 }, "the launcher and its node, never the console host");
  });

  test("matches the launcher path and the entry point when the process table spells them in another case", () => {

    // Windows compares paths without regard to case, so a command line that spells a path in another case still names it.
    const { io } = makeServiceIO([
      { ...LAUNCHER_ROW, commandLine: LAUNCHER_ROW.commandLine.toUpperCase() },
      CONSOLE_HOST_ROW,
      { ...SERVER_ROW, commandLine: SERVER_ROW.commandLine.toUpperCase() }
    ]);

    assert.deepEqual(findWindowsServiceProcesses(io), { launcherPid: 5100, serverPid: 5200 });
  });

  test("passes over a stray process naming the launcher path to the launcher with the node", () => {

    // An editor holding the launcher file open names its path and has no node child, so the matcher moves on to the next process naming the path.
    const editor: ProcessInfo = { commandLine: "notepad.exe " + LAUNCHER_PATH, pid: 4000, ppid: 900 };
    const { io } = makeServiceIO([ editor, ...SERVICE_TABLE ]);

    assert.deepEqual(findWindowsServiceProcesses(io), { launcherPid: 5100, serverPid: 5200 });
  });

  test("answers null when no process names the launcher", () => {

    const { io } = makeServiceIO([ CONSOLE_HOST_ROW, { ...SERVER_ROW, ppid: 900 } ]);

    assert.equal(findWindowsServiceProcesses(io), null);
  });

  test("answers null when the launcher's children name another entry point", () => {

    const otherNode: ProcessInfo = { ...SERVER_ROW, commandLine: "\"C:\\Program Files\\nodejs\\node.exe\" \"C:\\Users\\test\\prismcast-dev\\dist\\index.js\"" };
    const { io } = makeServiceIO([ LAUNCHER_ROW, CONSOLE_HOST_ROW, otherNode ]);

    assert.equal(findWindowsServiceProcesses(io), null);
  });

  test("answers null when there is no launcher file, without listing the process table", () => {

    const { calls, io } = makeFakeIO({

      platform: "windows",
      processes: SERVICE_TABLE,
      serviceFileDirectory: "C:\\Users\\test\\.prismcast",
      serviceFilePath: LAUNCHER_PATH
    });

    assert.equal(findWindowsServiceProcesses(io), null);
    assert.equal(calls.filter((c) => c.method === "listProcesses").length, 0, "no service file, so no listing");
  });
});

describe("createWindowsSchedulerGenerator (via getServiceGenerator on windows)", () => {

  test("install: writes the launcher .ps1 with BOM, registers the task, and starts it", async () => {

    const launcherPath = "C:\\ProgramData\\PrismCast\\prismcast-service.ps1";
    const { calls, io, writes } = makeFakeIO({

      // PowerShell invocations during install carry full script bodies whose exact text depends on runtime data; keying them in a record would be brittle. The
      // wildcard execFile lets every powershell.exe call succeed uniformly while makeFakeIO records the call for sequence assertions below.
      execFile: execFileAlwaysSucceeds(),
      platform: "windows",
      serviceFileDirectory: "C:\\ProgramData\\PrismCast",
      serviceFilePath: launcherPath
    });

    await getServiceGenerator(io)?.install(definitionFixture());

    // Verify the launcher was written with a BOM and contains the metadata comments + Start-Process invocation.
    assert.equal(writes.length, 1);

    const launcherWrite = firstOf(writes, "launcher write");

    assert.equal(launcherWrite.path, launcherPath);
    assert.equal(launcherWrite.content.charCodeAt(0), 0xFEFF, "launcher starts with UTF-8 BOM");
    assert.match(launcherWrite.content, /^# node: \/usr\/local\/bin\/node$/m);
    assert.match(launcherWrite.content, /^# entry: \/usr\/local\/lib\/prismcast\/dist\/index\.js$/m);
    assert.match(launcherWrite.content, /Start-Process @startArgs/);

    // Verify two PowerShell invocations: register, then start. (The legacy artifact removal happens via rm, not execFile.)
    const psCalls = calls.filter((c) => (c.method === "execFile") && (c.args[0] === "powershell.exe"));

    assert.equal(psCalls.length, 2);

    const registerCall = nthOf(psCalls, 0, "PowerShell call");
    const startCall = nthOf(psCalls, 1, "PowerShell call");

    // The full command string is the last argv element; it should reference Register-ScheduledTask in the first call.
    assert.match(String(registerCall.args.at(-1)), /Register-ScheduledTask/);
    assert.match(String(startCall.args.at(-1)), /Start-ScheduledTask/);
  });

  test("install: the register call runs the register script's lines in order, with the task name, the launcher path and empty PIDs as literals", async () => {

    // The ledger row: the register call's whole argv by exact equality against the lines written out above, so a line the composition drops, adds or
    // reorders fails it, as does a flag or a literal out of place. A first install has no launcher on disk, so no service is found and the PIDs are empty.
    const launcherPath = "C:\\ProgramData\\PrismCast\\prismcast-service.ps1";
    const { calls, io } = makeFakeIO({

      execFile: execFileAlwaysSucceeds(),
      platform: "windows",
      serviceFileDirectory: "C:\\ProgramData\\PrismCast",
      serviceFilePath: launcherPath
    });

    await getServiceGenerator(io)?.install(definitionFixture());

    const registerCall = nthOf(calls.filter((c) => (c.method === "execFile") && (c.args[0] === "powershell.exe")), 0, "PowerShell call");

    assert.deepEqual(registerCall.args, [ ...POWERSHELL_PREFIX,
      "& { " + REGISTER_SCRIPT_LINES.join("\n") + " } 'PrismCast' 'C:\\ProgramData\\PrismCast\\prismcast-service.ps1' '' ''" ],
    "the register call is the register script's lines and its literals, exactly");
  });

  test("install: reads the installed launcher for the running service ahead of writing the new one, and passes the service's PIDs", async () => {

    // The running node is matched by the entry point the installed launcher records, so the read must come before the write that replaces that record. The
    // fake's write leaves its file map alone, so the order in the call log is what this row reads.
    const { calls, io } = makeServiceIO(SERVICE_TABLE);

    await getServiceGenerator(io)?.install(definitionFixture());

    const launcherRead = calls.findIndex((c) => (c.method === "readFileSync") && (c.args[0] === LAUNCHER_PATH));
    const launcherWrite = calls.findIndex((c) => (c.method === "writeFile") && (c.args[0] === LAUNCHER_PATH));
    const registerCall = nthOf(calls.filter((c) => (c.method === "execFile") && (c.args[0] === "powershell.exe")), 0, "PowerShell call");

    assert.ok((launcherRead !== -1) && (launcherWrite !== -1), "the install read the launcher and wrote it");
    assert.ok(launcherRead < launcherWrite, "the installed launcher was read before the new one was written");
    assert.ok(String(registerCall.args.at(-1)).endsWith(" } 'PrismCast' '" + LAUNCHER_PATH + "' '5200' '5100'"),
      "the register call carries the server's and the launcher's PIDs after the launcher path");
  });

  test("stop: the stop call runs the stop script's lines in order, with the task name and the running service's PIDs as literals", async () => {

    // The ledger row for a running service: the disable, then the break, the waits and the task stop, with the server's PID ahead of the launcher's.
    const { calls, io } = makeServiceIO(SERVICE_TABLE);

    await getServiceGenerator(io)?.stop();

    const psCalls = calls.filter((c) => (c.method === "execFile") && (c.args[0] === "powershell.exe"));

    assert.equal(psCalls.length, 1, "the stop is one PowerShell run");
    assert.deepEqual(nthOf(psCalls, 0, "PowerShell call").args, [ ...POWERSHELL_PREFIX, "& { " + STOP_SCRIPT_LINES.join("\n") + " } 'PrismCast' '5200' '5100'" ],
      "the stop call is the stop script's lines and its literals, exactly");
  });

  test("stop: with no running service in the process table, the PIDs are empty literals", async () => {

    const { calls, io } = makeServiceIO([]);

    await getServiceGenerator(io)?.stop();

    const stopCall = nthOf(calls.filter((c) => (c.method === "execFile") && (c.args[0] === "powershell.exe")), 0, "PowerShell call");

    assert.deepEqual(stopCall.args, [ ...POWERSHELL_PREFIX, "& { " + STOP_SCRIPT_LINES.join("\n") + " } 'PrismCast' '' ''" ],
      "the stop call is the stop script's lines with empty PIDs, exactly");
  });

  test("uninstall: the unregister call stops the service through the stop script's lines before it unregisters, with the running service's PIDs", async () => {

    // The ledger row for a running service: the uninstall stops PrismCast the way the stop does, as the launchd and systemd uninstalls stop theirs, and only
    // then unregisters the task.
    const { calls, io } = makeServiceIO(SERVICE_TABLE);

    await getServiceGenerator(io)?.uninstall();

    const psCalls = calls.filter((c) => (c.method === "execFile") && (c.args[0] === "powershell.exe"));

    assert.equal(psCalls.length, 1, "the uninstall is one PowerShell run");
    assert.deepEqual(nthOf(psCalls, 0, "PowerShell call").args,
      [ ...POWERSHELL_PREFIX, "& { " + UNREGISTER_SCRIPT_LINES.join("\n") + " } 'PrismCast' '5200' '5100'" ],
      "the unregister call is the unregister script's lines and its literals, exactly");
  });

  test("uninstall: with no running service in the process table, the PIDs are empty literals", async () => {

    const { calls, io } = makeServiceIO([]);

    await getServiceGenerator(io)?.uninstall();

    const unregisterCall = nthOf(calls.filter((c) => (c.method === "execFile") && (c.args[0] === "powershell.exe")), 0, "PowerShell call");

    assert.deepEqual(unregisterCall.args, [ ...POWERSHELL_PREFIX, "& { " + UNREGISTER_SCRIPT_LINES.join("\n") + " } 'PrismCast' '' ''" ],
      "the unregister call is the unregister script's lines with empty PIDs, exactly");
  });

  test("install: the launcher's ArgumentList double-quotes the entry point inside its single-quoted literal, so a path with a space stays one argument", async () => {

    // The inner double quotes are what keep an entry point with a space in it one argument on node's command line, and Windows forbids a double quote in a
    // path, so the wrapping is always well-formed. The launcher joins its lines with CRLF, so the row splits on that.
    const { io, writes } = makeFakeIO({

      execFile: execFileAlwaysSucceeds(),
      platform: "windows",
      serviceFileDirectory: "C:\\ProgramData\\PrismCast",
      serviceFilePath: "C:\\ProgramData\\PrismCast\\prismcast-service.ps1"
    });

    await getServiceGenerator(io)?.install(definitionFixture({ entryPoint: "C:\\Program Files\\PrismCast\\dist\\index.js" }));

    const lines = firstOf(writes, "launcher write").content.split("\r\n");

    assert.deepEqual(lines.filter((line) => line.startsWith("  ArgumentList = ")), ["  ArgumentList = '\"C:\\Program Files\\PrismCast\\dist\\index.js\"'"],
      "the launcher carries one ArgumentList line, the entry point double-quoted inside the single-quoted literal");
  });

  test("isInstalled: returns true when the IS_INSTALLED PowerShell script exits 0", async () => {

    const { io } = makeFakeIO({ execFile: execFileAlwaysSucceeds(), platform: "windows" });

    assert.equal(await getServiceGenerator(io)?.isInstalled(), true);
  });

  test("isInstalled: returns false when the IS_INSTALLED PowerShell script throws (non-zero exit)", async () => {

    // The wildcard execFile here always throws an Error in the shape promisified execFile produces on a non-zero exit (utf8 strings for stdout/stderr).
    const { io } = makeFakeIO({

      execFile: async (): Promise<{ stderr: string; stdout: string }> => {

        throw makeExecFileError("fake-throw", "", "");
      },
      platform: "windows"
    });

    assert.equal(await getServiceGenerator(io)?.isInstalled(), false);
  });

  test("isRunning: returns true when the IS_RUNNING script exits 0", async () => {

    const { io } = makeFakeIO({ execFile: execFileAlwaysSucceeds(), platform: "windows" });

    assert.equal(await getServiceGenerator(io)?.isRunning(), true);
  });
});
