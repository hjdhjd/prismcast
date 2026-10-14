/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * generators.windowsTask.test.ts: Unit tests for createWindowsSchedulerGenerator (the Windows Task Scheduler generator). Pure leaves live in generators.test.ts;
 * getServicePaths and detectStalePaths variants live in generators.paths.test.ts; macOS LaunchAgent lives in generators.launchAgent.test.ts; Linux systemd lives
 * in generators.systemd.test.ts. The register ledger row reads the install's register command by exact equality against the register script's lines written
 * out in this file, and the launcher's ArgumentList line is read by exact equality for an entry point with a space in it.
 */
import { definitionFixture, makeFakeIO } from "./generators.helpers.ts";
import { describe, test } from "node:test";
import { execFileAlwaysSucceeds, firstOf, makeExecFileError, nthOf } from "../testing.helpers.ts";
import assert from "node:assert/strict";
import { getServiceGenerator } from "./generators.ts";

/* The register script's lines, written out here rather than composed from the shared stop-and-poll fragment, so the ledger row reads the command the install
 * runs against a text that does not come from the module composing it.
 */
const REGISTER_SCRIPT_LINES = [
  "param($TaskName, $Launcher)",
  "$existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue",
  "if($existing) {",
  "  Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  "  $deadline = (Get-Date).AddSeconds(30)",
  "  while((Get-Date) -lt $deadline) {",
  "    $state = (Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue).State",
  "    if(($null -eq $state) -or ($state -ne 'Running')) { break }",
  "    Start-Sleep -Milliseconds 250",
  "  }",
  "}",
  "$userId = $env:USERDOMAIN + '\\' + $env:USERNAME",
  "if(-not $env:USERDOMAIN) { $userId = $env:COMPUTERNAME + '\\' + $env:USERNAME }",
  "$taskArg = '-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File \"' + $Launcher + '\"'",
  "$action = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument $taskArg",
  "$trigger = New-ScheduledTaskTrigger -AtLogOn -User $userId",
  "$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Seconds 0) " +
    "-MultipleInstances IgnoreNew -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)",
  "$principal = New-ScheduledTaskPrincipal -UserId $userId -LogonType Interactive -RunLevel Limited",
  "Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null"
];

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

  test("install: the register call runs the register script's lines in order, with the task name and the launcher path as literals", async () => {

    // The ledger row: the register call's whole argv by exact equality against the lines written out above, so a line the composition drops, adds or
    // reorders fails it, as does a flag or a literal out of place.
    const launcherPath = "C:\\ProgramData\\PrismCast\\prismcast-service.ps1";
    const { calls, io } = makeFakeIO({

      execFile: execFileAlwaysSucceeds(),
      platform: "windows",
      serviceFileDirectory: "C:\\ProgramData\\PrismCast",
      serviceFilePath: launcherPath
    });

    await getServiceGenerator(io)?.install(definitionFixture());

    const registerCall = nthOf(calls.filter((c) => (c.method === "execFile") && (c.args[0] === "powershell.exe")), 0, "PowerShell call");

    assert.deepEqual(registerCall.args, [ "powershell.exe", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command",
      "& { " + REGISTER_SCRIPT_LINES.join("\n") + " } 'PrismCast' 'C:\\ProgramData\\PrismCast\\prismcast-service.ps1'" ],
    "the register call is the register script's lines and its literals, exactly");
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

