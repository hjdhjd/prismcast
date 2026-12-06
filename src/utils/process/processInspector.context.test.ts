/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * processInspector.context.test.ts: Tests for the default ProcessInspectorContext adapter. processInspector.context.ts is the ports-and-adapters adapter that
 * reads the OS process table from real runtime I/O - a /proc walk on Linux, `ps` on macOS, PowerShell with Get-CimInstance on Windows - and it owns the
 * per-platform parsers that decode each of those sources into ProcessInfo rows. The parsers carry the algorithmic content and are exercised against
 * representative synthetic fixtures, with no /proc, ps, or PowerShell invoked for them. The factory gets a smoke test that does reach the host's real lister
 * once, because the contract worth asserting is that the platform wiring produces a populated table rather than an empty one.
 */

import { createDefaultProcessInspectorContext, parseLinuxProcCmdline, parseLinuxProcStat, parseMacOsPsOutput,
  parseWindowsProcessJson } from "./processInspector.context.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

describe("createDefaultProcessInspectorContext", () => {

  test("wires enumerate() to the host's real process table", () => {

    // The current process is the one fixture every host is guaranteed to supply: whatever lister the platform branch selected, our own PID is in the table it
    // returns and its command line is the node invocation running this test, so the assertion exercises the platform wiring rather than a shape an empty
    // array would also satisfy.
    const ctx = createDefaultProcessInspectorContext();

    assert.equal(typeof ctx.enumerate, "function", "enumerate is a function");

    const supported = [ "darwin", "linux", "win32" ];
    const table = ctx.enumerate();

    assert.ok(Array.isArray(table), "enumerate() returns an array");

    if(!supported.includes(process.platform)) {

      assert.deepEqual(table, [], "an unsupported platform enumerates an empty table");

      return;
    }

    const self = table.find((row) => row.pid === process.pid);

    assert.notEqual(self, undefined, "the current process appears in the enumerated table");
    assert.equal(typeof self?.commandLine, "string", "the current process carries a command line");
    assert.ok(((self?.commandLine ?? "").length > 0), "the current process's command line is not empty");
  });
});

describe("parseLinuxProcCmdline", () => {

  test("joins NUL-separated argv with single spaces", () => {

    // The on-disk format is "argv[0]\0argv[1]\0argv[2]\0". The parser must reconstruct a single shell-readable string.
    const raw = "/usr/bin/chrome\0--user-data-dir=/home/x/.prismcast\0--no-sandbox\0";

    assert.equal(parseLinuxProcCmdline(raw), "/usr/bin/chrome --user-data-dir=/home/x/.prismcast --no-sandbox");
  });

  test("handles cmdline without a trailing NUL", () => {

    // Some kernels do not append the trailing NUL. The parser must produce the same shape either way.
    assert.equal(parseLinuxProcCmdline("/usr/bin/chrome\0--no-sandbox"), "/usr/bin/chrome --no-sandbox");
  });

  test("returns an empty string for an empty cmdline (kernel threads)", () => {

    // Kernel threads expose an empty cmdline. Callers that filter ProcessInfo[] by command-line content will simply not match such entries.
    assert.equal(parseLinuxProcCmdline(""), "");
  });
});

describe("parseLinuxProcStat", () => {

  test("extracts field 4 (ppid) from a representative /proc/<pid>/stat payload", () => {

    // The comm contains an embedded paren ("(bash") to exercise the last-paren anchor. Field 4 (ppid) is 4242; everything else is filler.
    const raw = "1234 ((bash) S 4242 1 1 0 -1 4194304 0 0 0 0 0 0 0 0 20 0 1 0 5678 0 0 18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0 17 0 0 0 0 0 0 0 0 0 0 0 0 0 0\n";

    assert.equal(parseLinuxProcStat(raw), 4242);
  });

  test("returns null when there is no closing paren", () => {

    assert.equal(parseLinuxProcStat("garbage"), null);
  });

  test("returns null when the ppid field is not a valid integer", () => {

    // The first field after the closing paren is state; the second should be ppid. If the parser saw a non-numeric token there, the record is unusable.
    assert.equal(parseLinuxProcStat("1 (init) S not-a-pid\n"), null);
  });
});

describe("parseMacOsPsOutput", () => {

  test("parses a representative `ps -axww -o pid=,ppid=,command=` payload", () => {

    // The leading whitespace is what real ps emits (column padding for the pid and ppid fields). The parser must tolerate it. Commands with embedded spaces
    // and equals signs (Chrome's --user-data-dir flag) must survive intact.
    const raw =
      "    1     0 /sbin/launchd\n" +
      "  321     1 /usr/sbin/syslogd\n" +
      "12345  4444 /Applications/Google Chrome.app/Contents/MacOS/Google Chrome --user-data-dir=/Users/x/.prismcast/chromedata --no-sandbox\n";

    assert.deepEqual(parseMacOsPsOutput(raw), [

      { commandLine: "/sbin/launchd", pid: 1, ppid: 0 },
      { commandLine: "/usr/sbin/syslogd", pid: 321, ppid: 1 },
      { commandLine: "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome --user-data-dir=/Users/x/.prismcast/chromedata --no-sandbox", pid: 12345,
        ppid: 4444 }
    ]);
  });

  test("silently drops malformed lines (header garbage, blank lines)", () => {

    const raw = "PID PPID COMMAND\n\n  1234   1 /usr/bin/node\n";

    // The header line starts with "PID" which is not numeric; the blank line is empty. Both are dropped, leaving only the numeric row.
    assert.deepEqual(parseMacOsPsOutput(raw), [{ commandLine: "/usr/bin/node", pid: 1234, ppid: 1 }]);
  });
});

describe("parseWindowsProcessJson", () => {

  // A Chrome command line longer than any console is wide, with colons in its drive letters and URLs and its profile under a user name outside ASCII.
  const chromeCommandLine = "\"C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe\" --user-data-dir=\"C:\\Users\\Zoë Ångström\\.prismcast\\chromedata\" " +
    "--remote-debugging-port=0 --no-first-run --no-default-browser-check --autoplay-policy=no-user-gesture-required --window-size=1920,1080 " +
    "--disable-features=Translate,MediaRouter,OptimizationHints --load-extension=\"C:\\Users\\Zoë Ångström\\.prismcast\\extension\" --homepage=about:blank data:,";

  test("reads an array of rows whole, a system process's null command line as empty", () => {

    // ConvertTo-Json -Compress writes every process into one array on one line, in the selection's property order, a system process's CommandLine as null.
    // The Chrome row's command line runs past where a console-width list would wrap it, and the parser reads it whole.
    assert.ok(chromeCommandLine.length > 300, "the fixture's command line runs past 300 characters");

    const raw = "[{\"ProcessId\":4,\"ParentProcessId\":0,\"CommandLine\":null}," +
      "{\"ProcessId\":12345,\"ParentProcessId\":4444,\"CommandLine\":" + JSON.stringify(chromeCommandLine) + "}]\r\n";

    assert.deepEqual(parseWindowsProcessJson(raw), [

      { commandLine: "", pid: 4, ppid: 0 },
      { commandLine: chromeCommandLine, pid: 12345, ppid: 4444 }
    ]);
  });

  test("reads one object as a one-row table, the shape ConvertTo-Json gives a single process", () => {

    assert.deepEqual(parseWindowsProcessJson("{\"ProcessId\":7,\"ParentProcessId\":1,\"CommandLine\":\"foo\"}\r\n"), [{ commandLine: "foo", pid: 7, ppid: 1 }]);
  });

  test("ignores properties it does not read", () => {

    // A record that carries more than the selected properties still reads as the row they give, so an upstream addition to the output keeps the parser working.
    const raw = "[{\"ProcessId\":100,\"Name\":\"node.exe\",\"Path\":\"C:\\\\Program Files\\\\nodejs\\\\node.exe\",\"ParentProcessId\":50,\"CommandLine\":\"node x.js\"}]";

    assert.deepEqual(parseWindowsProcessJson(raw), [{ commandLine: "node x.js", pid: 100, ppid: 50 }]);
  });

  test("drops a record without a ParentProcessId and keeps the rest, an absent command line read as empty", () => {

    // A record is unusable for ownership decisions if we cannot tell who spawned it. Better to skip it than to emit a row with a guessed ppid.
    const raw = "[{\"ProcessId\":50,\"CommandLine\":\"something\"},{\"ProcessId\":51,\"ParentProcessId\":50}]";

    assert.deepEqual(parseWindowsProcessJson(raw), [{ commandLine: "", pid: 51, ppid: 50 }]);
  });

  test("drops a record whose ProcessId is a string and keeps the well-formed one beside it", () => {

    // A PID that is present but not a number is no more trustworthy for an ownership decision than an absent one, so the record gives no row.
    const raw = "[{\"ProcessId\":\"5200\",\"ParentProcessId\":5100,\"CommandLine\":\"node a.js\"}," +
      "{\"ProcessId\":5300,\"ParentProcessId\":5100,\"CommandLine\":\"node b.js\"}]";

    assert.deepEqual(parseWindowsProcessJson(raw), [{ commandLine: "node b.js", pid: 5300, ppid: 5100 }]);
  });

  test("answers an empty table for a payload that is not JSON", () => {

    // An empty payload and a list-shaped text payload each read as no rows rather than as a guess.
    assert.deepEqual(parseWindowsProcessJson(""), []);
    assert.deepEqual(parseWindowsProcessJson("ProcessId       : 4\r\nParentProcessId : 0\r\n"), []);
  });
});
