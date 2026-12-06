/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * chromeProcesses.test.ts: Unit tests for browser/chrome/chromeProcesses.ts, Chrome's processes on PrismCast's profile. The production teardown port's
 * signal ladder runs here over a child process double on a virtual clock. The unit tests here cover:
 *
 *   - findChromeProcessesUsingProfile (the pure discovery filter killStaleChrome composes)
 *   - waitForChromeExit (the exit wait killStaleChrome runs after each signal, driven on a synthetic pid with an injected clock, liveness check and pause)
 *   - findProfileHolder (the pure holder test cleanStaleProfileFiles reads)
 *   - cleanStaleProfileFiles (the one lock-file removal the sweep and the teardown reach, held to the holder test, driven on a temp profile directory)
 *   - the production teardown port's signal ladder (terminateChromeInstance, reached through defaultBrowserAdapterPorts)
 */

import { KILL_WAIT_MS, TERM_WAIT_MS, cleanStaleProfileFiles, findChromeProcessesUsingProfile, findProfileHolder, waitForChromeExit } from "./chromeProcesses.ts";
import { describe, test } from "node:test";
import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import { makeChildProcessDouble, withTempDir } from "../../testing.helpers.ts";
import type { Browser } from "puppeteer-core";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { ChildProcess } from "node:child_process";
import type { ChildProcessDouble } from "../../testing.helpers.ts";
import { HOUR_WALL_STEPS } from "./browserAdapter.helpers.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { defaultBrowserAdapterPorts } from "./browserAdapter.ts";
import { setImmediate as immediate } from "node:timers/promises";
import path from "node:path";

// A live-PID predicate that treats every PID in a set as alive. Tests parameterize the set to drive the ppid liveness branch deterministically.
const aliveSet = (pids: ReadonlySet<number>) => (pid: number): boolean => pids.has(pid);

// A Windows Chrome and a Windows profile path holding a space and a non-ASCII user name, which a Windows process table reports quoted.
const windowsChrome = "\"C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe\"";

const windowsProfile = "C:\\Users\\Zoë Ångström\\.prismcast\\chromedata";

describe("findChromeProcessesUsingProfile", () => {

  test("matches Chrome processes whose command line carries our --user-data-dir flag", () => {

    const processes = [

      { commandLine: "/usr/sbin/syslogd", pid: 1, ppid: 0 },
      { commandLine: "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome --user-data-dir=/home/x/.prismcast/chromedata --no-sandbox",
        pid: 100, ppid: 50 },
      { commandLine: "node /app/dist/index.js", pid: 50, ppid: 1 }
    ];

    // Our process is PID 50 (the node parent of Chrome). Chrome (PID 100) has ppid 50 = us, so ownership is ours. SIGTERM.
    assert.deepEqual(findChromeProcessesUsingProfile(processes, "/home/x/.prismcast/chromedata", 50, aliveSet(new Set([50]))), [100]);
  });

  test("ignores processes whose command line does not reference our profile dir", () => {

    const processes = [

      { commandLine: "/usr/bin/chrome --user-data-dir=/some/other/path", pid: 200, ppid: 1 }
    ];

    // The match is by profile dir. A Chrome instance for a different profile is none of our business.
    assert.deepEqual(findChromeProcessesUsingProfile(processes, "/home/x/.prismcast/chromedata", 50, aliveSet(new Set())), []);
  });

  test("excludes Chrome whose parent is a live unrelated PID (rejected-duplicate safety)", () => {

    // A legitimate PrismCast (PID 999) owns a Chrome (PID 100) with our profile. We are a rejected duplicate (PID 50). Chrome 100's ppid is 999, which is
    // alive and is not us - so it belongs to 999, not us, and we must leave it alone.
    const processes = [

      { commandLine: "/usr/bin/chrome --user-data-dir=/home/x/.prismcast/chromedata", pid: 100, ppid: 999 }
    ];

    assert.deepEqual(findChromeProcessesUsingProfile(processes, "/home/x/.prismcast/chromedata", 50, aliveSet(new Set([999]))), []);
  });

  test("includes orphaned Chrome whose parent is no longer alive", () => {

    // A previous PrismCast died without killing its Chrome. The OS reparented Chrome to init (or it has a dead-PID parent on Windows). We launched fresh and
    // claimed the instance slot; this orphan needs to go before we spawn our own Chrome.
    const processes = [

      { commandLine: "/usr/bin/chrome --user-data-dir=/home/x/.prismcast/chromedata", pid: 100, ppid: 1 }
    ];

    // PID 1 (init) is alive but is not us; without further info this would be excluded. The test injects ppid=1 as NOT alive in the predicate, which captures
    // the typical orphan signature on systems where the original parent died and the kernel reparented to init. The discovery filter trusts the predicate.
    assert.deepEqual(findChromeProcessesUsingProfile(processes, "/home/x/.prismcast/chromedata", 50, aliveSet(new Set())), [100]);
  });

  test("rejects substring matches that extend past the profile dir (no false positives on path prefixes)", () => {

    // The user-data-dir flag's value is "/home/x/data-backup". Our profile dir is "/home/x/data". Naive substring matching would treat this as a hit; the
    // boundary check (next char must be whitespace or end-of-string) rejects it.
    const processes = [

      { commandLine: "/usr/bin/chrome --user-data-dir=/home/x/data-backup --no-sandbox", pid: 100, ppid: 50 }
    ];

    assert.deepEqual(findChromeProcessesUsingProfile(processes, "/home/x/data", 50, aliveSet(new Set([50]))), []);
  });

  test("accepts the match when the user-data-dir is the last argument (end-of-string boundary)", () => {

    const processes = [

      { commandLine: "/usr/bin/chrome --user-data-dir=/home/x/data", pid: 100, ppid: 50 }
    ];

    assert.deepEqual(findChromeProcessesUsingProfile(processes, "/home/x/data", 50, aliveSet(new Set([50]))), [100]);
  });

  test("accepts the match when a tab follows the user-data-dir (tab boundary)", () => {

    // A process table can report its arguments separated by tabs, and the boundary check accepts a tab as it does a space.
    const processes = [

      { commandLine: "/usr/bin/chrome --user-data-dir=/home/x/data\t--no-sandbox", pid: 100, ppid: 50 }
    ];

    assert.deepEqual(findChromeProcessesUsingProfile(processes, "/home/x/data", 50, aliveSet(new Set([50]))), [100]);
  });

  // The forms a Windows process table reports a quoted profile path in: the whole argument in quotes, or the value alone in quotes. A sibling is the profile
  // path with a character appended.
  const quotedForms: readonly { name: string; quote: (dir: string) => string }[] = [

    { name: "the whole argument quoted", quote: (dir: string): string => "\"--user-data-dir=" + dir + "\"" },
    { name: "the value alone quoted", quote: (dir: string): string => "--user-data-dir=\"" + dir + "\"" }
  ];

  for(const form of quotedForms) {

    test("matches a profile path holding a space with " + form.name + ", before another argument and at the end of the line", () => {

      const processes = [

        { commandLine: windowsChrome + " --no-first-run " + form.quote(windowsProfile) + " --lang=en-US", pid: 100, ppid: 50 },
        { commandLine: windowsChrome + " --no-first-run " + form.quote(windowsProfile), pid: 101, ppid: 50 }
      ];

      assert.deepEqual(findChromeProcessesUsingProfile(processes, windowsProfile, 50, aliveSet(new Set([50]))), [ 100, 101 ]);
    });

    test("rejects a sibling of the profile path with " + form.name, () => {

      const processes = [

        { commandLine: windowsChrome + " --no-first-run " + form.quote(windowsProfile + "2") + " --lang=en-US", pid: 100, ppid: 50 },
        { commandLine: windowsChrome + " --no-first-run " + form.quote(windowsProfile + "2"), pid: 101, ppid: 50 }
      ];

      assert.deepEqual(findChromeProcessesUsingProfile(processes, windowsProfile, 50, aliveSet(new Set([50]))), []);
    });

    test("rejects text after the closing quote with " + form.name + ", which Windows reads as a sibling of the profile path", () => {

      const processes = [

        { commandLine: windowsChrome + " --no-first-run " + form.quote(windowsProfile) + "2 --lang=en-US", pid: 100, ppid: 50 },
        { commandLine: windowsChrome + " --no-first-run " + form.quote(windowsProfile) + "2", pid: 101, ppid: 50 }
      ];

      assert.deepEqual(findChromeProcessesUsingProfile(processes, windowsProfile, 50, aliveSet(new Set([50]))), []);
    });
  }

  test("matches every process of a Windows Chrome tree whose main carries the whole argument quoted and whose helpers carry the value alone quoted", () => {

    // The tree a Windows Chrome on a profile path holding a space takes: the main's argument quoted whole, as libuv quotes it, and each helper's value quoted
    // alone, as Chrome passes it. Only this process reads as alive, so the ownership stage passes every process and the profile stage alone decides the result.
    const mainFlag = "\"--user-data-dir=" + windowsProfile + "\"";
    const helperFlag = "--user-data-dir=\"" + windowsProfile + "\"";
    const processes = [

      { commandLine: windowsChrome + " --no-first-run " + mainFlag + " --lang=en-US", pid: 100, ppid: 50 },
      { commandLine: windowsChrome + " --type=gpu-process " + helperFlag + " --lang=en-US", pid: 101, ppid: 100 },
      { commandLine: windowsChrome + " --type=renderer " + helperFlag, pid: 102, ppid: 100 }
    ];

    assert.deepEqual(findChromeProcessesUsingProfile(processes, windowsProfile, 50, aliveSet(new Set([50]))), [ 100, 101, 102 ]);
  });
});

/* The exit wait is a synchronous loop, so these rows reach it alone, on a synthetic pid with a liveness check that signals nothing, and never through
 * killStaleChrome, which signals real processes and removes lock files under the Chrome profile. The pause moves the timeline inside the loop, since the test
 * clock's advance is synchronous and nothing else runs while the loop holds the thread.
 */
describe("waitForChromeExit", () => {

  // killStaleChrome's poll interval is local to it, so the rows state its value.
  const POLL_INTERVAL_MS = 200;

  // One call past the pauses a wait of the full span takes. A pause past it throws out of the loop, so a wait that fails to end fails its row rather than
  // holding the file under the suite lock, which the per-test timeout cannot interrupt while a synchronous loop holds the thread.
  const PAUSE_CAP = (TERM_WAIT_MS / POLL_INTERVAL_MS) + 1;

  for(const step of HOUR_WALL_STEPS) {

    test("Chrome's exit wait still ends at its SIGTERM wait when the time of day steps " + step.direction + " an hour", () => {

      const clock = new TestClock();
      const start = clock.monotonic();
      const checks: number[] = [];

      let pauses = 0;

      // The process never exits, and each check records how far into the wait it ran.
      const isProcessAlive = (): boolean => {

        checks.push(clock.monotonic() - start);

        return true;
      };

      // The first pause steps the time of day, and every pause lets its span pass.
      const pause = (ms: number): void => {

        pauses++;

        if(pauses > PAUSE_CAP) {

          throw new Error("The exit wait paused past its span.");
        }

        if(pauses === 1) {

          clock.stepWall(step.ms);
        }

        clock.advance(ms);
      };

      assert.equal(waitForChromeExit(4242, { clock, isProcessAlive, pause, pollIntervalMs: POLL_INTERVAL_MS, timeoutMs: TERM_WAIT_MS }), false,
        "a process that never exits is reported still running");
      assert.deepEqual(checks, Array.from({ length: (TERM_WAIT_MS / POLL_INTERVAL_MS) + 1 }, (_, index) => index * POLL_INTERVAL_MS),
        "the loop checks at every interval short of the span, and the final check runs at the span");
      assert.equal(pauses, TERM_WAIT_MS / POLL_INTERVAL_MS, "with one pause between each check inside the loop");
    });
  }
});

describe("findProfileHolder", () => {

  // Every row's profile, with the command lines of a Chrome main and its helpers on it. The tables list a main before its helpers, each helper carrying the
  // profile flag with the main as its parent, the shape a live Chrome tree takes on macOS. Our own process is PID 50 throughout.
  const profile = "/home/x/.prismcast/chromedata";
  const mainCommand = "/usr/bin/chrome --remote-debugging-pipe --user-data-dir=" + profile;
  const gpuCommand = "/usr/bin/chrome --type=gpu-process --user-data-dir=" + profile;
  const rendererCommand = "/usr/bin/chrome --type=renderer --user-data-dir=" + profile;

  test("returns the main of a live holder's Chrome tree", () => {

    // A legitimate PrismCast (PID 999) runs a Chrome tree on our profile. Its main's parent is alive and is not us, so the main holds the profile; its helpers'
    // parent, the main, is on the profile too, so no helper reads as a root of its own.
    const processes = [

      { commandLine: "node /app/dist/index.js", pid: 999, ppid: 1 },
      { commandLine: mainCommand, pid: 100, ppid: 999 },
      { commandLine: gpuCommand, pid: 101, ppid: 100 },
      { commandLine: rendererCommand, pid: 102, ppid: 100 }
    ];

    assert.equal(findProfileHolder(processes, profile, 50, aliveSet(new Set([ 1, 999, 100, 101, 102 ]))), 100);
  });

  test("returns null for an orphaned Chrome tree whose parent is no longer alive", () => {

    // The PrismCast that launched this tree died, so the kill filter ends the main and nothing holds the profile. A helper's parent, the main, is alive, which
    // is why the test reads only the tree's root.
    const processes = [

      { commandLine: mainCommand, pid: 100, ppid: 999 },
      { commandLine: gpuCommand, pid: 101, ppid: 100 },
      { commandLine: rendererCommand, pid: 102, ppid: 100 }
    ];

    assert.equal(findProfileHolder(processes, profile, 50, aliveSet(new Set([ 100, 101, 102 ]))), null);
  });

  test("returns null for this process's own Chrome tree", () => {

    // We launched this tree, so its main's parent is us and the kill filter ends it. Its helpers' parent is a live process that is not us, which reads as a
    // holder to a liveness test alone.
    const processes = [

      { commandLine: mainCommand, pid: 100, ppid: 50 },
      { commandLine: gpuCommand, pid: 101, ppid: 100 },
      { commandLine: rendererCommand, pid: 102, ppid: 100 }
    ];

    assert.equal(findProfileHolder(processes, profile, 50, aliveSet(new Set([ 50, 100, 101, 102 ]))), null);
  });

  test("returns null when no Chrome runs on the profile", () => {

    const processes = [

      { commandLine: "node /app/dist/index.js", pid: 999, ppid: 1 },
      { commandLine: "/usr/bin/chrome --user-data-dir=/some/other/path", pid: 200, ppid: 999 }
    ];

    assert.equal(findProfileHolder(processes, profile, 50, aliveSet(new Set([ 200, 999 ]))), null);
  });

  test("returns the first helper of a live tree whose main lacks the profile flag", () => {

    // A Chromium app can launch its main without the flag and hand it to its helpers. The first helper's parent is then off the profile, so the helper reads
    // as the tree's root and holds the profile, which keeps the lock files rather than removing them.
    const processes = [

      { commandLine: "/usr/bin/chrome", pid: 100, ppid: 1 },
      { commandLine: gpuCommand, pid: 101, ppid: 100 },
      { commandLine: rendererCommand, pid: 102, ppid: 100 }
    ];

    assert.equal(findProfileHolder(processes, profile, 50, aliveSet(new Set([ 1, 100, 101, 102 ]))), 101);
  });

  test("returns a live holder whose command line carries the profile with its value alone quoted, the form a Windows Chrome passes its helpers", () => {

    // A live tree whose main lacks the profile flag, its helpers carrying the quoted value, so the first helper is the root that holds the profile.
    const helperFlag = "--user-data-dir=\"" + windowsProfile + "\"";
    const processes = [

      { commandLine: windowsChrome, pid: 100, ppid: 1 },
      { commandLine: windowsChrome + " --type=gpu-process " + helperFlag + " --lang=en-US", pid: 101, ppid: 100 },
      { commandLine: windowsChrome + " --type=renderer " + helperFlag, pid: 102, ppid: 100 }
    ];

    assert.equal(findProfileHolder(processes, windowsProfile, 50, aliveSet(new Set([ 1, 100, 101, 102 ]))), 101);
  });
});

describe("cleanStaleProfileFiles", () => {

  // Every row seeds the lock files and the DevTools port file in a profile under a fresh temp directory and hands the removal a literal process table. The
  // removal reads our own PID and the liveness of a root's parent from the host, so the root of a tree on the profile takes our own parent as its parent, a live
  // process that is not us, unless the row means the tree to be ours and gives it our own PID, which marks it ours before any liveness is read. No other PID's
  // liveness is read.
  const profileFiles = [ "DevToolsActivePort", "SingletonCookie", "SingletonLock", "SingletonSocket" ];

  const seedProfile = (dir: string): string => {

    const profileDir = path.join(dir, "chromedata");

    mkdirSync(profileDir);

    for(const file of profileFiles) {

      writeFileSync(path.join(profileDir, file), "");
    }

    return profileDir;
  };

  test("keeps the lock files when a live Chrome outside this process holds the profile", async () => {

    // The scan a teardown reads once its own Chrome has exited, with another instance's Chrome launched on the shared profile in its place. That main's parent
    // is alive and is not us, so the main holds the profile and the files are its own.
    await withTempDir(async (dir) => {

      const profileDir = seedProfile(dir);
      const processes = [

        { commandLine: "/usr/bin/chrome --remote-debugging-pipe --user-data-dir=" + profileDir, pid: 100, ppid: process.ppid },
        { commandLine: "/usr/bin/chrome --type=gpu-process --user-data-dir=" + profileDir, pid: 101, ppid: 100 },
        { commandLine: "/usr/bin/chrome --type=renderer --user-data-dir=" + profileDir, pid: 102, ppid: 100 }
      ];

      cleanStaleProfileFiles(processes, profileDir);

      for(const file of profileFiles) {

        assert.equal(existsSync(path.join(profileDir, file)), true, file + " is kept for the live holder");
      }
    });
  });

  test("removes the lock files when the only Chrome tree on the profile is this process's own", async () => {

    // The scan the sweep reads before its kill loop, or the teardown's scan while its own Chrome is still exiting. The main's parent is this process, so the tree
    // is ours to end and holds nothing against us; its helpers' parent, the main, is on the profile, so no helper reads as a root of its own. The row proves the
    // removal hands the holder test this process's own PID: any other PID would read the main as a live holder and keep the files.
    await withTempDir(async (dir) => {

      const profileDir = seedProfile(dir);
      const processes = [

        { commandLine: "/usr/bin/chrome --remote-debugging-pipe --user-data-dir=" + profileDir, pid: 100, ppid: process.pid },
        { commandLine: "/usr/bin/chrome --type=gpu-process --user-data-dir=" + profileDir, pid: 101, ppid: 100 },
        { commandLine: "/usr/bin/chrome --type=renderer --user-data-dir=" + profileDir, pid: 102, ppid: 100 }
      ];

      cleanStaleProfileFiles(processes, profileDir);

      for(const file of profileFiles) {

        assert.equal(existsSync(path.join(profileDir, file)), false, file + " is removed");
      }
    });
  });

  test("removes the lock files when no Chrome runs on the profile", async () => {

    // The scan a teardown reads once its own Chrome has exited and no other Chrome has taken the profile, so nothing holds it and the files are stale.
    await withTempDir(async (dir) => {

      const profileDir = seedProfile(dir);
      const processes = [

        { commandLine: "/usr/bin/chrome --user-data-dir=/some/other/path", pid: 200, ppid: process.ppid }
      ];

      cleanStaleProfileFiles(processes, profileDir);

      for(const file of profileFiles) {

        assert.equal(existsSync(path.join(profileDir, file)), false, file + " is removed");
      }
    });
  });
});

describe("the production teardown port's signal ladder", () => {

  // The ladder's waits are chromeProcesses.ts's TERM_WAIT_MS and KILL_WAIT_MS, so each row reads its moments off the clock it drives: SIGKILL follows SIGTERM once the
  // first wait runs out, and the teardown gives up on the exit once the second does. PREPARATION_BOUND_MS is the close stage's bound on opening the session it asks
  // Chrome to close through, mirrored from gracefulClose.ts, where it is module-private.
  const PREPARATION_BOUND_MS = 2000;

  /**
   * Runs the production teardown over a child process double and a virtual clock, with the profile's lock-file sweep pointed at a temporary directory. The
   * Chrome's DevTools connection is gone unless the row hands members of its own, so the teardown goes straight to the signal ladder.
   * @param child - The Chrome process double.
   * @param drive - What the row does with the clock and the teardown's end while the teardown runs.
   * @param members - The browser members a row adds, a live connection among them.
   */
  const runTeardown = async (child: ChildProcessDouble, drive: (clock: TestClock, ended: () => boolean) => Promise<void>,
    members: Record<string, unknown> = {}): Promise<void> => withTempDir(async (dir) => {

    const savedProfileDir = CONFIG.paths.chromeDataDir;
    const clock = new TestClock();
    const browser = { connected: false, process: (): ChildProcess => child.process, ...members } as unknown as Browser;
    let ended = false;

    CONFIG.paths.chromeDataDir = dir;

    try {

      const teardown = defaultBrowserAdapterPorts.terminateChrome(browser, clock).then(() => { ended = true; });

      await drive(clock, () => ended);
      await teardown;
    } finally {

      CONFIG.paths.chromeDataDir = savedProfileDir;
    }
  });

  test("sends SIGKILL to a Chrome that ignores SIGTERM once the SIGTERM wait runs out, and ends the teardown once the SIGKILL wait does", async () => {

    // The process ignores every signal, as a wedged Chrome can, so each wait runs its whole length on the adapter's clock.
    const child = makeChildProcessDouble();

    await runTeardown(child, async (clock, ended) => {

      await immediate();
      clock.advance(TERM_WAIT_MS - 1);
      await immediate();

      assert.deepEqual(child.signals, ["SIGTERM"], "SIGTERM first, and nothing more before its wait runs out");

      clock.advance(1);
      await immediate();

      assert.deepEqual(child.signals, [ "SIGTERM", "SIGKILL" ], "SIGKILL the moment it does");

      clock.advance(KILL_WAIT_MS - 1);
      await immediate();

      assert.equal(ended(), false, "the teardown waits on the exit to the end of the SIGKILL wait");

      clock.advance(1);
      await immediate();

      assert.equal(ended(), true, "and ends there");
    });
  });

  test("asks a connected Chrome to close first, and falls to SIGTERM when the close's session does not open within its bound on the same clock", async () => {

    // The close stage runs on the clock the teardown is handed, so a session that never opens holds the ladder back exactly to the stage's bound on that clock.
    const child = makeChildProcessDouble({ exitsOn: ["SIGTERM"] });
    const members = { connected: true, disconnect: async (): Promise<void> => undefined,
      target: (): unknown => ({ createCDPSession: async (): Promise<never> => Promise.withResolvers<never>().promise }) };

    await runTeardown(child, async (clock, ended) => {

      await immediate();
      clock.advance(PREPARATION_BOUND_MS - 1);
      await immediate();

      assert.deepEqual(child.signals, [], "no signal while the close stage waits on its session");

      clock.advance(1);
      await immediate();
      await immediate();

      assert.deepEqual(child.signals, ["SIGTERM"], "SIGTERM the moment the stage's bound runs out");
      assert.equal(ended(), true, "and the teardown ended on the exit it brought");
    }, members);
  });

  test("sends no SIGKILL to a Chrome that exits on SIGTERM, leaving no wait on the clock", async () => {

    const child = makeChildProcessDouble({ exitsOn: ["SIGTERM"] });

    await runTeardown(child, async (clock, ended) => {

      await immediate();

      assert.equal(ended(), true, "the teardown ended on the exit");
      assert.deepEqual(child.signals, ["SIGTERM"], "after SIGTERM alone");
      assert.equal(clock.pending, 0, "and its wait is gone from the clock");
    });
  });
});

/* Not exercised by any automated suite, because each path below requires Puppeteer/Chrome integration and the integration tier under test/ never launches Chrome:
 *
 * - terminateChromeInstance against a real Chrome (a second call for the same Chrome joining the first, and the exit state and exit event of a real
 *   ChildProcess). Its signal ladder is covered over a child process double and a virtual clock, the close stage it runs first over doubles in
 *   gracefulClose.test.ts, and the close and restart paths that reach the teardown through createBrowserAdapter over a recording teardown port.
 *
 * - killStaleChrome (process.kill, fs.unlinkSync, Atomics.wait against the real process tree). Its exit wait, waitForChromeExit, is covered on a synthetic pid
 *   with an injected clock, liveness check and pause, and its discovery filter through findChromeProcessesUsingProfile.
 */
