/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.test.ts: Unit tests for the testable, non-Chrome-driving pieces of browser/index.ts. The piece that drives Chrome itself, detectBrowserCapabilities'
 * probing, requires Puppeteer integration, and no automated suite exercises it: the integration tier under test/ never launches Chrome. The lifecycle core around
 * it takes each of its steps as a port, so it is driven here over doubles, and the production teardown port's signal ladder runs here over a child process double
 * on a virtual clock, the adapter's own hand-off of its clock proven by the recording teardown port. The stale-page sweep, cleanupStalePages, runs here through
 * the installed adapter's published browser double, whose pages it reads and closes.
 *
 * The unit tests here cover the surface that does not touch Chrome:
 *
 *   - isGracefulShutdown / setGracefulShutdown (the boolean flag the disconnect handler reads)
 *   - registerManagedPage / unregisterManagedPage (the WeakMap-backed page-registration tracker)
 *   - getChromeVersion (the cached version string accessor)
 *   - getBrowserInstance / getCaptureImpairment / isBrowserConnected (the synchronous status accessors)
 *   - findChromeProcessesUsingProfile (the pure discovery filter killStaleChrome composes)
 *   - waitForChromeExit (the exit wait killStaleChrome runs after each signal, driven on a synthetic pid with an injected clock, liveness check and pause)
 *   - findProfileHolder (the pure holder test cleanStaleProfileFiles reads)
 *   - cleanStaleProfileFiles (the one lock-file removal the sweep and the teardown reach, held to the holder test, driven on a temp profile directory)
 *   - buildLaunchOptions (the launch-option assembly that reads CONFIG)
 *   - emulateCaptureSurface (the per-capture-page surface declaration, driven through a recording page double)
 *   - emulateLayoutSurface (the per-layout-page surface declaration, driven through the same double)
 *   - reaffirmCaptureSurface (the re-issue of a capture page's standing surface declaration, driven through a recording double that reports the standing record)
 *   - noteSharedWindow / resolveSharedWindow (the shared window's recorded identity, read through the capture extension, and the window answer the
 *     tab-selection module is given so a tab lands in that window)
 *   - CaptureLaunchError (the launch failure whose message composes its cause chain, so the launch failure's log line names the cause)
 *   - createDiscoveryPage (the guide page opened as a shared-window tab and presented, driven through a recording stand-in for the injected open)
 *   - prepareLoginPage (the login tab's preparation, composed from the profile its URL resolves to and that profile's strategy preparer, driven on the page double)
 *   - makeFocusReaffirmCallback (the pure factory behind the tab-activation heal, driven with an injected re-issue and an injected clock)
 *   - installStreamPageLogging (the listeners that log what a stream's page hits, driven by emitting on the page double from outside any stream's context)
 *   - observeCaptureExtensionClosed (the capture extension's closed reader, driven against connected and disconnected browser doubles with an injected mark)
 *   - chromeInstallPaths (the install locations the executable search tries, a Windows install for one user among them where the environment names its folder)
 *   - getExecutablePath (the env-var-or-search executable resolver)
 *   - emitCurrentSystemStatus (the status emitter wrapper - we drain the resulting SSE event)
 *   - composeSystemStatus (the pure status composition the emitter wrapper calls, driven with a connected browser double)
 *   - seedProfilePreferences (the profile Preferences merge that enables Chrome's extension developer mode and sets or removes its saved-login approval through
 *     a renamed write)
 *   - isBrowserIdleForRestart (the pure cause-specific idleness decision both restart guards read)
 *   - decideBrowserRestart (the pure decision the restart check's tick reads from its instant and the moments its owner keeps)
 *   - applyStalePageCleanupChanges (a saved cleanup interval re-arming the running sweep on the clock its start received, and arming nothing while it is stopped)
 *   - defaultBrowserAdapterPorts (the production Chrome-facing ports, read member by member against the functions the module wires in)
 *   - capability detection's late results (a probe page and a GPU session that land after their bound gave up, closed and detached as they land, driven
 *     through the production detection port over browser doubles under mock timers)
 *   - createBrowserAdapter (the lifecycle core over recording ports and capture-browser doubles: the launch sequence's order, the mark that settles only once its
 *     relaunch has, the closed reader's install site, the late-disconnect race, the instance metadata on each readiness-loss path, the refusal to launch once
 *     shutdown has begun, the stream termination a readiness loss runs, the teardown of the Chrome a failed launch started, the capture-restored observer a
 *     clear in place tells, the containment of a throw from that observer or from the ready observer, the saved-login approval each launch seeds and records,
 *     and the restart a moved approval rule or the browser's age makes due, run once the shared quiet reading and the moments its wait reads have stood the
 *     quiet period, and the quiet observer each tick that reads the browser quiet and runs no restart tells, and the containment of a throw from it, and the
 *     relaunch governor's cooldown, failure window and health hold and the degraded line's minutes across a step of the time of day)
 *   - the facades with no adapter installed, installBrowserAdapter's refusal of a second adapter, and the stale-page sweep's grace across a step of the time of
 *     day, the window sync, the shared window's renewal and the resting tab's successor on the adapter it installs
 *   - hardwareSupportQueries / decideHardwareEncoding / describeAllowlistWithoutHardware / describeConstantModeWithoutHold (the pure capability decisions
 *     detectBrowserCapabilities calls: which codecs the capture extension is asked about at the reference capture, the hardware answer from the CDP facts and its
 *     replies, the allowlist warning, and the warning for a saved constant bitrate mode this machine cannot hold)
 *
 * Importing this module starts nothing: the capture extension's WebSocket server starts only when a launch asks for it, and every launch a row drives goes through
 * a recording launch port, so the file exits on its own once its last test settles.
 */
import type { Browser, LaunchOptions, Page, Target } from "puppeteer-core";
import type { BrowserAdapter, BrowserAdapterPorts, EncoderFacts, RestartOwner, SharedWindowDeps } from "./index.ts";
import { CONFIG, getCustomCaptureCodecAllowlist } from "../config/index.ts";
import type { CaptureBrowser, CaptureExtension, LaunchPort } from "../capture/index.ts";
import type { CaptureBrowserDouble, ChildProcessDouble, FakePage } from "../testing.helpers.ts";
import { CaptureLaunchError, SHARED_WINDOW_TOPOLOGY, applyStalePageCleanupChanges, buildLaunchOptions, chromeInstallPaths, cleanStaleProfileFiles, cleanupStalePages,
  closeBrowser, composeSystemStatus, createBrowserAdapter, createDiscoveryPage, createRestartOwner, decideBrowserRestart, decideHardwareEncoding,
  defaultBrowserAdapterPorts, describeAllowlistWithoutHardware, describeConstantModeWithoutHold, emitCurrentSystemStatus, emulateCaptureSurface, emulateLayoutSurface,
  ensureDataDirectory, findChromeProcessesUsingProfile, findProfileHolder, getBrowserInstance, getBrowserPages, getCaptureImpairment, getChromeVersion, getCurrentBrowser,
  getExecutablePath, hardwareSupportQueries, installActivationHeal, installBrowserAdapter, installStreamPageLogging, isBrowserConnected, isBrowserIdleForRestart,
  isGracefulShutdown, isSavedLoginApprovalOn, makeFocusReaffirmCallback, noteBrowserCaptureImpaired, noteBrowserCaptureRestored, noteSharedWindow,
  observeCaptureExtensionClosed, openLoginPage, prepareLoginPage, reaffirmCaptureSurface, registerManagedPage, resolveSharedWindow, restartBrowserIfImpairedAndIdle,
  seedProfilePreferences, setGracefulShutdown, startBrowserRestartChecking, startStalePageCleanup, stopBrowserRestartChecking, stopStalePageCleanup, syncWindowVisibility,
  unregisterManagedPage, waitForChromeExit } from "./index.ts";
import type { Config, Nullable } from "../types/index.ts";
import { EvaluateAbortError, EvaluateTimeoutError, LOG, formatError, formatProseDuration, getStreamContext, runWithStreamContext } from "../utils/index.ts";
import { FakeCdpSession, firstOf, makeCaptureBrowserDouble, makeChildProcessDouble, makeFakePage, nthOf, withTempDir } from "../testing.helpers.ts";
import { TestClock, drainClock } from "homebridge-plugin-utils/testing";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { clearLoginState, isLoginOnScreen, setLoginDeps, startLoginMode } from "./login.ts";
import fs, { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { getGpuCapabilities, setGpuCapabilities } from "./display.ts";
import { getStreamCount, registerStream, unregisterStream } from "../streaming/registry.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import { BrowserUnavailableError } from "./browserSupervisor.ts";
import type { ChildProcess } from "node:child_process";
import type { Clock } from "homebridge-plugin-utils";
import type { ConfigChange } from "../config/reactivity.ts";
import { DEFAULTS } from "../config/userConfig.ts";
import type { GpuCapabilities } from "./display.ts";
import type { LaunchGovernorPolicy } from "./launchGovernor.ts";
import type { OpenSharedWindowTabContext } from "./tabSelection.ts";
import { PROTOCOL_TIMEOUT_MS } from "../types/index.ts";
import type { TestContext } from "node:test";
import { applyConfigChanges } from "../config/reactivity.ts";
import assert from "node:assert/strict";
import { format } from "node:util";
import { getPresetViewport } from "../config/presets.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../config/paths.ts";
import { launch } from "puppeteer-core";
import { launchWithCaptureExtension } from "../capture/index.ts";
import { makeGpuCapabilities } from "./display.helpers.ts";
import { makeRegistryEntry } from "../streaming/registry.helpers.ts";
import { openSharedWindowTab } from "./tabSelection.ts";
import os from "node:os";
import path from "node:path";
import { runInNewContext } from "node:vm";
import { subscribeToStatus } from "../streaming/statusEmitter.ts";

/* The data directory must be initialized before buildLaunchOptions() can resolve the Chrome user-data-dir path (it derives from the data dir via getChromeDataDir).
 * We create a temp directory once for the whole file, point initializeDataDir at it, and clean it up after every test has run. The path is deterministic per test
 * file via mkdtemp's random suffix.
 */
const tempDataDir = mkdtempSync(path.join(os.tmpdir(), "prismcast-browser-index-test-"));

before(() => {

  initializeDataDir(tempDataDir);
});

// The runner's own hook removes the temp directory once every test in the file has run, so no run leaves it behind.
after(() => {

  rmSync(tempDataDir, { force: true, recursive: true });
});

/* fakePage returns a minimal Page-shaped object suitable for use with the WeakMap-based page registry. The registry only stores the reference; it never invokes
 * Page methods, so an empty object is sufficient.
 */
function fakePage(): Page {

  return {} as unknown as Page;
}

// Exactly the device-metrics fields emulateCaptureSurface declares, so a row can assert the whole override with one deepEqual rather than field by field.
interface DeclaredSurface {

  deviceScaleFactor: number;
  height: number;
  width: number;
}

/* The page double the capture-surface rows run against: evaluate answers with whatever the row's display reports (or rejects, or stays pending on a deferred),
 * and setViewport records what was declared, in call order, so a row can read both the count and the content, while the session the page creates for its
 * visible size answers every command. This file's literal-double convention covers it; a single consumer does not earn a shared helper.
 * @param evaluate - The reader standing in for the page's devicePixelRatio read.
 * @returns The recorded declarations and the page to hand to emulateCaptureSurface.
 */
function makeCapturePage(evaluate: () => Promise<number>): { declared: DeclaredSurface[]; page: Page } {

  const declared: DeclaredSurface[] = [];

  return {

    declared,
    page: { createCDPSession: async (): Promise<FakeCdpSession> => new FakeCdpSession(null), evaluate,
      setViewport: async (viewport: DeclaredSurface): Promise<void> => { declared.push(viewport); } } as unknown as Page
  };
}

/* The readings a page can hand back that are not usable scale factors, each with the check that identifies it inside the recorded warning: NaN and a missing
 * value need a predicate rather than an equality, while zero, a negative and an infinity are exact. The infinity is the reading only the finiteness test
 * rejects, because it passes the positivity test.
 */
const UNUSABLE_DENSITIES: readonly { assertReported: (reported: unknown) => void; label: string; reported: number }[] = [

  { assertReported: (reported): void => assert.ok(Number.isNaN(reported), "the warning names the NaN reading"), label: "NaN", reported: NaN },
  { assertReported: (reported): void => assert.equal(reported, 0, "the warning names the zero reading"), label: "a density of zero", reported: 0 },
  { assertReported: (reported): void => assert.equal(reported, -1, "the warning names the negative reading"), label: "a negative density", reported: -1 },
  { assertReported: (reported): void => assert.equal(reported, Infinity, "the warning names the infinite reading"), label: "an infinite density",
    reported: Infinity },
  { assertReported: (reported): void => assert.equal(reported, undefined, "the warning names the missing reading"), label: "no density at all",
    reported: undefined as unknown as number }
];

describe("isGracefulShutdown / setGracefulShutdown", () => {

  let original: boolean;

  beforeEach(() => {

    original = isGracefulShutdown();
  });

  afterEach(() => {

    setGracefulShutdown(original);
  });

  test("toggles the flag when the setter is called", () => {

    setGracefulShutdown(true);
    assert.equal(isGracefulShutdown(), true, "true after setting to true");

    setGracefulShutdown(false);
    assert.equal(isGracefulShutdown(), false, "false after setting to false");
  });

  test("repeated identical writes change nothing", () => {

    setGracefulShutdown(true);
    setGracefulShutdown(true);

    assert.equal(isGracefulShutdown(), true, "still true after two sets");
  });

  test("the getter is read-only - calling it does not mutate state", () => {

    setGracefulShutdown(false);

    isGracefulShutdown();
    isGracefulShutdown();

    assert.equal(isGracefulShutdown(), false, "getter calls do not flip the flag");
  });
});

describe("registerManagedPage / unregisterManagedPage", () => {

  test("registering a page does not throw and a repeat registration of the same page reference changes nothing", () => {

    // The registry uses a WeakMap with monotonically increasing IDs. Registering the same page twice produces two IDs, which is a quirk worth locking - the
    // newer ID wins and the older ID is orphaned in the managedPageIds set. Since unregisterManagedPage uses the WeakMap lookup to find the current ID, it
    // always cleans up the most recent registration. Mainly we lock that registration is non-throwing.
    const page = fakePage();

    assert.doesNotThrow(() => {

      registerManagedPage(page);
    });

    assert.doesNotThrow(() => {

      registerManagedPage(page);
    }, "second register on the same page is non-throwing");

    unregisterManagedPage(page);
  });

  test("unregistering a never-registered page is a clean no-op", () => {

    // Boundary: the unregister path does a WeakMap.get which returns undefined for unknown pages, then does nothing. Locks the contract that callers can blanket
    // unregister without precondition checks.
    assert.doesNotThrow(() => {

      unregisterManagedPage(fakePage());
    }, "unregister of unknown page must be a no-op");
  });

  test("unregistering after registering does not throw (the round-trip path)", () => {

    const page = fakePage();

    registerManagedPage(page);

    assert.doesNotThrow(() => {

      unregisterManagedPage(page);
    });
  });

  test("a second unregister on the same page is a no-op (repeat-safe cleanup)", () => {

    // After the first unregister removes the entry, the second call's WeakMap.get returns undefined and the early-exit guard fires. Locks the contract.
    const page = fakePage();

    registerManagedPage(page);
    unregisterManagedPage(page);

    assert.doesNotThrow(() => {

      unregisterManagedPage(page);
    }, "second unregister on already-unregistered page is a no-op");
  });

  test("registering with the in-flight option round-trips through unregister", () => {

    // An operation that owns a page for its duration - a stream setup, a discovery walk - registers it with the in-flight option so stale page cleanup leaves it
    // alone for that window. The option adds membership in the in-flight collection; what we lock here is that the flagged registration and its unregister are
    // non-throwing, since the collections are private and the behavioral assertions for the exemption live in pageStaleness.test.ts.
    const page = fakePage();

    assert.doesNotThrow(() => {

      registerManagedPage(page, { inFlight: true });
    }, "flagged registration is non-throwing");

    assert.doesNotThrow(() => {

      unregisterManagedPage(page);
    }, "unregistering a flagged page is non-throwing");
  });

  test("a second unregister on an in-flight-registered page is a no-op", () => {

    // Boundary: the flagged path must clean up on the first unregister exactly like the unflagged one, so the second call finds nothing and exits early.
    const page = fakePage();

    registerManagedPage(page, { inFlight: true });
    unregisterManagedPage(page);

    assert.doesNotThrow(() => {

      unregisterManagedPage(page);
    }, "second unregister on an already-unregistered flagged page is a no-op");
  });
});

describe("getChromeVersion", () => {

  test("returns null when no browser has been launched in this process", () => {

    // The cached version is set inside launchReadyBrowser() after a successful launch and cleared on disconnect. With no browser launched, it stays null.
    assert.equal(getChromeVersion(), null, "no launched browser -> null version");
  });
});

describe("getBrowserInstance", () => {

  test("returns null when no browser has been launched", () => {

    // Like getChromeVersion, the instance reference is null until a launch completes.
    assert.equal(getBrowserInstance(), null, "no launched browser -> null instance");
  });
});

describe("getCaptureImpairment", () => {

  test("returns null when no browser has been launched", () => {

    // The read derives from the supervisor's ready state, which holds the only place an impairment can live, so with nothing published there is nothing to report.
    assert.equal(getCaptureImpairment(), null, "no launched browser -> no impairment");
  });
});

describe("isBrowserConnected", () => {

  test("returns false when no browser has been launched", () => {

    // The check reads the installed adapter's published browser and returns `!!browser && browser.connected` - both clauses fail when no browser is published.
    assert.equal(isBrowserConnected(), false, "no launched browser -> not connected");
  });
});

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

/* The steps of the time of day the wall-step rows take, an hour forward and an hour back, each named as its row's title reads it. TestClock's stepWall moves the
 * wall reading alone, as setting the system clock leaves the platform's monotonic clock where it stood, so a window read on the monotonic clock keeps its span
 * across each step.
 */
const HOUR_WALL_STEPS: readonly { readonly direction: string; readonly ms: number }[] = [ { direction: "forward", ms: 3600000 }, { direction: "back", ms: -3600000 } ];

/* The exit wait is a synchronous loop, so these rows reach it alone, on a synthetic pid with a liveness check that signals nothing, and never through
 * killStaleChrome, which signals real processes and removes lock files under the Chrome profile. The pause moves the timeline inside the loop, since the test
 * clock's advance is synchronous and nothing else runs while the loop holds the thread.
 */
describe("waitForChromeExit", () => {

  // killStaleChrome's wait after SIGTERM and its poll interval are module-private, so the rows state their values.
  const TERM_WAIT_MS = 5000;
  const POLL_INTERVAL_MS = 200;

  // One call past the pauses a wait of the full span takes. A pause past it throws out of the loop, so a wait that fails to end fails its row rather than
  // holding the file under the suite lock, which the per-test timeout cannot interrupt while a synchronous loop holds the thread.
  const PAUSE_CAP = (TERM_WAIT_MS / POLL_INTERVAL_MS) + 1;

  for(const step of HOUR_WALL_STEPS) {

    test("Chrome's exit wait still ends at its five seconds when the time of day steps " + step.direction + " an hour", () => {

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

describe("chromeInstallPaths", () => {

  test("lists a Windows install for one user under the local application data folder, after the installs for every user", () => {

    // A Chrome installed for one user alone lives under that user's local application data folder, which only the environment names. The folder here is invented.
    const paths = chromeInstallPaths({ LOCALAPPDATA: "C:\\Users\\viewer\\AppData\\Local" });
    const perUser = paths.indexOf("C:\\Users\\viewer\\AppData\\Local\\Google\\Chrome\\Application\\chrome.exe");

    assert.equal(perUser, paths.length - 1, "the per-user location is the last candidate");
  });

  test("lists no per-user location when the environment names no local application data folder", () => {

    // Negative test: macOS and Linux set no such variable, so the list there is the fixed locations alone.
    const paths = chromeInstallPaths({});

    assert.deepEqual(chromeInstallPaths({ LOCALAPPDATA: "C:\\Users\\viewer\\AppData\\Local" }).slice(0, -1), paths, "the fixed locations stand on their own");
    assert.ok(paths.every((candidate) => !candidate.includes("AppData")), "no candidate names a user's folder");
  });
});

describe("getExecutablePath", () => {

  let originalExecutablePath: string | null;

  beforeEach(() => {

    originalExecutablePath = CONFIG.browser.executablePath;
  });

  afterEach(() => {

    CONFIG.browser.executablePath = originalExecutablePath;
  });

  test("returns CONFIG.browser.executablePath verbatim when it is set (env-var override path)", () => {

    // Boundary: the explicit configuration takes precedence over filesystem search. We verify by setting a sentinel string and asserting it surfaces unchanged.
    CONFIG.browser.executablePath = "/sentinel/path/to/chrome";

    assert.equal(getExecutablePath(), "/sentinel/path/to/chrome", "explicit override wins");
  });

  test("does not throw on a non-empty override even if the file does not exist (no filesystem check)", () => {

    // Negative test: the override path is trusted - the function does not stat() it. This locks the documented behavior that operators can configure paths that
    // will be valid by the time Puppeteer launches Chrome (e.g., a script-mounted volume in Docker).
    CONFIG.browser.executablePath = "/this/path/definitely/does/not/exist/chrome";

    assert.doesNotThrow(() => {

      getExecutablePath();
    }, "explicit override is not stat-checked");
  });

  test("with no configured path, finds a Windows install for one user among the locations chromeInstallPaths lists", (t) => {

    /* With no path configured the search tries each location the list holds, so a Chrome installed for one user alone is found under the local application data
     * folder the environment names. The folder is invented, and the filesystem answers yes for that location alone, so no Chrome this machine holds can answer.
     */
    const original = process.env["LOCALAPPDATA"];
    const perUser = "C:\\Users\\viewer\\AppData\\Local\\Google\\Chrome\\Application\\chrome.exe";

    CONFIG.browser.executablePath = null;
    process.env["LOCALAPPDATA"] = "C:\\Users\\viewer\\AppData\\Local";
    t.mock.method(fs, "existsSync", (candidate: string) => candidate === perUser);

    try {

      assert.equal(getExecutablePath(), perUser, "the search finds the install for one user");
    } finally {

      if(original === undefined) {

        Reflect.deleteProperty(process.env, "LOCALAPPDATA");
      } else {

        process.env["LOCALAPPDATA"] = original;
      }
    }
  });
});

describe("buildLaunchOptions", () => {

  let originalExecutablePath: string | null;

  beforeEach(() => {

    // We force a known executablePath so the function does not perform a filesystem search (which would fail in CI environments without Chrome installed).
    originalExecutablePath = CONFIG.browser.executablePath;
    CONFIG.browser.executablePath = "/sentinel/chrome";
  });

  afterEach(() => {

    CONFIG.browser.executablePath = originalExecutablePath;
  });

  test("includes the configured executablePath in the launch options", () => {

    const options = buildLaunchOptions();

    assert.equal(options.executablePath, "/sentinel/chrome", "executablePath surfaces from CONFIG");
  });

  test("declares no launch viewport at all, as an explicit null", () => {

    /* The null is what keeps an emulation off every page: Puppeteer reads an absent option as its own 800x600 default and applies that override to every page it
     * creates, so a page would carry an emulation nothing asked for. Undefined would silently be a viewport, so the assertion is on the null itself rather than on
     * the key's absence.
     */
    assert.equal(buildLaunchOptions().defaultViewport, null, "no page-wide emulation and no window-dimension flags are derived from the launch");
  });

  test("runs Chrome in headed mode so the streaming extension can capture", () => {

    // The streaming extension requires a visible window for the compositor capture path. The launch must be headed.
    assert.equal(buildLaunchOptions().headless, false, "headless: false");
  });

  test("uses pipe mode for the DevTools Protocol connection", () => {

    // Pipe mode is faster and more reliable than WebSocket under load. Locks the documented choice.
    assert.equal(buildLaunchOptions().pipe, true, "pipe: true");
  });

  test("sets the protocol timeout that every DevTools Protocol command carries", () => {

    // Puppeteer arms the launch's protocolTimeout on every send of the browser connection and of each page session, so this one option bounds every command
    // PrismCast sends. Left out, Puppeteer applies its own longer default, and a stalled command holds its caller long past the page wait limit.
    assert.equal(buildLaunchOptions().protocolTimeout, PROTOCOL_TIMEOUT_MS, "protocolTimeout: PROTOCOL_TIMEOUT_MS");
  });

  test("starts Chrome with no window and waits for no first page, so the launch opens the shared window itself", () => {

    // Chrome's own startup window comes up on screen at a launch, and Puppeteer's wait for a first page would fail a launch whose Chrome opens none, so the
    // options go together: Chrome opens no window, Puppeteer waits for none, and the launch opens the shared window itself, minimized.
    const options = buildLaunchOptions();

    assert.ok((options.args ?? []).includes("--no-startup-window"), "--no-startup-window");
    assert.equal(options.waitForInitialPage, false, "waitForInitialPage: false");
  });

  test("turns off the launcher's own SIGHUP, SIGINT, and SIGTERM listeners so PrismCast owns process signals", () => {

    /* All three are asserted because a launch that carried only two would still let the launcher end Chrome's process group with SIGKILL on the third signal,
     * preempting the graceful path PrismCast runs for each of them. Asserting false rather than the keys' absence is the point: the launcher defaults every one of
     * them to true, so an omitted key is silently the wrong behavior.
     */
    const options = buildLaunchOptions();

    assert.equal(options.handleSIGHUP, false, "handleSIGHUP: false");
    assert.equal(options.handleSIGINT, false, "handleSIGINT: false");
    assert.equal(options.handleSIGTERM, false, "handleSIGTERM: false");
  });

  test("includes the autoplay-no-user-gesture-required flag in the args list", () => {

    // The autoplay flag is critical for unattended capture. We assert it is present in the args.
    const args = buildLaunchOptions().args ?? [];

    assert.ok(args.includes("--autoplay-policy=no-user-gesture-required"), "autoplay flag present");
  });

  test("carries no manual window-size flag, leaving the window's dimensions to Chrome", () => {

    // The window's size and placement are Chrome's and the user's, restored from the profile. A window-size flag assembled here would override both, and with the
    // null viewport deriving none, this is the one place such a flag could enter the launch.
    const args = buildLaunchOptions().args ?? [];

    assert.equal(args.filter((a) => a.startsWith("--window-size=")).length, 0, "no window-size arg assembled here");
  });

  test("excludes exactly the Puppeteer default args that would interfere with streaming", () => {

    /* The list holds the defaults Puppeteer really adds and nothing else: the automation flag sites detect, and the default-apps and component-extension switches.
     * The extension and audio switches are absent on purpose - the capture module's launch turns extensions on, which keeps Puppeteer's --disable-extensions out,
     * and Puppeteer adds --mute-audio only to a headless launch - so an entry for either would be dead configuration.
     */
    assert.deepEqual(buildLaunchOptions().ignoreDefaultArgs, [ "--disable-component-extensions-with-background-pages", "--disable-default-apps", "--enable-automation" ],
      "the ignored defaults are the interfering ones Puppeteer adds");
  });

  test("leaves the capture extension's own launch arguments to the capture module", () => {

    // The capture module composes the extension's allowlist flag into the launch it performs, so the flag assembled here would be a second copy of a value the
    // module owns.
    const args = buildLaunchOptions().args ?? [];

    assert.equal(args.filter((arg) => arg.startsWith("--allowlisted-extension-id=")).length, 0, "no allowlist flag assembled here");
  });
});

describe("emulateCaptureSurface", () => {

  // The surface the rows hand the declaration: a fitted size that is no preset's, so a declaration that read the preset instead of its parameter cannot match it.
  const FITTED_SURFACE = { height: 576, width: 1024 };

  test("declares the surface it is given at the pixel density the page reports", async () => {

    /* The row that tells a real read apart from a hardcoded declaration: the page reports a density of 2, so the override has to carry 2 - an implementation
     * declaring NATIVE_DENSITY, or any literal, fails here - at exactly the dimensions the caller passed, and the caller gets those same dimensions back.
     */
    const { declared, page } = makeCapturePage(async (): Promise<number> => 2);

    const surface = await emulateCaptureSurface(page, FITTED_SURFACE);

    assert.deepEqual(declared, [{ deviceScaleFactor: 2, ...FITTED_SURFACE }], "one override, at the surface passed and the reported density");
    assert.deepEqual(surface, FITTED_SURFACE, "the declared dimensions come back to the caller");
  });

  test("declares a fractional density exactly as the page reported it", async () => {

    // Fractional scale factors are ordinary on Windows and Linux desktops, where 150% display scaling reports 1.5. Rounding or truncating to an integer would
    // declare a density the display does not have, which is the disagreement the explicit declaration exists to prevent.
    const { declared, page } = makeCapturePage(async (): Promise<number> => 1.5);

    await emulateCaptureSurface(page, FITTED_SURFACE);

    assert.equal(declared[0]?.deviceScaleFactor, 1.5, "1.5 is declared unchanged");
  });

  for(const unusable of UNUSABLE_DENSITIES) {

    test("declares a density of 1 and warns once when the page reports " + unusable.label, async (t) => {

      /* A page that cannot report a usable density leaves nothing to measure, and the compositor still needs an explicit value...so the declaration falls back to
       * 1 and says so. The warning has to carry the reading it rejected, not just fire: an operator reading the log needs to know what the page said.
       */
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const { declared, page } = makeCapturePage(async (): Promise<number> => unusable.reported);

      const surface = await emulateCaptureSurface(page, FITTED_SURFACE);

      assert.deepEqual(declared, [{ deviceScaleFactor: 1, ...FITTED_SURFACE }], "the fallback still declares an explicit density");
      assert.deepEqual(surface, FITTED_SURFACE, "the returned dimensions are the ones declared");
      assert.equal(warn.mock.callCount(), 1, "exactly one warning covers the fallback");

      const args = warn.mock.calls[0]?.arguments ?? [];

      unusable.assertReported(args[1]);
      assert.equal(args[2], 1, "the warning names the density that was declared instead");
    });
  }

  test("warns about nothing when the page reports a usable density", async (t) => {

    // The negative control for the fallback rows: a good reading is declared silently, so a warning on this path would mean the fallback branch is misfiring.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const { page } = makeCapturePage(async (): Promise<number> => 2);

    await emulateCaptureSurface(page, FITTED_SURFACE);

    assert.equal(warn.mock.callCount(), 0, "a usable reading needs no warning");
  });

  test("declares nothing when the density read fails", async () => {

    // The read runs through evaluateWithAbort, so a terminated stream or an unresponsive page rejects here. The establishment unwinds through its DisposableStack
    // on that path; declaring a guessed density on a page we could not measure would be the wrong answer to a failed measurement.
    const failure = new Error("The page went away mid-read.");
    const { declared, page } = makeCapturePage(async (): Promise<number> => { throw failure; });

    await assert.rejects(emulateCaptureSurface(page, FITTED_SURFACE), (error: Error): boolean => error === failure, "the read's failure reaches the caller");
    assert.equal(declared.length, 0, "no override is declared when the density is unknown");
  });

  test("reads the density before it declares the surface", async () => {

    /* Ordering is the whole mechanism: a declaration issued ahead of the read would re-declare the launch default, leaving the page reporting a density the
     * surface was never emulated at. Holding the read open on a deferred forces the question rather than leaving it to microtask coincidence.
     */
    const { promise, resolve } = Promise.withResolvers<number>();
    const { declared, page } = makeCapturePage(() => promise);
    const pending = emulateCaptureSurface(page, FITTED_SURFACE);

    await immediate();

    assert.equal(declared.length, 0, "nothing is declared while the read is still pending");

    resolve(2);

    await pending;

    assert.deepEqual(declared.map((viewport) => viewport.deviceScaleFactor), [2], "the declaration lands exactly once, after the read resolved, at the density read");
  });

  test("declares the surface it is given whatever preset the running configuration holds", async () => {

    /* A capture page declares the stream's own surface, which the stream decided when it registered, so a preset saved since then must not reach the page.
     * Configuring 4K puts a preset in the running configuration that differs from the surface passed, and the declaration still carries the surface passed.
     */
    const originalPreset = CONFIG.streaming.qualityPreset;

    CONFIG.streaming.qualityPreset = "4k";

    try {

      const { declared, page } = makeCapturePage(async (): Promise<number> => 2);

      const surface = await emulateCaptureSurface(page, FITTED_SURFACE);

      assert.deepEqual(declared, [{ deviceScaleFactor: 2, ...FITTED_SURFACE }], "the surface passed is declared, not the running 4K preset");
      assert.deepEqual(surface, FITTED_SURFACE, "the returned dimensions are the surface passed");
    } finally {

      CONFIG.streaming.qualityPreset = originalPreset;
    }
  });
});

describe("the capture page's visible size", () => {

  // The surface the rows declare: a fitted size that is no preset's, at a density of 2.
  const SURFACE = { height: 576, width: 1024 };

  // The size the visible size is declared at, as Chrome's command takes it.
  const VISIBLE = { height: SURFACE.height, width: SURFACE.width };

  /**
   * Builds a capture page double that keeps the override it was handed as its standing record, as Puppeteer does, and answers each CDP session the row's
   * factory builds, every step a row reads filed on one timeline.
   * @param session - Builds the session the page's createCDPSession answers. Defaults to one that answers every command.
   * @returns The page, its timeline, the sessions it created, and the command the session answers.
   */
  const makeSizedPage = (session: (timeline: string[]) => Promise<FakeCdpSession> = async (timeline): Promise<FakeCdpSession> => new FakeCdpSession(null, {

    "Emulation.setVisibleSize": async (): Promise<void> => { timeline.push("visible"); }
  })): { created: FakeCdpSession[]; page: Page; timeline: string[] } => {

    const created: FakeCdpSession[] = [];
    const timeline: string[] = [];

    let standing: Nullable<DeclaredSurface> = null;

    const page = {

      createCDPSession: async (): Promise<FakeCdpSession> => {

        const answered = await session(timeline);

        created.push(answered);

        return answered;
      },
      evaluate: async (): Promise<number> => 2,
      setViewport: async (viewport: DeclaredSurface): Promise<void> => {

        timeline.push("viewport");
        standing = viewport;
      },
      viewport: (): Nullable<DeclaredSurface> => standing
    } as unknown as Page;

    return { created, page, timeline };
  };

  test("declares the visible size at the surface after the override, on one session the page keeps", async () => {

    const { created, page, timeline } = makeSizedPage();

    await emulateCaptureSurface(page, SURFACE);

    assert.deepEqual(timeline, [ "viewport", "visible" ], "the visible size goes out after the override that would otherwise reset it");
    assert.equal(created.length, 1, "on one session");
    assert.deepEqual(firstOf(created, "session").sent, [{ method: "Emulation.setVisibleSize", params: VISIBLE }], "at the surface's width and height");
    assert.equal(firstOf(created, "session").detachCalls, 0, "and the session stays attached, since Chrome restores the size when it detaches");
  });

  test("re-sends the visible size after each re-affirmed override, on the session the page already holds", async () => {

    const { created, page, timeline } = makeSizedPage();

    await emulateCaptureSurface(page, SURFACE);
    await reaffirmCaptureSurface(page);
    await reaffirmCaptureSurface(page);

    assert.deepEqual(timeline, [ "viewport", "visible", "viewport", "visible", "viewport", "visible" ], "each re-affirmation re-sends the size after its override");
    assert.equal(created.length, 1, "on the one session the emulation created");
    assert.ok(firstOf(created, "session").sent.every(({ params }) => (JSON.stringify(params) === JSON.stringify(VISIBLE))), "at the same size every time");
    assert.equal(firstOf(created, "session").detachCalls, 0, "and the session stays attached");
  });

  test("warns once and goes on when Chrome refuses the session, the re-affirmation then sending nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const refusal = new Error("Protocol error: Target closed.");
    const { created, page, timeline } = makeSizedPage(async (): Promise<FakeCdpSession> => { throw refusal; });

    await assert.doesNotReject(emulateCaptureSurface(page, SURFACE), "the emulation resolves with the override declared");
    await reaffirmCaptureSurface(page);

    assert.deepEqual(timeline, [ "viewport", "viewport" ], "the overrides went out, and no visible size beside them");
    assert.equal(created.length, 0, "with no session made");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "The capture page's visible size could not be declared, so an embedded player may paint " +
      "only part of the capture: %s.", formatError(refusal) ]], "one warning, naming the refusal");
  });

  test("warns once per page when Chrome refuses the command, however many re-affirmations it refuses", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const { created, page } = makeSizedPage(async (): Promise<FakeCdpSession> => new FakeCdpSession(null, {

      "Emulation.setVisibleSize": async (): Promise<void> => { throw new Error("'Emulation.setVisibleSize' wasn't found."); }
    }));

    await emulateCaptureSurface(page, SURFACE);
    await reaffirmCaptureSurface(page);
    await reaffirmCaptureSurface(page);

    assert.equal(firstOf(created, "session").sent.length, 3, "every re-affirmation still tried the command");
    assert.equal(warn.mock.calls.length, 1, "and the page warned once");
  });

  test("propagates the stream's end rather than warning", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const abort = new EvaluateAbortError();
    const { page } = makeSizedPage(async (): Promise<FakeCdpSession> => { throw abort; });

    await assert.rejects(emulateCaptureSurface(page, SURFACE), (error: unknown): boolean => (error === abort), "the emulation rejects with the stream's end");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
  });
});

describe("emulateLayoutSurface", () => {

  test("declares the preset's dimensions at the display's own density", async () => {

    /* The layout declaration is the whole surface a page that is laid out but never captured needs: the preset's dimensions, with the density left at Chrome's
     * disable value so the display's own is what the page renders at. The declaration is read back rather than assumed, because the returned dimensions are what
     * the capture probe holds its constraints to.
     */
    const { declared, page } = makeCapturePage(async (): Promise<number> => 2);
    const viewport = getPresetViewport(CONFIG);

    const surface = await emulateLayoutSurface(page);

    assert.deepEqual(declared, [{ deviceScaleFactor: 0, height: viewport.height, width: viewport.width }],
      "one override, at the preset size with the density override disabled");
    assert.deepEqual(surface, { height: viewport.height, width: viewport.width }, "the declared dimensions come back for the caller to hold its capture to");
  });

  test("derives the declared dimensions from a non-default preset rather than a fixed pair", async () => {

    /* The configured default preset and the getter's own fallback resolve to the same dimensions, so those numbers alone cannot tell a config-driven declaration
     * from a hardcoded one. Configuring 4K moves the expected dimensions away from both and makes the distinction observable.
     */
    const originalPreset = CONFIG.streaming.qualityPreset;

    CONFIG.streaming.qualityPreset = "4k";

    try {

      const { declared, page } = makeCapturePage(async (): Promise<number> => 2);

      const surface = await emulateLayoutSurface(page);

      assert.deepEqual(declared, [{ deviceScaleFactor: 0, height: 2160, width: 3840 }], "the 4K preset is declared, still at the display's own density");
      assert.deepEqual(surface, { height: 2160, width: 3840 }, "the returned dimensions follow the preset");
    } finally {

      CONFIG.streaming.qualityPreset = originalPreset;
    }
  });
});

/* The page double the re-affirmation rows run against, in makeCapturePage's shape with a viewport reader beside the recording setter: viewport answers with the
 * standing record a row hands it, and setViewport records each declaration in call order, or rejects with the failure a row hands it. The page answers nothing
 * else, because the re-issue reads the standing record and declares it back, and that is all it does.
 * @param options - The standing record the page reports and the setter failure to simulate.
 * @param options.setViewportError - The error setViewport rejects with, when the row wants a failing declaration.
 * @param options.viewport - The record page.viewport() answers with. Null models a page carrying no emulation at all.
 * @returns The recorded declarations and the page to hand to reaffirmCaptureSurface.
 */
function makeReaffirmPage(options: { setViewportError?: Error; viewport: Nullable<DeclaredSurface> }): { declared: DeclaredSurface[]; page: Page } {

  const declared: DeclaredSurface[] = [];

  return {

    declared,
    page: {

      setViewport: async (viewport: DeclaredSurface): Promise<void> => {

        if(options.setViewportError) {

          throw options.setViewportError;
        }

        declared.push(viewport);
      },
      viewport: (): Nullable<DeclaredSurface> => options.viewport
    } as unknown as Page
  };
}

describe("reaffirmCaptureSurface", () => {

  test("re-issues the page's standing viewport once through the viewport setter", async () => {

    /* Deliberately not a preset size. No quality preset is 1400x788, so this declaration can only come from an implementation that re-declares the page's own
     * standing record - one that reached for the configured preset would declare a preset's dimensions and fail here.
     */
    const { declared, page } = makeReaffirmPage({ viewport: { deviceScaleFactor: 2, height: 788, width: 1400 } });

    await reaffirmCaptureSurface(page);

    assert.deepEqual(declared, [{ deviceScaleFactor: 2, height: 788, width: 1400 }], "one declaration, carrying exactly the standing record the page reports");
  });

  test("declares nothing for a page whose standing density is zero", async () => {

    // A layout page declares a density of 0, Chrome's disable value, which marks it as a page nobody captures, and the guard is what makes the re-issue safe to
    // fire at any page from any trigger.
    const { declared, page } = makeReaffirmPage({ viewport: { deviceScaleFactor: 0, height: 1080, width: 1920 } });

    await reaffirmCaptureSurface(page);

    assert.deepEqual(declared, [], "nothing is declared on a page carrying no explicit density");
  });

  test("declares nothing for a page carrying no viewport at all", async () => {

    // The launch declares no default viewport, so a page PrismCast never declares a surface on reports a null record. The record itself has to be tested, not only
    // the density it would carry.
    const { declared, page } = makeReaffirmPage({ viewport: null });

    await reaffirmCaptureSurface(page);

    assert.deepEqual(declared, [], "nothing is declared on an un-emulated page");
  });

  test("rejects with the viewport setter's own rejection", async () => {

    // Establishment's own re-affirmation runs on a resource stack that unwinds on any throw, so the failure has to reach the caller unaltered rather than being
    // swallowed here.
    const failure = new Error("synthetic viewport rejection");
    const { page } = makeReaffirmPage({ setViewportError: failure, viewport: { deviceScaleFactor: 2, height: 788, width: 1400 } });

    await assert.rejects(reaffirmCaptureSurface(page), (error: Error): boolean => error === failure, "the setter's own rejection reaches the caller");
  });
});

/* The doubles the topology, creator and adapter rows share. A page here answers only what those rows actually call - whether it is closed, the URL it reports,
 * the browser it belongs to, the title an identification writes into it, its focus emulation, and its close.
 */
interface WindowPageStub {

  // The browser the page names as its own. Set by the browser double below.
  browser: Nullable<Browser>;

  // How many times the page was closed, so a row can tell a page the creator cleaned up from one it handed back.
  closeCalls: number;

  // The listeners waiting for the page's close, which closeStub fires the way Chrome's close of the tab would.
  closeListeners: (() => void)[];

  // Whether the page reports itself closed.
  closed: boolean;

  // Every focus-emulation flag the page was handed, in order, so a row can assert what the creator did to the page it opened.
  focusEmulations: boolean[];

  page: Page;

  // The title the page wears, which an identification writes its token into and puts back.
  title: string;
}

/**
 * Builds a page double for the topology, creator, and adapter rows. A page no window world lists as a tab is one the capture extension cannot name, the answer
 * a page whose identification finds no tab comes back as.
 * @param options - What the page reports about itself.
 * @param options.closed - Whether the page reports itself closed.
 * @param options.focusEmulationError - The error the page's focus emulation rejects with, for a row that wants a page refusing to be presented.
 * @param options.url - The URL the page reports. Defaults to a plain-origin one.
 * @returns The double.
 */
function makeWindowPage(options: { closed?: boolean; focusEmulationError?: Error; url?: string } = {}): WindowPageStub {

  const stub: WindowPageStub = { browser: null, closeCalls: 0, closeListeners: [], closed: options.closed ?? false, focusEmulations: [], page: null as unknown as Page,
    title: "" };

  stub.page = {

    browser: (): Nullable<Browser> => stub.browser,
    close: async (): Promise<void> => {

      stub.closeCalls++;
    },
    emulateFocusedPage: async (enabled: boolean): Promise<void> => {

      stub.focusEmulations.push(enabled);

      if(options.focusEmulationError) {

        throw options.focusEmulationError;
      }
    },

    // The identification's writes: the token, answered with the title the page wore before it, and that title put back while the token still stands.
    evaluate: async (_write: unknown, ...args: string[]): Promise<string | undefined> => {

      const [ value, marker ] = args;

      if(marker === undefined) {

        const previous = stub.title;

        stub.title = value ?? "";

        return previous;
      }

      if(stub.title === marker) {

        stub.title = value ?? "";
      }

      return undefined;
    },
    isClosed: (): boolean => stub.closed,
    once: (event: string, listener: () => void): void => {

      if(event === "close") {

        stub.closeListeners.push(listener);
      }
    },
    url: (): string => options.url ?? "https://example.test/page"
  } as unknown as Page;

  return stub;
}

/**
 * Closes a page double the way Chrome's close of its tab reaches Puppeteer: the page reads as closed and every listener waiting for the close hears it once.
 * @param stub - The page double to close.
 */
function closeStub(stub: WindowPageStub): void {

  stub.closed = true;

  for(const listener of stub.closeListeners.splice(0)) {

    listener();
  }
}

/* The capture extension's view of a browser's windows, the one table every read of the shared window and every command to it goes through. The double is that
 * table: the windows the extension lists with their states, the tabs each holds, and every command it was asked for. Its worker runs each function it is handed
 * for real, against a chrome namespace over the table, as the real worker does, and its answer crosses back by value. Which tabs the double lists is independent
 * of the pages a browser double reports, which is how a row has Puppeteer's page list leave out a tab the extension still lists.
 */
interface WindowWorld {

  // The window commands the extension was asked for, in order, each as the state and the window's id.
  commands: string[];

  // Each tab a create was asked for, in order, as whether it was asked selected and the window it named.
  creates: { active: boolean; windowId: number }[];

  // Closes a page's tab, and its window with it once that window holds no other tab, and fires the page's close.
  close: (stub: WindowPageStub) => void;

  // The deps a kept window runs through: the world's lookup, and the open a successor goes through, which no row reaches unless it hands one in.
  deps: (open?: SharedWindowDeps["open"]) => SharedWindowDeps;

  extension: CaptureExtension;

  // Whether every read of the windows fails, the way a read of a worker that stopped answering does.
  failReads: boolean;

  // A hold a read waits on before it answers, keyed by the read's ordinal, for a row that has one read answer after another resolve's renewal, or never.
  holds: Map<number, Promise<void>>;

  // Whether a create lands its tab in the window it names, as Chrome's does. A world that does not lands none, so an open through it falls back to a plain page.
  lands: boolean;

  lookup: SharedWindowDeps["getCaptureExtension"];

  // The id the next window a creation opens takes. Chrome never gives a window the id of one that closed, and neither does the world.
  nextWindowId: number;

  // Moves a page's tab into a window, as a user's drag does, opening that window when the extension lists none by its id and closing the one the tab left once
  // it holds no other tab.
  move: (stub: WindowPageStub, windowId: number) => void;

  // How many reads of the windows began.
  reads: number;

  // Lists a page as a tab in a window, opening the window, minimized, when the extension lists none by its id.
  tab: (windowId: number, options?: Parameters<typeof makeWindowPage>[0]) => WindowPageStub;

  // The tabs the extension lists, each with its page and the window it sits in.
  tabs: Map<number, { stub: WindowPageStub; windowId: number }>;

  // The window the extension lists a page's tab in, or undefined when it lists no tab for the page.
  windowOf: (stub: WindowPageStub) => number | undefined;

  // Each window the extension lists, with its state.
  windows: Map<number, string>;
}

/**
 * Builds a window world.
 * @returns The world, listing no window until a row lists a tab.
 */
function makeWindowWorld(): WindowWorld {

  let nextTabId = 100;

  // Closes a window once it holds no tab, as Chrome closes a window whose last tab closes or is dragged out.
  const pruneWindow = (windowId: number): void => {

    if(!Array.from(world.tabs.values()).some((tab) => tab.windowId === windowId)) {

      world.windows.delete(windowId);
    }
  };

  const world: WindowWorld = {

    close: (stub: WindowPageStub): void => {

      const entry = Array.from(world.tabs).find(([ , tab ]) => tab.stub === stub);

      if(entry) {

        world.tabs.delete(entry[0]);
        pruneWindow(entry[1].windowId);
      }

      closeStub(stub);
    },
    commands: [],
    creates: [],
    deps: (open?: SharedWindowDeps["open"]): SharedWindowDeps => ({

      getCaptureExtension: world.lookup,
      open: open ?? (async (): Promise<Page> => { throw new Error("This row expects no open."); })
    }),
    extension: null as unknown as CaptureExtension,
    failReads: false,
    holds: new Map(),
    lands: false,
    lookup: (): CaptureBrowser => ({ extension: world.extension }) as unknown as CaptureBrowser,
    move: (stub: WindowPageStub, windowId: number): void => {

      const tab = Array.from(world.tabs.values()).find((candidate) => candidate.stub === stub);

      if(!tab) {

        return;
      }

      const left = tab.windowId;

      tab.windowId = windowId;

      if(!world.windows.has(windowId)) {

        world.windows.set(windowId, "normal");
      }

      pruneWindow(left);
    },
    nextWindowId: 1000,
    reads: 0,
    tab: (windowId: number, options?: Parameters<typeof makeWindowPage>[0]): WindowPageStub => {

      const stub = makeWindowPage(options);

      world.tabs.set(nextTabId++, { stub, windowId });

      if(!world.windows.has(windowId)) {

        world.windows.set(windowId, "minimized");
      }

      return stub;
    },
    tabs: new Map(),
    windowOf: (stub: WindowPageStub): number | undefined => Array.from(world.tabs.values()).find((tab) => tab.stub === stub)?.windowId,
    windows: new Map()
  };

  // The chrome namespace the worker functions read: the windows with their tabs, a window's command, the tabs an identification looks through, and a create,
  // which lands its tab in the window it names, listed under the URL it was asked for, only in a world that lands tabs.
  const chrome = {

    tabs: {

      create: async (properties: { active: boolean; url: string; windowId: number }): Promise<{ active: boolean; id: number; windowId: number }> => {

        world.creates.push({ active: properties.active, windowId: properties.windowId });

        if(!world.lands || !world.windows.has(properties.windowId)) {

          throw new Error("The window world lands no tab.");
        }

        const id = nextTabId;

        world.tab(properties.windowId, { url: properties.url });

        return { active: properties.active, id, windowId: properties.windowId };
      },
      query: async (query: { windowId?: number }): Promise<{ id: number; title: string; windowId: number }[]> => Array.from(world.tabs)
        .filter(([ , tab ]) => (query.windowId === undefined) || (tab.windowId === query.windowId))
        .map(([ id, tab ]) => ({ id, title: tab.stub.title, windowId: tab.windowId }))
    },
    windows: {

      getAll: async (query: { populate?: boolean }): Promise<{ id: number; state: string; tabs?: { id: number }[] }[]> => {

        await world.holds.get(++world.reads);

        if(world.failReads) {

          throw new Error("The capture extension's worker did not answer.");
        }

        return Array.from(world.windows, ([ id, state ]) => ({ id, state, ...(query.populate ? { tabs: Array.from(world.tabs).filter(([ , tab ]) => tab.windowId === id)
          .map(([tabId]) => ({ id: tabId })) } : {}) }));
      },
      update: async (id: number, properties: { state: string }): Promise<{ id: number; state: string }> => {

        world.commands.push(properties.state + ":" + String(id));

        if(!world.windows.has(id)) {

          throw new Error("No window with id: " + String(id) + ".");
        }

        world.windows.set(id, properties.state);

        return { id, state: properties.state };
      }
    }
  };

  world.extension = {

    evaluate: async (signal: AbortSignal, target: unknown, ...args: unknown[]): Promise<unknown> => {

      signal.throwIfAborted();

      // The answer is waited on under the signal, as the launcher's evaluate waits on its worker, so a bound that lapses ends a read the world never answers.
      const answer = await waitWithSignal((runInNewContext("(" + String(target) + ")", { chrome }) as (...params: unknown[]) => Promise<unknown>)(...args),
        signal);

      return (answer === undefined) ? undefined : JSON.parse(JSON.stringify(answer)) as unknown;
    },
    lifetime: new AbortController().signal
  } as unknown as CaptureExtension;

  return world;
}

/**
 * Builds a browser double over a set of page doubles and tells each page which browser owns it. Each row builds its own, so one row's recorded identity is never
 * another's, unless it hands in the published browser.
 * @param stubs - The page doubles the browser reports, in the order it reports them.
 * @param browser - The browser double to report them through. Defaults to a fresh one; a row that needs the published browser hands that in.
 * @returns The browser double.
 */
function makeTopologyBrowser(stubs: WindowPageStub[], browser = {} as unknown as Browser): Browser {

  (browser as unknown as { pages: () => Promise<Page[]> }).pages = async (): Promise<Page[]> => stubs.map((stub) => stub.page);

  for(const stub of stubs) {

    stub.browser = browser;
  }

  return browser;
}

// A topology browser whose page creation a renewal reaches, and what each creation was handed and answered with. See makeRenewingBrowser.
interface RenewingBrowser {

  browser: Browser;

  // The page doubles the creations answered with, in order. Each joins the pages the browser reports.
  created: WindowPageStub[];

  // The options of every page creation, in order.
  creations: unknown[];
}

/**
 * Builds a topology browser whose newPage answers a page double the way Chrome's create does, and records each creation. A creation asking for a window lists
 * its page as the one tab of a new window in the world; any other lists no tab, which leaves a plain page wherever Chrome would put it. Its target wait answers
 * the tab the world lists wearing the URL an open marked it with, so an open through a world that lands tabs claims the tab its create landed.
 * @param world - The window world a created window joins.
 * @param stubs - The page doubles the browser reports, in the order it reports them. Each page a creation answers with is appended.
 * @param options - What a creation does, and the browser it is made on.
 * @param options.browser - The browser double to make it on. Defaults to a fresh one; a reinstatement acts only for the published browser.
 * @param options.hold - A promise each creation waits on before it answers, so a row can overlap resolves on one creation.
 * @returns The browser double and what its creations recorded.
 */
function makeRenewingBrowser(world: WindowWorld, stubs: WindowPageStub[], options: { browser?: Browser; hold?: Promise<void> } = {}): RenewingBrowser {

  const browser = makeTopologyBrowser(stubs, options.browser);
  const renewing: RenewingBrowser = { browser, created: [], creations: [] };
  const targetOf = (stub: WindowPageStub): Target => ({ page: async (): Promise<Page> => stub.page, url: (): string => stub.page.url() }) as unknown as Target;

  (browser as unknown as { waitForTarget: (predicate: (target: Target) => boolean) => Promise<Target> }).waitForTarget =
    async (predicate: (target: Target) => boolean): Promise<Target> => {

      const tab = Array.from(world.tabs.values()).find((candidate) => predicate(targetOf(candidate.stub)));

      if(!tab) {

        throw new Error("No tab the world lists matched the target wait.");
      }

      return targetOf(tab.stub);
    };

  (browser as unknown as { newPage: (pageOptions?: { type?: string }) => Promise<Page> }).newPage = async (pageOptions?: { type?: string }): Promise<Page> => {

    renewing.creations.push(pageOptions);

    await options.hold;

    const stub = (pageOptions?.type === "window") ? world.tab(world.nextWindowId++) : makeWindowPage();

    stub.browser = browser;
    stubs.push(stub);
    renewing.created.push(stub);

    return stub.page;
  };

  return renewing;
}

// The creator's collaborators and what each recorded. See makeCreatorWorld.
interface CreatorWorld {

  browser: Browser;

  // Every call the injected open received, in order: the browser it was handed and the context it was asked to open with.
  calls: { browser: Browser; context: OpenSharedWindowTabContext }[];

  // The options of every page created on the browser directly, which a creator opening through the injected open never does.
  directCreations: unknown[];

  open: (browser: Browser, context: OpenSharedWindowTabContext) => Promise<Page>;

  // The doubles behind the pages the injected open handed back, in order.
  opened: WindowPageStub[];
}

/**
 * Builds the creator's collaborators: a stand-in for the injected open that hands back a fresh page double on every call and records what the call was given, and
 * a browser double that records any page created on it directly.
 * @param pageOptions - What every page the injected open hands back is built with, for a row that needs the page to behave a particular way.
 * @returns The browser double, the injected open, and what each of them recorded.
 */
function makeCreatorWorld(pageOptions?: Parameters<typeof makeWindowPage>[0]): CreatorWorld {

  const world: CreatorWorld = {

    browser: {

      newPage: async (options?: unknown): Promise<Page> => {

        world.directCreations.push(options);

        return makeWindowPage().page;
      }
    } as unknown as Browser,
    calls: [],
    directCreations: [],
    open: async (browser: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      world.calls.push({ browser, context });

      const stub = makeWindowPage(pageOptions);

      world.opened.push(stub);

      return stub.page;
    },
    opened: []
  };

  return world;
}

/* The identity is a WeakMap keyed on the browser, so every row here builds its own browser double and its own window world: one row's recorded window can never
 * be another's, and there is nothing to reset between them. None of these browsers is the published one, so no reinstatement opens anything for them.
 */
describe("noteSharedWindow and resolveSharedWindow", () => {

  test("records the window the capture extension lists the resting tab in, and answers it while the extension lists it", async () => {

    // The open lands each tab in the window this answers, so a window the user opened beside it is never the answer, however its tabs are listed.
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([ world.tab(11), resting ]);

    await noteSharedWindow(browser, resting.page, world.deps());

    assert.equal(await resolveSharedWindow(browser), 7, "the window the extension lists the resting tab in is the answer");
  });

  test("answers the recorded window while the extension lists it, whatever Puppeteer's page list holds", async () => {

    /* Puppeteer can stop listing a tab Chrome still holds, so a window read through its page list reads as empty while it stands. The extension's list is the one
     * the answer is read from: here Puppeteer lists no page at all, then only a page of the window the user opened.
     */
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const elsewhere = world.tab(11);
    const browser = makeTopologyBrowser([]);

    await noteSharedWindow(browser, resting.page, world.deps());

    assert.equal(await resolveSharedWindow(browser), 7, "with no page listed, the recorded window is still the answer");

    makeTopologyBrowser([elsewhere], browser);

    assert.equal(await resolveSharedWindow(browser), 7, "and with only another window's page listed");
  });

  test("reads the windows afresh at every resolve, so a window that closes is not the answer at the next one", async () => {

    // A user can close or empty the window at any time and nothing says so, so an answer kept from an earlier read would name a window that is gone.
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([resting]);

    await noteSharedWindow(browser, resting.page, world.deps());

    assert.equal(await resolveSharedWindow(browser), 7, "the window is the answer while it stands");

    world.move(resting, 11);

    assert.equal(await resolveSharedWindow(browser), undefined, "and once its last tab is dragged out it is not, nothing opening for a browser not published");
  });

  test("keeps the resting tab when the windows cannot be read, and records the window from that tab at the next resolve that can", async () => {

    // A browser left with no page stops answering, so the launch keeps its tab whatever the read answers, and the identity follows once the windows can be read.
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([resting]);

    world.failReads = true;

    await noteSharedWindow(browser, resting.page, world.deps());

    assert.equal(resting.closeListeners.length, 1, "the tab is kept though its window could not be read");
    assert.equal(await resolveSharedWindow(browser), undefined, "and while the windows cannot be read there is no window to answer");

    world.failReads = false;

    assert.equal(await resolveSharedWindow(browser), 7, "the next resolve that can read them records the tab's window and answers it");
  });

  test("records nothing when the extension lists no tab for the page the identity is read from", async () => {

    // An identity recorded from a reading that never happened would land every tab in a window nobody named, so a page the extension cannot name records nothing.
    const world = makeWindowWorld();
    const unlisted = makeWindowPage();
    const browser = makeTopologyBrowser([ unlisted, world.tab(11) ]);

    await noteSharedWindow(browser, unlisted.page, world.deps());

    assert.equal(await resolveSharedWindow(browser), undefined, "with nothing recorded there is no window to answer, so the open falls back");
  });

  test("opens no window for a browser that is not the published one, though its recorded window is gone", async () => {

    // A shutdown and a restart unpublish the browser before Chrome closes its pages, and a window opened then would land in a browser on its way out.
    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [resting]);

    await noteSharedWindow(browser, resting.page, world.deps());

    world.move(resting, 11);

    assert.equal(await resolveSharedWindow(browser), undefined, "no window comes back");
    assert.deepEqual(creations, [], "and no window is opened");
  });
});

describe("CaptureLaunchError", () => {

  test("composes a cause into its message as the message less its period, a colon, the cause chain and a period", () => {

    // The launch failure's log line prints the message alone, so the cause has to travel inside it. The chain is formatErrorChain's, a named link included.
    const thrown = new Error("connectHost is not defined");

    thrown.name = "ReferenceError";

    const cause = new Error("The capture extension's handshake failed.", { cause: thrown });
    const error = new CaptureLaunchError("The capture extension did not connect within 3 seconds.", { cause });

    assert.equal(error.message, "The capture extension did not connect within 3 seconds: The capture extension's handshake failed: ReferenceError: connectHost is " +
      "not defined.");
    assert.equal(error.cause, cause, "the cause itself is kept");
    assert.equal(error.name, "CaptureLaunchError", "and the type the setup layer answers with a back-off is unchanged");
  });

  test("keeps a message with no cause as given", () => {

    assert.equal(new CaptureLaunchError("Capture system verification failed after 3 attempts.").message, "Capture system verification failed after 3 attempts.");
    assert.equal(new CaptureLaunchError("The capture extension could not be installed.", {}).message, "The capture extension could not be installed.",
      "options that carry no cause leave the message alone as well");
  });
});

describe("createDiscoveryPage", () => {

  test("opens the page through the tab-selection module's open with the shared-window topology, and creates no page on the browser itself", async () => {

    /* The creation contract in one row. The injected open is what places the tab in the shared window, and it cannot do that without the topology answers this
     * module owns, so the row reads the very record the capture page opens with rather than a pair that merely behaves alike. A page created on the browser
     * directly would land wherever Chrome placed it, which is why the browser double records its own creations.
     */
    const { browser, calls, directCreations, open, opened } = makeCreatorWorld();

    const page = await createDiscoveryPage(browser, open);

    assert.equal(calls.length, 1, "the injected open is asked exactly once");

    const call = firstOf(calls, "open call");

    assert.equal(call.browser, browser, "for the browser the creator was handed");
    assert.deepEqual(call.context, { deps: SHARED_WINDOW_TOPOLOGY }, "with the topology alone, so the open runs on its own ceiling and clock");
    assert.equal(call.context.deps, SHARED_WINDOW_TOPOLOGY, "and the topology is the one shared record rather than a copy of it");
    assert.equal(SHARED_WINDOW_TOPOLOGY.resolveWindow, resolveSharedWindow, "whose window answer is this module's resolver");
    assert.deepEqual(directCreations, [], "no page is created on the browser directly");
    assert.equal(page, firstOf(opened, "opened page").page, "the opened page is what comes back");
  });

  test("presents the page it opens as visible and focused", async () => {

    /* A background tab of the minimized shared window is a document Chrome does not present on its own, and every wait a walk makes - a visible selector, a
     * condition polled from inside the page - needs a presented document to make progress. Presenting the page is what buys those waits. The mechanism is
     * Puppeteer's own page method, so what the row observes is the flag the creator handed it, not protocol traffic.
     */
    const { browser, open, opened } = makeCreatorWorld();

    await createDiscoveryPage(browser, open);

    const discovery = firstOf(opened, "opened page");

    assert.deepEqual(discovery.focusEmulations, [true], "the opened page is presented once, with the emulation turned on");
    assert.equal(discovery.closeCalls, 0, "a page that accepted the emulation is handed back rather than closed");
  });

  test("closes the page it opened when the emulation is refused, and fails with the refusal", async () => {

    /* A page that will not be presented is one no walk can use, and nothing else holds it at this point: the caller never receives it and the managed-page
     * sweep has never seen it. So the creator closes it, which closes its tab, and lets the refusal through as it stands.
     */
    const focusEmulationError = new Error("Focus emulation refused.");
    const { browser, open, opened } = makeCreatorWorld({ focusEmulationError });

    await assert.rejects(createDiscoveryPage(browser, open), (error: unknown) => error === focusEmulationError,
      "the creation fails with the refusal itself rather than a wrapping of it");

    const discovery = firstOf(opened, "opened page");

    assert.equal(discovery.closeCalls, 1, "the page the creator opened is closed exactly once");
  });
});

describe("prepareLoginPage", () => {

  test("prepares a login tab with the preparer of the strategy its URL resolves to, and leaves a tab on a site whose strategy declares none alone", async () => {

    /* Login reaches the preparers only through this composition, so the row drives it as login does: a fresh tab and the URL it is about to load. The Fios
     * strategy declares a preparer that registers its store finder and its document preparation as new-document scripts, Hulu's registers the shared channel
     * name normalizer, and HBO Max's strategy declares none.
     */
    const answering = (): FakePage => makeFakePage({ onEvaluateOnNewDocument: (registration) => { registration.resolve({ identifier: "script" }); } });
    const fios = answering();
    const hulu = answering();
    const hbo = answering();

    await prepareLoginPage(fios.page, "https://tv.verizon.com/watch/home/");
    await prepareLoginPage(hulu.page, "https://www.hulu.com/live");
    await prepareLoginPage(hbo.page, "https://play.hbomax.com/");

    assert.equal(fios.newDocumentScripts.length, 2, "the Fios tab carries its strategy's new-document scripts before it loads");
    assert.equal(fios.newDocumentScripts[1]?.args[1], "tv.verizon.com", "the second being the document preparation, handed the site's host");
    assert.equal(hulu.newDocumentScripts.length, 1, "the Hulu tab carries the shared normalizer its strategy's preparer registers");
    assert.equal(hbo.newDocumentScripts.length, 0, "and a tab on a site whose strategy declares no preparer registers nothing");
  });
});

describe("makeFocusReaffirmCallback", () => {

  /* Every row below drives the factory with an injected re-issue and an injected clock, and reads one shared timeline: the re-issue pushes "shot" as it is
   * called and the clock pushes "sleep:<ms>" as each wait is requested, so a row asserts the interleaving of shots and waits directly instead of inferring it
   * from two arrays that were filled independently. A second array records the page each re-issue was handed, which is what tells one page's shots from
   * another's - page doubles are bare objects, so identity is the only comparison that means anything about them.
   *
   * The durations and counts here are written as literals on purpose. Deriving them from the ladder constant the module holds would make every row follow any
   * edit to it, a wrong one included; literals make a deliberate change to the rungs a conscious update here.
   */
  const recordShot = (timeline: string[], targets: Page[]): ((target: Page) => Promise<void>) => async (target: Page): Promise<void> => {

    timeline.push("shot");
    targets.push(target);
  };

  /* A Clock that records each wait into a shared timeline as the ladder asks for it and forwards every call to a TestClock of its own. Recording at registration
   * is what keeps a row's literal timeline exact: the entry lands in the order the ladder requested the wait, not the order the drain later releases it. The
   * inner clock is handed back so a row drains exactly the schedule it recorded.
   */
  const recordWaits = (timeline: string[], prefix = "sleep:"): Clock & { inner: TestClock } => {

    const inner = new TestClock();

    return {

      delay: async (ms: number, init?: { signal?: AbortSignal }): Promise<void> => {

        timeline.push(prefix + String(ms));

        return inner.delay(ms, init);
      },
      inner,
      monotonic: (): number => inner.monotonic(),
      now: (): number => inner.now(),
      schedule: (callback: () => void, ms: number, init?: { repeat?: boolean }): Disposable => inner.schedule(callback, ms, init)
    };
  };

  test("runs the full interleaved ladder from one invocation, every shot against its own page", async () => {

    /* The ladder's whole purpose is that its shots straddle the compositor's switch, and only the interleaving of waits and re-issues shows that: an immediate
     * shot, then a wait for each rung's remaining distance from the activation with a shot behind it. The page identity is carried along because a callback that
     * ignored its page would re-issue against whatever page the caller happened to hold, which on a multi-stream browser is somebody else's capture.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];
    const clock = recordWaits(timeline);
    const running = makeFocusReaffirmCallback(page, recordShot(timeline, targets), clock)();

    await drainClock(clock.inner);
    await running;

    assert.deepEqual(timeline, [ "shot", "sleep:250", "shot", "sleep:500", "shot", "sleep:750", "shot", "sleep:1500", "shot" ],
      "an immediate shot and four rungs, each waiting only the distance left to its own offset from the activation");
    assert.equal(targets.length, 5, "five shots, one per rung plus the immediate one");
    assert.ok(targets.every((target) => target === page), "every shot re-issued against the callback's own page");
  });

  test("a later invocation supersedes an in-flight ladder and runs a full schedule of its own", async () => {

    /* A second activation landing inside an older ladder's window needs rungs timed from its own moment - the compositor switch it has to outlast is its own,
     * not the earlier one's. The generation counter is what hands it that: the older ladder returns at its next check and the newer one owns the schedule.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    // The virtual clock parks the first ladder on its first rung, so the second activation lands squarely inside it - the case the generation counter exists for.
    const clock = recordWaits(timeline);
    const callback = makeFocusReaffirmCallback(page, recordShot(timeline, targets), clock);
    const superseded = callback();

    await immediate();

    assert.equal(targets.length, 1, "the first activation fired its immediate shot and parked on its first rung");
    assert.equal(clock.inner.pending, 1, "and that rung is the only wait registered");

    const newer = callback();

    await drainClock(clock.inner);
    await newer;
    await superseded;

    assert.equal(targets.length, 6, "the second activation fired its own immediate shot and its own four rungs, and the superseded ladder returned at its " +
      "generation check rather than firing again");
    assert.deepEqual(timeline, [ "shot", "sleep:250", "shot", "sleep:250", "shot", "sleep:500", "shot", "sleep:750", "shot", "sleep:1500", "shot" ],
      "the second activation's rungs are spaced from its own moment, not from what the first activation had left to run");
  });

  test("near-simultaneous invocations fire both immediate shots but only the newer one's rung schedule", async () => {

    /* One tab activation fires the window's focus event more than once. Both invocations take their immediate shot, which costs nothing and is the shot most
     * likely to matter, and then the older schedule collapses into the newer one a few milliseconds behind it rather than the two running side by side.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    const clock = recordWaits(timeline);
    const callback = makeFocusReaffirmCallback(page, recordShot(timeline, targets), clock);
    const both = Promise.all([ callback(), callback() ]);

    await drainClock(clock.inner);
    await both;

    assert.equal(targets.length, 6, "two immediate shots and exactly one full rung schedule");

    // The two ladders interleave microtask by microtask, so the waits are compared as a set: four from the schedule that survived, one from the one that
    // returned at its first check.
    assert.deepEqual(timeline.filter((entry) => entry.startsWith("sleep:")).toSorted(), [ "sleep:1500", "sleep:250", "sleep:250", "sleep:500", "sleep:750" ],
      "the superseded ladder waited once before returning, and the surviving one waited its four rungs");
  });

  test("a rejecting shot is swallowed and the rest of the ladder still fires", async () => {

    // A focus event races page teardown by nature - the tab a user selects can be the one a terminating stream is closing - and the page-side caller has nowhere
    // to put a rejection. A rung that fails also says nothing about the next one, which fires a moment later against a page that may well have settled by then.
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    const record = recordShot(timeline, targets);
    const clock = recordWaits(timeline);

    const callback = makeFocusReaffirmCallback(page, async (target: Page): Promise<void> => {

      await record(target);

      if(targets.length === 1) {

        throw new Error("synthetic re-issue rejection");
      }
    }, clock);

    const running = callback();

    // The expectation is attached before the clock is driven, so a rejection escaping mid-drive is observed rather than left unhandled.
    const settled = assert.doesNotReject(() => running, "the callback resolves rather than rejecting into the page's focus handler");

    await drainClock(clock.inner);
    await settled;

    assert.equal(targets.length, 5, "the immediate shot's rejection did not stop the four rungs behind it");
  });

  test("an all-rejecting ladder never rejects outward, and a fresh activation still gets a fresh ladder", async () => {

    /* Nothing here gives up early: a shot that fails is one the next rung retries a moment later, and the count below is exactly what a consecutive-failure
     * guard would fall short of. Recovery is structural rather than earned - the next activation runs a full ladder whether or not this one accomplished
     * anything - so a regression that tied a fresh schedule to a past success would surface here.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    const record = recordShot(timeline, targets);
    const clock = recordWaits(timeline);

    const callback = makeFocusReaffirmCallback(page, async (target: Page): Promise<void> => {

      await record(target);

      throw new Error("synthetic re-issue rejection");
    }, clock);

    const first = callback();
    const firstSettled = assert.doesNotReject(() => first, "the first activation resolves even though every one of its shots failed");

    await drainClock(clock.inner);
    await firstSettled;

    assert.equal(targets.length, 5, "every rung fired, none of them skipped over the failures ahead of it");

    const second = callback();
    const secondSettled = assert.doesNotReject(() => second, "so does the activation after it");

    await drainClock(clock.inner);
    await secondSettled;

    assert.equal(targets.length, 10, "a fresh activation runs a fresh full ladder");
  });

  test("one page's activation leaves another page's in-flight ladder alone", async () => {

    /* The counter lives inside each callback's own closure, so two capture pages cannot reach each other's schedules. Were it shared, a click on a second stream's
     * tab would cut the first stream's heal short and leave that capture composing the window's view of the page.
     */
    const firstPage = {} as unknown as Page;
    const secondPage = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    // Each page's ladder runs on a clock of its own, so the first page's stays parked on its first rung while the second page's activation runs to completion -
    // which is what makes the second landing genuinely mid-schedule rather than after the fact.
    const firstClock = recordWaits(timeline, "first:sleep:");
    const secondClock = recordWaits(timeline);
    const record = recordShot(timeline, targets);
    const firstRun = makeFocusReaffirmCallback(firstPage, record, firstClock)();

    await immediate();

    assert.equal(firstClock.inner.pending, 1, "the first page's ladder is parked on its first rung");

    const secondRun = makeFocusReaffirmCallback(secondPage, record, secondClock)();

    await drainClock(secondClock.inner);
    await secondRun;

    await drainClock(firstClock.inner);
    await firstRun;

    assert.equal(targets.filter((target) => target === firstPage).length, 5, "the first page's ladder ran its full schedule across the second page's activation");
    assert.equal(targets.filter((target) => target === secondPage).length, 5, "the second page's ladder ran a full schedule of its own");
    assert.equal(targets.length, 10, "neither page received a shot meant for the other");
  });

  test("a shot that never settles parks its own ladder without blocking the next activation", async () => {

    /* A CDP send against a page on its way out can hang rather than reject. The ladder holding it parks mid-schedule, which costs nothing: it holds no timer, it
     * blocks no later activation, and if its shot ever does settle, the generation check ahead of the next rung sends it home.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise: hung, resolve: settleHungShot } = Promise.withResolvers<void>();

    const record = recordShot(timeline, targets);
    const clock = recordWaits(timeline);

    const callback = makeFocusReaffirmCallback(page, async (target: Page): Promise<void> => {

      await record(target);

      // The very first shot never settles on its own; every shot after it behaves normally.
      if(targets.length === 1) {

        await hung;
      }
    }, clock);

    void callback();

    await immediate();

    assert.equal(targets.length, 1, "the first activation is parked inside its immediate shot");
    assert.equal(clock.inner.pending, 0, "a ladder parked inside a shot holds no wait at all");

    const second = callback();
    const secondSettled = assert.doesNotReject(() => second, "a second activation runs to completion regardless");

    await drainClock(clock.inner);
    await secondSettled;

    assert.equal(targets.length, 6, "the parked ladder cost the second activation nothing");

    settleHungShot();

    await immediate();

    assert.equal(targets.length, 6, "the parked ladder's late shot found a newer generation and stopped there");
  });
});

describe("installActivationHeal", () => {

  // A page's install waits under the evaluate wrapper's default bound, which arms on the system clock, so each row drives it through the timer mock.
  const BOUND_MS = 15000;

  /**
   * Builds a page double that records each install in its turn, holding open the install the row names and answering the other.
   * @param heldInstall - The install to hold open.
   * @returns The page double, and the installs in the order they began.
   */
  const makeInstallPage = (heldInstall: "binding" | "listener"): { events: string[]; page: Page } => {

    const events: string[] = [];
    const held = Promise.withResolvers<undefined>();
    const install = async (name: "binding" | "listener"): Promise<void> => {

      events.push(name);

      return (name === heldInstall) ? held.promise : undefined;
    };

    return { events, page: { evaluateOnNewDocument: async (): Promise<void> => install("listener"),
      exposeFunction: async (): Promise<void> => install("binding") } as unknown as Page };
  };

  /**
   * Reads whether an install has settled, so a row can read it still out short of its bound.
   * @param installing - The install.
   * @returns The reader.
   */
  const watchAnswer = (installing: Promise<void>): (() => boolean) => {

    let answered = false;
    const mark = (): void => { answered = true; };

    void installing.then(mark, mark);

    return (): boolean => answered;
  };

  test("rejects a binding held past its bound", async (t) => {

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const { events, page } = makeInstallPage("binding");
    const installing = installActivationHeal(page, { clock: new TestClock(), reaffirm: async (): Promise<void> => undefined });
    const answered = watchAnswer(installing);

    t.mock.timers.tick(BOUND_MS - 1);
    await immediate();

    assert.equal(answered(), false, "the install is still out a millisecond short of its bound");
    assert.deepEqual(events, ["binding"], "the binding goes first, and nothing follows it while it is out");

    t.mock.timers.tick(1);

    await assert.rejects(installing, EvaluateTimeoutError);
  });

  test("rejects a listener held past its bound", async (t) => {

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const { events, page } = makeInstallPage("listener");
    const installing = installActivationHeal(page, { clock: new TestClock(), reaffirm: async (): Promise<void> => undefined });
    const answered = watchAnswer(installing);

    await until(() => events.includes("listener"), "the listener's registration to stand open");

    assert.deepEqual(events, [ "binding", "listener" ], "the listener follows the binding");

    t.mock.timers.tick(BOUND_MS - 1);
    await immediate();

    assert.equal(answered(), false, "the install is still out a millisecond short of its bound");

    t.mock.timers.tick(1);

    await assert.rejects(installing, EvaluateTimeoutError);
  });

  test("hands the page one binding, whose invocation runs the focus ladder against that page on the injected clock", async () => {

    // The binding is the heal's one trigger, so the row drives it as the page's focus listener does and reads the shots the injected re-issue records.
    const bindings: (() => Promise<void>)[] = [];
    const clock = new TestClock();
    const shots: Page[] = [];
    const page = {

      evaluateOnNewDocument: async (): Promise<void> => undefined,
      exposeFunction: async (_name: string, handler: () => Promise<void>): Promise<void> => { bindings.push(handler); }
    } as unknown as Page;

    await installActivationHeal(page, { clock, reaffirm: async (target: Page): Promise<void> => { shots.push(target); } });

    assert.equal(bindings.length, 1, "the install hands the page exactly one binding");

    const ladder = firstOf(bindings, "binding")();

    await drainClock(clock);
    await ladder;

    assert.equal(shots.length, 5, "the immediate shot and one per rung");
    assert.ok(shots.every((target) => target === page), "each against the page the heal was installed on");
  });
});

describe("installStreamPageLogging", () => {

  /* Each row emits on the page double from the test's own body, outside any stream's context, the way Puppeteer delivers a page's events from its session's
   * callbacks. The mocked logger reads the stream context at the moment a warning is written, so a handler not bound to the context of its install would log
   * under no stream at all and read as such here.
   */
  const install = async (streamId: string): Promise<FakePage> => {

    const fake = makeFakePage();

    registerManagedPage(fake.page);

    await runWithStreamContext({ streamId }, async (): Promise<void> => {

      installStreamPageLogging(fake.page);
    });

    return fake;
  };

  test("warns for a renderer crash on the stream's page, under that stream's context", async (t) => {

    const warnings: [ string, string | undefined ][] = [];

    t.mock.method(LOG, "warn", (message: string): void => { warnings.push([ message, getStreamContext()?.streamId ]); });

    const fake = await install("crash-current");

    fake.emit("error", new Error("Page crashed!"));

    assert.deepEqual(warnings, [[ "The stream's page crashed its renderer.", "crash-current" ]], "one warning, written under the stream the page belongs to");

    unregisterManagedPage(fake.page);
  });

  test("logs nothing for a crash on a page its stream retired", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const fake = await install("crash-retired");

    // Every retirement of a stream's page, a replacement's swap among them, releases the page from management before it closes it.
    unregisterManagedPage(fake.page);
    fake.emit("error", new Error("Page crashed!"));

    assert.equal(warn.mock.callCount(), 0, "a retired page says nothing");
  });

  /**
   * Builds a dialog double that answers the type and message given and counts every answer it is given, so a row reads that the listener answered nothing.
   * @param type - The dialog's type.
   * @param message - The site's message.
   * @returns The double, beside a count of the accept and dismiss calls it received.
   */
  const makeDialog = (type: string, message: string): { answers: () => number; dialog: unknown } => {

    let answers = 0;

    const answer = async (): Promise<void> => { answers++; };

    return { answers: (): number => answers, dialog: { accept: answer, dismiss: answer, message: (): string => message, type: (): string => type } };
  };

  test("warns for a dialog the stream's page opens, quoting its message without the trailing punctuation, and answers nothing", async (t) => {

    const warnings: [ string, string | undefined ][] = [];

    t.mock.method(LOG, "warn", (message: string, ...args: unknown[]): void => { warnings.push([ format(message, ...args), getStreamContext()?.streamId ]); });

    const fake = await install("dialog-current");
    const { answers, dialog } = makeDialog("alert", "Are you still watching?");

    fake.emit("dialog", dialog);

    assert.deepEqual(warnings, [[ "The stream's page opened an alert dialog, which is left unanswered. It says \"Are you still watching\".", "dialog-current" ]],
      "one warning, written under the stream the page belongs to");
    assert.equal(answers(), 0, "the dialog is neither accepted nor dismissed");

    unregisterManagedPage(fake.page);
  });

  test("gives each dialog type its article and leaves out a message that is empty", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const fake = await install("dialog-types");

    fake.emit("dialog", makeDialog("beforeunload", "").dialog);
    fake.emit("dialog", makeDialog("confirm", "Leave this page.").dialog);

    assert.deepEqual(warn.mock.calls.map((call) => format(...(call.arguments as [ string, ...unknown[] ]))), [
      "The stream's page opened a beforeunload dialog, which is left unanswered.",
      "The stream's page opened a confirm dialog, which is left unanswered. It says \"Leave this page\"."
    ]);

    unregisterManagedPage(fake.page);
  });

  test("quotes a message that spans lines on the warning's one line, its line breaks collapsed to single spaces", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const fake = await install("dialog-lines");

    // A blank line, a Windows line ending and the indent after a break each collapse into the one space between the message's lines.
    fake.emit("dialog", makeDialog("confirm", "Are you still watching?\n\nPress OK to keep playing.\r\n  The stream pauses otherwise!\n").dialog);

    assert.deepEqual(warn.mock.calls.map((call) => format(...(call.arguments as [ string, ...unknown[] ]))), [
      "The stream's page opened a confirm dialog, which is left unanswered. It says \"Are you still watching? Press OK to keep playing. The stream pauses " +
        "otherwise\"."
    ], "one warning on one line, the message's trailing punctuation stripped after its last line break");

    unregisterManagedPage(fake.page);
  });

  test("logs nothing for a dialog on a page its stream retired", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const fake = await install("dialog-retired");
    const { answers, dialog } = makeDialog("prompt", "Enter your zip code.");

    unregisterManagedPage(fake.page);
    fake.emit("dialog", dialog);

    assert.equal(warn.mock.callCount(), 0, "a retired page says nothing");
    assert.equal(answers(), 0, "and answers nothing");
  });
});

describe("observeCaptureExtensionClosed", () => {

  // The reader's world: the browser and extension doubles, the close a row triggers, the injected mark, and the marks it received.
  interface ClosedWorld {

    browser: Browser;
    close: () => void;
    deps: { markImpaired: (browser: Browser, reason: string) => Promise<void> };
    extension: CaptureExtension;
    marks: { browser: Browser; reason: string }[];
  }

  /**
   * Builds the reader's world: a capture extension whose recording context closes when the row says so, a browser whose connection the row sets, and the marks
   * the injected impairment received.
   * @param connected - Whether the browser reads as connected when the recording context closes.
   * @returns The world.
   */
  function makeClosedWorld(connected: boolean): ClosedWorld {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const closed = Promise.withResolvers<void>();
    const marks: { browser: Browser; reason: string }[] = [];

    return {

      browser: { connected } as unknown as Browser,
      close: (): void => { closed.resolve(); },
      deps: { markImpaired: async (browser: Browser, reason: string): Promise<void> => { marks.push({ browser, reason }); } },
      extension: { closed: closed.promise } as unknown as CaptureExtension,
      marks
    };
  }

  test("marks a connected browser impaired once its recording context closes, and not before", async () => {

    // The offscreen document holds every recording, so a document that has gone leaves a browser that can start no capture; the mark is what runs the relaunch.
    const world = makeClosedWorld(true);

    observeCaptureExtensionClosed(world.browser, world.extension, world.deps);

    await immediate();

    assert.equal(world.marks.length, 0, "nothing is marked while the recording context stands");

    world.close();

    await immediate();

    assert.equal(world.marks.length, 1, "the close marks the browser, once");
    assert.equal(world.marks[0]?.browser, world.browser, "the browser marked is the one whose extension closed");
    assert.equal(world.marks[0].reason, "the capture extension's recording context closed", "with the reason the impairment alarm carries");
  });

  test("marks nothing when the browser has disconnected by the time its recording context closes", async () => {

    // Negative test: a browser that has gone is the disconnect handler's to relinquish, and its server closing settles the context's close as well, so the reader
    // has to leave that browser alone rather than mark it on the way out.
    const world = makeClosedWorld(false);

    observeCaptureExtensionClosed(world.browser, world.extension, world.deps);
    world.close();

    await immediate();

    assert.equal(world.marks.length, 0, "a disconnected browser is never marked");
  });
});

describe("emitCurrentSystemStatus", () => {

  test("does not throw and reports the expected runtime metrics shape on the SSE bus when state changes", async () => {

    // The function reads runtime metrics and emits a SystemStatus to the SSE bus. The emitter dedupes on the fields the page renders from the status (Chrome's
    // connection and capture mark, the memory in whole megabytes, the active streams and the limit), so consecutive calls with identical values fire only once -
    // we wrap a single call here and verify either no emission (already-cached values match) or a well-shaped one. Either outcome confirms the function does not
    // throw and the emitted shape matches the documented contract when it does emit.
    const captured: { event: string; data: unknown }[] = [];

    const unsubscribe = subscribeToStatus((event, data) => {

      if(event === "systemStatusChanged") {

        captured.push({ data, event });
      }
    });

    try {

      await emitCurrentSystemStatus();
    } finally {

      unsubscribe();
    }

    // Capture is opportunistic: the emitter may have skipped if the cached state already matched. When an event was emitted, we verify the documented shape.
    if(captured.length > 0) {

      const status = captured[0]?.data as {
        browser: { captureImpaired: boolean; connected: boolean; pageCount: number };
        memory: number;
        streams: { active: number; limit: number };
        uptime: number;
      };

      assert.ok(status, "status object captured");
      assert.equal(typeof status.browser.captureImpaired, "boolean", "browser.captureImpaired is a boolean");
      assert.equal(typeof status.browser.connected, "boolean", "browser.connected is a boolean");
      assert.equal(typeof status.browser.pageCount, "number", "browser.pageCount is a number");
      assert.ok(Number.isInteger(status.memory), "memory is a whole number of megabytes");
      assert.equal(typeof status.streams.active, "number", "streams.active is a number");
      assert.equal(typeof status.streams.limit, "number", "streams.limit is a number");
      assert.equal(typeof status.uptime, "number", "uptime is a number");

      // No browser launched in the unit-test environment, so the connected flag must be false, the page count must be zero, and there is no ready browser for a
      // capture-impairment mark to live on.
      assert.equal(status.browser.captureImpaired, false, "no browser -> no impairment mark");
      assert.equal(status.browser.connected, false, "no browser -> not connected");
      assert.equal(status.browser.pageCount, 0, "no browser -> zero pages");
    }
  });

  test("does not throw on repeated calls (the dedupe path inside emitSystemStatusChanged)", async () => {

    // Boundary: emitSystemStatusChanged caches the prior status and only fires the SSE event when something meaningful changed. Calling emitCurrentSystemStatus
    // twice in a row must not throw even when the second emission is suppressed by the cache.
    await assert.doesNotReject(() => emitCurrentSystemStatus(), "first call");
    await assert.doesNotReject(() => emitCurrentSystemStatus(), "second call");
  });
});

describe("composeSystemStatus", () => {

  test("a connected browser reads as connected with its page count, and a published browser whose connection dropped does not", () => {

    /* The branch no unit row reaches through the emitter, because the emitter reads its browser from the installed adapter, and no row installs one that has
     * published a browser. The composition is asserted whole, so a composer that dropped or renamed a field fails here, and the browser double carries only the
     * connection the composer reads. The dropped connection is the contrast that tells a read of the browser's connection apart from a composer that answers
     * connected for any published browser.
     */
    const facts = { captureImpaired: true, memory: 412, pageCount: 3, streams: { active: 2, limit: 10 }, uptime: 120 };

    assert.deepEqual(composeSystemStatus({ ...facts, browser: { connected: true } }), {

      browser: { captureImpaired: true, connected: true, pageCount: 3 },
      memory: 412,
      streams: { active: 2, limit: 10 },
      uptime: 120
    }, "the connected browser's status carries every fact it was composed from");

    assert.equal(composeSystemStatus({ ...facts, browser: { connected: false } }).browser.connected, false, "a dropped connection reads as not connected");
  });
});

describe("ensureDataDirectory legacy-artifact purge", () => {

  test("removes a pre-existing chrome.pid file (legacy artifact from PrismCast < 1.10.3)", async () => {

    // Simulate an upgraded install: the user has a stale chrome.pid file from a previous version. We create one in the tempDataDir, run ensureDataDirectory,
    // and assert the file is gone. This is the masterclass test for "don't litter on upgrade" - the purge happens transparently as part of normal startup.
    const legacyChromePid = path.join(tempDataDir, "chrome.pid");

    writeFileSync(legacyChromePid, "12345");

    assert.equal(existsSync(legacyChromePid), true, "sentinel chrome.pid is in place before ensureDataDirectory runs");

    await ensureDataDirectory();

    assert.equal(existsSync(legacyChromePid), false, "ensureDataDirectory purged the legacy chrome.pid file");
  });

  test("is a no-op when chrome.pid is absent (steady state)", async () => {

    // The common case after the first purge: ensureDataDirectory runs cleanly with no chrome.pid to remove. ENOENT is silenced inside the purge helper, so
    // there is nothing to assert beyond "does not throw."
    const legacyChromePid = path.join(tempDataDir, "chrome.pid");

    if(existsSync(legacyChromePid)) {

      rmSync(legacyChromePid, { force: true });
    }

    await assert.doesNotReject(async () => ensureDataDirectory());
  });
});

describe("seedProfilePreferences", () => {

  test("creates the Default directory and a seeded Preferences file on a profile Chrome has never launched", async () => {

    // The fresh-install case: no Default directory, no Preferences file. The seed has to create both, because Chrome reads the profile before it writes one and
    // an unpacked extension is refused without the flag already in place.
    await withTempDir(async (dir) => {

      const profileDir = path.join(dir, "chromedata");

      seedProfilePreferences(profileDir, false);

      const preferencesPath = path.join(profileDir, "Default", "Preferences");

      assert.equal(existsSync(preferencesPath), true, "the seed created the Preferences file");

      const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as { extensions: { ui: { developer_mode: boolean } } };

      assert.equal(written.extensions.ui.developer_mode, true);
    });
  });

  test("preserves every existing preference when it seeds the flag", () => {

    // The upgrade case: a profile that has been in use carries the user's whole Chrome configuration, including an extensions branch of its own. Losing any of
    // it would silently reset the user's browser, so the seed merges rather than replaces.
    const profileDir = path.join(tempDataDir, "merge-profile");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(path.join(profileDir, "Default", "Preferences"), JSON.stringify({

      extensions: { settings: { abcdef: { state: 1 } }, ui: { "other_flag": 7 } },
      profile: { name: "Person 1" }
    }));

    seedProfilePreferences(profileDir, false);

    const written = JSON.parse(readFileSync(path.join(profileDir, "Default", "Preferences"), "utf8")) as {
      extensions: { settings: { abcdef: { state: number } }; ui: { developer_mode: boolean; other_flag: number } };
      profile: { name: string };
    };

    assert.equal(written.extensions.ui.developer_mode, true, "the flag was seeded");
    assert.equal(written.extensions.ui.other_flag, 7, "sibling keys inside extensions.ui survive");
    assert.equal(written.extensions.settings.abcdef.state, 1, "sibling branches inside extensions survive");
    assert.equal(written.profile.name, "Person 1", "unrelated top-level branches survive");
  });

  test("does not rewrite the file when the flag is already set", () => {

    // Every launch calls the seed, so the steady state has to cost nothing. We write the file in a shape JSON.stringify would never reproduce (indented, with a
    // key order the seed does not preserve) and assert the bytes come back identical - a rewrite of any kind would normalize them.
    const profileDir = path.join(tempDataDir, "already-seeded-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");
    const original = JSON.stringify({ extensions: { ui: { "developer_mode": true } } }, null, 2);

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, original);

    assert.equal(seedProfilePreferences(profileDir, false), false, "a profile asked for no approval holds none");
    assert.equal(readFileSync(preferencesPath, "utf8"), original, "an already-seeded profile is left byte-identical");
  });

  test("warns and leaves the file alone when the Preferences file is not parseable", (t) => {

    // A truncated or corrupt Preferences file must never take a launch down with it. Chrome regenerates a file it cannot parse, so the right response is one
    // warning and no write...the next launch seeds the replacement.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const profileDir = path.join(tempDataDir, "corrupt-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, "{ this is not json");

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    assert.equal(readFileSync(preferencesPath, "utf8"), "{ this is not json", "the unparseable file is left untouched");
    assert.equal(warn.mock.callCount(), 1, "exactly one warning is emitted");
  });

  test("warns and leaves the file alone when the Preferences file parses to something other than an object", (t) => {

    // JSON.parse happily returns null, a number, or an array for a file that is valid JSON but not a settings object. Merging into any of those is impossible,
    // so the seed treats them the same way it treats corruption.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const profileDir = path.join(tempDataDir, "array-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, "[]");

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    assert.equal(readFileSync(preferencesPath, "utf8"), "[]", "the unusable file is left untouched");
    assert.equal(warn.mock.callCount(), 1, "exactly one warning is emitted");
  });

  test("replaces a non-object extensions branch rather than abandoning the seed", () => {

    // Defensive: a Preferences file whose extensions key holds a scalar cannot be descended into. Chrome never writes such a file, but the seed still has to
    // reach its target rather than throw on a property assignment against a primitive.
    const profileDir = path.join(tempDataDir, "scalar-branch-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: "unexpected", profile: { name: "Person 1" } }));

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as { extensions: { ui: { developer_mode: boolean } }; profile: { name: string } };

    assert.equal(written.extensions.ui.developer_mode, true, "the flag was seeded into a rebuilt extensions branch");
    assert.equal(written.profile.name, "Person 1", "unrelated branches still survive");
  });

  test("replaces an array extensions branch rather than descending into it", () => {

    // An array is an object to typeof, so a test that stopped there would hand the seed an array to write a named key into, a key JSON.stringify then drops.
    // The branch is rebuilt as an object instead.
    const profileDir = path.join(tempDataDir, "array-branch-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: [], profile: { name: "Person 1" } }));

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as { extensions: { ui: { developer_mode: boolean } }; profile: { name: string } };

    assert.equal(written.extensions.ui.developer_mode, true, "the flag was seeded into a rebuilt extensions branch");
    assert.equal(written.profile.name, "Person 1", "unrelated branches still survive");
  });

  test("replaces a null ui branch one level down while keeping its siblings", () => {

    // A null is an object to typeof as well, and this one sits at the second level, so the row covers the descent into extensions.ui as well as the top level.
    const profileDir = path.join(tempDataDir, "null-branch-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: { settings: { abcdef: { state: 1 } }, ui: null } }));

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as {
      extensions: { settings: { abcdef: { state: number } }; ui: { developer_mode: boolean } };
    };

    assert.equal(written.extensions.ui.developer_mode, true, "the flag was seeded into a rebuilt ui branch");
    assert.equal(written.extensions.settings.abcdef.state, 1, "the sibling branch inside extensions survives");
  });

  /* The rows below read Chrome's saved-login approval, which the seed sets while a service that asks Chrome has automatic login on and removes otherwise. Each
   * reads the answer the seed gives, which is whether the preferences as it leaves them hold the approval, beside the file itself.
   */

  // The preferences these rows read back: developer mode, and the approval as the profile branch records it beside the branch's other keys.
  interface ApprovalPreferences {

    extensions: { ui: { developer_mode: boolean } };
    profile?: { name?: string; was_auto_sign_in_first_run_experience_shown?: boolean };
  }

  // The permission bits of a file's mode.
  const modeOf = (filePath: string): number => statSync(filePath).mode & 0o777;

  test("seeds the approval into a profile Chrome has never launched, in a new file only its owner can read, leaving nothing beside it", async () => {

    await withTempDir(async (dir) => {

      const profileDir = path.join(dir, "chromedata");
      const preferencesPath = path.join(profileDir, "Default", "Preferences");

      assert.equal(seedProfilePreferences(profileDir, true), true, "the seed answers that the profile holds the approval");

      const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as ApprovalPreferences;

      assert.equal(written.extensions.ui.developer_mode, true, "developer mode is seeded beside it");
      assert.equal(written.profile?.was_auto_sign_in_first_run_experience_shown, true, "the approval is seeded");
      assert.equal(modeOf(preferencesPath), 0o600, "a new file is written for its owner alone");
      assert.deepEqual(readdirSync(path.dirname(preferencesPath)), ["Preferences"], "the renamed write leaves no temporary file behind");
    });
  });

  test("adds the approval to a seeded profile and removes it again, keeping every other preference in the profile branch", () => {

    const profileDir = path.join(tempDataDir, "approval-toggle-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: { ui: { "developer_mode": true } }, profile: { name: "Person 1" } }));

    assert.equal(seedProfilePreferences(profileDir, true), true, "a profile asked for the approval holds it");

    const added = JSON.parse(readFileSync(preferencesPath, "utf8")) as ApprovalPreferences;

    assert.equal(added.profile?.was_auto_sign_in_first_run_experience_shown, true, "the approval was added though developer mode needed nothing");
    assert.equal(added.profile.name, "Person 1", "the profile branch keeps its other keys");

    assert.equal(seedProfilePreferences(profileDir, false), false, "and once asked for none, it holds none");

    const removed = JSON.parse(readFileSync(preferencesPath, "utf8")) as ApprovalPreferences;

    assert.ok(removed.profile, "the profile branch stays");
    assert.equal(Object.hasOwn(removed.profile, "was_auto_sign_in_first_run_experience_shown"), false, "the approval was removed");
    assert.equal(removed.profile.name, "Person 1", "and the branch's other keys survive its removal");
    assert.equal(removed.extensions.ui.developer_mode, true, "while developer mode stays seeded");
  });

  test("removes an approval a person gave, even one Chrome recorded as false, since only a missing key reads as no approval", () => {

    const profileDir = path.join(tempDataDir, "approval-false-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: { ui: { "developer_mode": true } }, profile: { "was_auto_sign_in_first_run_experience_shown": false } }));

    assert.equal(seedProfilePreferences(profileDir, false), false);

    const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as ApprovalPreferences;

    assert.equal(Object.hasOwn(written.profile ?? {}, "was_auto_sign_in_first_run_experience_shown"), false, "the recorded key was removed");
  });

  test("does not rewrite the file when developer mode and the approval are already in place", () => {

    // The second steady state: a profile seeded while a service asks Chrome. The file is indented, a shape JSON.stringify as the seed calls it never produces,
    // so any rewrite would show in its bytes.
    const profileDir = path.join(tempDataDir, "approval-seeded-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");
    const original = JSON.stringify({ extensions: { ui: { "developer_mode": true } }, profile: { "was_auto_sign_in_first_run_experience_shown": true } }, null, 2);

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, original);

    assert.equal(seedProfilePreferences(profileDir, true), true, "a profile asked for the approval it already holds still holds it");
    assert.equal(readFileSync(preferencesPath, "utf8"), original, "an already-seeded profile is left byte-identical");
  });

  test("keeps an existing file's permissions across the renamed write", () => {

    const profileDir = path.join(tempDataDir, "permissions-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ profile: { name: "Person 1" } }));
    chmodSync(preferencesPath, 0o640);

    assert.equal(seedProfilePreferences(profileDir, true), true);
    assert.equal(modeOf(preferencesPath), 0o640, "the replacement takes the permissions of the file it replaced");
    assert.deepEqual(readdirSync(path.dirname(preferencesPath)), ["Preferences"], "and leaves no temporary file behind");
  });

  test("answers what the file held when the write fails, with one warning and the file as it was", (t) => {

    // A Default directory the process cannot write to refuses the temporary file, so the seed's write fails before anything reaches the file Chrome reads.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const cases = [
      { approval: false, label: "a profile that held the approval still holds it when its removal fails", recorded: true },
      { approval: true, label: "a profile that held none still holds none when the approval's write fails", recorded: false }
    ];

    for(const [ index, { approval, label, recorded } ] of cases.entries()) {

      const profileDir = path.join(tempDataDir, "unwritable-profile-" + String(index));
      const defaultDir = path.join(profileDir, "Default");
      const preferencesPath = path.join(defaultDir, "Preferences");
      const original = JSON.stringify({ extensions: { ui: { "developer_mode": true } }, profile: { "was_auto_sign_in_first_run_experience_shown": recorded } });

      mkdirSync(defaultDir, { recursive: true });
      writeFileSync(preferencesPath, original);
      chmodSync(defaultDir, 0o500);

      try {

        assert.equal(seedProfilePreferences(profileDir, approval), recorded, label);
        assert.equal(readFileSync(preferencesPath, "utf8"), original, "the file is left as it was");
      } finally {

        chmodSync(defaultDir, 0o700);
      }
    }

    assert.equal(warn.mock.callCount(), cases.length, "each failed write warns once");
  });

  test("answers false when it cannot read the file, whatever it was asked", (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const profileDir = path.join(tempDataDir, "unreadable-approval-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, "{ this is not json");

    assert.equal(seedProfilePreferences(profileDir, true), false, "an unparseable file holds no approval the seed can vouch for");

    writeFileSync(preferencesPath, "[]");

    assert.equal(seedProfilePreferences(profileDir, true), false, "and neither does a file that is not an object");
    assert.equal(readFileSync(preferencesPath, "utf8"), "[]", "the unusable file is left untouched");
    assert.equal(warn.mock.callCount(), 2, "each unreadable file warns once");
  });
});

describe("the lifecycle timers arm on the injected clock", () => {

  /* Both owners hold module-level registry bindings, so a row that ended without stopping its owner would leave the next start a no-op. Stopping both here is a
   * no-op when nothing is running and keeps each row independent of the one before it.
   */
  afterEach(() => {

    stopStalePageCleanup();
    stopBrowserRestartChecking();
  });

  test("the stale-page sweep arms one interval, ignores a second start, and is drained by its stop", () => {

    const clock = new TestClock();

    startStalePageCleanup(clock);

    assert.equal(clock.pending, 1, "the sweep's interval is armed on the injected clock");
    assert.deepEqual(clock.requested, [CONFIG.recovery.stalePageCleanupInterval], "the interval is the configured sweep cadence");

    // A second start while one is running changes nothing: without the running guard it would arm a second interval and orphan the first registry.
    startStalePageCleanup(clock);

    assert.equal(clock.pending, 1, "a second start armed nothing further");
    assert.equal(clock.requested.length, 1, "and asked the clock for nothing further");

    stopStalePageCleanup();

    // The drain is the proof the registry was disposed rather than merely forgotten: a skipped disposal would leave the interval on the clock's pending set.
    assert.equal(clock.pending, 0, "the stop drained the interval off the clock");
  });

  test("the restart check arms one interval, ignores a second start, and is drained by its stop", () => {

    // BROWSER_RESTART_CHECK_INTERVAL is module-private, so the row states its value (30 seconds) rather than reaching for the constant.
    const checkIntervalMs = 30000;
    const clock = new TestClock();

    startBrowserRestartChecking(clock);

    assert.equal(clock.pending, 1, "the eligibility check's interval is armed on the injected clock");
    assert.deepEqual(clock.requested, [checkIntervalMs], "the interval is the 30-second check cadence");

    startBrowserRestartChecking(clock);

    assert.equal(clock.pending, 1, "a second start armed nothing further");
    assert.equal(clock.requested.length, 1, "and asked the clock for nothing further");

    stopBrowserRestartChecking();

    assert.equal(clock.pending, 0, "the stop drained the check off the clock");
  });
});

describe("applyStalePageCleanupChanges", () => {

  /* The handler re-arms the running sweep on the clock its start received, so a row starts the sweep on a test clock and reads what the handler asked of it.
   * CONFIG holds the running interval and the candidate the saved one, so a handler that read CONFIG would re-arm at the interval it replaces.
   */
  const RUNNING_INTERVAL = CONFIG.recovery.stalePageCleanupInterval;
  const SAVED_INTERVAL = RUNNING_INTERVAL * 2;
  const CHANGE: ConfigChange = { current: SAVED_INTERVAL, path: "recovery.stalePageCleanupInterval", previous: RUNNING_INTERVAL };

  // The candidate a save hands the handler: the running configuration with the saved interval applied, while CONFIG still holds the running one.
  const makeNext = (): Config => {

    const next = structuredClone(CONFIG);

    next.recovery.stalePageCleanupInterval = SAVED_INTERVAL;

    return next;
  };

  // The timers armed on the system clock, read from the process's active resources, so a sweep a handler armed outside the row's clock shows up here.
  const countSystemTimers = (): number => process.getActiveResourcesInfo().filter((resource) => resource === "Timeout").length;

  // The sweep's owner holds a module-level binding, so a row that ended with the sweep running would leave the next row's start a no-op.
  afterEach(() => {

    stopStalePageCleanup();
  });

  test("a saved interval re-arms the running sweep at the saved cadence on the clock its start received", async () => {

    const clock = new TestClock();

    startStalePageCleanup(clock);

    assert.deepEqual(await applyStalePageCleanupChanges([CHANGE], makeNext()), [], "the handler refuses nothing");
    assert.deepEqual(clock.requested, [ RUNNING_INTERVAL, SAVED_INTERVAL ], "the start armed the running interval, and the save re-armed the saved one");
    assert.equal(clock.pending, 1, "the re-arm left one sweep interval pending rather than adding a second");
  });

  test("a saved interval arms nothing before the sweep starts or after it stops", async () => {

    const clock = new TestClock();
    const systemTimers = countSystemTimers();

    assert.deepEqual(await applyStalePageCleanupChanges([CHANGE], makeNext()), [], "the handler refuses nothing before a start");
    assert.deepEqual(clock.requested, [], "a save before the start asked the row's clock for nothing");
    assert.equal(countSystemTimers(), systemTimers, "a save before the start armed no sweep on the system clock");

    startStalePageCleanup(clock);
    stopStalePageCleanup();

    assert.deepEqual(await applyStalePageCleanupChanges([CHANGE], makeNext()), [], "the handler refuses nothing after a stop");
    assert.deepEqual(clock.requested, [RUNNING_INTERVAL], "only the start asked the row's clock for an interval");
    assert.equal(clock.pending, 0, "the stopped sweep stays drained");
    assert.equal(countSystemTimers(), systemTimers, "a save after the stop armed no sweep on the system clock");

    // A stop returns the owner to its unstarted state, so a later start arms a fresh sweep rather than finding the stopped one still held.
    const restarted = new TestClock();

    startStalePageCleanup(restarted);

    assert.equal(restarted.pending, 1, "a start after the stop armed a fresh sweep");
  });

  test("a change dispatched through the reactivity registry reaches the handler registered for the interval's path", async () => {

    const clock = new TestClock();

    startStalePageCleanup(clock);

    assert.deepEqual(await applyConfigChanges({ held: [], live: [CHANGE], nextStream: [] }, makeNext()), { realized: [CHANGE], rejected: [] },
      "the dispatch realized the change");
    assert.deepEqual(clock.requested, [ RUNNING_INTERVAL, SAVED_INTERVAL ], "the handler registered for the path re-armed the sweep on the row's clock");
  });

  test("the re-armed sweep reads the clock its start received when it fires", async (t) => {

    const clock = new TestClock();

    startStalePageCleanup(clock);
    await applyStalePageCleanupChanges([CHANGE], makeNext());

    /* With no browser ready the sweep returns before it reads the instant it judges staleness against, and this row runs before the adapter is installed, so it
     * reads which clock the fired callback reads, that instant's one source, the clock's monotonic reading. The test clock runs a due callback synchronously
     * inside its advance and keeps its own time in a private field, so each spy counts the callback's reads alone.
     */
    const sweepReads = t.mock.method(clock, "monotonic");
    const systemReads = t.mock.method(systemClock, "monotonic");

    clock.advance(SAVED_INTERVAL - 1);

    assert.equal(sweepReads.mock.callCount(), 0, "nothing fired before the saved cadence elapsed");
    assert.equal(systemReads.mock.callCount(), 0, "and nothing read the system clock");

    clock.advance(1);

    assert.equal(sweepReads.mock.callCount(), 1, "the re-armed sweep read the clock its start received when it fired");
    assert.equal(systemReads.mock.callCount(), 0, "and never read the system clock");
  });
});

describe("isBrowserIdleForRestart", () => {

  /* Each cause asks a different question of the same registry, and the whole point of extracting the decision is that the difference is readable rather than
   * spelled out at each guard. Maintenance is housekeeping, so it defers to any entry at all - replacing the browser under a tune in progress would fail that
   * tune for nothing better than a fresher instance. Impairment is a repair the tunes are waiting on, so it asks only what a teardown would destroy: a stream
   * that holds its page, or a page an operation still holds in flight. A single decision shared by the causes fails the deciding row below, where a pending entry
   * is present and nothing is established.
   */
  test("maintenance defers to any registered entry, established or not", () => {

    assert.equal(isBrowserIdleForRestart("maintenance", { establishedStreams: false, inFlightPages: 0, streamCount: 0 }), true,
      "an empty registry is the only state a maintenance restart runs in");
    assert.equal(isBrowserIdleForRestart("maintenance", { establishedStreams: false, inFlightPages: 0, streamCount: 1 }), false,
      "a pending entry defers scheduled maintenance");
    assert.equal(isBrowserIdleForRestart("maintenance", { establishedStreams: true, inFlightPages: 0, streamCount: 1 }), false,
      "and so does an established one");
  });

  test("impairment waits for nothing established and no page held in flight", () => {

    assert.equal(isBrowserIdleForRestart("impairment", { establishedStreams: false, inFlightPages: 0, streamCount: 0 }), true,
      "an idle browser is replaced at once");
    assert.equal(isBrowserIdleForRestart("impairment", { establishedStreams: true, inFlightPages: 0, streamCount: 1 }), false,
      "a stream established on this browser would be destroyed by the teardown");
    assert.equal(isBrowserIdleForRestart("impairment", { establishedStreams: false, inFlightPages: 1, streamCount: 0 }), false,
      "and so would a page another operation still holds");
    assert.equal(isBrowserIdleForRestart("impairment", { establishedStreams: true, inFlightPages: 2, streamCount: 3 }), false,
      "both together defer it too");
  });

  test("the deciding row: a pending entry alone defers maintenance but not the repair", () => {

    // The tune waiting on the relaunch is itself a pending entry with its page already released, so a repair that read the raw count could never run for it.
    const waitingTune = { establishedStreams: false, inFlightPages: 0, streamCount: 1 };

    assert.equal(isBrowserIdleForRestart("impairment", waitingTune), true, "the repair the waiting tune needs is not blocked by the waiting tune");
    assert.equal(isBrowserIdleForRestart("maintenance", waitingTune), false, "while housekeeping still defers to it");
  });

  test("approval waits as maintenance does, for an empty registry and no page held in flight", () => {

    assert.equal(isBrowserIdleForRestart("approval", { establishedStreams: false, inFlightPages: 0, streamCount: 0 }), true,
      "an empty registry with no page in flight is the only state an approval restart runs in");
    assert.equal(isBrowserIdleForRestart("approval", { establishedStreams: false, inFlightPages: 0, streamCount: 1 }), false,
      "the deciding row's pending entry defers it, where the repair's rule would not");
    assert.equal(isBrowserIdleForRestart("approval", { establishedStreams: false, inFlightPages: 1, streamCount: 0 }), false,
      "and so does a background page held in flight");
  });

  test("maintenance waits for a background page held in flight to close", () => {

    // A guide read or a login check holds its page in flight with no stream registered, and closing Chrome under it would end the person's read or check.
    assert.equal(isBrowserIdleForRestart("maintenance", { establishedStreams: false, inFlightPages: 1, streamCount: 0 }), false,
      "a page in flight defers scheduled maintenance");
  });
});

// BROWSER_MAX_AGE is module-private, so the rows state its value rather than reaching for the constant, and go red against a threshold that moves without them.
const MAX_AGE = 6 * 60 * 60 * 1000;

describe("decideBrowserRestart", () => {

  /* Each row reads the decision at the tick at which the rule and its mutant part, and at the tick before. The ticks fall every CHECK_INTERVAL_MS from an
   * instant of the row's own, and the quiet period is QUIET_PERIOD_MS, each module-private and so stated here.
   */
  const CHECK_INTERVAL_MS = 30000;
  const QUIET_PERIOD_MS = 300000;
  const START_MS = 1800000000;

  test("a restart falling due during a long quiet runs a quiet period after the tick that read it due, and waits at the tick before", () => {

    const dueSince = START_MS + (40 * CHECK_INTERVAL_MS);
    const moments = { dueSince, heldOffAt: null, quietSince: START_MS };

    assert.equal(decideBrowserRestart({ ...moments, at: dueSince }), "quiet", "the tick that read it due reads the long quiet and runs nothing");
    assert.equal(decideBrowserRestart({ ...moments, at: dueSince + QUIET_PERIOD_MS - CHECK_INTERVAL_MS }), "quiet", "the tick before the period has stood waits");
    assert.equal(decideBrowserRestart({ ...moments, at: dueSince + QUIET_PERIOD_MS }), "restart", "the tick a quiet period after it runs the restart");
  });

  test("a due restart under a stream waits, and its wait starts again from the next empty tick's reading", () => {

    const dueSince = START_MS;
    const quietSince = START_MS + (4 * CHECK_INTERVAL_MS);

    assert.equal(decideBrowserRestart({ at: START_MS + QUIET_PERIOD_MS, dueSince, heldOffAt: null, quietSince: null }), "wait",
      "a tick reading a stream holds no quiet reading and waits, however long the restart has been due");
    assert.equal(decideBrowserRestart({ at: quietSince + QUIET_PERIOD_MS - CHECK_INTERVAL_MS, dueSince, heldOffAt: null, quietSince }), "wait",
      "the tick before the fresh reading has stood the period waits");
    assert.equal(decideBrowserRestart({ at: quietSince + QUIET_PERIOD_MS, dueSince, heldOffAt: null, quietSince }), "restart",
      "and the tick a quiet period after it runs the restart");
  });

  test("with nothing due, the browser reads quiet once the reading has stood the period, and waits a tick short of it", () => {

    assert.equal(decideBrowserRestart({ at: START_MS + QUIET_PERIOD_MS - CHECK_INTERVAL_MS, dueSince: null, heldOffAt: null, quietSince: START_MS }), "wait",
      "a tick short of the period waits");
    assert.equal(decideBrowserRestart({ at: START_MS + QUIET_PERIOD_MS, dueSince: null, heldOffAt: null, quietSince: START_MS }), "quiet",
      "the tick at the period reads the browser quiet");
    assert.equal(decideBrowserRestart({ at: START_MS + QUIET_PERIOD_MS, dueSince: null, heldOffAt: START_MS + QUIET_PERIOD_MS, quietSince: START_MS }), "quiet",
      "and a hold-off moves no quiet with nothing due");
  });

  test("a hold-off starts a due restart's wait again from the moment it was stamped", () => {

    const heldOffAt = START_MS + (20 * CHECK_INTERVAL_MS);
    const moments = { dueSince: START_MS, heldOffAt, quietSince: START_MS };

    assert.equal(decideBrowserRestart({ ...moments, at: heldOffAt + QUIET_PERIOD_MS - CHECK_INTERVAL_MS }), "quiet", "the tick before the period has stood waits");
    assert.equal(decideBrowserRestart({ ...moments, at: heldOffAt + QUIET_PERIOD_MS }), "restart", "and the tick a quiet period after it runs the restart");
  });
});

/* The production ports are read as values and never called. A member wired to a function this suite can import is compared by identity, and one wired to a
 * module-private function is read by its name, the one handle the suite has on it.
 */
describe("defaultBrowserAdapterPorts", () => {

  test("wires each Chrome-facing port to the production function behind it", () => {

    assert.deepEqual(Object.keys(defaultBrowserAdapterPorts).toSorted(), [ "clock", "detectCapabilities", "launch", "launchCapture", "noteSharedWindow", "policy",
      "seedProfile", "terminateChrome" ], "the production set holds every Chrome-facing port and nothing beside them");
    assert.equal(defaultBrowserAdapterPorts.clock, systemClock, "time is the system clock");
    assert.equal(defaultBrowserAdapterPorts.launch, launch, "Chrome starts through puppeteer-core's own launch");
    assert.equal(defaultBrowserAdapterPorts.launchCapture, launchWithCaptureExtension, "handed to the capture module's launcher");
    assert.equal(defaultBrowserAdapterPorts.noteSharedWindow, noteSharedWindow, "the shared window is recorded by the module's own reader");
    assert.equal(defaultBrowserAdapterPorts.seedProfile, seedProfilePreferences, "the profile is seeded by the module's own merge");
    assert.equal(defaultBrowserAdapterPorts.detectCapabilities.name, "detectBrowserCapabilities", "detection is the module's own probe");
    assert.equal(defaultBrowserAdapterPorts.policy.name, "buildRelaunchPolicy", "the relaunch bounds come from the module's own policy reader");
    assert.equal(defaultBrowserAdapterPorts.terminateChrome.name, "terminateChromeInstance", "and the teardown is the module's own");
  });
});

describe("capability detection's late results", () => {

  /* Detection makes every call into Chrome under the evaluate bound on the system clock, so each row stands one call past that bound under mock timers, over a
   * browser double that answers only what the row's path reads, and holds that what the call hands back after the bound gave up is closed or detached as it
   * lands. A lapse ends the detection without failing it, so each row's detection settles before its late result lands.
   */
  const BOUND_MS = 15000;

  test("closes a probe page that opens after its bound gave up", async (t) => {

    const opening = Promise.withResolvers<Page>();

    let closes = 0;
    let opened = false;

    t.mock.timers.enable({ apis: ["setTimeout"] });
    t.mock.method(LOG, "warn", () => undefined);

    // The browser has no page open, so the probe opens one of its own.
    const browser = {

      newPage: async (): Promise<Page> => {

        opened = true;

        return opening.promise;
      },
      pages: async (): Promise<Page[]> => []
    } as unknown as Browser;
    const detecting = defaultBrowserAdapterPorts.detectCapabilities(browser);

    await until(() => opened, "the probe page to stand opening");

    t.mock.timers.tick(BOUND_MS);
    await detecting;

    assert.equal(closes, 0, "precondition: nothing has landed to close");

    opening.resolve({ close: async (): Promise<void> => { closes++; } } as unknown as Page);

    await until(() => closes === 1, "the probe page that opened late to be closed");
  });

  test("detaches a GPU session that attaches after its bound gave up", async (t) => {

    const attaching = Promise.withResolvers<unknown>();

    let attached = false;
    let detaches = 0;
    let pageSessions = 0;

    t.mock.timers.enable({ apis: ["setTimeout"] });

    // The probe reads the open page by evaluate alone, so a session opened on it would carry a window command the probe has no business sending.
    const page = {

      createCDPSession: async (): Promise<unknown> => {

        pageSessions++;

        return { detach: async (): Promise<void> => undefined, send: async (): Promise<unknown> => ({}) };
      },
      isClosed: (): boolean => false
    } as unknown as Page;
    const browser = {

      pages: async (): Promise<Page[]> => [page],
      target: (): unknown => ({

        createCDPSession: async (): Promise<unknown> => {

          attached = true;

          return attaching.promise;
        }
      })
    } as unknown as Browser;
    const detecting = defaultBrowserAdapterPorts.detectCapabilities(browser);

    await until(() => attached, "the GPU session to stand attaching");

    t.mock.timers.tick(BOUND_MS);
    await detecting;

    assert.equal(detaches, 0, "precondition: nothing has landed to detach");

    attaching.resolve({ detach: async (): Promise<void> => { detaches++; } });

    await until(() => detaches === 1, "the GPU session that attached late to be detached");

    assert.equal(pageSessions, 0, "and the probe sent its page no window command, leaving the window as it found it");
  });
});

// The relaunch governor's bounds an adapter world runs under unless its row hands its own. A row that times a bound reads it from here rather than restating it.
const WORLD_POLICY: LaunchGovernorPolicy = { cooldownLadderMs: [1000], failureThreshold: 3, failureWindowMs: 10000, healthHoldMs: 30000 };

/**
 * One browser adapter over recording ports, the capture-browser doubles its launches hand out in order, and the holds a row can put on the capture probe and the
 * teardown. Every member is a recording port, never a production default, so no launch, restart or close here starts, signals or sweeps a real Chrome, and each
 * port appends to the timeline of the double it touched, beside the double's own members, so a row reads one launch's whole sequence in order.
 */
interface AdapterWorld {

  // The adapter under test, never installed: each row drives its own instance.
  readonly adapter: BrowserAdapter;

  // The adapter's clock port: every reading BrowserAdapterChromePorts.clock names runs on it, the supervisor's through the time port the adapter hands it.
  readonly clock: TestClock;

  // The doubles, one per launch, in the order the launches hand them out.
  readonly doubles: readonly CaptureBrowserDouble[];

  // A hold the launcher awaits while it is set, once Chrome is up and before the extension's install answers, so a row can stand an install past its bound.
  installHold: Nullable<Promise<void>>;

  // How many launches have started.
  launched: number;

  // A hold the launch port awaits while it is set, before it starts Chrome, so a row can stand a launch whose Chrome is still starting.
  launchHold: Nullable<Promise<void>>;

  // A hold the capture probe awaits while it is set, so a row can stand a launch past the closed reader's install and short of publication.
  probeHold: Nullable<Promise<void>>;

  // How many times a restart tick told the quiet observer port.
  quietObserverCalls: number;

  // How many times the restart tick asked the capture re-check port to re-check a marked browser.
  recheckCalls: number;

  // How many times a clear of a capture impairment told the capture-restored observer port.
  restoredObserverCalls: number;

  // What the profile seed answers about the approval, for a row that stands a seed that cannot write; null answers what was asked, as a seed that writes does.
  seedAnswer: Nullable<boolean>;

  // What each launch asked the profile seed for about Chrome's saved-login approval, in launch order.
  readonly seeded: boolean[];

  // A hold the teardown awaits while it is set, so a row can stand a close or a restart inside its drain.
  teardownHold: Nullable<Promise<void>>;
}

/**
 * Builds an adapter world over the given doubles, each handshake already answered unless the row asks otherwise.
 * @param doubles - The doubles the launches hand out, in order.
 * @param options - The row's own capability detection, stream terminator and observers, in place of the recording ones, for a row that reads what each
 *   detection finds cached, which streams a readiness loss terminates, or what a throw from an observer leaves, and the handshakes left unanswered, for a
 *   row that stands a launch at its handshake.
 * @param options.captureRestoredObserver - The capture-restored observer port.
 * @param options.detect - The detection port.
 * @param options.handshakesUnanswered - Leaves each double's handshake unanswered, so a launch stands at its handshake until its bound gives up on it.
 * @param options.policy - The relaunch governor's bounds, for a row that reads a cooldown longer than the world's own.
 * @param options.quietObserver - The quiet observer port.
 * @param options.readyObserver - The ready observer port.
 * @param options.streamTerminator - The stream terminator port.
 * @returns The world.
 */
function makeAdapterWorld(doubles: readonly CaptureBrowserDouble[], options: { readonly captureRestoredObserver?: BrowserAdapterPorts["captureRestoredObserver"];
  readonly detect?: BrowserAdapterPorts["detectCapabilities"]; readonly handshakesUnanswered?: boolean; readonly policy?: LaunchGovernorPolicy;
  readonly quietObserver?: BrowserAdapterPorts["quietObserver"]; readonly readyObserver?: BrowserAdapterPorts["readyObserver"];
  readonly streamTerminator?: BrowserAdapterPorts["streamTerminator"]; } = {}): AdapterWorld {

  if(!options.handshakesUnanswered) {

    for(const double of doubles) {

      double.extensionConnected.resolve();
    }
  }

  // The double a browser belongs to, so each port appends to the timeline of the double it touched.
  const doubleOf = (browser: Browser): CaptureBrowserDouble => {

    const found = doubles.find((double) => double.browser === browser);

    assert.ok(found, "every browser a port receives is one of the world's doubles");

    return found;
  };

  // The double the next launch hands out, which the profile seed runs ahead of, and the one the latest launch handed out.
  const upcoming = (): CaptureBrowserDouble => nthOf(doubles, world.launched, "double for the next launch");
  const latest = (): CaptureBrowserDouble => nthOf(doubles, world.launched - 1, "double of the latest launch");
  const clock = new TestClock(systemClock.now());

  const ports: BrowserAdapterPorts = {

    captureProbe: async (browser: Browser): Promise<void> => {

      doubleOf(browser).timeline.push("captureProbe");

      if(world.probeHold) {

        await world.probeHold;
      }
    },
    captureRestoredObserver: options.captureRestoredObserver ?? ((): void => {

      world.restoredObserverCalls++;
    }),
    clock,
    detectCapabilities: options.detect ?? (async (browser: Browser): Promise<void> => {

      doubleOf(browser).timeline.push("detectCapabilities");
    }),
    launch: async (): Promise<Browser> => {

      if(world.launchHold) {

        await world.launchHold;
      }

      latest().timeline.push("launch");

      return latest().browser;
    },
    launchCapture: async (launch: LaunchPort, launchOptions: LaunchOptions): Promise<CaptureBrowser> => {

      const launching = upcoming();

      world.launched++;
      launching.timeline.push("launchCapture");

      // The launcher starts Chrome through the port it is handed, which is what records the started browser for the launch's own failure path, and then installs
      // the extension.
      await launch(launchOptions);

      if(world.installHold) {

        await world.installHold;
      }

      return launching;
    },
    noteSharedWindow: async (browser: Browser): Promise<void> => {

      doubleOf(browser).timeline.push("noteSharedWindow");
    },
    policy: (): LaunchGovernorPolicy => options.policy ?? WORLD_POLICY,
    quietObserver: options.quietObserver ?? ((): void => {

      world.quietObserverCalls++;
    }),
    readyObserver: options.readyObserver ?? ((): void => {

      latest().timeline.push("readyObserver");
    }),
    recheckCapture: async (): Promise<void> => {

      world.recheckCalls++;
    },
    seedProfile: (_profileDir: string, approval: boolean): boolean => {

      upcoming().timeline.push("seedProfile");
      world.seeded.push(approval);

      return world.seedAnswer ?? approval;
    },
    streamTerminator: options.streamTerminator ?? ((): void => {

      // Every row that registers a stream supplies its own terminator, so the readiness losses that reach this one terminate nothing.
    }),
    // The teardown is handed the adapter's own clock, so a teardown handed any other is recorded under another name and no row reading the teardown finds it.
    terminateChrome: async (browser: Browser, teardownClock: Clock): Promise<void> => {

      doubleOf(browser).timeline.push((teardownClock === clock) ? "terminateChrome" : "terminateChrome on a clock not the adapter's");

      if(world.teardownHold) {

        await world.teardownHold;
      }
    },
    versionObserver: (): void => {

      // The version a launch read is noted in the health store, which no row of this world reads, so the port records nothing.
    }
  };

  const world: AdapterWorld = { adapter: createBrowserAdapter(ports), clock, doubles, installHold: null, launchHold: null, launched: 0, probeHold: null,
    quietObserverCalls: 0, recheckCalls: 0, restoredObserverCalls: 0, seedAnswer: null, seeded: [], teardownHold: null };

  return world;
}

/**
 * Yields macrotask turns until a condition holds, so a row waits out a launch or a restart whose every step settles on microtasks without counting them.
 * @param condition - What the row waits for.
 * @param label - What the condition stands for, named when it never holds.
 */
async function until(condition: () => boolean, label: string): Promise<void> {

  for(let turn = 0; (turn < 50) && !condition(); turn++) {

    // eslint-disable-next-line no-await-in-loop -- Each turn has to settle before the condition is read again.
    await immediate();
  }

  assert.ok(condition(), "waited for " + label);
}

/* The adapter is driven here over doubles alone, through createBrowserAdapter rather than the module's facades: no row installs the adapter it builds, so the
 * facades stay uninstalled for the rows that read them that way, and each row's instance is its own.
 */
describe("createBrowserAdapter", () => {

  // The reason a row marks a browser with.
  const MARK_REASON = "the capture probe found no working capture";

  // What an unsettled promise reads as when it is raced against an already-settled one.
  const STILL_PENDING = Symbol("still pending");

  let originalExecutablePath: string | null;

  beforeEach(() => {

    // The launch reads its options from CONFIG, so a known executable path keeps it from searching the filesystem for a Chrome a runner may not have.
    originalExecutablePath = CONFIG.browser.executablePath;
    CONFIG.browser.executablePath = "/sentinel/chrome";
  });

  afterEach(() => {

    CONFIG.browser.executablePath = originalExecutablePath;
    CONFIG.channels.automaticLoginServices = [];
  });

  test("a launch runs every step in order and publishes the browser it built", async () => {

    const world = makeAdapterWorld([makeCaptureBrowserDouble()]);
    const double = firstOf(world.doubles);

    assert.equal(await world.adapter.acquire("page"), double.browser, "the acquire answers the browser the launch built");
    assert.equal(world.adapter.current(), double.browser, "and the supervisor publishes it");
    assert.equal(world.adapter.chromeVersion(), "Chrome/150.0.0.0", "with its version recorded as the instance metadata");
    assert.deepEqual(double.timeline, [ "seedProfile", "launchCapture", "launch", "extension.connected", "browser.version", "extension.closed",
      "browser.newPage(options)", "noteSharedWindow", "captureProbe", "detectCapabilities", "browser.userAgent", "readyObserver", "browser.on:targetcreated",
      "browser.on:targetchanged", "browser.on:disconnected" ], "the version is read right after the handshake, the closed reader is installed before the " +
      "resting tab, and the disconnect listener goes last");
    assert.equal(world.clock.pending, 0, "and the launch leaves no timer pending on the world's clock");
  });

  test("opens the shared window at a launch as a minimized background window, through the renewal's own create", async (t) => {

    // Chrome starts with no window, so the launch's create is what gives the browser one, and asking for it minimized and in the background is what keeps a
    // launch from putting a window on screen.
    const world = makeAdapterWorld([makeCaptureBrowserDouble()]);
    const created = t.mock.method(firstOf(world.doubles).browser, "newPage");

    await world.adapter.acquire("page");

    assert.deepEqual(created.mock.calls.map((call) => call.arguments), [[{ background: true, type: "window", windowBounds: { windowState: "minimized" } }]],
      "the launch asked for one page, in a minimized background window of its own");
  });

  test("the mark's promise stays pending while the teardown is held, and settles once the relaunch has", async () => {

    // The ordering the setup layer's heal rests on: a caller that awaits the mark means to acquire the fresh browser, and the drain refuses an acquire.
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble({ version: "Chrome/151.0.0.0" }) ]);
    const marked = firstOf(world.doubles);
    const relaunched = nthOf(world.doubles, 1);
    const teardown = Promise.withResolvers<undefined>();

    await world.adapter.acquire("page");

    world.teardownHold = teardown.promise;

    const mark = world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);

    await until(() => marked.timeline.includes("terminateChrome"), "the restart's teardown");

    assert.equal(await Promise.race([ mark, Promise.resolve(STILL_PENDING) ]), STILL_PENDING, "the mark is unsettled while the teardown drains");
    assert.equal(world.adapter.inspect().kind, "closing", "and the supervisor holds the drain");

    teardown.resolve(undefined);

    await mark;

    assert.equal(world.adapter.current(), relaunched.browser, "the mark settles with the relaunched browser published");
    assert.equal(world.launched, 2, "after exactly one relaunch");
  });

  test("a recording context that closes before publication marks nothing", async () => {

    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ]);
    const double = firstOf(world.doubles);
    const probe = Promise.withResolvers<undefined>();

    world.probeHold = probe.promise;

    const acquiring = world.adapter.acquire("page");

    // The launch stands at its capture probe, past the closed reader's install and short of publication, when the recording context closes.
    await until(() => double.timeline.includes("captureProbe"), "the launch to reach its capture probe");

    double.extensionClosed.resolve();

    await immediate();

    probe.resolve(undefined);

    await acquiring;
    await immediate();

    assert.equal(world.adapter.current(), double.browser, "the launch publishes its browser");
    assert.equal(world.adapter.captureImpairment(), null, "carrying no mark");
    assert.equal(world.launched, 1, "and no restart ran");
  });

  test("a recording context that closes after publication marks the browser and relaunches it", async () => {

    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ]);
    const marked = firstOf(world.doubles);
    const relaunched = nthOf(world.doubles, 1);

    await world.adapter.acquire("page");

    marked.extensionClosed.resolve();

    await until(() => world.adapter.current() === relaunched.browser, "the relaunched browser's publication");

    assert.ok(marked.timeline.includes("terminateChrome"), "the marked browser was torn down");
    assert.equal(world.launched, 2, "and exactly one relaunch took its place");
  });

  test("a disconnect from the retired browser after a restart changes nothing", async () => {

    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble({ version: "Chrome/151.0.0.0" }) ]);
    const retired = firstOf(world.doubles);
    const relaunched = nthOf(world.doubles, 1);

    await world.adapter.acquire("page");
    await world.adapter.noteCaptureImpaired(retired.browser, MARK_REASON);

    assert.equal(world.adapter.current(), relaunched.browser, "the restart published the relaunched browser");

    // The late-disconnect race: the retired Chrome's disconnected event can land after the relaunch, and the teardown removed the listener it would reach.
    retired.disconnect();

    await immediate();

    assert.equal(world.adapter.current(), relaunched.browser, "the relaunched browser stays published");
    assert.equal(world.adapter.chromeVersion(), "Chrome/151.0.0.0", "with its instance metadata intact");
  });

  test("a disconnect clears the instance metadata", async () => {

    const world = makeAdapterWorld([makeCaptureBrowserDouble()]);
    const double = firstOf(world.doubles);

    await world.adapter.acquire("page");

    assert.equal(world.adapter.chromeVersion(), "Chrome/150.0.0.0", "the launch recorded its version");

    double.disconnect();

    assert.equal(world.adapter.chromeVersion(), null, "the disconnect cleared it");
    assert.equal(world.adapter.current(), null, "and relinquished readiness");
  });

  test("a close clears the instance metadata and publishes its teardown before its first await", async () => {

    const world = makeAdapterWorld([makeCaptureBrowserDouble()]);
    const double = firstOf(world.doubles);

    await world.adapter.acquire("page");

    const closing = world.adapter.close();

    assert.equal(world.adapter.chromeVersion(), null, "the close cleared the version");
    assert.equal(world.adapter.inspect().kind, "closing", "and published its teardown synchronously");

    await closing;

    assert.ok(double.timeline.includes("terminateChrome"), "the teardown ended the Chrome");
    assert.equal(world.adapter.inspect().kind, "absent", "and the lifecycle settled absent");
  });

  test("a restart clears the instance metadata while the retiring browser drains", async () => {

    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble({ version: "Chrome/151.0.0.0" }) ]);
    const retiring = firstOf(world.doubles);
    const teardown = Promise.withResolvers<undefined>();

    await world.adapter.acquire("page");

    world.teardownHold = teardown.promise;

    const mark = world.adapter.noteCaptureImpaired(retiring.browser, MARK_REASON);

    await until(() => retiring.timeline.includes("terminateChrome"), "the restart's teardown");

    assert.equal(world.adapter.chromeVersion(), null, "the retiring browser's version is gone while it drains");

    teardown.resolve(undefined);

    await mark;

    assert.equal(world.adapter.chromeVersion(), "Chrome/151.0.0.0", "and the relaunch records its own");
  });

  test("a relaunch onto the same Chrome version reads the carried capabilities before detection, and one onto a different version reads none", async () => {

    // The answer is the binary's, so it is kept under the version it was detected on: each detection here records what it finds cached before it runs.
    const detected = makeGpuCapabilities({ h264HardwareEncoding: true, renderer: "detected on the first launch" });
    const seen: Nullable<GpuCapabilities>[] = [];
    const doubles = [ makeCaptureBrowserDouble({ version: "Chrome/160.0.0.0" }), makeCaptureBrowserDouble({ version: "Chrome/160.0.0.0" }),
      makeCaptureBrowserDouble({ version: "Chrome/161.0.0.0" }) ];
    const world = makeAdapterWorld(doubles, {

      // Only the first launch's detection succeeds; the later ones find what they find and record nothing, as a failed detection does.
      detect: async (browser: Browser): Promise<void> => {

        seen.push(getGpuCapabilities());

        if(browser === firstOf(doubles).browser) {

          setGpuCapabilities(detected);
        }
      }
    });

    await world.adapter.acquire("page");
    await world.adapter.close();
    await world.adapter.acquire("page");

    assert.equal(seen[1], detected, "the relaunch of the same version reads the answer detected on it");
    assert.equal(getGpuCapabilities(), detected, "and a failed detection on that version keeps it");

    await world.adapter.close();
    await world.adapter.acquire("page");

    assert.equal(seen[2], null, "the launch onto a different version reads no answer before its own detection runs");
    assert.equal(getGpuCapabilities(), null, "and a failed detection there leaves the answer unknown");
  });

  test("an acquire once shutdown has begun is refused on the retryable class, starting no Chrome", async () => {

    const world = makeAdapterWorld([makeCaptureBrowserDouble()]);
    const wasShuttingDown = isGracefulShutdown();

    setGracefulShutdown(true);

    try {

      await assert.rejects(world.adapter.acquire("page"), BrowserUnavailableError, "the acquire meets the shutdown refusal");
      assert.equal(world.launched, 0, "and no launch started");
    } finally {

      setGracefulShutdown(wasShuttingDown);
    }
  });

  test("a disconnect terminates every registered stream through the terminator port, naming the disconnect as the reason", async () => {

    const terminated: [ number, string, string ][] = [];
    const entries = [ makeRegistryEntry({ info: { lastPlaylistRequest: 0, storeKey: "first-channel" } }),
      makeRegistryEntry({ info: { lastPlaylistRequest: 0, storeKey: "second-channel" } }) ];
    const world = makeAdapterWorld([makeCaptureBrowserDouble()], {

      streamTerminator: (streamId: number, storeKey: string, reason: string): void => {

        terminated.push([ streamId, storeKey, reason ]);
      }
    });

    for(const entry of entries) {

      registerStream(entry);
    }

    try {

      await world.adapter.acquire("page");

      firstOf(world.doubles).disconnect();

      assert.deepEqual(terminated, entries.map((entry) => [ entry.id, entry.info.storeKey, "Chrome disconnect" ]),
        "each registered stream is terminated once, in registry order, under its store key");
    } finally {

      for(const entry of entries) {

        unregisterStream(entry.id);
      }
    }
  });

  test("a launch whose capture probe rejects tears down the Chrome it started and rejects with the probe's error", async () => {

    const world = makeAdapterWorld([makeCaptureBrowserDouble()]);
    const double = firstOf(world.doubles);
    const probe = Promise.withResolvers<undefined>();
    const probeFailure = new Error("The capture probe found no working capture.");

    world.probeHold = probe.promise;

    const acquiring = world.adapter.acquire("page");

    // The launch stands at its capture probe, with its Chrome started and short of publication, when the probe fails.
    await until(() => double.timeline.includes("captureProbe"), "the launch to reach its capture probe");

    probe.reject(probeFailure);

    await assert.rejects(acquiring, (error: unknown): boolean => error === probeFailure, "the acquire rejects with the probe's own error");
    assert.ok(double.timeline.includes("terminateChrome"), "the failed launch tore down the Chrome it started");
    assert.equal(world.adapter.current(), null, "published nothing");
    assert.equal(world.adapter.chromeVersion(), null, "and recorded no version");
    assert.equal(world.launched, 1, "after its one launch");
  });

  test("a launch's handshake timing line reads the time the world's clock moved while the extension connected", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const world = makeAdapterWorld([makeCaptureBrowserDouble()], { handshakesUnanswered: true });
    const double = firstOf(world.doubles);
    const acquiring = world.adapter.acquire("page");

    await until(() => double.timeline.includes("extension.connected") && (world.clock.pending > 0), "the launch to stand at its handshake");

    world.clock.advance(1234);
    double.extensionConnected.resolve();

    await acquiring;

    const line = debug.mock.calls.find((call) => String(call.arguments[1]).startsWith("Capture extension connected"));

    assert.ok(line, "the launch logged its handshake timing");
    assert.deepEqual(line.arguments.slice(2), [ 1234, 1234 ], "the handshake and the launch so far both read the world's clock");
  });

  test("a launch whose capture extension never connects gives up at the handshake bound on the adapter's clock and tears down the Chrome it started", async () => {

    const BOUND_MS = 15000;
    const world = makeAdapterWorld([makeCaptureBrowserDouble()], { handshakesUnanswered: true });
    const double = firstOf(world.doubles);

    let failure: unknown = undefined;

    // The answer is read off a variable rather than awaited, so a handshake left unbounded fails this row by name instead of hanging it.
    void world.adapter.acquire("page").catch((error: unknown) => { failure = error; });

    await until(() => double.timeline.includes("extension.connected") && (world.clock.pending > 0), "the launch to stand at its handshake");

    world.clock.advance(BOUND_MS - 1);
    await immediate();

    // Read through a copy, so the assertion narrows the copy and leaves the failure the launch records later unnarrowed.
    const shortOfBound = failure;

    assert.equal(shortOfBound, undefined, "a handshake still waiting short of its bound is not given up");

    world.clock.advance(1);

    await until(() => failure !== undefined, "the launch to give up its handshake");

    assert.ok(failure instanceof CaptureLaunchError, "the launch fails as a capture launch failure");
    assert.equal(failure.message, "The capture extension did not connect within " + formatProseDuration(BOUND_MS) + ": The capture extension's handshake ran past " +
      formatProseDuration(BOUND_MS) + ".", "naming the bound it waited under");
    assert.ok((failure.cause instanceof Error) && (failure.cause.message === "The capture extension's handshake ran past " + formatProseDuration(BOUND_MS) + "."),
      "caused by the bound's lapse");
    assert.ok(double.timeline.includes("terminateChrome"), "and tears down the Chrome it started");
    assert.equal(world.adapter.current(), null, "publishing nothing");
  });

  test("a launch whose version read never answers gives up at the evaluate bound on the adapter's clock and tears down the Chrome it started", async () => {

    const BOUND_MS = 15000;
    const world = makeAdapterWorld([makeCaptureBrowserDouble()]);
    const double = firstOf(world.doubles);

    let failure: unknown = undefined;

    (double.browser as unknown as { version: () => Promise<string> }).version = async (): Promise<string> => new Promise(() => { /* Never answers. */ });

    // The answer is read off a variable rather than awaited, so a read left unbounded fails this row by name instead of hanging it.
    void world.adapter.acquire("page").catch((error: unknown) => { failure = error; });

    await until(() => double.timeline.includes("extension.connected") && (world.clock.pending > 0), "the launch to stand at its version read");

    world.clock.advance(BOUND_MS);

    await until(() => failure !== undefined, "the launch to give up its version read");

    assert.ok(failure instanceof Error, "the launch fails");
    assert.equal(failure.message, "Evaluate timed out after " + formatProseDuration(BOUND_MS) + ".", "with the bound's own lapse");
    assert.ok(double.timeline.includes("terminateChrome"), "and tears down the Chrome it started");
    assert.equal(world.adapter.current(), null, "publishing nothing");
  });

  test("a launch waits out Chrome's start unbounded, gives up an install that never answers at its bound, and closes the late Chrome", async () => {

    const BOUND_MS = 15000;
    const world = makeAdapterWorld([makeCaptureBrowserDouble()]);
    const double = firstOf(world.doubles);
    const chromeStart = Promise.withResolvers<undefined>();
    const install = Promise.withResolvers<undefined>();
    const closes = (): number => double.timeline.filter((entry) => entry === "terminateChrome").length;

    let failure: unknown = undefined;

    world.launchHold = chromeStart.promise;
    world.installHold = install.promise;

    void world.adapter.acquire("page").catch((error: unknown) => { failure = error; });

    await until(() => double.timeline.includes("launchCapture"), "the launch to stand while its Chrome starts");

    // A macrotask turn lets the launch settle into its wait for Chrome, so a bound armed over Chrome's start, or an install bound armed before Chrome is up,
    // stands as a pending timer here.
    await immediate();

    assert.equal(world.clock.pending, 0, "no bound of the launch is armed while Chrome starts");

    // Puppeteer bounds Chrome's start and stops what it spawned, so a start that runs past the evaluate bound is no failure of the launch's own.
    world.clock.advance(BOUND_MS);
    await immediate();

    // Read through a copy, so the assertion narrows the copy and leaves the failure the launch records later unnarrowed.
    const pastBound = failure;

    assert.equal(pastBound, undefined, "a Chrome still starting past the evaluate bound is not given up");

    chromeStart.resolve(undefined);

    await until(() => double.timeline.includes("launch") && (world.clock.pending > 0), "Chrome to be up and the install to stand under its bound");

    world.clock.advance(BOUND_MS);

    await until(() => failure !== undefined, "the launch to give up the install at its bound");

    assert.ok(failure instanceof CaptureLaunchError, "the launch fails as a capture launch failure");
    assert.ok((failure.cause instanceof Error) && (failure.cause.message === "Evaluate timed out after " + formatProseDuration(BOUND_MS) + "."),
      "caused by the bound's lapse");
    assert.equal(closes(), 1, "the failed launch tore down the Chrome it started");

    // The install answers after the launch has failed, and the launcher hands the Chrome back late.
    install.resolve(undefined);

    await until(() => closes() === 2, "the Chrome handed back late to be closed when it lands");

    assert.equal(world.adapter.current(), null, "and nothing is published");
  });

  test("a launch whose Chrome fails to start rejects with that failure as it is and tears down no Chrome", async () => {

    const world = makeAdapterWorld([makeCaptureBrowserDouble()]);
    const double = firstOf(world.doubles);
    const chromeStart = Promise.withResolvers<undefined>();
    const startFailure = new Error("Chrome could not be started.");

    let failure: unknown = undefined;

    world.launchHold = chromeStart.promise;

    // The answer is read off a variable rather than awaited, so a launch that never settles fails this row by name instead of hanging it.
    void world.adapter.acquire("page").catch((error: unknown) => { failure = error; });

    await until(() => double.timeline.includes("launchCapture"), "the launch to stand while its Chrome starts");

    chromeStart.reject(startFailure);

    await until(() => failure !== undefined, "the launch to fail with its Chrome's start");

    assert.equal(failure, startFailure, "the acquire rejects with the launch's own error, unwrapped");
    assert.ok(!double.timeline.includes("terminateChrome"), "a launch that started no Chrome tears none down");
  });

  /* The marked browser on the restart tick. A registered entry defaults to no page, and the idleness test reads only what a teardown would destroy, so the rows
   * below hold the relaunch off with a page held in flight. The world exposes no restart owner, so each tick runs on an owner of its own over the clock the row
   * names, a fresh one when it names none, and the tick's tending is voided, so a macrotask lets it settle before the row reads it.
   */
  const tickRestartCheck = async (world: AdapterWorld, clock: Clock = new TestClock(systemClock.now())): Promise<void> => {

    world.adapter.checkRestart(createRestartOwner(clock));

    await immediate();
  };

  // A terminator for the rows below, none of which registers a stream, so a readiness loss reaching it terminates nothing.
  const NO_STREAMS = { streamTerminator: (): void => { /* These rows register no stream. */ } };

  // BROWSER_RESTART_QUIET_PERIOD is module-private, so the rows state its value (5 minutes) rather than reaching for the constant.
  const QUIET_PERIOD_MS = 300000;

  // BROWSER_RESTART_CHECK_INTERVAL is module-private as well, so the rows state its value (30 seconds), and the ticks a quiet period spans.
  const CHECK_INTERVAL_MS = 30000;
  const QUIET_TICKS = QUIET_PERIOD_MS / CHECK_INTERVAL_MS;

  /**
   * Runs restart ticks on an owner as its start's interval runs them, each a check interval after the last on the world's clock, letting what each tick starts
   * settle before the next.
   * @param world - The world whose adapter ticks.
   * @param owner - The owner each tick reads and writes.
   * @param count - How many ticks to run.
   */
  const runTicks = async (world: AdapterWorld, owner: RestartOwner, count = 1): Promise<void> => {

    for(let tick = 0; tick < count; tick++) {

      world.clock.advance(CHECK_INTERVAL_MS);
      world.adapter.checkRestart(owner);

      // eslint-disable-next-line no-await-in-loop -- Each tick's restart settles before the next tick reads the browser.
      await immediate();
    }
  };

  // A day's step back on the wall reading, as a system clock change moves it. TestClock's stepWall moves the wall reading alone, as setting the platform's clock
  // leaves its monotonic clock, so the step leaves the world's monotonic reading where it stood.
  const WALL_STEP_BACK_MS = 86400000;

  test("a tick re-checks a marked browser whose streams hold its relaunch off, once, and tears nothing down", async () => {

    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const marked = firstOf(world.doubles);
    const held = fakePage();

    await world.adapter.acquire("page");
    registerManagedPage(held, { inFlight: true });

    try {

      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);
      await tickRestartCheck(world);

      assert.equal(world.recheckCalls, 1, "the tick re-checked the marked browser once");
      assert.ok(!marked.timeline.includes("terminateChrome"), "and tore nothing down");
      assert.equal(world.launched, 1, "with no relaunch");
    } finally {

      unregisterManagedPage(held);
    }
  });

  /* Each case is the steps the world's clock takes between a launch and its relaunch, whose restart line logs two hours and five minutes of uptime in every case.
   * An advance lets time pass and a wall step sets the wall reading alone. The plain case advances alone, and a wall step back after the advance leaves the
   * monotonic reading the uptime is measured on where the advance put it.
   */
  const uptimeCases: readonly { name: string; steps: readonly { kind: "advance" | "wall"; ms: number }[] }[] = [

    { name: "the world's clock measured since the launch", steps: [{ kind: "advance", ms: 7500000 }] },
    { name: "the world's monotonic reading measured when the wall reading steps back after the launch",
      steps: [ { kind: "advance", ms: 7500000 }, { kind: "wall", ms: -WALL_STEP_BACK_MS } ] }
  ];

  for(const uptimeCase of uptimeCases) {

    test("a relaunch logs the uptime " + uptimeCase.name, async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
      const relaunched = nthOf(world.doubles, 1);
      const marked = firstOf(world.doubles);
      const held = fakePage();

      await world.adapter.acquire("page");

      // Two hours and five minutes pass on the world's clock alone, with nothing armed on it to fire, so the launch's age is virtual time only.
      assert.equal(world.clock.pending, 0, "nothing is armed on the world's clock before it moves");

      for(const step of uptimeCase.steps) {

        if(step.kind === "wall") {

          world.clock.stepWall(step.ms);

          continue;
        }

        world.clock.advance(step.ms);
      }

      registerManagedPage(held, { inFlight: true });
      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);
      unregisterManagedPage(held);

      await tickRestartCheck(world);
      await until(() => world.adapter.current() === relaunched.browser, "the relaunched browser's publication");

      const line = info.mock.calls.find((call) => String(call.arguments[0]).startsWith("Restarting Chrome because"));

      assert.ok(line, "the relaunch logged its restart line");
      assert.deepEqual(line.arguments.slice(1), [ 2, 5 ], "the restart line logs the hours and minutes the world's clock measured");
    });
  }

  test("the supervisor stamps the launch and a capture impairment on the world's clock", async () => {

    /* The world's clock moves an hour past the system clock before the launch, with nothing armed on it to fire, and its wall reading then steps back, which holds
     * the wall reading apart from the monotonic one and each away from the system clock's. A stamp the supervisor took off any other clock, or off the world's
     * other reading, would land away from the reading the row holds it to.
     */
    const AHEAD_MS = 3600000;
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const marked = firstOf(world.doubles);
    const held = fakePage();

    assert.equal(world.clock.pending, 0, "nothing is armed on the world's clock before it moves");
    world.clock.advance(AHEAD_MS);
    world.clock.stepWall(-WALL_STEP_BACK_MS);

    await world.adapter.acquire("page");

    assert.equal(world.adapter.currentLaunchTime(), world.clock.monotonic(), "the launch time is the world's clock's monotonic reading at the launch");

    registerManagedPage(held, { inFlight: true });

    try {

      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);

      assert.equal(world.adapter.captureImpairment()?.since, world.clock.monotonic(), "and the impairment's time is its monotonic reading");
    } finally {

      unregisterManagedPage(held);
    }
  });

  /**
   * Fails a world's next launch as a Chrome that could not start, so no Chrome exists to tear down and the failure counts once against the relaunch governor.
   * @param world - The world whose next launch fails.
   */
  const failOneLaunch = async (world: AdapterWorld): Promise<void> => {

    const chromeStart = Promise.withResolvers<undefined>();
    const launched = world.launched;
    const startFailure = new Error("Chrome could not be started.");

    world.launchHold = chromeStart.promise;

    const acquiring = world.adapter.acquire("page");

    await until(() => world.launched === (launched + 1), "the launch to stand while its Chrome starts");
    chromeStart.reject(startFailure);

    await assert.rejects(acquiring, (error: unknown) => error === startFailure, "the launch fails with its Chrome's start");

    world.launchHold = null;
  };

  /* The relaunch governor's windows across a step of the time of day. Each is stamped from the world's clock through the supervisor's time port and read against
   * a later reading of it, so a step of the wall reading, which leaves the monotonic reading where it stood, moves none of them: each row reads its window's
   * decision not taken at the last point short of the span and taken at the span.
   */
  for(const step of HOUR_WALL_STEPS) {

    test("a tripped cooldown holds launches until its rung and lets a trial launch at it when the time of day steps " + step.direction + " an hour", async (t) => {

      t.mock.method(LOG, "error", () => undefined);

      const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble(), makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);

      for(let failure = 0; failure < WORLD_POLICY.failureThreshold; failure++) {

        // eslint-disable-next-line no-await-in-loop -- Each failure settles before the next launch is asked for.
        await failOneLaunch(world);
      }

      assert.equal(world.adapter.inspect().kind, "degraded", "precondition: the last failure tripped the governor");

      world.clock.stepWall(step.ms);
      world.clock.advance(firstOf(WORLD_POLICY.cooldownLadderMs) - 1);

      await assert.rejects(world.adapter.acquire("page"), BrowserUnavailableError, "a millisecond short of the rung the cooldown refuses");
      assert.equal(world.launched, WORLD_POLICY.failureThreshold, "and starts no launch");

      world.clock.advance(1);

      assert.equal(await world.adapter.acquire("page"), nthOf(world.doubles, WORLD_POLICY.failureThreshold).browser, "at the rung the trial launches and is published");
      assert.equal(world.launched, WORLD_POLICY.failureThreshold + 1, "as one launch");
    });

    test("the failure window trips on a failure short of its span and starts over at it when the time of day steps " + step.direction + " an hour", async (t) => {

      t.mock.method(LOG, "error", () => undefined);

      // Every failure but the last lands at one instant, the time of day steps, and the last lands the given span later: inside the window it trips the governor,
      // and at the window's span it starts the window over from itself, below the threshold.
      const lastFailureAfter = async (elapsedMs: number): Promise<string> => {

        const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);

        for(let failure = 1; failure < WORLD_POLICY.failureThreshold; failure++) {

          // eslint-disable-next-line no-await-in-loop -- Each failure settles before the next launch is asked for.
          await failOneLaunch(world);
        }

        world.clock.stepWall(step.ms);
        world.clock.advance(elapsedMs);
        await failOneLaunch(world);

        return world.adapter.inspect().kind;
      };

      assert.equal(await lastFailureAfter(WORLD_POLICY.failureWindowMs - 1), "degraded", "a millisecond short of the window the last failure trips the governor");
      assert.equal(await lastFailureAfter(WORLD_POLICY.failureWindowMs), "absent", "and at the window it starts the window over, tripping nothing");
    });

    test("the relaunch governor resets at its health hold and not before when the time of day steps " + step.direction + " an hour", async (t) => {

      // One failed launch gives the governor a failure to reset, and the launch after it is published, which starts the hold. The restart tick feeds the hold and
      // logs the reset.
      const info = t.mock.method(LOG, "info", () => undefined);
      const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
      const resets = (): number => info.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Chrome capture readiness has been sustained")).length;

      await failOneLaunch(world);
      await world.adapter.acquire("page");

      world.clock.stepWall(step.ms);
      world.clock.advance(WORLD_POLICY.healthHoldMs - 1);
      await tickRestartCheck(world, world.clock);

      assert.equal(resets(), 0, "a millisecond short of the hold the tick resets nothing");

      world.clock.advance(1);
      await tickRestartCheck(world, world.clock);

      assert.equal(resets(), 1, "and at the hold the tick resets the governor");
    });

    test("the degraded line names its cooldown's minutes when the time of day steps " + step.direction + " an hour", async (t) => {

      // A first rung long enough that the line's minutes read the rung rather than the floor the line keeps. The time of day steps before the failures, so the
      // cooldown's horizon is stamped after the step and the line reads it at the trip.
      const COOLDOWN_MINUTES = 15;
      const error = t.mock.method(LOG, "error", () => undefined);
      const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ],
        { ...NO_STREAMS, policy: { ...WORLD_POLICY, cooldownLadderMs: [COOLDOWN_MINUTES * 60000] } });

      world.clock.stepWall(step.ms);

      for(let failure = 0; failure < WORLD_POLICY.failureThreshold; failure++) {

        // eslint-disable-next-line no-await-in-loop -- Each failure settles before the next launch is asked for.
        await failOneLaunch(world);
      }

      const line = error.mock.calls.find((call) => String(call.arguments[0]).startsWith("Chrome's capture system has degraded"));

      assert.ok(line, "the trip logged the degraded line");
      assert.equal(line.arguments[2], COOLDOWN_MINUTES, "naming the minutes of its cooldown");
    });
  }

  test("a tick measures an unmarked browser's age on the monotonic reading, so a wall step back still makes a restart due", async () => {

    /* The tick runs on the world's own clock, which the launch time is stamped from as well. The browser reaches the maximum age on it, and the wall reading then
     * steps back, so an age taken from now() would read negative and make nothing due. The row reads the moment the tick kept for the restart.
     */
    const world = makeAdapterWorld([makeCaptureBrowserDouble()], NO_STREAMS);
    const owner = createRestartOwner(world.clock);

    await world.adapter.acquire("page");

    assert.equal(world.clock.pending, 0, "nothing is armed on the world's clock before it moves");
    world.clock.advance(MAX_AGE);
    world.clock.stepWall(-WALL_STEP_BACK_MS);

    world.adapter.checkRestart(owner);

    assert.equal(owner.moments.dueSince, world.clock.monotonic(), "the tick read a restart due at its own instant");
  });

  test("a tick one millisecond short of the maximum age makes no restart due", async () => {

    const world = makeAdapterWorld([makeCaptureBrowserDouble()], NO_STREAMS);
    const owner = createRestartOwner(world.clock);

    await world.adapter.acquire("page");

    assert.equal(world.clock.pending, 0, "nothing is armed on the world's clock before it moves");
    world.clock.advance(MAX_AGE - 1);

    world.adapter.checkRestart(owner);

    assert.equal(owner.moments.dueSince, null, "a browser short of the maximum age with its approval as launched has no restart due");
  });

  /* The restart a moved saved-login approval rule makes due. Each row ticks an owner it keeps over the world's clock, a check interval at a time as the start's
   * interval does, and reads a restart off the retiring double's teardown and the restart's line. The rule reads the running setting, which each row moves and
   * the describe's hook restores.
   */
  const APPROVAL_LINE = "Restarting Chrome so the automatic login change takes effect (uptime: %sh %sm).";
  const MAINTENANCE_LINE = "Restarting Chrome for scheduled maintenance (uptime: %sh %sm).";

  // How many times the info mock logged the given line.
  const countLines = (info: { mock: { calls: readonly { arguments: readonly unknown[] }[] } }, line: string): number => {

    return info.mock.calls.filter((call) => call.arguments[0] === line).length;
  };

  test("a moved approval rule with an empty registry restarts the browser once for the approval, a quiet period after the tick that read it due",
    async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
      const retiring = firstOf(world.doubles);
      const relaunched = nthOf(world.doubles, 1);
      const owner = createRestartOwner(world.clock);

      await world.adapter.acquire("page");

      assert.deepEqual(world.seeded, [false], "precondition: the launch seeded no approval while automatic login is off for every service");

      CONFIG.channels.automaticLoginServices = ["hulu"];
      world.adapter.checkRestart(owner);

      assert.equal(owner.moments.dueSince, world.clock.monotonic(), "the moved rule made a restart due at the tick");

      await runTicks(world, owner, QUIET_TICKS - 1);

      assert.equal(countLines(info, APPROVAL_LINE), 0, "the tick before the quiet period has stood restarts nothing");

      await runTicks(world, owner);
      await until(() => world.adapter.current() === relaunched.browser, "the relaunched browser's publication");

      assert.equal(countLines(info, APPROVAL_LINE), 1, "the tick a quiet period after it restarted the browser once, for the approval");
      assert.equal(retiring.timeline.filter((step) => step === "terminateChrome").length, 1, "tearing the running browser down once");
      assert.deepEqual(world.seeded, [ false, true ], "and the relaunch seeded the approval the rule now reads");
      assert.equal(world.adapter.savedLoginApprovalHeld(), true, "which the profile holds");
    });

  test("a moved approval rule with a stream registered runs no restart while the stream stands", async () => {

    const world = makeAdapterWorld([makeCaptureBrowserDouble()], NO_STREAMS);
    const entry = makeRegistryEntry({ info: { lastPlaylistRequest: 0, storeKey: "approval-channel" } });
    const owner = createRestartOwner(world.clock);

    await world.adapter.acquire("page");

    CONFIG.channels.automaticLoginServices = ["hulu"];
    registerStream(entry);

    try {

      await runTicks(world, owner, QUIET_TICKS + 1);

      assert.notEqual(owner.moments.dueSince, null, "precondition: the moved rule made a restart due");
      assert.equal(owner.moments.quietSince, null, "every tick read the stream, so no quiet reading stands");
      assert.equal(world.launched, 1, "and the restart waits for the stream rather than running under it");
    } finally {

      unregisterStream(entry.id);
    }
  });

  test("a page held in flight at the restart's tick declines the restart, and the next tick starts its wait again", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const retiring = firstOf(world.doubles);
    const held = fakePage();
    const owner = createRestartOwner(world.clock);

    await world.adapter.acquire("page");

    CONFIG.channels.automaticLoginServices = ["hulu"];
    world.adapter.checkRestart(owner);
    await runTicks(world, owner, QUIET_TICKS - 1);
    registerManagedPage(held, { inFlight: true });

    try {

      await runTicks(world, owner);

      assert.equal(countLines(info, APPROVAL_LINE), 0, "the restart's tick found a background page in use and restarted nothing");
      assert.ok(!retiring.timeline.includes("terminateChrome"), "so the running browser stands");
      assert.equal(world.adapter.current(), retiring.browser, "and stays published");
    } finally {

      unregisterManagedPage(held);
    }

    await runTicks(world, owner);

    assert.equal(owner.moments.heldOffAt, world.clock.monotonic(), "the next tick stamped the hold-off, which the wait starts again from");
  });

  test("a rule moved back during the wait restarts nothing", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const retiring = firstOf(world.doubles);
    const owner = createRestartOwner(world.clock);

    await world.adapter.acquire("page");

    CONFIG.channels.automaticLoginServices = ["hulu"];
    world.adapter.checkRestart(owner);
    CONFIG.channels.automaticLoginServices = [];

    await runTicks(world, owner, QUIET_TICKS);

    assert.equal(countLines(info, APPROVAL_LINE), 0, "the running browser was launched as the rule now reads");
    assert.ok(!retiring.timeline.includes("terminateChrome"), "so nothing was torn down");
    assert.equal(world.adapter.current(), retiring.browser, "and the browser stays published");
    assert.equal(owner.moments.dueSince, null, "with no restart due");
  });

  test("an old browser with a moved approval rule restarts once, for the approval, and the fresh browser's next tick finds nothing due", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const retiring = firstOf(world.doubles);
    const relaunched = nthOf(world.doubles, 1);
    const owner = createRestartOwner(world.clock);

    await world.adapter.acquire("page");

    assert.equal(world.clock.pending, 0, "nothing is armed on the world's clock before it moves");
    world.clock.advance(MAX_AGE);
    CONFIG.channels.automaticLoginServices = ["xfinity"];
    world.adapter.checkRestart(owner);

    await runTicks(world, owner, QUIET_TICKS);
    await until(() => world.adapter.current() === relaunched.browser, "the relaunched browser's publication");

    assert.equal(countLines(info, APPROVAL_LINE), 1, "the one restart ran for the approval");
    assert.equal(countLines(info, MAINTENANCE_LINE), 0, "and no maintenance restart ran beside it");
    assert.equal(retiring.timeline.filter((step) => step === "terminateChrome").length, 1, "the old browser was torn down once");

    await runTicks(world, owner);

    assert.equal(owner.moments.dueSince, null, "the fresh browser is young and was launched as the rule reads, so nothing is due");
  });

  test("a seed that could not write the approval makes no restart due, so no restart loop follows", async () => {

    const world = makeAdapterWorld([makeCaptureBrowserDouble()], NO_STREAMS);
    const owner = createRestartOwner(world.clock);

    world.seedAnswer = false;
    CONFIG.channels.automaticLoginServices = ["hulu"];

    await world.adapter.acquire("page");

    assert.deepEqual(world.seeded, [true], "the launch asked the seed for the approval the rule reads");
    assert.equal(world.adapter.savedLoginApprovalHeld(), false, "and records that the profile does not hold it");

    world.adapter.checkRestart(owner);

    assert.equal(owner.moments.dueSince, null, "the rule reads what the launch asked for, so no restart is due");
  });

  test("a tick relaunches a marked browser once its hold is released, and re-checks nothing", async () => {

    // The release runs no idle check of its own, so the relaunch is the tick's to run, and the tick tries the relaunch before any re-check.
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const marked = firstOf(world.doubles);
    const relaunched = nthOf(world.doubles, 1);
    const held = fakePage();

    await world.adapter.acquire("page");
    registerManagedPage(held, { inFlight: true });
    await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);
    unregisterManagedPage(held);

    await tickRestartCheck(world);
    await until(() => world.adapter.current() === relaunched.browser, "the relaunched browser's publication");

    assert.ok(marked.timeline.includes("terminateChrome"), "the tick relaunched the marked browser");
    assert.equal(world.recheckCalls, 0, "and re-checked nothing");
  });

  test("a tick once shutdown has begun neither re-checks nor relaunches a marked browser", async () => {

    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const marked = firstOf(world.doubles);
    const held = fakePage();
    const wasShuttingDown = isGracefulShutdown();

    await world.adapter.acquire("page");

    setGracefulShutdown(true);
    registerManagedPage(held, { inFlight: true });

    try {

      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);
      await tickRestartCheck(world);

      assert.equal(world.recheckCalls, 0, "the shutdown skip covers the re-check");
      assert.ok(!marked.timeline.includes("terminateChrome"), "and the relaunch");
    } finally {

      setGracefulShutdown(wasShuttingDown);
      unregisterManagedPage(held);
    }
  });

  /* Holds a login start still opening its tab: login.ts's deps are swapped for a browser whose newPage has not answered, so the start holds its claim. The
   * release withdraws the start, hands its tab over so the start can close it, and restores the deps the module wires in, so the rows after it meet login.ts
   * idle and wired as in production.
   */
  const holdLoginOpening = (): { release: () => Promise<void> } => {

    const loginTab = Promise.withResolvers<Page>();

    setLoginDeps({

      getBrowserInstance: (): Browser => ({ connected: true, newPage: async (): Promise<Page> => loginTab.promise } as unknown as Browser),
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => undefined,
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => undefined,
      syncWindowVisibility: async (): Promise<void> => undefined
    });

    const starting = startLoginMode("https://example.test/login");

    return {

      release: async (): Promise<void> => {

        clearLoginState();
        loginTab.resolve({ close: async (): Promise<void> => undefined, isClosed: (): boolean => false } as unknown as Page);

        await starting;

        setLoginDeps({ getBrowserInstance, openLoginPage, prepareLoginPage, restartBrowserIfImpairedAndIdle, syncWindowVisibility });
      }
    };
  };

  test("a tick while a login is still opening its tab neither re-checks nor relaunches a marked browser", async () => {

    // A start that has claimed login mode and not yet opened its tab is a login on screen, so the tick skips for it as it does for a session, and neither the
    // re-check's tab nor the relaunch's teardown lands under the user's login.
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const marked = firstOf(world.doubles);
    const held = fakePage();

    await world.adapter.acquire("page");
    registerManagedPage(held, { inFlight: true });

    const login = holdLoginOpening();

    try {

      assert.equal(isLoginOnScreen(), true, "precondition: the start holds the screen while its tab opens");

      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);
      await tickRestartCheck(world);

      assert.equal(world.recheckCalls, 0, "the tick's login skip covers the re-check");
      assert.ok(!marked.timeline.includes("terminateChrome"), "and the relaunch");
    } finally {

      await login.release();
      unregisterManagedPage(held);
    }
  });

  test("the restart's final guard declines an idle marked browser's relaunch while a login is still opening its tab", async () => {

    // With nothing holding the relaunch off, the mark hands the browser straight to the restart, so the final guard is the one check between the mark and a
    // teardown that would close the browser under the login.
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const marked = firstOf(world.doubles);

    await world.adapter.acquire("page");

    const login = holdLoginOpening();

    try {

      assert.equal(isLoginOnScreen(), true, "precondition: the start holds the screen while its tab opens");

      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);

      assert.ok(!marked.timeline.includes("terminateChrome"), "the final guard tears no Chrome down under the login");
      assert.equal(world.launched, 1, "and starts no relaunch");
    } finally {

      await login.release();
    }
  });

  test("a clear of the standing mark lifts it in place, logs the clear's line once and tells the capture-restored observer once", async (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const marked = firstOf(world.doubles);
    const held = fakePage();

    await world.adapter.acquire("page");
    registerManagedPage(held, { inFlight: true });

    try {

      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);

      const mark = world.adapter.captureImpairment();

      assert.ok(mark, "precondition: the published browser carries a mark");
      assert.equal(world.adapter.noteCaptureRestored(marked.browser, mark), true, "the clear records");
      assert.equal(world.adapter.captureImpairment(), null, "the mark is gone");
      assert.equal(world.adapter.current(), marked.browser, "from the same published browser");
      assert.equal(world.restoredObserverCalls, 1, "and the clear told the capture-restored observer once");

      const clears = info.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Chrome can start captures again"));

      assert.equal(clears.length, 1, "the clear's line is logged once");
      assert.equal(clears[0]?.arguments[1], MARK_REASON, "naming the failure the mark recorded");
    } finally {

      unregisterManagedPage(held);
    }
  });

  test("a clear the supervisor declines, for a mark that is not the standing one or a browser it has not published, tells the observer nothing", async () => {

    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const marked = firstOf(world.doubles);
    const unpublished = nthOf(world.doubles, 1);
    const held = fakePage();

    await world.adapter.acquire("page");
    registerManagedPage(held, { inFlight: true });

    try {

      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);

      const mark = world.adapter.captureImpairment();

      assert.ok(mark, "precondition: the published browser carries a mark");
      assert.equal(world.adapter.noteCaptureRestored(marked.browser, { ...mark }), false, "a mark other than the standing one clears nothing");
      assert.equal(world.adapter.noteCaptureRestored(unpublished.browser, mark), false, "and neither does a browser the supervisor has not published");
      assert.equal(world.adapter.captureImpairment(), mark, "the standing mark stays");
      assert.equal(world.restoredObserverCalls, 0, "and no declined clear told the capture-restored observer");
    } finally {

      unregisterManagedPage(held);
    }
  });

  test("a capture-restored observer that throws is logged at warn, and the clear still answers true with the mark gone", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], {

      ...NO_STREAMS,
      captureRestoredObserver: (): void => {

        throw new Error("The observer broke.");
      }
    });
    const marked = firstOf(world.doubles);
    const held = fakePage();

    await world.adapter.acquire("page");
    registerManagedPage(held, { inFlight: true });

    try {

      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);

      const mark = world.adapter.captureImpairment();

      assert.ok(mark, "precondition: the published browser carries a mark");
      assert.equal(world.adapter.noteCaptureRestored(marked.browser, mark), true, "the clear still answers true");
      assert.equal(world.adapter.captureImpairment(), null, "with the mark gone");
      assert.equal(warn.mock.callCount(), 1, "the observer's throw is logged at warn, once");
      assert.equal(warn.mock.calls[0]?.arguments[0], "The %s observer failed: %s.", "on the line every observer's throw takes");
      assert.equal(warn.mock.calls[0].arguments[1], "capture-restored", "naming the observer");
      assert.equal(warn.mock.calls[0].arguments[2], "The observer broke", "and the observer's error as formatError writes it");
    } finally {

      unregisterManagedPage(held);
    }
  });

  test("a ready observer that throws is logged at warn, and the launch still publishes its browser", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const world = makeAdapterWorld([makeCaptureBrowserDouble()], {

      readyObserver: (): void => {

        throw new Error("The observer broke.");
      }
    });
    const double = firstOf(world.doubles);

    assert.equal(await world.adapter.acquire("page"), double.browser, "the acquire answers the browser the launch built");
    assert.equal(world.adapter.current(), double.browser, "and the supervisor publishes it");
    assert.equal(warn.mock.callCount(), 1, "the observer's throw is logged at warn, once");
    assert.equal(warn.mock.calls[0]?.arguments[0], "The %s observer failed: %s.", "on the line every observer's throw takes");
    assert.equal(warn.mock.calls[0].arguments[1], "browser-ready", "naming the observer");
    assert.equal(warn.mock.calls[0].arguments[2], "The observer broke", "and the observer's error as formatError writes it");
  });

  test("a mark raises the alarm's sentence once", async (t) => {

    const alarm = "Chrome could not start a capture (%s). Streams already running continue, and new stream requests are refused with a 503 until it " +
      "recovers. PrismCast re-checks it periodically and relaunches it as soon as nothing is using it.";
    const error = t.mock.method(LOG, "error", () => undefined);
    const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
    const marked = firstOf(world.doubles);
    const held = fakePage();

    await world.adapter.acquire("page");
    registerManagedPage(held, { inFlight: true });

    try {

      await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);

      const alarms = error.mock.calls.filter((call) => call.arguments[0] === alarm);

      assert.equal(alarms.length, 1, "the alarm is logged once");
      assert.equal(alarms[0]?.arguments[1], MARK_REASON, "naming the failure behind the mark");
    } finally {

      unregisterManagedPage(held);
    }
  });
  /* The restart's wait on the shared quiet reading, tick by tick. Each row ticks an owner of its own on the world's clock a check interval at a time, as the
   * start's interval does, makes a restart due by moving the approval rule at its first tick, and reads at which tick the restart runs off the approval line:
   * the tick at which the rule and its mutant part, and the tick before it.
   */
  describe("the restart's wait on the shared quiet reading", () => {

    /**
     * Builds a world with its first browser published and doubles for the relaunches a row runs, an owner on its clock, and the approval rule moved so the
     * owner's first tick, run here, reads a restart due.
     * @param t - The row's test context, whose mock captures the info lines.
     * @param quietTicks - How many ticks run before the rule moves, the system free of streams throughout.
     * @returns The world, its owner and a count of the approval restarts logged so far.
     */
    const dueWorld = async (t: TestContext, quietTicks = 0): Promise<{ owner: RestartOwner; restarts: () => number; world: AdapterWorld }> => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
      const owner = createRestartOwner(world.clock);

      await world.adapter.acquire("page");
      await runTicks(world, owner, quietTicks);

      CONFIG.channels.automaticLoginServices = ["hulu"];
      await runTicks(world, owner);

      assert.equal(owner.moments.dueSince, world.clock.monotonic(), "precondition: the moved rule made a restart due at this tick");

      return { owner, restarts: (): number => countLines(info, APPROVAL_LINE), world };
    };

    test("a restart falling due during a long quiet runs a quiet period after the tick that read it due, and not at the tick before", async (t) => {

      const { owner, restarts, world } = await dueWorld(t, 2 * QUIET_TICKS);

      await runTicks(world, owner, QUIET_TICKS - 1);

      assert.equal(restarts(), 0, "the tick before the quiet period has stood since the restart fell due restarts nothing");

      await runTicks(world, owner);

      assert.equal(restarts(), 1, "the tick a quiet period after it restarts the browser");
    });

    test("an entry at any tick clears the shared reading, and the next empty tick starts it again", async (t) => {

      const { owner, restarts, world } = await dueWorld(t);
      const entry = makeRegistryEntry({ info: { lastPlaylistRequest: 0, storeKey: "wait-channel" } });

      await runTicks(world, owner, 3);
      registerStream(entry);

      try {

        await runTicks(world, owner);

        assert.equal(owner.moments.quietSince, null, "the tick reading the entry cleared the reading");
      } finally {

        unregisterStream(entry.id);
      }

      await runTicks(world, owner);

      const quietAgain = world.clock.monotonic();

      assert.equal(owner.moments.quietSince, quietAgain, "the next empty tick started it again");

      await runTicks(world, owner, QUIET_TICKS - 1);

      assert.equal(restarts(), 0, "no restart runs before the fresh reading has stood the quiet period, the original one's period included");

      await runTicks(world, owner);

      assert.equal(restarts(), 1, "and the tick a quiet period after the fresh reading restarts the browser");
    });

    test("a declined restart waits a quiet period from the first tick past the skips after its decline", async (t) => {

      const { owner, restarts, world } = await dueWorld(t);
      const held = fakePage();

      await runTicks(world, owner, QUIET_TICKS - 1);
      registerManagedPage(held, { inFlight: true });

      try {

        await runTicks(world, owner);

        assert.equal(restarts(), 0, "the final guard declined the restart while a page was held in flight");
      } finally {

        unregisterManagedPage(held);
      }

      await runTicks(world, owner, QUIET_TICKS);

      assert.equal(restarts(), 0, "the tick a quiet period after the decline restarts nothing");

      await runTicks(world, owner);

      assert.equal(restarts(), 1, "the tick a quiet period after the first tick past the decline restarts the browser");
    });

    test("a login on screen across the wait's end holds the restart off until a quiet period after the first tick past it", async (t) => {

      const { owner, restarts, world } = await dueWorld(t);

      await runTicks(world, owner, 6);

      const login = holdLoginOpening();

      try {

        await runTicks(world, owner, 5);

        assert.equal(restarts(), 0, "the login's ticks, the one at the wait's end among them, restart nothing");
      } finally {

        await login.release();
      }

      await runTicks(world, owner, QUIET_TICKS);

      assert.equal(restarts(), 0, "the tick a quiet period after the first tick past the login restarts nothing a tick early");

      await runTicks(world, owner);

      assert.equal(restarts(), 1, "and the tick a quiet period after it restarts the browser");
    });

    test("a login that opens and closes inside a wait, and a stream that starts and ends while it is on screen, move nothing", async (t) => {

      const { owner, restarts, world } = await dueWorld(t);
      const entry = makeRegistryEntry({ info: { lastPlaylistRequest: 0, storeKey: "login-channel" } });

      await runTicks(world, owner);

      const login = holdLoginOpening();

      try {

        registerStream(entry);
        await runTicks(world, owner, 2);
        unregisterStream(entry.id);
      } finally {

        await login.release();
      }

      await runTicks(world, owner, QUIET_TICKS - 4);

      assert.equal(restarts(), 0, "the tick before the wait's end restarts nothing");

      await runTicks(world, owner);

      assert.equal(restarts(), 1, "and the wait ends at the tick a quiet period after the restart fell due, the login and its stream moving nothing");
    });

    /* A login holds a due restart off only at a tick at which the restart would have run. On a shared reading that has long stood, every tick of the wait before
     * the restart's own reads the browser quiet, so the ticks a login skips there read quiet rather than wait, and a hold-off taken at them would move the restart
     * past the tick a quiet period after it fell due.
     */
    test("a login that opens and closes inside the wait of a restart falling due during a long quiet moves nothing, though the ticks it skips read the browser quiet",
      async (t) => {

        const { owner, restarts, world } = await dueWorld(t, 2 * QUIET_TICKS);
        const told = world.quietObserverCalls;

        await runTicks(world, owner);

        assert.equal(world.quietObserverCalls, told + 1, "precondition: a tick of the wait reads the browser quiet");

        const login = holdLoginOpening();

        try {

          await runTicks(world, owner, 2);
        } finally {

          await login.release();
        }

        await runTicks(world, owner, QUIET_TICKS - 4);

        assert.equal(restarts(), 0, "the tick before the wait's end restarts nothing");

        await runTicks(world, owner);

        assert.equal(restarts(), 1, "and the wait ends at the tick a quiet period after the restart fell due, the login moving nothing");
      });

    test("a tick that finds the browser marked holds a standing wait off", async (t) => {

      const { owner, restarts, world } = await dueWorld(t);
      const marked = firstOf(world.doubles);
      const held = fakePage();

      await runTicks(world, owner, 3);
      registerManagedPage(held, { inFlight: true });

      try {

        await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);
        await runTicks(world, owner);

        const mark = world.adapter.captureImpairment();

        assert.equal(world.recheckCalls, 1, "precondition: the tick found the browser marked and re-checked it");
        assert.ok(mark, "precondition: the mark stands");
        assert.equal(world.adapter.noteCaptureRestored(marked.browser, mark), true, "precondition: the re-check's clear lifts the mark in place");
      } finally {

        unregisterManagedPage(held);
      }

      await runTicks(world, owner, QUIET_TICKS);

      assert.equal(restarts(), 0, "no tick restarts the browser before a quiet period has stood since the first tick past the mark, the restart's own wait included");

      await runTicks(world, owner);

      assert.equal(restarts(), 1, "and the tick a quiet period after the first tick past the mark restarts the browser");
    });

    test("a rule moved while a relaunch runs waits a quiet period from the fresh browser's first tick", async (t) => {

      const { owner, restarts, world } = await dueWorld(t);
      const probe = Promise.withResolvers<undefined>();
      const fresh = nthOf(world.doubles, 1);

      world.probeHold = probe.promise;
      await runTicks(world, owner, QUIET_TICKS);
      await until(() => world.seeded.length === 2, "the relaunch to seed its profile");

      assert.equal(restarts(), 1, "precondition: the approval restart is relaunching");

      CONFIG.channels.automaticLoginServices = [];
      world.probeHold = null;
      probe.resolve(undefined);
      await until(() => world.adapter.current() === fresh.browser, "the fresh browser's publication");

      await runTicks(world, owner);

      assert.equal(owner.moments.dueSince, world.clock.monotonic(), "the fresh browser's first tick reads the moved rule due");

      await runTicks(world, owner, QUIET_TICKS - 1);

      assert.equal(restarts(), 1, "the tick before a quiet period after it restarts nothing");

      await runTicks(world, owner);

      assert.equal(restarts(), 2, "and the tick a quiet period after it restarts the fresh browser");
    });

    test("a rule moved, moved back and moved again inside one wait restarts a quiet period after the tick that read the last move", async (t) => {

      const { owner, restarts, world } = await dueWorld(t);

      await runTicks(world, owner, 2);
      CONFIG.channels.automaticLoginServices = [];
      await runTicks(world, owner);

      assert.equal(owner.moments.dueSince, null, "precondition: the tick reading the rule moved back reads no restart due");

      CONFIG.channels.automaticLoginServices = ["hulu"];
      await runTicks(world, owner);
      await runTicks(world, owner, QUIET_TICKS - 1);

      assert.equal(restarts(), 0, "the wait the first move began restarts nothing at its end, nor does the tick before the last move's period has stood");

      await runTicks(world, owner);

      assert.equal(restarts(), 1, "the tick a quiet period after the tick that read the last move restarts the browser");
    });
  });

  /* The quiet observer a restart tick tells. Each row ticks an owner of its own on the world's clock a check interval at a time, as the start's interval does,
   * and reads the world's count of the observer's calls: the first tick that reads the registry empty starts the shared quiet reading, so the first tick that
   * reads the browser quiet is the one a quiet period after it.
   */
  describe("the quiet observer", () => {

    test("is told at each quiet tick from the one a quiet period after the shared reading began, and at each tick of a due restart's wait", async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
      const owner = createRestartOwner(world.clock);

      await world.adapter.acquire("page");
      await runTicks(world, owner, QUIET_TICKS);

      assert.equal(world.quietObserverCalls, 0, "the tick before the shared reading has stood the quiet period tells nothing");

      await runTicks(world, owner, 2);

      assert.equal(world.quietObserverCalls, 2, "each tick from the one a quiet period after the reading began tells it once");

      CONFIG.channels.automaticLoginServices = ["hulu"];
      await runTicks(world, owner);

      assert.equal(owner.moments.dueSince, world.clock.monotonic(), "precondition: the moved rule made a restart due at this tick");
      assert.equal(world.quietObserverCalls, 3, "the tick a restart falls due at, its wait not yet stood, tells it");

      await runTicks(world, owner, QUIET_TICKS - 1);

      assert.equal(countLines(info, APPROVAL_LINE), 0, "precondition: the restart's wait has not stood");
      assert.equal(world.quietObserverCalls, 2 + QUIET_TICKS, "and so does every later tick of that wait");
    });

    test("is never told at a tick that runs a restart, whether the restart's final guard declines it or not", async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
      const relaunched = nthOf(world.doubles, 1);
      const owner = createRestartOwner(world.clock);
      const held = fakePage();

      await world.adapter.acquire("page");
      CONFIG.channels.automaticLoginServices = ["hulu"];
      await runTicks(world, owner, QUIET_TICKS);

      assert.equal(world.quietObserverCalls, 0, "precondition: no tick has read the browser quiet before the restart's tick");

      registerManagedPage(held, { inFlight: true });

      try {

        await runTicks(world, owner);

        assert.equal(countLines(info, APPROVAL_LINE), 0, "precondition: the final guard declined the restart while a page was held in flight");
        assert.equal(world.quietObserverCalls, 0, "the tick whose restart was declined told nothing");
      } finally {

        unregisterManagedPage(held);
      }

      await runTicks(world, owner);

      assert.equal(world.quietObserverCalls, 1, "the next tick, whose wait starts again from its hold-off, reads the browser quiet and tells it");

      await runTicks(world, owner, QUIET_TICKS - 1);

      assert.equal(countLines(info, APPROVAL_LINE), 0, "precondition: the wait from the hold-off has not stood");
      assert.equal(world.quietObserverCalls, QUIET_TICKS, "and every tick of that wait tells it once");

      await runTicks(world, owner);
      await until(() => world.adapter.current() === relaunched.browser, "the relaunched browser's publication");

      assert.equal(countLines(info, APPROVAL_LINE), 1, "precondition: the restart ran at the tick a quiet period after the hold-off");
      assert.equal(world.quietObserverCalls, QUIET_TICKS, "and that tick told nothing");
    });

    test("is never told with a login on screen, with a marked browser or no browser, or once a graceful shutdown has begun", async () => {

      // A world whose browser never launched reads the registry at every tick and skips before any decision.
      const absent = makeAdapterWorld([makeCaptureBrowserDouble()], NO_STREAMS);

      await runTicks(absent, createRestartOwner(absent.clock), QUIET_TICKS + 2);

      assert.equal(absent.quietObserverCalls, 0, "a tick with no browser ready tells nothing");

      const world = makeAdapterWorld([ makeCaptureBrowserDouble(), makeCaptureBrowserDouble() ], NO_STREAMS);
      const marked = firstOf(world.doubles);
      const owner = createRestartOwner(world.clock);
      const wasShuttingDown = isGracefulShutdown();

      await world.adapter.acquire("page");
      await runTicks(world, owner, QUIET_TICKS + 1);

      assert.equal(world.quietObserverCalls, 1, "precondition: the browser reads quiet");

      const login = holdLoginOpening();

      try {

        await runTicks(world, owner, 2);

        assert.equal(world.quietObserverCalls, 1, "a tick with a login on screen tells nothing");
      } finally {

        await login.release();
      }

      setGracefulShutdown(true);

      try {

        await runTicks(world, owner, 2);

        assert.equal(world.quietObserverCalls, 1, "nor does a tick once a graceful shutdown has begun");
      } finally {

        setGracefulShutdown(wasShuttingDown);
      }

      await runTicks(world, owner);

      assert.equal(world.quietObserverCalls, 2, "precondition: past the login and the shutdown, the browser reads quiet again");

      const held = fakePage();

      registerManagedPage(held, { inFlight: true });

      try {

        await world.adapter.noteCaptureImpaired(marked.browser, MARK_REASON);
        await runTicks(world, owner, 2);

        assert.ok(world.adapter.captureImpairment(), "precondition: the mark stands");
        assert.equal(world.quietObserverCalls, 2, "and neither does a tick that finds the browser marked");
      } finally {

        unregisterManagedPage(held);
      }
    });

    test("a quiet observer that throws is logged at warn once at the tick that told it, and the tick still holds its readings", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const world = makeAdapterWorld([makeCaptureBrowserDouble()], {

        ...NO_STREAMS,
        quietObserver: (): void => {

          throw new Error("The observer broke.");
        }
      });
      const owner = createRestartOwner(world.clock);

      await world.adapter.acquire("page");
      await runTicks(world, owner, QUIET_TICKS + 1);

      assert.equal(warn.mock.callCount(), 1, "the observer's throw at the one quiet tick is logged at warn, once");
      assert.equal(warn.mock.calls[0]?.arguments[0], "The %s observer failed: %s.", "on the line every observer's throw takes");
      assert.equal(warn.mock.calls[0].arguments[1], "browser-quiet", "naming the observer");
      assert.equal(warn.mock.calls[0].arguments[2], "The observer broke", "and the observer's error as formatError writes it");
      assert.notEqual(owner.moments.quietSince, null, "while the tick's shared quiet reading stands");
    });
  });
});

describe("the facades with no adapter installed", () => {

  test("getCurrentBrowser rejects by name and closeBrowser resolves, with every read answering as an absent browser", async () => {

    assert.equal(getChromeVersion(), null, "no version");
    assert.equal(getBrowserInstance(), null, "no browser");
    assert.equal(getCaptureImpairment(), null, "no impairment");
    assert.equal(isBrowserConnected(), false, "not connected");
    assert.equal(isSavedLoginApprovalOn(), false, "no saved-login approval");
    assert.deepEqual(await getBrowserPages(), [], "no pages");

    await assert.doesNotReject(cleanupStalePages(0), "the stale-page sweep has nothing to sweep");
    await assert.doesNotReject(closeBrowser(), "a close has nothing to close");
    await assert.doesNotReject(restartBrowserIfImpairedAndIdle(), "a restart has nothing to relaunch");
    await assert.rejects(getCurrentBrowser("page"), /The browser adapter is not installed/, "a launch names the missing installation");
    await assert.rejects(noteBrowserCaptureImpaired({ connected: true } as unknown as Browser, "a verdict"), /The browser adapter is not installed/,
      "and so does a mark");
    assert.equal(noteBrowserCaptureRestored({ connected: true } as unknown as Browser, { reason: "a verdict", since: 0 }), false,
      "while a clear has no mark to clear and declines");
  });
});

/* The slot has no uninstall, so this describe stays below every describe whose rows read the facades uninstalled: the adapter it installs before its rows stays
 * installed for the rest of the process. Each row here reads the facades through that one adapter.
 */
describe("installBrowserAdapter", () => {

  const installed = makeAdapterWorld([makeCaptureBrowserDouble()]);

  before(() => {

    installBrowserAdapter(installed.adapter);
  });

  test("refuses a second adapter, naming the one installation", () => {

    const second = makeAdapterWorld([]);

    assert.throws(() => { installBrowserAdapter(second.adapter); }, /A browser adapter is already installed/, "the second install is refused by name");
    assert.equal(getBrowserInstance(), null, "and the installed adapter, which has launched nothing, answers for the facades");
  });

  /* The stale-page sweep reads the published browser's pages through the facades, so these rows publish the installed adapter's browser and open their pages
   * through the double's own page creation and page list. They stand ahead of every row here that replaces the published browser's page list with a window
   * world's, so the list the sweep reads is the double's own: its resting tab, which is unmanaged, and the pages these rows open. No stream is registered while
   * they run, and the managed page an earlier twin left in the list is closed on the same sweep as this row's own, inside the budget that keeps a page open, so
   * it moves nothing a row here reads. The grace is set to span several sweeps, since with the defaults, an interval longer than the grace, a page closes on the
   * sweep after the one that first sees it, and a forward step would move no close.
   */
  for(const step of HOUR_WALL_STEPS) {

    test("a stale page closes at its grace when the time of day steps " + step.direction + " an hour", async () => {

      const browser = await installed.adapter.acquire("page");
      const double = firstOf(installed.doubles);
      const clock = new TestClock();
      const interval = CONFIG.recovery.stalePageCleanupInterval;
      const originalGrace = CONFIG.recovery.stalePageGracePeriod;
      const managed = await browser.newPage();

      let closes = 0;

      // The managed page's close records its call; the unmanaged page beside it is never a candidate, so a page always survives.
      (managed as unknown as { close: () => Promise<void> }).close = async (): Promise<void> => { closes++; };
      await browser.newPage();
      registerManagedPage(managed);

      assert.equal(getStreamCount(), 0, "precondition: no stream owns a page the sweep reads");

      // Lets one sweep's interval pass on the row's clock, and settles the reads and the close the sweep starts.
      const sweep = async (): Promise<void> => {

        const reads = double.timeline.filter((entry) => entry === "browser.pages").length;

        clock.advance(interval);

        assert.equal(double.timeline.filter((entry) => entry === "browser.pages").length, reads + 1, "precondition: the sweep read the published browser's pages");

        await immediate();
      };

      CONFIG.recovery.stalePageGracePeriod = 3 * interval;

      try {

        startStalePageCleanup(clock);

        // The first sweep sees the page unowned and starts its staleness clock, and the time of day steps after it.
        await sweep();
        clock.stepWall(step.ms);

        await sweep();
        await sweep();

        assert.equal(closes, 0, "the last sweep short of the grace from the first sight leaves the page open");

        await sweep();

        assert.equal(closes, 1, "and the first sweep at the grace closes it");
      } finally {

        stopStalePageCleanup();
        CONFIG.recovery.stalePageGracePeriod = originalGrace;
        unregisterManagedPage(managed);
      }
    });
  }

  test("answers the window a closed resting tab's renewal opens when no window was recorded, rather than none", async () => {

    /* A launch whose record failed leaves the browser with no window recorded, and its resting tab's close then renews one. A resolve landing meanwhile joins that
     * renewal, so the open asking lands its tab in the window being opened rather than as a plain page beside it. The row runs before any row here records a
     * window for the published browser, and its first assertion reads that precondition.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser, hold: hold.promise });

    world.failReads = true;

    await noteSharedWindow(browser, resting.page, world.deps());

    world.failReads = false;

    const reads = world.reads;

    world.close(resting);

    await until(() => creations.length === 1, "the renewal's create");

    assert.equal(world.reads, reads, "precondition: with no window recorded, the renewal begins without reading the windows");

    const resolving = resolveSharedWindow(browser);

    hold.resolve();

    assert.equal(await resolving, world.windowOf(firstOf(created, "the renewal's tab")), "the resolve answers the window the renewal opened");
    assert.equal(creations.length, 1, "and opens nothing more");
  });

  test("the window sync minimizes the recorded window by its id through the capture extension, and commands no other window", async () => {

    // A command names the window by the id this process recorded, so the window the user opened beside it is never moved, whichever pages Puppeteer lists.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([ world.tab(11), resting ], firstOf(installed.doubles).browser);

    world.windows.set(11, "normal");

    await noteSharedWindow(browser, resting.page, world.deps());
    await syncWindowVisibility();

    assert.deepEqual(world.commands, ["minimized:7"], "the pass minimized the recorded window and commanded no other");
    assert.equal(world.windows.get(11), "normal", "and the window the user opened is left as it was");
  });

  test("the window sync minimizes the recorded window though Puppeteer lists no page in it, opening no page to carry the pass", async () => {

    // The command needs no page in the window, so a window whose tabs Puppeteer has stopped listing is still minimized, and nothing is created to carry it.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps());
    await syncWindowVisibility();

    assert.deepEqual(world.commands, ["minimized:7"], "the pass minimized the recorded window");
    assert.deepEqual(creations, [], "and created no page");
  });

  test("the window sync commands no other window and opens nothing when the recorded window has closed", async () => {

    // The extension refuses a command to a window it does not list, which ends the pass, and the window the tab was dragged into is the user's.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [resting], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.move(resting, 11);

    await syncWindowVisibility();

    assert.deepEqual(world.commands, ["minimized:7"], "the one command named the recorded window");
    assert.equal(world.windows.get(11), "normal", "the window the tab was dragged into is left as it was");
    assert.deepEqual(creations, [], "and nothing was opened");
  });

  test("renews no window while the extension lists a tab in the recorded window, whatever Puppeteer's page list holds", async () => {

    /* The kept tab closed beside a tab Puppeteer has stopped listing, and the kept tab dragged out of the window beside one: in each the extension still lists the
     * recorded window, so the close gets one successor in it and nothing renews, where a window read through Puppeteer's page list would read as gone. The
     * successor's open stands in for the real one and lists its tab in the window it is told to open in.
     */
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const opens: (number | undefined)[] = [];

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      const windowId = await context.deps.resolveWindow(target);

      opens.push(windowId);

      return world.tab(windowId ?? 0).page;
    };

    const closing = world.tab(7);

    world.tab(7);

    const { browser, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, closing.page, world.deps(open));

    world.close(closing);

    await until(() => opens.length === 1, "the successor's open");

    assert.equal(await resolveSharedWindow(browser), 7, "a resolve answers the recorded window");
    assert.deepEqual(opens, [7], "the close opened one successor, in the recorded window");

    const dragged = world.tab(7);

    world.tab(7);
    makeTopologyBrowser([], browser);

    await noteSharedWindow(browser, dragged.page, world.deps(open));

    world.move(dragged, 11);
    makeTopologyBrowser([dragged], browser);

    assert.equal(await resolveSharedWindow(browser), 7, "with the kept tab dragged out and Puppeteer listing only it, the recorded window is still the answer");
    assert.deepEqual(creations, [], "and no window was renewed at all");
  });

  test("opens a minimized background window of its own and records it once the extension does not list the recorded window", async () => {

    /* The recorded window is gone once the extension's list does not carry it, which is what a shared window emptied beside a window the user opened leaves
     * behind. The other window is passed over rather than adopted, and the window opened in the shared one's place is the one recorded.
     */
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const departed = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [world.tab(11)], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, departed.page, world.deps());

    world.move(departed, 11);

    const renewed = await resolveSharedWindow(browser);

    assert.equal(renewed, world.windowOf(firstOf(created, "the renewal's resting tab")), "the new window is the answer");
    assert.notEqual(renewed, 11, "rather than the window the user opened");
    assert.deepEqual(creations, [{ background: true, type: "window", windowBounds: { windowState: "minimized" } }], "opened as a minimized background window");
    assert.equal(await resolveSharedWindow(browser), renewed, "a later resolve answers the new window");
    assert.equal(creations.length, 1, "and opens nothing more");
  });

  test("opens no window while the windows cannot be read", async () => {

    // A window that could not be read may still be the shared one, and a second window opened beside it would split the tabs.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [resting], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.failReads = true;

    assert.equal(await resolveSharedWindow(browser), undefined, "no window is answered");
    assert.deepEqual(creations, [], "and nothing is opened");
  });

  test("opens one window for resolves that find the shared window gone side by side", async () => {

    // Opens run side by side, so a burst landing after the window closed would otherwise open a window apiece.
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const departed = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser, hold: hold.promise });

    await noteSharedWindow(browser, departed.page, world.deps());

    world.move(departed, 11);

    const resolves = [ resolveSharedWindow(browser), resolveSharedWindow(browser), resolveSharedWindow(browser) ];

    await until(() => creations.length > 0, "the renewal's creation to begin");

    hold.resolve();

    const windows = await Promise.all(resolves);
    const renewed = world.windowOf(firstOf(created, "the renewal's resting tab"));

    assert.equal(creations.length, 1, "one window is opened");
    assert.deepEqual(windows, [ renewed, renewed, renewed ], "and every resolve answers it");
  });

  test("takes the window an earlier renewal opened when a resolve found the shared window gone while that renewal was landing", async () => {

    /* The second resolve reads the windows before the first one's renewal lands and is answered after it, so it finds the window it knew gone with the renewal
     * already settled. The reinstatement it starts reads the windows again before opening anything, and finds the window the first one opened.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const reading = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const departed = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, departed.page, world.deps());

    world.move(departed, 11);
    world.holds.set(world.reads + 1, reading.promise);

    const late = resolveSharedWindow(browser);
    const first = await resolveSharedWindow(browser);

    reading.resolve();

    assert.equal(await late, first, "the late resolve takes the window the first one opened");
    assert.equal(first, world.windowOf(firstOf(created, "the renewal's resting tab")), "which is the renewal's window");
    assert.equal(creations.length, 1, "and only one window is opened");
  });

  test("keeps a renewal's tab whose window cannot be read and drops the closed window's id, recording that window at the next resolve that can", async () => {

    /* A browser left with no page stops answering, so a renewal keeps its tab as the launch does whatever the read answers, and drops the closed window's id, so
     * no pass commands a window that is gone. A resolve that still cannot read the windows answers none and opens nothing more, and the next one that can records
     * the window from the kept tab.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser, hold: hold.promise });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.close(resting);

    await until(() => creations.length === 1, "the renewal's create");

    world.failReads = true;
    hold.resolve();

    await until(() => (created.length === 1) && (firstOf(created, "the renewal's tab").closeListeners.length === 1), "the renewal's tab to be kept");

    const renewal = firstOf(created, "the renewal's tab");

    assert.notEqual(world.windowOf(renewal), undefined, "precondition: the renewal's tab sits in a window the extension lists");
    assert.equal(renewal.closeCalls, 0, "the tab whose window could not be read is not closed");
    assert.equal(renewal.closeListeners.length, 1, "and is kept as the resting tab");

    await immediate();

    assert.equal(await resolveSharedWindow(browser), undefined, "a resolve that cannot read the windows answers no window");
    assert.equal(creations.length, 1, "and opens nothing more");

    world.failReads = false;

    await syncWindowVisibility();

    assert.deepEqual(world.commands, [], "a pass commands nothing, with no window recorded");
    assert.equal(await resolveSharedWindow(browser), world.windowOf(renewal), "the next resolve that can read records the renewal's window and answers it");
    assert.equal(creations.length, 1, "with one window opened in all");
  });

  test("opens no second window for a resolve that read the shared window gone before a renewal whose read failed dropped its id", async () => {

    /* The late resolve reads the windows while the renewal is under way and is answered once its record has failed, the closed window's id dropped and
     * the renewal's tab kept. The reinstatement it starts finds no window recorded beside a standing resting tab and renews nothing, since a second window would
     * leave the renewal's window open, unrecorded and never commanded, and the next resolve records the renewal's window from the tab it kept.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser, hold: hold.promise });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.close(resting);

    await until(() => creations.length === 1, "the renewal's create");

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const lateRead = Promise.withResolvers<void>();
    const lateReadOrdinal = world.reads + 1;

    world.holds.set(lateReadOrdinal, lateRead.promise);

    const late = resolveSharedWindow(browser);

    await until(() => world.reads === lateReadOrdinal, "the late resolve's read of the windows");

    world.failReads = true;
    hold.resolve();

    await until(() => (created.length === 1) && (firstOf(created, "the renewal's tab").closeListeners.length === 1), "the renewal's tab to be kept");
    await immediate();

    const renewal = firstOf(created, "the renewal's tab");

    world.failReads = false;
    lateRead.resolve();

    assert.equal(await late, undefined, "the late resolve answers no window");
    assert.equal(creations.length, 1, "and opens no second window");
    assert.equal(await resolveSharedWindow(browser), world.windowOf(renewal), "the next resolve records the renewal's window from the tab it kept and answers it");
    assert.equal(creations.length, 1, "with one window opened in all");
  });

  test("answers no window for a resolve that found the shared window gone once the reinstatement it waits on cannot read the windows", async () => {

    /* The reinstatement the resolve starts cannot read the windows, so it renews nothing, the recorded window possibly still standing. The id still recorded names
     * the window that resolve read gone, so the resolve is answered no window and its open lapses into a plain page at once, rather than creating into a window
     * that closed.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps());

    world.move(resting, 11);

    const reinstatementRead = world.reads + 2;

    world.holds.set(reinstatementRead, hold.promise);

    const resolving = resolveSharedWindow(browser);

    await until(() => world.reads === reinstatementRead, "the reinstatement's read of the windows");

    world.failReads = true;
    hold.resolve();

    assert.equal(await resolving, undefined, "the resolve answers no window");
    assert.deepEqual(creations, [], "and nothing is opened");
  });

  test("opens the window as no stream's work, whichever stream's open finds the shared window gone", async () => {

    // The callers behind the first one join its renewal, so in that stream's context the stream's end would abort the creation for every one of them.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const departed = world.tab(7);
    const { browser } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });
    const contexts: (string | undefined)[] = [];
    const newPage = browser.newPage.bind(browser);

    (browser as unknown as { newPage: (options?: unknown) => Promise<Page> }).newPage = async (options?: unknown): Promise<Page> => {

      contexts.push(getStreamContext()?.streamId);

      return newPage(options as never);
    };

    await noteSharedWindow(browser, departed.page, world.deps());

    world.move(departed, 11);

    await runWithStreamContext({ streamId: "hbo-1" }, async (): Promise<number | undefined> => resolveSharedWindow(browser));

    assert.deepEqual(contexts, [undefined], "the window is opened under no stream");
  });

  test("renews a window that closed with its resting tab, keeping the new window's tab and opening no successor beside it", async () => {

    // The renewal's tab is itself the resting tab, so a successor opened as well would only be one more tab to close again.
    let opens = 0;

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps(async (): Promise<Page> => {

      opens++;

      return makeWindowPage().page;
    }));

    world.close(resting);

    await until(() => (created.length === 1) && (firstOf(created, "the renewal's tab").closeListeners.length === 1), "the renewal's tab to be kept");

    assert.deepEqual(creations, [{ background: true, type: "window", windowBounds: { windowState: "minimized" } }], "one minimized window is opened");
    assert.equal(opens, 0, "and no successor is opened beside its tab");
  });

  /**
   * The rows below share their setup: the extension lists the shared window with a tab of its own beside the kept tab, so a close leaves the window standing and
   * a resolve or a pass renews nothing, and a recording open lists each successor it is asked for in the window it resolves.
   * @param options - What the open does.
   * @param options.failFirst - Whether the first open rejects.
   * @param options.firstClosed - Whether the first page the open hands back reports itself closed.
   * @param options.hold - A promise every open waits on before it answers.
   * @returns The published browser, the window world, the kept tab, and the open with every call it received and the successors it handed back.
   */
  const successorWorld = async (options: { failFirst?: boolean; firstClosed?: boolean; hold?: Promise<void> } = {}): Promise<{ browser: Browser;
    calls: { context: OpenSharedWindowTabContext; streamId: string | undefined; target: Browser }[]; open: SharedWindowDeps["open"]; resting: WindowPageStub;
    successors: WindowPageStub[]; world: WindowWorld; }> => {

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const calls: { context: OpenSharedWindowTabContext; streamId: string | undefined; target: Browser }[] = [];
    const successors: WindowPageStub[] = [];

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      calls.push({ context, streamId: getStreamContext()?.streamId, target });

      await options.hold;

      if(options.failFirst && (calls.length === 1)) {

        throw new Error("The open failed.");
      }

      const successor = world.tab(7, { closed: options.firstClosed && (successors.length === 0) });

      successors.push(successor);

      return successor.page;
    };

    await installed.adapter.acquire("page");

    world.tab(7);

    const browser = makeTopologyBrowser([resting], firstOf(installed.doubles).browser);

    await noteSharedWindow(browser, resting.page, world.deps(open));

    return { browser, calls, open, resting, successors, world };
  };

  test("opens the resting tab's successor through the open when it closes, and keeps the successor in its turn", async () => {

    /* A browser whose last page closes while it stays connected stops answering, so the window keeps a page that outlives every stream. The successor opens through
     * the open, as a capture tab does, and the row's own open stands in for it and records what it was handed.
     */
    const { browser, calls, resting, successors, world } = await successorWorld();

    world.close(resting);

    await until(() => (successors.length === 1) && (firstOf(successors, "the first successor").closeListeners.length === 1), "the first successor to be kept");

    world.close(firstOf(successors, "the first successor"));

    await until(() => successors.length === 2, "the successor's own successor to open");

    assert.deepEqual(calls.map((call) => call.target), [ browser, browser ], "each successor opened for the published browser");
  });

  test("hands the successor's open the window's lookup and a resolver that reads the shared window and reinstates nothing", async () => {

    // The open resolves its window while the reinstatement that made it is still under way, so a resolver that reinstated would bring the open back into that one.
    const { browser, calls, resting, successors, world } = await successorWorld();

    world.close(resting);

    await until(() => (successors.length === 1) && (firstOf(successors, "the successor").closeListeners.length === 1), "the successor to be kept");

    const { getCaptureExtension, resolveWindow } = firstOf(calls, "the successor's open").context.deps;

    setGracefulShutdown(true);

    try {

      world.close(firstOf(successors, "the successor"));
    } finally {

      setGracefulShutdown(false);
    }

    assert.equal(getCaptureExtension, world.lookup, "the open reaches the extension the window is read through");
    assert.equal(await resolveWindow(browser), 7, "the resolver answers the shared window");

    await immediate();
    await immediate();

    assert.equal(calls.length, 1, "and opens nothing, though the kept tab has closed");
  });

  test("opens no successor for a browser that is not the published one, or one shutting down", async () => {

    // A shutdown, a restart and a disconnect close every page on purpose, and a successor opened then would land in a browser on its way out.
    const world = makeWindowWorld();
    const browser = firstOf(installed.doubles).browser;
    const other = makeTopologyBrowser([]) as unknown as { connected: boolean };
    const retired = world.tab(7);
    const closing = world.tab(9);
    let opens = 0;

    const open = async (): Promise<Page> => {

      opens++;

      return makeWindowPage().page;
    };

    other.connected = true;

    await installed.adapter.acquire("page");
    await noteSharedWindow(other as unknown as Browser, retired.page, world.deps(open));
    await noteSharedWindow(browser, closing.page, world.deps(open));

    world.close(retired);
    setGracefulShutdown(true);

    try {

      world.close(closing);
      await immediate();
    } finally {

      setGracefulShutdown(false);
    }

    assert.equal(opens, 0, "no successor is opened for the browser that is not published or during the shutdown");
  });

  test("keeps no successor or window a reinstatement opened once a shutdown has begun, closing each instead", async () => {

    /* The reinstatement was started for the published browser, and the shutdown began while its open, or its renewal's record of the window it opened, was under
     * way. The renewal runs with its record's read answering and then failing, and its tab is closed whatever the read answers.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const opening = Promise.withResolvers<void>();
    const { calls, resting, successors, world } = await successorWorld({ hold: opening.promise });

    world.close(resting);

    await until(() => calls.length === 1, "the successor's open");

    setGracefulShutdown(true);

    try {

      opening.resolve();

      await until(() => (successors.length === 1) && (firstOf(successors, "the successor").closeCalls === 1), "the successor to be closed");
    } finally {

      setGracefulShutdown(false);
    }

    assert.equal(firstOf(successors, "the successor").closeListeners.length, 0, "and the successor is not kept");

    /* Renews the published browser's window with the shutdown begun while the renewal's record waits on its read of the windows, the read after the one that
     * found the window gone, and answers the renewal's tab once it is closed.
     */
    const renewDuringShutdown = async (failing: boolean): Promise<WindowPageStub> => {

      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const recording = Promise.withResolvers<void>();
      const renewing = makeWindowWorld();
      const renewed = renewing.tab(7);
      const { created } = makeRenewingBrowser(renewing, [], { browser: firstOf(installed.doubles).browser });

      await noteSharedWindow(firstOf(installed.doubles).browser, renewed.page, renewing.deps());

      const recordRead = renewing.reads + 2;

      renewing.holds.set(recordRead, recording.promise);
      renewing.close(renewed);

      await until(() => renewing.reads === recordRead, "the renewal's record to read the windows");

      setGracefulShutdown(true);

      try {

        renewing.failReads = failing;
        recording.resolve();

        await until(() => (created.length === 1) && (firstOf(created, "the renewal's tab").closeCalls === 1), "the renewal's tab to be closed");
      } finally {

        setGracefulShutdown(false);
      }

      return firstOf(created, "the renewal's tab");
    };

    assert.equal((await renewDuringShutdown(false)).closeListeners.length, 0, "and the renewal's tab is not kept, its window read");
    assert.equal((await renewDuringShutdown(true)).closeListeners.length, 0, "nor when its window could not be read");
  });

  test("opens no successor for a resting tab a newer one stands in for", async () => {

    const { browser, calls, open, world } = await successorWorld();
    const older = world.tab(7);
    const newer = world.tab(7);

    await noteSharedWindow(browser, older.page, world.deps(open));
    await noteSharedWindow(browser, newer.page, world.deps(open));

    world.close(older);
    await immediate();

    assert.deepEqual(calls, [], "the newer tab still stands, so nothing opens");
  });

  test("logs a successor that cannot open at debug and raises nothing", async (t) => {

    const lines: string[] = [];

    t.mock.method(LOG, "debug", (_category: string, message: string): void => { lines.push(message); });

    const { resting, world } = await successorWorld({ failFirst: true });

    world.close(resting);

    await until(() => lines.includes("The resting tab's successor could not be opened: %s."), "the failure's debug line");
  });

  test("logs a window it cannot read at debug when a close starts the reinstatement, and raises nothing", async (t) => {

    // The close's listener starts the reinstatement without waiting on it, so a read that fails has to end there rather than as a rejection nobody handles.
    const lines: string[] = [];

    t.mock.method(LOG, "debug", (_category: string, message: string): void => { lines.push(message); });

    const { resting, world } = await successorWorld();

    world.failReads = true;
    world.close(resting);

    await until(() => lines.includes("PrismCast's browser window could not be read to reinstate it: %s."), "the failure's debug line");
  });

  test("opens the successor of a close refused during a shutdown at the next resolve", async () => {

    // A close refused while the browser was not the published one, before a launch publishes it, is made good the same way.
    const { browser, resting, successors, world } = await successorWorld();

    setGracefulShutdown(true);

    try {

      world.close(resting);
    } finally {

      setGracefulShutdown(false);
    }

    assert.equal(successors.length, 0, "precondition: the close opened nothing");

    await resolveSharedWindow(browser);
    await until(() => successors.length === 1, "the next resolve's successor");
  });

  test("opens the successor of a close refused during a shutdown at the next window pass", async () => {

    const { resting, successors, world } = await successorWorld();

    setGracefulShutdown(true);

    try {

      world.close(resting);
    } finally {

      setGracefulShutdown(false);
    }

    await syncWindowVisibility();
    await until(() => successors.length === 1, "the next pass's successor");
  });

  test("opens the successor at the next resolve for a resting tab that reads closed though its close was never heard", async () => {

    // A tab that closes before its listener is attached is never heard closing, and reads as closed when PrismCast next looks.
    const { browser, open, successors, world } = await successorWorld();

    await noteSharedWindow(browser, makeWindowPage({ closed: true }).page, world.deps(open));
    await resolveSharedWindow(browser);
    await until(() => successors.length === 1, "the successor of the tab that closed unheard");
  });

  test("opens the successor again at the next resolve after one whose open failed", async () => {

    const { browser, calls, resting, successors, world } = await successorWorld({ failFirst: true });

    world.close(resting);

    await until(() => calls.length === 1, "the failing open");
    await immediate();
    await resolveSharedWindow(browser);
    await until(() => successors.length === 1, "the retried successor");
  });

  test("opens another successor at once when the one it kept had already closed", async () => {

    // A successor that closes before its listener is attached is never heard closing, so the reinstatement replaces it before it ends.
    const { resting, successors, world } = await successorWorld({ firstClosed: true });

    world.close(resting);

    await until(() => successors.length === 2, "the successor that replaces the closed one");
  });

  test("opens one successor when a resolve finds the resting tab closed while its successor is under way", async () => {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const hold = Promise.withResolvers<void>();
    const { browser, calls, resting, successors, world } = await successorWorld({ hold: hold.promise });

    world.close(resting);

    const resolving = resolveSharedWindow(browser);

    hold.resolve();

    await resolving;
    await until(() => successors.length === 1, "the one successor");
    await immediate();

    assert.equal(calls.length, 1, "the resolve joined the successor under way");
  });

  test("opens the successor as no stream's work, whichever stream's look finds the tab closed", async () => {

    const { calls, resting, world } = await successorWorld();

    await runWithStreamContext({ streamId: "hbo-1" }, async (): Promise<void> => {

      world.close(resting);
    });

    await until(() => calls.length === 1, "the successor's open");

    assert.deepEqual(calls.map((call) => call.streamId), [undefined], "the open runs under no stream");
  });

  test("opens one tab for each close of the resting tab through the real open, with its window standing and with it gone", async (t) => {

    /* The successor goes through the tab-selection module's own open, reaching the window world's extension through the lookup the window was kept with, so the
     * open's resolve, retry and fallback run as they do against Chrome, and a resolve and a window pass landing beside the close join the one reinstatement. A
     * close beside a standing window opens one successor, which the open lands as a plain page here, the world's create landing no tab; a close that takes the
     * window with it opens the window once and no successor.
     */
    let opens = 0;

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      opens++;

      return openSharedWindowTab(target, context);
    };

    t.mock.method(LOG, "warn", (): void => undefined);

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const standing = makeRenewingBrowser(world, [world.tab(7)], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(standing.browser, resting.page, world.deps(open));

    world.close(resting);

    await Promise.all([ resolveSharedWindow(standing.browser), syncWindowVisibility() ]);
    await until(() => (standing.created.length === 1) && (firstOf(standing.created, "the successor").closeListeners.length === 1), "the successor to be kept");

    assert.equal(opens, 1, "the close beside a standing window opens once");
    assert.deepEqual(standing.creations, [{ background: true }], "and that open lands one page");

    const departing = makeWindowWorld();
    const departed = departing.tab(7);
    const gone = makeRenewingBrowser(departing, [], { browser: standing.browser });

    opens = 0;

    await noteSharedWindow(gone.browser, departed.page, departing.deps(open));

    departing.close(departed);

    await Promise.all([ resolveSharedWindow(gone.browser), syncWindowVisibility() ]);
    await until(() => (gone.created.length === 1) && (firstOf(gone.created, "the renewal's tab").closeListeners.length === 1), "the renewal's tab to be kept");

    assert.equal(opens, 0, "the close that took the window opens nothing");
    assert.deepEqual(gone.creations, [{ background: true, type: "window", windowBounds: { windowState: "minimized" } }], "and opens the window once");
  });

  test("lands a login's tab selected in the recorded window through the real open, and in the renewed window once the recorded one is gone", async () => {

    /* The login opens through the tab-selection module's own open with the window answer every stream's open takes, so it lands in the window the window sync
     * brings on screen, selected so that window shows it, and with that window gone it lands in the window the renewal opens. The open reaches the window world's
     * extension through the lookup the row hands it, and the world lands each tab its create names.
     */
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created } = makeRenewingBrowser(world, [], { browser: firstOf(installed.doubles).browser });
    const tabOf = (page: Page): { stub: WindowPageStub; windowId: number } | undefined => Array.from(world.tabs.values()).find((tab) => tab.stub.page === page);

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => openSharedWindowTab(target,
      { ...context, deps: { ...context.deps, getCaptureExtension: world.lookup } });

    world.tab(11);
    world.windows.set(11, "normal");
    world.lands = true;

    await noteSharedWindow(browser, resting.page, world.deps());

    const login = await openLoginPage(browser, open);

    assert.equal(tabOf(login)?.windowId, 7, "the login's tab lands in the recorded window");

    // The login ends, closing its tab, and the resting tab is dragged into the user's window, which leaves the recorded window with no tab, so Chrome closes it.
    world.close(tabOf(login)?.stub ?? makeWindowPage());
    world.move(resting, 11);

    const next = await openLoginPage(browser, open);
    const renewed = world.windowOf(firstOf(created, "the renewal's tab"));

    assert.notEqual(renewed, undefined, "the shared window was renewed");
    assert.equal(tabOf(next)?.windowId, renewed, "and the next login's tab lands in the renewed window");
    assert.deepEqual(world.creates, [ { active: true, windowId: 7 }, { active: true, windowId: renewed } ], "each asked for as its window's selected tab");

    await syncWindowVisibility();

    assert.equal(world.windows.get(11), "normal", "and a pass leaves the user's window as it was");
  });

  test("opens the closed resting tab's successor as a plain page at once when the windows cannot be read, keeping Chrome a page after one look", async () => {

    /* A window that could not be read may still stand, so nothing is renewed, and the successor is created as a plain page without the open, for the reason the
     * reinstatement's comment gives. A reinstatement that opened nothing here would leave a browser whose last stream ends with no page, which stops answering.
     */
    let opens = 0;

    const open = async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      opens++;

      return openSharedWindowTab(target, context);
    };

    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const { browser, created, creations } = makeRenewingBrowser(world, [world.tab(7)], { browser: firstOf(installed.doubles).browser });

    await noteSharedWindow(browser, resting.page, world.deps(open));

    const reads = world.reads;

    world.failReads = true;
    world.close(resting);

    await until(() => (created.length === 1) && (firstOf(created, "the successor").closeListeners.length === 1), "the successor to be kept");

    assert.deepEqual(creations, [{ background: true }], "one plain page is opened, and no window");
    assert.equal(opens, 0, "without the open");
    assert.equal(world.reads, reads + 1, "after one look at the windows");
  });

  test("ends a read of the windows the worker never answers at the look's bound, so the reinstatement waiting on it goes on and clears", async (t) => {

    /* A worker that stops answering holds a read for good, and the look's bound is what ends it, at its last millisecond: without the bound the reinstatement would
     * keep its slot for the life of the browser, so neither this close nor any later one would be given a successor, and a bound cut short would fail every look
     * at a worker that is merely slow. The read the bound ends gets its successor as a plain page, and a later close, the windows answering again, gets its
     * successor through the open. The bound runs on the system clock, which the row's mock timers stand in for once the world is set up.
     */
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const never = Promise.withResolvers<void>();
    const { browser, resting, successors, world } = await successorWorld();
    const { created, creations } = makeRenewingBrowser(world, [], { browser });

    t.mock.timers.enable({ apis: ["setTimeout"] });
    world.holds.set(world.reads + 1, never.promise);
    world.close(resting);

    await immediate();

    // The look's bound, WINDOW_LOOK_TIMEOUT_MS, which the module keeps to itself, a millisecond short of its end.
    t.mock.timers.tick(4999);

    await immediate();

    assert.deepEqual(creations, [], "the reinstatement still waits on the read the worker never answers, a millisecond short of the look's bound");

    t.mock.timers.tick(1);

    await until(() => (created.length === 1) && (firstOf(created, "the plain successor").closeListeners.length === 1), "the plain successor once the read ends");

    assert.deepEqual(creations, [{ background: true }], "the successor is created as a plain page");

    world.close(firstOf(created, "the plain successor"));

    await until(() => (successors.length === 1) && (firstOf(successors, "the open's successor").closeListeners.length === 1),
      "a later close's successor through the open, the reinstatement's slot cleared");
  });

  test("the window sync restores the recorded window alone while a login is active, and leaves the user's minimized window as it was", async () => {

    // A restore names the window by the id this process recorded, as a minimize does, so a login brings PrismCast's window on screen and no window of the user's.
    await installed.adapter.acquire("page");

    const world = makeWindowWorld();
    const resting = world.tab(7);
    const browser = makeTopologyBrowser([ world.tab(11), resting ], firstOf(installed.doubles).browser);
    const loginPage = { close: async (): Promise<void> => undefined, goto: async (): Promise<null> => null, isClosed: (): boolean => false,
      off: (): void => undefined, on: (): void => undefined } as unknown as Page;

    await noteSharedWindow(browser, resting.page, world.deps());

    setLoginDeps({

      getBrowserInstance: (): Browser => browser,
      openLoginPage: async (): Promise<Page> => loginPage,
      prepareLoginPage: async (): Promise<void> => undefined,
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => undefined,
      syncWindowVisibility
    });

    try {

      assert.deepEqual(await startLoginMode("https://example.test/login"), { success: true }, "precondition: the login is active");
      assert.deepEqual(world.commands, ["normal:7"], "the login's pass restored the recorded window and commanded no other");
      assert.equal(world.windows.get(11), "minimized", "and the user's minimized window is left as it was");
    } finally {

      clearLoginState();
      setLoginDeps({ getBrowserInstance, openLoginPage, prepareLoginPage, restartBrowserIfImpairedAndIdle, syncWindowVisibility });
    }
  });
});

describe("the hardware encoding decision", () => {

  // The facts of a platform whose hardware encoding is enabled and whose profile list is empty, as macOS reports them.
  const ENABLED_NO_PROFILES: EncoderFacts = { av1FromProfiles: false, h264FromProfiles: false, hevcFromProfiles: false, profilesReported: false,
    videoEncodeEnabled: true };

  // The reference capture every question is asked at, 1080p at 60 frames a second and 15 Mb/s.
  const REFERENCE = { bitrate: 15000000, frameRate: 60, height: 1080, width: 1920 };

  test("asks the capture extension about HEVC and AV1 at the reference capture where the feature is enabled and the profile list names neither", () => {

    assert.deepEqual(hardwareSupportQueries(ENABLED_NO_PROFILES), [ { codec: "hevc", query: { ...REFERENCE, codec: "hvc1.1.6.L123.B0" } },
      { codec: "av1", query: { ...REFERENCE, codec: "av01.0.08M.08" } } ], "HEVC Main at its derived level and the AV1 reference string");
  });

  test("asks about H.264 only where the profile list is empty and the feature is not enabled, and asks nothing where CDP answers every codec", () => {

    const disabled = { ...ENABLED_NO_PROFILES, videoEncodeEnabled: false };
    const reported = { av1FromProfiles: true, h264FromProfiles: true, hevcFromProfiles: true, profilesReported: true, videoEncodeEnabled: true };

    assert.deepEqual(hardwareSupportQueries(disabled), [{ codec: "h264", query: { ...REFERENCE, codec: "avc1.64002A" } }], "H.264 High at its derived level");
    assert.deepEqual(hardwareSupportQueries(reported), [], "a profile list naming every codec leaves nothing to ask");
  });

  test("reads each codec's hardware answer from the extension where it was asked, a failed ask reading as not reported", () => {

    const hardware = decideHardwareEncoding(ENABLED_NO_PROFILES, { av1: { hardware: false, supported: true }, hevc: { hardware: true, supported: true } });

    assert.deepEqual(hardware, { av1: false, h264: true, hevc: true }, "HEVC in hardware, AV1 in software only, H.264 from the feature flag");
    assert.equal(decideHardwareEncoding(ENABLED_NO_PROFILES, { hevc: null }).hevc, false, "a failed ask is no hardware answer");
    assert.equal(decideHardwareEncoding({ ...ENABLED_NO_PROFILES, videoEncodeEnabled: false }, { h264: { hardware: true, supported: true } }).h264, true,
      "with the feature not enabled and no profiles, H.264 takes the extension's answer");
  });

  test("joins the extension's answers to a populated profile list, so an answer can add a codec and never remove one", () => {

    const facts = { ...ENABLED_NO_PROFILES, hevcFromProfiles: true, profilesReported: true };
    const hardware = decideHardwareEncoding(facts, { av1: { hardware: true, supported: true }, hevc: { hardware: false, supported: false } });

    assert.equal(hardware.hevc, true, "the profile list's HEVC stands against the extension's no");
    assert.equal(hardware.av1, true, "and the extension's AV1 joins it");
  });

  test("keeps a profile-reported AV1 against the extension's no", () => {

    const facts = { ...ENABLED_NO_PROFILES, av1FromProfiles: true, profilesReported: true };

    assert.equal(decideHardwareEncoding(facts, { av1: { hardware: false, supported: true } }).av1, true, "the profile list's AV1 stands");
  });

  test("keeps a profile-reported H.264 against the extension's no where the feature flag is not enabled", () => {

    // The feature flag alone would mark H.264 as hardware, so it is off here and the profile list is the only source that names H.264.
    const facts = { ...ENABLED_NO_PROFILES, h264FromProfiles: true, profilesReported: true, videoEncodeEnabled: false };

    assert.equal(decideHardwareEncoding(facts, { h264: { hardware: false, supported: true } }).h264, true, "the profile list's H.264 stands");
  });

  test("names each allowlisted codec the detection did not mark as hardware, with the reason, for an allowlist of the user's own", () => {

    const hardware = { av1: false, h264: true, hevc: false };
    const named = (answers: Parameters<typeof describeAllowlistWithoutHardware>[0]["answers"]): string[] => describeAllowlistWithoutHardware({ allowlist: ["hevc"],
      answers, hardware });

    assert.notDeepEqual(["hevc"], DEFAULTS.streaming.captureCodecs, "precondition: the allowlist differs from the default");
    assert.deepEqual(named({ hevc: { hardware: false, supported: true } }), ["HEVC (Chrome can encode it only in software)"], "a software-only answer");
    assert.deepEqual(named({ hevc: { hardware: false, supported: false } }), ["HEVC (Chrome cannot encode it at all)"], "an answer of no encoder at all");
    assert.deepEqual(named({}), ["HEVC (Chrome's encoder profiles do not report it)"], "and no answer where the extension was not asked");
    assert.deepEqual(named({ hevc: null }), ["HEVC (Chrome's encoder profiles do not report it)"], "or where its ask failed");
  });

  test("names nothing under the default allowlist in any order, and nothing when every allowlisted codec reads hardware", () => {

    const original = CONFIG.streaming.captureCodecs;

    try {

      CONFIG.streaming.captureCodecs = [...DEFAULTS.streaming.captureCodecs].reverse();

      assert.equal(getCustomCaptureCodecAllowlist(), null, "a reordered default is no choice of the user's");

      CONFIG.streaming.captureCodecs = ["hevc"];

      assert.deepEqual(getCustomCaptureCodecAllowlist(), ["hevc"], "and an allowlist of the user's own is answered");
    } finally {

      CONFIG.streaming.captureCodecs = original;
    }

    assert.deepEqual(describeAllowlistWithoutHardware({ allowlist: ["hevc"], answers: {}, hardware: { av1: false, h264: true, hevc: true } }), [],
      "an allowlist the GPU encodes whole draws nothing");
  });
});

/* The constant-mode warning reads the GPU capabilities through the codec module, so its rows write them, and they sit in the file's last block, after every row
 * that reads the capabilities' state before detection or across a relaunch.
 */
describe("describeConstantModeWithoutHold", () => {

  // The startup warning, verbatim.
  const WARNING = "The configured constant video bitrate mode cannot be held on this machine, because Chrome holds a constant rate only with a hardware " +
    "encoder on Linux or Windows, so captures encode at a variable bitrate.";

  test("answers the warning for a constant mode on macOS, even with a hardware encoder", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: true }));

    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "constant", platform: "darwin" }), WARNING);
  });

  test("answers the warning for a constant mode on Linux when the codec has no hardware encoder", () => {

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "constant", platform: "linux" }), WARNING);
  });

  test("answers nothing for a variable mode, and nothing for a constant mode on Linux with a hardware encoder", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: true }));

    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "variable", platform: "darwin" }), null, "a variable mode on macOS draws nothing");
    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "variable", platform: "linux" }), null, "nor on Linux");
    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "constant", platform: "linux" }), null, "a constant mode Linux holds draws nothing");
  });
});

describe("the production teardown port's signal ladder", () => {

  // The ladder's waits, mirrored from index.ts so each row reads its moments off the clock it drives: SIGKILL follows SIGTERM once the first wait runs out, and
  // the teardown gives up on the exit once the second does.
  const TERM_WAIT_MS = 5000;
  const KILL_WAIT_MS = 2000;

  // The close stage's bound on opening the session it asks Chrome to close through, mirrored from gracefulClose.ts the same way.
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
 * - detectBrowserCapabilities' probing (every step here drives Puppeteer or executes JS in a real browser context). The launch sequence that calls it is covered
 *   through createBrowserAdapter over a recording capability port, and its disposal of a page or session that lands after its bound through browser doubles.
 *
 * - terminateChromeInstance against a real Chrome (a second call for the same Chrome joining the first, and the exit state and exit event of a real
 *   ChildProcess). Its signal ladder is covered over a child process double and a virtual clock, the close stage it runs first over doubles in
 *   gracefulClose.test.ts, and the close and restart paths that reach the teardown through createBrowserAdapter over a recording teardown port.
 *
 * - cleanupStalePages against a real session (browser.pages() and page.close() on real pages). The sweep itself is exercised through the installed adapter's
 *   published browser double.
 *
 * - getBrowserPages (browser.pages() against a real session). The window-visibility executor is exercised: its factory takes injected primitives and an
 *   injected page resolver, so windowSync.test.ts drives the whole loop with fakes and only the resolver wired in here needs a real browser, past what the
 *   installed adapter's rows drive over browser doubles.
 *
 * - killStaleChrome (process.kill, fs.unlinkSync, Atomics.wait against the real process tree). Its exit wait, waitForChromeExit, is covered on a synthetic pid
 *   with an injected clock, liveness check and pause, and its discovery filter through findChromeProcessesUsingProfile.
 *
 * - emitCurrentSystemStatus's page-count read against a connected browser (browser.pages() on a published browser). The status it composes from that read is
 *   covered through composeSystemStatus.
 */
