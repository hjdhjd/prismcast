/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserAdapter.test.ts: Unit tests for browser/chrome/browserAdapter.ts. The lifecycle core takes each of its steps as a port, so it is driven here over
 * doubles, the adapter's own hand-off of its clock proven by the recording teardown port. The unit tests here cover:
 *
 *   - CaptureLaunchError (the launch failure whose message composes its cause chain, so the launch failure's log line names the cause)
 *   - observeCaptureExtensionClosed (the capture extension's closed reader, driven against connected and disconnected browser doubles with an injected mark)
 *   - defaultBrowserAdapterPorts (the production Chrome-facing ports, read member by member against the functions the module wires in)
 *   - createBrowserAdapter (the lifecycle core over recording ports and capture-browser doubles: the launch sequence's order, the mark that settles only once its
 *     relaunch has, the closed reader's install site, the late-disconnect race, the instance metadata on each readiness-loss path, the refusal to launch once
 *     shutdown has begun, the stream termination a readiness loss runs, the teardown of the Chrome a failed launch started, the capture-restored observer a
 *     clear in place tells, the containment of a throw from that observer or from the ready observer, the saved-login approval each launch seeds and records,
 *     and the restart a moved approval rule or the browser's age makes due, run once the shared quiet reading and the moments its wait reads have stood the
 *     quiet period, and the quiet observer each tick that reads the browser quiet and runs no restart tells, and the containment of a throw from it, and the
 *     relaunch governor's cooldown, failure window and health hold and the degraded line's minutes across a step of the time of day)
 *
 * Importing this module starts nothing: the capture extension's WebSocket server starts only when a launch asks for it, and every launch a row drives goes through
 * a recording launch port, so the file exits on its own once its last test settles.
 */

import type { Browser, Page } from "puppeteer-core";
import { CaptureLaunchError, defaultBrowserAdapterPorts, observeCaptureExtensionClosed } from "./browserAdapter.ts";
import { HOUR_WALL_STEPS, WORLD_POLICY, fakePage, makeAdapterWorld, until } from "./browserAdapter.helpers.ts";
import { LOG, formatProseDuration, isGracefulShutdown, setGracefulShutdown } from "../../utils/index.ts";
import { BROWSER_RESTART_QUIET_PERIOD as QUIET_PERIOD_MS, createRestartOwner } from "./browserRestart.ts";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { clearLoginState, isLoginOnScreen, setLoginDeps, startLoginMode } from "../window/loginMode.ts";
import { firstOf, makeCaptureBrowserDouble, nthOf } from "../../testing.helpers.ts";
import { getBrowserInstance, restartBrowserIfImpairedAndIdle } from "./browserAccess.ts";
import { getGpuCapabilities, setGpuCapabilities } from "./gpuCapabilities.ts";
import { mkdtempSync, rmSync } from "node:fs";
import { noteSharedWindow, syncWindowVisibility } from "../window/sharedWindow.ts";
import { openLoginPage, prepareLoginPage } from "../window/loginTab.ts";
import { registerManagedPage, unregisterManagedPage } from "../window/managedPages.ts";
import { registerStream, unregisterStream } from "../../streaming/registry.ts";
import type { AdapterWorld } from "./browserAdapter.helpers.ts";
import { BrowserUnavailableError } from "./browserSupervisor.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureExtension } from "../../capture/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { GpuCapabilities } from "./gpuCapabilities.ts";
import type { Nullable } from "../../types/index.ts";
import type { RestartOwner } from "./browserRestart.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../../config/paths.ts";
import { launch } from "puppeteer-core";
import { launchWithCaptureExtension } from "../../capture/index.ts";
import { makeGpuCapabilities } from "./gpuCapabilities.helpers.ts";
import { makeRegistryEntry } from "../../streaming/registry.helpers.ts";
import os from "node:os";
import path from "node:path";
import { seedProfilePreferences } from "./profileSeed.ts";
import { systemClock } from "homebridge-plugin-utils";

/* The data directory must be initialized before buildLaunchOptions() can resolve the Chrome user-data-dir path (it derives from the data dir via getChromeDataDir).
 * We create a temp directory once for the whole file, point initializeDataDir at it, and clean it up after every test has run. The path is unique per test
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

// The rows state BROWSER_MAX_AGE's value rather than importing the constant, so they go red against a threshold that moves without them.
const MAX_AGE = 6 * 60 * 60 * 1000;

/* The production ports are read as values and never called. A member wired to a value this suite imports is compared by identity, any other by its function's name.
 */
describe("defaultBrowserAdapterPorts", () => {

  test("wires each Chrome-facing port to the production function behind it", () => {

    assert.deepEqual(Object.keys(defaultBrowserAdapterPorts).toSorted(), [ "clock", "detectCapabilities", "launch", "launchCapture", "noteSharedWindow", "policy",
      "seedProfile", "terminateChrome" ], "the production set holds every Chrome-facing port and nothing beside them");
    assert.equal(defaultBrowserAdapterPorts.clock, systemClock, "time is the system clock");
    assert.equal(defaultBrowserAdapterPorts.launch, launch, "Chrome starts through puppeteer-core's own launch");
    assert.equal(defaultBrowserAdapterPorts.launchCapture, launchWithCaptureExtension, "handed to the capture module's launcher");
    assert.equal(defaultBrowserAdapterPorts.noteSharedWindow, noteSharedWindow, "the shared window is recorded by sharedWindow.ts's reader");
    assert.equal(defaultBrowserAdapterPorts.seedProfile, seedProfilePreferences, "the profile is seeded by profileSeed.ts's merge");
    assert.equal(defaultBrowserAdapterPorts.detectCapabilities.name, "detectBrowserCapabilities", "detection is hardwareDetection.ts's probe");
    assert.equal(defaultBrowserAdapterPorts.policy.name, "buildRelaunchPolicy", "the relaunch bounds come from the module's own policy reader");
    assert.equal(defaultBrowserAdapterPorts.terminateChrome.name, "terminateChromeInstance", "and the teardown is chromeProcesses.ts's");
  });
});

/* The adapter is driven here over doubles alone, through createBrowserAdapter rather than the facades of browserAccess.ts: no row installs the adapter it builds, so the
 * facades stay uninstalled, and each row's instance is its own.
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

  // BROWSER_RESTART_CHECK_INTERVAL is module-private, so the rows state its value (30 seconds), and the ticks a quiet period spans.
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

  /* Holds a login start still opening its tab: loginMode.ts's deps are swapped for a browser whose newPage has not answered, so the start holds its claim. The
   * release withdraws the start, hands its tab over so the start can close it, and restores the deps the module wires in, so the rows after it meet loginMode.ts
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
