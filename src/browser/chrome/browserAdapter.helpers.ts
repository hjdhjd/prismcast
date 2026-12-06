/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserAdapter.helpers.ts: Test-only doubles for browser/chrome/browserAdapter.ts: the adapter world, an adapter built through createBrowserAdapter over recording
 * ports, with the page stand-in, the condition wait and the steps of the time of day the browser suites share. Excluded from the build emit by the *.helpers.ts pattern
 * in tsconfig.build.json.
 */

import type { Browser, LaunchOptions, Page } from "puppeteer-core";
import type { BrowserAdapter, BrowserAdapterPorts } from "./browserAdapter.ts";
import type { CaptureBrowser, LaunchPort } from "../../capture/index.ts";
import type { CaptureBrowserDouble } from "../../testing.helpers.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { LaunchGovernorPolicy } from "./launchGovernor.ts";
import type { Nullable } from "../../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { createBrowserAdapter } from "./browserAdapter.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { nthOf } from "../../testing.helpers.ts";
import { systemClock } from "homebridge-plugin-utils";

/* fakePage returns a minimal Page-shaped object suitable for use with the WeakMap-based page registry. The registry only stores the reference; it never invokes
 * Page methods, so an empty object is sufficient.
 */
export function fakePage(): Page {

  return {} as unknown as Page;
}

/* The steps of the time of day the wall-step rows take, an hour forward and an hour back, each named as its row's title reads it. TestClock's stepWall moves the
 * wall reading alone, as setting the system clock leaves the platform's monotonic clock where it stood, so a window read on the monotonic clock keeps its span
 * across each step.
 */
export const HOUR_WALL_STEPS: readonly { readonly direction: string; readonly ms: number }[] = [ { direction: "forward", ms: 3600000 },
  { direction: "back", ms: -3600000 } ];

// The relaunch governor's bounds an adapter world runs under unless its row hands its own. A row that times a bound reads it from here rather than restating it.
export const WORLD_POLICY: LaunchGovernorPolicy = { cooldownLadderMs: [1000], failureThreshold: 3, failureWindowMs: 10000, healthHoldMs: 30000 };

/**
 * One browser adapter over recording ports, the capture-browser doubles its launches hand out in order, and the holds a row can put on the capture probe and the
 * teardown. Every member is a recording port, never a production default, so no launch, restart or close here starts, signals or sweeps a real Chrome, and each
 * port appends to the timeline of the double it touched, beside the double's own members, so a row reads one launch's whole sequence in order.
 */
export interface AdapterWorld {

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
export function makeAdapterWorld(doubles: readonly CaptureBrowserDouble[], options: { readonly captureRestoredObserver?: BrowserAdapterPorts["captureRestoredObserver"];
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
export async function until(condition: () => boolean, label: string): Promise<void> {

  for(let turn = 0; (turn < 50) && !condition(); turn++) {

    // eslint-disable-next-line no-await-in-loop -- Each turn has to settle before the condition is read again.
    await immediate();
  }

  assert.ok(condition(), "waited for " + label);
}
