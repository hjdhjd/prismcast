/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserRestart.ts: The scheduled browser restart's timing, its owner and the decisions each tick of its periodic check reads.
 */

import { TimerRegistry, systemClock } from "homebridge-plugin-utils";
import { getStreamCount, hasEstablishedStreams } from "../../streaming/registry.ts";
import type { Browser } from "puppeteer-core";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import { getInFlightPageCount } from "../window/managedPages.ts";
import { runBrowserRestartCheck } from "./browserAccess.ts";

/* Opportunistic browser restart state. Chrome accumulates memory pressure, GPU process issues, and general flakiness over multi-hour sessions with continuous
 * media playback. We proactively restart Chrome after it has been running for BROWSER_MAX_AGE, and once Chrome's saved-login approval moves away from what the
 * running Chrome was launched with, waiting in each case until the system has been free of streams for a quiet period before executing the restart. The approval
 * follows automatic login being in effect for a service whose automatic login asks Chrome for its saved login, so a change to an automatic login switch or to the
 * service list can move it. After the restart, a fresh browser is launched immediately so it is ready for the next stream request.
 */

// Maximum browser uptime before considering a restart (6 hours).
export const BROWSER_MAX_AGE = 6 * 60 * 60 * 1000;

// Duration of the quiet period (zero streams) required before executing the restart (5 minutes).
export const BROWSER_RESTART_QUIET_PERIOD = 5 * 60 * 1000;

// How often to check whether the browser qualifies for a restart (30 seconds).
const BROWSER_RESTART_CHECK_INTERVAL = 30000;

// Why a restart is running. The maintenance cause is the age-driven one, and the approval cause is the one a moved saved-login approval rule makes due; each
// waits on the restart check's quiet reading. The impairment cause is the relaunch of a browser that can no longer start captures, which waits on nothing
// depending on the browser instead. The routine's log line, its trigger, and the idleness it waits for differ by cause; everything else it does is shared.
export type BrowserRestartCause = "approval" | "impairment" | "maintenance";

// The identity of the periodic eligibility check on the restart owner's registry.
const RESTART_CHECK_KEY = "check";

/**
 * The restart owner: the clock its check runs on, the registry the check's interval lives on, and what the check keeps from one tick to the next. That is the
 * shared quiet reading, the moment the system last became free of streams, and beside it the moments a due restart's wait is read from, each a monotonic
 * instant on the owner's clock. startBrowserRestartChecking makes the one the module holds through createRestartOwner and stopBrowserRestartChecking drops it,
 * so a stop leaves nothing a later start could read, and a suite makes one of its own the same way.
 */
export interface RestartOwner {

  // The clock the check's interval runs on, whose monotonic reading every moment is taken on and the browser's age is measured on.
  readonly clock: Clock;

  // The browser the moment a restart fell due was read for, so a tick that finds another browser published reads the restart's due moment afresh.
  dueFor: Nullable<Browser>;

  // Whether the restart was held off since the last tick past the skips, which the next tick past the skips stamps as the moment it was last held off.
  holdOff: boolean;

  // The shared quiet reading and the moments a due restart's wait is read from, as the restart decision reads them.
  moments: RestartMoments;

  // The registry the check's interval lives on, which the stop disposes.
  readonly timers: TimerRegistry;
}

/**
 * Makes a restart owner on a clock, its registry empty and its readings unset, as the start makes the one the module holds.
 * @param clock - The clock the owner's check runs on.
 * @returns The owner.
 */
export function createRestartOwner(clock: Clock): RestartOwner {

  return { clock, dueFor: null, holdOff: false, moments: { dueSince: null, heldOffAt: null, quietSince: null }, timers: new TimerRegistry({ clock }) };
}

/* The running restart owner, which holds the periodic eligibility check and the readings its ticks keep. Null until the check is started, and again once it is
 * stopped.
 */
let restartOwner: Nullable<RestartOwner> = null;

/* Browser restart functions. One routine performs the restart; what differs is the cause that reaches it.
 *
 * The maintenance cause is opportunistic and age-driven: the check runs on a 30-second interval and keeps one shared quiet reading, the moment the system last
 * became free of streams, which a tick reading a stream clears, so a restart never starts under a viewer. Once the browser exceeds BROWSER_MAX_AGE, the restart
 * runs at the first tick at which the latest of the moments its wait reads has stood BROWSER_RESTART_QUIET_PERIOD: the quiet reading, the moment the restart
 * fell due, and the moment it was last held off. The browser is then closed and immediately re-launched.
 *
 * The approval cause waits the same way. Chrome reads its saved-login approval from the profile at launch, so when the approval rule moves away from what the
 * running browser's launch seeded, the restart that brings the setting into effect waits for the same quiet period, and its final guard reads the rule again so
 * a setting moved back restarts nothing.
 *
 * The impairment cause is a repair rather than hygiene: a browser that can no longer start captures is unusable for new tunes no matter how young it is, so age and
 * the quiet period do not apply to it. It relaunches the moment nothing depends on the browser any more, which the mark itself, every stream end, the end of login
 * mode and the periodic tick each check for.
 */

/**
 * The registry facts a restart's idleness decision is made from. One shape, read by readRestartFacts and judged by isBrowserIdleForRestart, so the decision stays
 * a pure function of stated facts rather than of whatever each guard happened to read.
 */
interface RestartFacts {

  // Whether any registered stream holds its page, and so would lose it to a teardown.
  readonly establishedStreams: boolean;

  // How many pages an operation currently holds for its own duration, a tune mid-setup above all.
  readonly inFlightPages: number;

  // How many entries the registry holds, pending ones included.
  readonly streamCount: number;
}

/**
 * Decides whether the browser may be torn down for the given cause, from facts read at the call. Each cause asks a different question of the same registry, so
 * the decision is stated once here rather than spelled out at each guard.
 *
 * Maintenance and approval are opportunistic, so they wait for an empty registry outright and for no page held in flight: a pending entry is a tune in
 * progress, and replacing the browser under one would fail it for nothing better than a fresher instance, and a background page held in flight - a guide read,
 * a login check or an automatic login - is someone using Chrome as surely as a stream is. Impairment is a repair the tunes themselves are waiting on, so it asks
 * the narrower question of what a teardown would actually destroy - a stream established on this browser, whose entry holds its page, or a page an operation
 * still holds in flight. A tune refused a capture start holds neither while it waits for the relaunch, so the very pending entry that maintenance and approval
 * defer to is not a reason to leave an unusable browser in place. A tune that has acquired the browser but not yet opened its page falls outside every
 * dependency source for the same reason and deliberately so: it holds nothing a relaunch would destroy, neither a page nor a capture, and its own capture start
 * would meet the impaired browser in any case, so the relaunch may run under it.
 * @param cause - Why the restart wants to run.
 * @param facts - The registry facts read at the call.
 * @returns True when the browser may be torn down for this cause.
 */
export function isBrowserIdleForRestart(cause: BrowserRestartCause, facts: RestartFacts): boolean {

  switch(cause) {

    case "approval":
    case "maintenance": {

      return (facts.streamCount === 0) && (facts.inFlightPages === 0);
    }

    case "impairment": {

      return !facts.establishedStreams && (facts.inFlightPages === 0);
    }
  }
}

/**
 * Reads the registry facts the idleness decision is made from, at the moment of the call.
 * @returns The facts.
 */
export function readRestartFacts(): RestartFacts {

  return { establishedStreams: hasEstablishedStreams(), inFlightPages: getInFlightPageCount(), streamCount: getStreamCount() };
}

/**
 * The moments a restart tick reads, each a monotonic instant on the restart owner's clock, kept by the owner from one tick to the next and written by each tick.
 */
export interface RestartMoments {

  // The moment a due restart fell due: the first tick past the skips that read it due since the published browser launched or since a tick read none due, and
  // null while none is due.
  dueSince: Nullable<number>;

  // The moment the restart was last held off: the first tick past the skips after a restart its final guard declined, a tick a login skipped at which the restart
  // would have run, or a tick that found the browser marked. Null until the first hold-off.
  heldOffAt: Nullable<number>;

  // The shared quiet reading: the first tick that read the stream registry empty since a tick last read an entry, and null while the last such tick read one.
  quietSince: Nullable<number>;
}

/**
 * The facts a restart tick is decided from: the moments the owner keeps, as the tick has written them, and the tick's own instant. One shape, read by the tick
 * and judged by decideBrowserRestart, so the decision is a pure function of stated facts in the way the idleness decision is.
 */
export interface RestartTickFacts extends RestartMoments {

  // The tick's monotonic instant, on the owner's clock.
  readonly at: number;
}

// What a restart tick's decision reads: run the restart, read the browser quiet with no restart to run, or wait.
export type RestartDecision = "quiet" | "restart" | "wait";

/**
 * The instant a due restart's wait started: the latest of the moments it waits from, or null while no restart is due or the system holds a stream.
 * @param moments - The moments the owner keeps.
 * @returns The instant the wait started, or null when no wait stands.
 */
export function restartWaitStart({ dueSince, heldOffAt, quietSince }: RestartMoments): Nullable<number> {

  if((dueSince === null) || (quietSince === null)) {

    return null;
  }

  return Math.max(dueSince, quietSince, heldOffAt ?? dueSince);
}

/**
 * Decides a restart tick. A due restart runs once the latest of the moments its wait reads - the shared quiet reading, the moment it fell due and the moment it
 * was last held off - is at least BROWSER_RESTART_QUIET_PERIOD old, so a stream, a fresh cause or a hold-off each start the wait again. With no restart to
 * run, the browser reads quiet once the shared quiet reading alone is that old, and every other tick waits. A tick reading a stream holds no quiet reading, so it
 * always waits.
 * @param facts - The moments as the tick has written them, and the tick's instant.
 * @returns The tick's decision.
 */
export function decideBrowserRestart(facts: RestartTickFacts): RestartDecision {

  const waitStart = restartWaitStart(facts);

  if((waitStart !== null) && ((facts.at - waitStart) >= BROWSER_RESTART_QUIET_PERIOD)) {

    return "restart";
  }

  return ((facts.quietSince !== null) && ((facts.at - facts.quietSince) >= BROWSER_RESTART_QUIET_PERIOD)) ? "quiet" : "wait";
}

/**
 * Starts the periodic browser restart eligibility check. This should be called once during server startup, after the browser is initialized. The check runs
 * indefinitely until stopBrowserRestartChecking() is called (typically during graceful shutdown). A second start while one is running changes nothing. Each tick
 * checks through the installed adapter, and a tick with no adapter installed has no browser to check and does nothing.
 * @param clock - The clock the check's interval runs on, whose monotonic reading every moment the check keeps is taken on and the browser's age is measured on.
 *   Defaults to the system clock.
 */
export function startBrowserRestartChecking(clock: Clock = systemClock): void {

  if(restartOwner) {

    return;
  }

  const owner = createRestartOwner(clock);

  owner.timers.setInterval(RESTART_CHECK_KEY, () => { runBrowserRestartCheck(owner); }, BROWSER_RESTART_CHECK_INTERVAL);

  restartOwner = owner;
}

/**
 * Stops the periodic browser restart eligibility check. This should be called during graceful shutdown to prevent a restart from racing with server shutdown.
 * Disposing the registry drains the check, and dropping the owner drops the readings its ticks kept, so a later start reads afresh. A stop with nothing running
 * is a no-op.
 */
export function stopBrowserRestartChecking(): void {

  restartOwner?.timers.dispose();
  restartOwner = null;
}
