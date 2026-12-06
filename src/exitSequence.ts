/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * exitSequence.ts: The one sequence that ends the PrismCast process, and the exit latch, the main HTTP server and the background services it drains.
 */

import { LOG, boundedWait, formatError, formatProseDuration, setGracefulShutdown } from "./utils/index.ts";
import { getAllStreams, isCaptureIdentity } from "./streaming/registry.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "./types/index.ts";
import type { ResumeStreamData } from "./streaming/packaging/hlsResume.ts";
import type { Server } from "node:http";
import type { StreamRegistryEntry } from "./streaming/registry.ts";
import { closeBrowser } from "./browser/chrome/browserAccess.ts";
import { flushHealthStateNow } from "./config/services/health/healthFile.ts";
import { releaseInstanceSlot } from "./instanceSlot.ts";
import { saveResumeState } from "./streaming/packaging/hlsResume.ts";
import { scheduleRelaunch } from "./service/relaunch.ts";
import { shutdownFileLogger } from "./utils/logging/fileLogger.ts";
import { stopAutomaticLogin } from "./browser/background/automaticLogin/automaticLogin.ts";
import { stopHdhrServer } from "./hdhr/emulation.ts";
import { stopPrecaching } from "./browser/background/precaching.ts";
import { stopSessionRenewal } from "./browser/background/sessionRenewal.ts";
import { stopTvEverywhereLogin } from "./browser/background/tvEverywhereLogin.ts";
import { systemClock } from "homebridge-plugin-utils";
import { terminateStream } from "./streaming/lifecycle.ts";

/* This module holds runExitSequence, the one sequence that ends the process, and the state that sequence reads and drains: the exit latch, the main HTTP server
 * the boot binds, and the background-services stack the boot arms. Every exit runs it, the signal handlers in app.ts and the exit a restart or an upgrade
 * response schedules alike, so a restart drains what a service stop drains. The boot hands the server and the stack over through setMainServer() and
 * setBackgroundServices(), so the sequence owns what it drains and nothing reaches into app.ts for it. Every step is a port on ExitSequenceDeps, so a suite
 * drives the whole sequence on recording stand-ins with no process ending. Nothing it value-imports reaches app.ts, index.ts or a route module, so a route can
 * import it with no module-initialization cycle, and every consumer imports it directly rather than through a barrel.
 */

/**
 * ExitLatch records that an exit has begun, and it is the one truth for that question: whichever exit begins first arms it through beginExit() and owns the exit,
 * and every later one returns. The browser module's graceful-shutdown flag is the latch's browser-facing projection...the sequence sets it right after its log
 * line, and the browser module, which cannot import this module without closing a cycle, reads it there, as do the boot's shutdown checks and the process's
 * failure handlers. Nothing clears the latch, because the process it guards ends with the exit the first one runs...a service manager's restart or an upgrade's
 * relaunch is a new process with a latch of its own, and nothing inside this one, a browser relaunch or a reconnect among them, can cancel an exit already under
 * way.
 */
export interface ExitLatch {

  // Whether an exit has begun.
  armed: boolean;
}

// The process's one exit latch, which lives as long as the process does. Every exit reads it through beginExit() on the default ports, so whichever begins first
// owns the exit.
const processExitLatch: ExitLatch = { armed: false };

/**
 * Begins an exit, unless one has already begun. This is the latch's one mutation: the first caller arms the latch and owns the exit, and a later caller is
 * refused and returns without acting, because the exit already under way ends the process.
 * @param latch - The latch to read and arm; defaults to the process's one latch, which the default ports carry, and a test hands a fresh one.
 * @returns True when this call armed the latch and owns the exit, and false when an exit had already begun.
 */
export function beginExit(latch: ExitLatch = processExitLatch): boolean {

  if(latch.armed) {

    return false;
  }

  latch.armed = true;

  return true;
}

// The main HTTP server, held here so the sequence's close step closes it. The boot hands it over through setMainServer() once the bind succeeds.
let server: Nullable<Server> = null;

/* The one bound the exit sequence's bounded steps take. A bounded step that has not finished by then is logged and left behind, so a socket a close cannot reach
 * or a write a wedged filesystem holds cannot keep the process open through its own exit, exactly as the file logger's drain bound does for a wedged filesystem
 * operation. A step that carries a bound of its own, the browser close's termination waits and the file logger's drain among them, takes none from the sequence.
 */
export const EXIT_STEP_BOUND_MS = 5000;

/* The background-services stack the boot arms. Each long-lived background service registers its stop on it the moment it starts, so the exit sequence disposes
 * them wholesale and no service can be started without also being torn down. It is an AsyncDisposableStack rather than the synchronous DisposableStack, so the
 * disposal awaits a registered stop that has to complete, such as a flush to disk, rather than starting it and moving on.
 */
let backgroundServices: Nullable<AsyncDisposableStack> = null;

/**
 * Hands the main HTTP server to the exit sequence. The boot calls it once the bind succeeds, so the sequence's close step closes the server the boot bound.
 * @param current - The listening server.
 */
export function setMainServer(current: Server): void {

  server = current;
}

/**
 * Hands the background-services stack to the exit sequence. The boot calls it right after it constructs the stack and before any service registers a stop on
 * it, so the stack the sequence disposes is the one every stop lands on.
 * @param stack - The stack each background service registers its stop on.
 */
export function setBackgroundServices(stack: AsyncDisposableStack): void {

  backgroundServices = stack;
}

/**
 * Disposes the background-services stack, awaiting each registered stop. It resolves at once when the boot never armed a stack, as for an exit that begins before
 * the boot's tail.
 * @returns A promise that resolves once every registered stop has completed.
 */
export async function disposeBackgroundServices(): Promise<void> {

  await backgroundServices?.disposeAsync();
}

/**
 * Closes the main HTTP server, the exit sequence's step for the listener the boot's tail bound. Connections are destroyed first because the status and log SSE
 * streams (routes/endpoints/streams.ts and routes/endpoints/logs.ts) hold their sockets open with a heartbeat, and the close waits on every one of them; the CDP proxy's
 * WebSocket clients have already closed themselves with 1001 in response to the browser disconnect the sequence awaits before this step. An in-flight request ends with
 * the process, because the exit follows immediately. The server reference is taken and cleared before the close, so a close that runs again finds no server. The
 * sequence's step runner bounds the close and catches a close that throws, so this step carries neither.
 * @returns A promise that resolves once the server closes, and at once when no server is bound.
 */
export async function closeMainServer(): Promise<void> {

  const current = server;

  server = null;

  if(!current) {

    return;
  }

  const { promise: closed, resolve } = Promise.withResolvers<boolean>();

  current.close((error?: Error): void => {

    if(error) {

      LOG.error("The HTTP server reported an error while closing during shutdown: %s.", formatError(error));
    } else {

      LOG.info("HTTP server closed successfully.");
    }

    resolve(true);
  });

  current.closeAllConnections();

  await closed;
}

/* ExitSequenceDeps is the exit sequence as ports: one per step, with the clock the resume state is stamped with and the step bound runs on, and the latch that
 * lets only the first exit run. It is injected as a default parameter, after the BootServicesDeps precedent in app.ts, so a suite drives the whole sequence on
 * recording stand-ins with a virtual clock, a latch of its own and an exit that ends nothing, while production runs defaultExitSequenceDeps, built from the real
 * functions. The members carry explicit function types, so the exported interface states each step's contract without naming another module's function type.
 */
export interface ExitSequenceDeps {

  // The clock the saved resume state is stamped with and the step bound runs on.
  readonly clock: Clock;

  // Closes the browser and every page it holds.
  readonly closeBrowser: () => Promise<void>;

  // Closes the main HTTP server the boot bound.
  readonly closeMainServer: () => Promise<void>;

  // Disposes the background services the boot armed.
  readonly disposeBackgroundServices: () => Promise<void>;

  // Ends the process.
  readonly exit: () => void;

  // Writes any pending health state to disk, answering whether it wrote, which the sequence does not read.
  readonly flushHealthStateNow: () => Promise<boolean>;

  // Reads every registered stream.
  readonly getAllStreams: () => StreamRegistryEntry[];

  // The latch that lets only the first exit run the sequence.
  readonly latch: ExitLatch;

  // Releases the server instance slot.
  readonly releaseInstanceSlot: () => void;

  // Persists the resume state collected from the capture streams, stamped with the given instant.
  readonly saveResumeState: (entries: ResumeStreamData[], now: number) => void;

  // Spawns the helper that starts the process again once it has exited, where the platform's service layer needs one.
  readonly scheduleRelaunch: () => void;

  // Sets the browser module's graceful-shutdown flag.
  readonly setGracefulShutdown: (value: boolean) => void;

  // Drains the file logger and closes its file.
  readonly shutdownFileLogger: () => Promise<void>;

  // Cancels the automatic login's armed attempts and aborts a running one.
  readonly stopAutomaticLogin: () => void;

  // Stops HDHomeRun emulation and releases its sockets.
  readonly stopHdhrServer: () => Promise<void>;

  // Cancels the precache scheduler's pending work, its periodic tick among it, and stops a walk in flight.
  readonly stopPrecaching: () => void;

  // Cancels session renewal's armed cycles and aborts a running one.
  readonly stopSessionRenewal: () => void;

  // Cancels the TV Everywhere login's armed timers, aborts one in flight and drops its pending notes.
  readonly stopTvEverywhereLogin: () => void;

  // Terminates one stream and runs its cleanup.
  readonly terminateStream: (streamId: number, channelName: string, reason: string) => void;
}

export const defaultExitSequenceDeps: ExitSequenceDeps = {

  clock: systemClock,
  closeBrowser,
  closeMainServer,
  disposeBackgroundServices,
  exit: (): void => {

    process.exit(0);
  },
  flushHealthStateNow,
  getAllStreams,

  // The process's one latch, so every exit on the default ports finds the exit another began.
  latch: processExitLatch,
  releaseInstanceSlot,
  saveResumeState,
  scheduleRelaunch,
  setGracefulShutdown,
  shutdownFileLogger,
  stopAutomaticLogin,
  stopHdhrServer,
  stopPrecaching,
  stopSessionRenewal,
  stopTvEverywhereLogin,
  terminateStream
};

/**
 * Collects the resume state of every capture stream that has a store key and a segmenter.
 * @param streams - The registered streams.
 * @returns One resume entry per such stream.
 */
export function collectResumeEntries(streams: readonly StreamRegistryEntry[]): ResumeStreamData[] {

  /* Each entry captures sequence numbers and timestamps so the next startup can seed from them, preventing HLS sequence resets that confuse Channels DVR. The
   * segment index is decremented by one so the resumed playlist still includes the last completed segment. Channels DVR's HLS fetcher will have already cached
   * that segment, so its recorder consumes the cached data instead of dropping it via drop_until_next_sequence when the playlist range would otherwise jump past
   * it. A native stream carries no segmenter of ours and a pending capture stream has none yet, so neither contributes an entry.
   */
  const entries: ResumeStreamData[] = [];

  for(const stream of streams) {

    const segmenter = isCaptureIdentity(stream) ? stream.identity.captureSession?.segmenter : undefined;

    if(stream.info.storeKey && segmenter) {

      entries.push({

        channelName: stream.info.storeKey,
        discontinuityCount: segmenter.getDiscontinuityCount(),
        initSegment: segmenter.getInitSegment(),
        initVersion: segmenter.getInitVersion(),
        segmentIndex: Math.max(0, segmenter.getSegmentIndex() - 1),
        trackTimestamps: segmenter.getTrackTimestamps()
      });
    }
  }

  return entries;
}

/**
 * Ends the process through the one exit sequence every exit runs. The sequence runs once per latch: the first call arms the latch and owns the exit, and a later
 * call, whether it comes due during the drain or after it, returns before logging, because the exit already under way ends the process. It takes no exit code,
 * because a stop and a restart end the same way, and relaunching the process is the relaunch step's and the service layer's concern rather than the exit
 * code's. A restart asks for the relaunch step through its relaunch option, and the step spawns the helper a platform's service layer needs to start the
 * process again, where one does. The flush delay that lets a restart's or an upgrade's response reach its client belongs to the scheduler that calls the
 * sequence. Every step after the graceful-shutdown flag is caught: the awaited steps run through a step runner that bounds the ones that could stall, and the
 * synchronous steps through a guard that awaits nothing, so the sequence reaches its exit whatever a step does.
 * @param options - The exit's options.
 * @param options.message - The INFO line logged as the exit begins, a complete sentence saying why the process is exiting.
 * @param options.relaunch - Whether the exit runs the relaunch step, which a restart asks for; a stop, a signal and an upgrade, whose own helper starts its
 * task again, leave it false.
 * @param deps - The steps the sequence runs; defaults to defaultExitSequenceDeps, injectable so a suite drives the sequence on recording stand-ins.
 * @returns A promise that resolves once the exit port has been called, and at once when an exit had already begun.
 */
export async function runExitSequence({ message, relaunch = false }: { message: string; relaunch?: boolean },
  deps: ExitSequenceDeps = defaultExitSequenceDeps): Promise<void> {

  // An exit that begins while another is under way, a second signal or a scheduled restart or upgrade exit that comes due during the drain among them, meets the
  // latch the first one armed and returns.
  if(!beginExit(deps.latch)) {

    return;
  }

  LOG.info(message);

  // Set the browser's graceful-shutdown flag before the first await, so page close errors are suppressed during stream termination and the boot's shutdown
  // check, which reads the flag, sees the exit from its first step. It runs outside the step closures below, because it is synchronous and cannot throw.
  deps.setGracefulShutdown(true);

  /* Every step from here to the exit is caught, so no step can keep the sequence from its exit. A step that returns a promise runs through the runner, which
   * calls it, awaits its promise inside the catch and logs a step that throws or rejects. A bounded step that has not finished when EXIT_STEP_BOUND_MS lapses
   * is logged and left behind, so a close or a write that never reports cannot hold the process open, and a step that carries a bound of its own runs unbounded
   * here, so its own bound decides when it ends. A synchronous step runs through the guard, which catches and logs a throw and awaits nothing, so the stream
   * read, the resume save and every termination run in one synchronous stretch, with no turn between them in which a stream could register or change.
   */
  const runStep = async ({ bounded, name, step }: { bounded: boolean; name: string; step: () => Promise<unknown> }): Promise<void> => {

    try {

      const promise = step();

      if(!bounded) {

        await promise;

        return;
      }

      if((await boundedWait(promise, EXIT_STEP_BOUND_MS, { clock: deps.clock })) === null) {

        LOG.warn("The %s did not finish within %s, so shutdown continues.", name, formatProseDuration(EXIT_STEP_BOUND_MS));
      }
    } catch(error) {

      LOG.warn("The %s failed during shutdown: %s. Shutdown continues.", name, formatError(error));
    }
  };

  const guardStep = ({ name, step }: { name: string; step: () => void }): void => {

    try {

      step();
    } catch(error) {

      LOG.warn("The %s failed during shutdown: %s. Shutdown continues.", name, formatError(error));
    }
  };

  /* A restart that asks for the relaunch spawns its helper here: after the latch, so an exit refused at the latch spawns no second helper, and before the
   * drain, so the helper is already waiting on this process's ID, an ID that still exists, when the exit comes. It runs through the guard, so a helper that
   * fails to spawn costs the restart its return and never the exit.
   */
  if(relaunch) {

    guardStep({ name: "relaunch helper", step: deps.scheduleRelaunch });
  }

  // Tear down the background services. HDHR is torn down first and awaited so its HTTP and UDP sockets fully release before the rest of the exit proceeds. The
  // long-lived pollers are disposed wholesale via the AsyncDisposableStack they registered on at startup. The precache, session renewal, automatic login and
  // TV Everywhere login schedulers, whose work browser launches, logins and needs-login marks arm rather than the boot starting it, are cancelled separately - their
  // graceful-shutdown guards have already neutralized them through the flag set above, and these clear their pending timers, each stop also aborting a page its
  // scheduler holds open.
  await runStep({ bounded: true, name: "HDHomeRun stop", step: deps.stopHdhrServer });
  await runStep({ bounded: true, name: "background services disposal", step: deps.disposeBackgroundServices });
  guardStep({ name: "precache stop", step: deps.stopPrecaching });
  guardStep({ name: "session renewal stop", step: deps.stopSessionRenewal });
  guardStep({ name: "automatic login stop", step: deps.stopAutomaticLogin });
  guardStep({ name: "TV Everywhere login stop", step: deps.stopTvEverywhereLogin });

  // Terminate all streams. terminateStream() runs every per-stream cleanup except the page close, which it skips during graceful shutdown because the browser
  // close below closes Chrome, and every page dies with it.
  const streams = deps.getAllStreams();

  // Save the capture streams' resume state before termination destroys their segmenters.
  guardStep({ name: "resume state save", step: (): void => { deps.saveResumeState(collectResumeEntries(streams), deps.clock.now()); } });

  // Each stream's termination is a step of its own, so a termination that throws skips that stream alone.
  for(const stream of streams) {

    guardStep({ name: "stream termination", step: (): void => { deps.terminateStream(stream.id, stream.info.storeKey, "server shutdown"); } });
  }

  // Flush any pending debounced health-state write so the final channel/domain health is durably persisted even when the exit lands inside the FLUSH_DELAY window.
  await runStep({ bounded: true, name: "health flush", step: deps.flushHealthStateNow });

  // Close the browser, unbounded here because its own termination waits bound it.
  await runStep({ bounded: false, name: "browser close", step: deps.closeBrowser });

  // Release the server instance slot so the next startup does not see a stale identity file.
  guardStep({ name: "instance slot release", step: deps.releaseInstanceSlot });

  // Close the HTTP server, awaited so its own line lands while the file logger is still open, which the step after it ends.
  await runStep({ bounded: true, name: "HTTP server close", step: deps.closeMainServer });

  // Drain the file logger, awaited because the drain settles the outstanding write chain before its final synchronous flush, and the exit below would otherwise
  // cut that drain short. It is unbounded here because its own drain bound ends it. It runs whatever the logging mode, because in console mode the logger is
  // never initialized and its own state check returns at once.
  await runStep({ bounded: false, name: "file logger drain", step: deps.shutdownFileLogger });

  deps.exit();
}
