/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * exitSequence.ts: The one sequence that ends the PrismCast process, and the exit latch, the main HTTP server and the background services it drains.
 */
import { LOG, boundedWait, formatError } from "./utils/index.ts";
import { closeBrowser, setGracefulShutdown } from "./browser/index.ts";
import { getAllStreams, isCaptureIdentity } from "./streaming/registry.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "./types/index.ts";
import type { ResumeStreamData } from "./streaming/hlsResume.ts";
import type { Server } from "node:http";
import type { StreamRegistryEntry } from "./streaming/registry.ts";
import { flushHealthStateNow } from "./config/health.ts";
import { releaseInstanceSlot } from "./instanceSlot.ts";
import { saveResumeState } from "./streaming/hlsResume.ts";
import { shutdownFileLogger } from "./utils/fileLogger.ts";
import { stopHdhrServer } from "./hdhr/index.ts";
import { stopPrecaching } from "./browser/precaching.ts";
import { systemClock } from "homebridge-plugin-utils";
import { terminateStream } from "./streaming/lifecycle.ts";

/* This module holds runExitSequence, the one sequence that ends the process, and the state that sequence reads and drains: the exit latch, the main HTTP server
 * the boot binds, and the background-services stack the boot arms. The boot hands the server and the stack over through setMainServer() and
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

// How long shutdown waits for the HTTP server to finish closing. The bound keeps a socket the close cannot reach from holding the process open through its own
// shutdown, exactly as the file logger's drain bound does for a wedged filesystem operation.
const SERVER_CLOSE_BOUND_MS = 5000;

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
 * streams (routes/streams.ts and routes/logs.ts) hold their sockets open with a heartbeat, and the close waits on every one of them; the CDP proxy's WebSocket
 * clients have already closed themselves with 1001 in response to the browser disconnect the sequence awaits before this step. An in-flight request ends with the
 * process, because the exit follows immediately. The server reference is taken and cleared before the close, so a close that runs again finds no server.
 * @param clock - The clock the close bound runs on, the system clock in production and a test clock in a row that crosses the bound.
 * @returns A promise that resolves once the server closes or its bound lapses, and at once when no server is bound.
 */
export async function closeMainServer(clock: Clock = systemClock): Promise<void> {

  const current = server;

  server = null;

  if(!current) {

    return;
  }

  // The outer catch keeps a close that throws from rejecting, because the sequence runs unawaited from its caller and a rejection here would skip the exit the
  // sequence ends with.
  try {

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

    if((await boundedWait(closed, SERVER_CLOSE_BOUND_MS, { clock })) === null) {

      LOG.warn("The HTTP server did not close within %dms, so the shutdown continues.", SERVER_CLOSE_BOUND_MS);
    }
  } catch(error) {

    LOG.error("The HTTP server could not be closed during shutdown: %s.", formatError(error));
  }
}

/* ExitSequenceDeps is the exit sequence as ports: one per step, with the clock the resume state is stamped with and the latch that lets only the first exit run.
 * It is injected as a default parameter, after the BootServicesDeps precedent in app.ts, so a suite drives the whole sequence on recording stand-ins with a
 * virtual clock, a latch of its own and an exit that ends nothing, while production runs defaultExitSequenceDeps, built from the real functions. The members
 * carry explicit function types, so the exported interface states each step's contract without naming another module's function type.
 */
export interface ExitSequenceDeps {

  // The clock the saved resume state is stamped with.
  readonly clock: Clock;

  // Closes the browser and every page it holds.
  readonly closeBrowser: () => Promise<void>;

  // Closes the main HTTP server the boot bound.
  readonly closeMainServer: () => Promise<void>;

  // Disposes the background services the boot armed.
  readonly disposeBackgroundServices: () => Promise<void>;

  // Ends the process.
  readonly exit: () => void;

  // Writes any pending health state to disk.
  readonly flushHealthStateNow: () => Promise<void>;

  // Reads every registered stream.
  readonly getAllStreams: () => StreamRegistryEntry[];

  // The latch that lets only the first exit run the sequence.
  readonly latch: ExitLatch;

  // Releases the server instance slot.
  readonly releaseInstanceSlot: () => void;

  // Persists the resume state collected from the capture streams, stamped with the given instant.
  readonly saveResumeState: (entries: ResumeStreamData[], now: number) => void;

  // Sets the browser module's graceful-shutdown flag.
  readonly setGracefulShutdown: (value: boolean) => void;

  // Drains the file logger and closes its file.
  readonly shutdownFileLogger: () => Promise<void>;

  // Stops HDHomeRun emulation and releases its sockets.
  readonly stopHdhrServer: () => Promise<void>;

  // Cancels the precache scheduler's pending cycles.
  readonly stopPrecaching: () => void;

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
  setGracefulShutdown,
  shutdownFileLogger,
  stopHdhrServer,
  stopPrecaching,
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
 * Ends the process through the one exit sequence. The sequence runs once per latch: the first call arms the latch and owns the exit, and a later call, whether
 * it comes due during the drain or after it, returns before logging, because the exit already under way ends the process. It takes no exit code, because a stop
 * and a restart end the same way, and relaunching the process is the service layer's concern rather than the exit's. A delay before the exit, such as the one
 * that lets a response reach its client, belongs to whoever schedules the call.
 * @param options - The exit's options.
 * @param options.message - The INFO line logged as the exit begins, a complete sentence saying why the process is exiting.
 * @param deps - The steps the sequence runs; defaults to defaultExitSequenceDeps, injectable so a suite drives the sequence on recording stand-ins.
 * @returns A promise that resolves once the exit port has been called, and at once when an exit had already begun.
 */
export async function runExitSequence({ message }: { message: string }, deps: ExitSequenceDeps = defaultExitSequenceDeps): Promise<void> {

  // An exit that begins while another is under way, a second signal among them, meets the latch the first one armed and returns.
  if(!beginExit(deps.latch)) {

    return;
  }

  LOG.info(message);

  // Set the browser's graceful-shutdown flag before the first await, so page close errors are suppressed during stream termination and the boot's shutdown
  // check, which reads the flag, sees the exit from its first step.
  deps.setGracefulShutdown(true);

  // Tear down the background services. HDHR is torn down first and awaited so its HTTP and UDP sockets fully release before the rest of the exit proceeds. The
  // long-lived pollers are disposed wholesale via the AsyncDisposableStack they registered on at startup. The precache scheduler, whose cycles browser launches
  // and saves request rather than the boot starting them, is cancelled separately - its graceful-shutdown guard has already neutralized it through the flag set
  // above, and this clears its pending timers.
  await deps.stopHdhrServer();
  await deps.disposeBackgroundServices();
  deps.stopPrecaching();

  // Terminate all streams. terminateStream() runs every per-stream cleanup except the page close, which it skips during graceful shutdown because the browser
  // close below closes every page.
  const streams = deps.getAllStreams();

  // Save the capture streams' resume state before termination destroys their segmenters.
  deps.saveResumeState(collectResumeEntries(streams), deps.clock.now());

  for(const stream of streams) {

    deps.terminateStream(stream.id, stream.info.storeKey, "server shutdown");
  }

  // Flush any pending debounced health-state write so the final channel/domain health is durably persisted even when the exit lands inside the FLUSH_DELAY window.
  await deps.flushHealthStateNow();

  // Close the browser.
  await deps.closeBrowser();

  // Release the server instance slot so the next startup does not see a stale identity file.
  deps.releaseInstanceSlot();

  // Close the HTTP server, awaited so its own line lands while the file logger is still open, which the step after it ends.
  await deps.closeMainServer();

  // Drain the file logger, awaited because the drain settles the outstanding write chain before its final synchronous flush, and the exit below would otherwise
  // cut that drain short. It runs whatever the logging mode, because in console mode the logger is never initialized and its own state check returns at once.
  await deps.shutdownFileLogger();

  deps.exit();
}
