/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * app.ts: Express application builder for PrismCast.
 */
import { CONFIG, displayConfiguration, initializeConfiguration, validateConfiguration } from "./config/index.ts";
import type { ChangeRejection, ConfigChange } from "./config/reactivity.ts";
import type { Config, LoggingConfig, Nullable } from "./types/index.ts";
import type { Express, Request, RequestHandler, Response } from "express";
import type { IncomingMessage, Server } from "node:http";
import { LOG, assertNever, boundedWait, claim, createMorganStream, formatError, formatTimestamp, getCurrentPattern, getPackageVersion, handleRequestError,
  isDebugLogging, release, resolveFFmpegPath, setConsoleLogging, startUpdateChecking, stopUpdateChecking } from "./utils/index.ts";
import { closeBrowser, ensureDataDirectory, getCurrentBrowser, isGracefulShutdown, killStaleChrome, setBrowserReadyObserver, setGracefulShutdown, setLoginModeEndObserver,
  startBrowserRestartChecking, startStalePageCleanup, stopBrowserRestartChecking, stopStalePageCleanup, syncWindowVisibility } from "./browser/index.ts";
import { ensureAllMigrated, snapshotAllForRelease } from "./config/persistence.ts";
import { ensureLearnedPrerollVariants, generatePreroll } from "./streaming/preroll.ts";
import { flushHealthStateNow, loadHealthState } from "./config/health.ts";
import { getAllStreams, isCaptureIdentity } from "./streaming/registry.ts";
import { getDebugEnv, getLogFilePath, getServerPidFilePath } from "./config/paths.ts";
import { getDefinedChannelKeys, initializeUserChannels } from "./config/userChannels.ts";
import { initializeFileLogger, setMaxLogSize, shutdownFileLogger } from "./utils/fileLogger.ts";
import { loadResumeState, saveResumeState } from "./streaming/hlsResume.ts";
import { revalidateDomainAuth, startPrecaching, stopPrecaching } from "./browser/precaching.ts";
import { startHdhrServer, stopHdhrServer } from "./hdhr/index.ts";
import { startPretunePolling, stopPretunePolling } from "./streaming/pretune.ts";
import { startShowInfoPolling, stopShowInfoPolling } from "./streaming/showInfo.ts";
import type { CliOverrides } from "./config/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { ParsedArgs } from "./index.ts";
import type { ResumeStreamData } from "./streaming/hlsResume.ts";
import type { StreamOptions } from "morgan";
import { attachCdpUpgradeHandler } from "./routes/cdp.ts";
import { beginExit } from "./routes/responseExit.ts";
import { cleanupIdleStreams } from "./streaming/hls.ts";
import compression from "compression";
import express from "express";
import { initializeUserProfiles } from "./config/userProfiles.ts";
import { installHealthBridge } from "./routes/config/channels/healthBridge.ts";
import { loadProviderLineups } from "./config/providerLineups.ts";
import morgan from "morgan";
import { registerConfigChangeHandler } from "./config/reactivity.ts";
import { runConsistencyProbeAtStartup } from "./config/consistencyProbe.ts";
import { setupRoutes } from "./routes/index.ts";
import { snapshotStreamSettings } from "./config/streamSettings.ts";
import { systemClock } from "homebridge-plugin-utils";
import { terminateStream } from "./streaming/lifecycle.ts";
import { validateProfiles } from "./config/profiles.ts";

/* The logging mode is set at startup based on the --console CLI flag. When console logging is enabled, the standard console output methods are wrapped to
 * prepend a formatTimestamp() prefix so console output matches the file logger's timestamp format. When file logging is used (the default), output goes to the
 * configured log file (default: prismcast.log in the data directory).
 */

// Track whether console logging is enabled, set during startServer().
let usingConsoleLogging = false;

/* The HTTP server instance is stored globally so it can be closed during graceful shutdown.
 */

let server: Nullable<Server> = null;

// How long shutdown waits for the HTTP server to finish closing. The bound keeps a socket the close cannot reach from holding the process open through its own
// shutdown, exactly as the file logger's drain bound does for a wedged filesystem operation.
const SERVER_CLOSE_BOUND_MS = 5000;

/* The background-service teardown stack. Each long-lived background service (stale-page sweep, browser-restart watchdog, idle cleanup, show-info/pretune polling,
 * update check) registers its stop here at the moment it starts in startBackgroundServices(); graceful shutdown disposes the stack wholesale, so a future service cannot
 * be started without also being torn down. An AsyncDisposableStack is used (rather than the synchronous DisposableStack) so the teardown awaits each registered stop -
 * today's registered stops are all synchronous, but a future service whose stop must complete (e.g. flushing to disk) would be silently fire-and-forgotten by a
 * sync stack.
 */

let backgroundServices: Nullable<AsyncDisposableStack> = null;

// The repeating callback timer the idle stream cleanup runs on, armed through the port and disposed through its handle.
let idleCleanupInterval: Nullable<Disposable> = null;

/**
 * Starts the idle cleanup interval. Runs every 10 seconds to check for idle streams and terminate them.
 */
function startIdleCleanup(): void {

  if(idleCleanupInterval) {

    return;
  }

  // Check for idle streams every 10 seconds, on the port's repeating callback timer.
  idleCleanupInterval = systemClock.schedule((): void => {

    cleanupIdleStreams();
  }, 10000, { repeat: true });
}

/**
 * Stops the idle cleanup interval.
 */
function stopIdleCleanup(): void {

  if(idleCleanupInterval) {

    idleCleanupInterval[Symbol.dispose]();
    idleCleanupInterval = null;
  }
}

/**
 * Closes the main HTTP server, graceful shutdown's step for the listener the boot's tail bound. Connections are destroyed first because the status and log SSE
 * streams (routes/streams.ts and routes/logs.ts) hold their sockets open with a heartbeat, and the close waits on every one of them; the CDP proxy's WebSocket
 * clients have already closed themselves with 1001 in response to the browser disconnect shutdown awaits before this step. An in-flight request ends with the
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

  // The outer catch keeps a close that throws from rejecting, because shutdown runs unawaited from its signal handler and a rejection here would skip the exit
  // the shutdown ends with.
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

/**
 * Sets up signal handlers for graceful shutdown. When SIGHUP, SIGINT or SIGTERM is received, we close all active streams, the browser and the HTTP server before
 * exiting, so every resource is released cleanly.
 */
function setupGracefulShutdown(): void {

  async function shutdown(): Promise<void> {

    // A second signal, or a signal that lands while a scheduled restart or upgrade exit already owns the browser's close, meets an exit already begun and returns.
    // The scheduled exit's callback reads the same latch, so a restart or upgrade exit that comes due during this drain returns in turn.
    if(!beginExit()) {

      return;
    }

    LOG.info("Shutting down.");

    // Set the graceful shutdown flag early so that page close errors are suppressed during stream termination.
    setGracefulShutdown(true);

    // Tear down the background services. HDHR is torn down first and awaited so its HTTP and UDP sockets fully release before the rest of shutdown proceeds. The
    // long-lived pollers are disposed wholesale via the AsyncDisposableStack they registered on at startup. The precache scheduler, whose cycles browser launches
    // and saves request rather than the boot starting them, is cancelled separately - its graceful-shutdown guard has already neutralized it via
    // setGracefulShutdown above, and this clears its pending timers.
    await stopHdhrServer();
    await backgroundServices?.disposeAsync();
    stopPrecaching();

    // Terminate all streams. terminateStream() runs every per-stream cleanup except the page close, which it skips during graceful shutdown because
    // closeBrowser() below closes every page.
    const streams = getAllStreams();

    // Collect resume state from active streams before termination destroys the segmenters. Each entry captures sequence numbers and timestamps so the next startup
    // can seed from them, preventing HLS sequence resets that confuse Channels DVR. The segment index is decremented by one so the resumed playlist still includes
    // the last completed segment. Channels DVR's HLS fetcher will have already cached that segment, so its recorder consumes the cached data instead of dropping it
    // via drop_until_next_sequence when the playlist range would otherwise jump past it.
    const resumeEntries: ResumeStreamData[] = [];

    for(const stream of streams) {

      const segmenter = isCaptureIdentity(stream) ? stream.identity.captureSession?.segmenter : undefined;

      if(stream.info.storeKey && segmenter) {

        resumeEntries.push({

          channelName: stream.info.storeKey,
          discontinuityCount: segmenter.getDiscontinuityCount(),
          initSegment: segmenter.getInitSegment(),
          initVersion: segmenter.getInitVersion(),
          segmentIndex: Math.max(0, segmenter.getSegmentIndex() - 1),
          trackTimestamps: segmenter.getTrackTimestamps()
        });
      }
    }

    saveResumeState(resumeEntries, systemClock.now());

    for(const stream of streams) {

      terminateStream(stream.id, stream.info.storeKey, "server shutdown");
    }

    // Flush any pending debounced health-state write so the final channel/domain health is durably persisted even when shutdown lands inside the FLUSH_DELAY window.
    await flushHealthStateNow();

    // Close the browser.
    await closeBrowser();

    // Release the server instance slot so the next startup does not see a stale identity file.
    releaseInstanceSlot();

    // Close the HTTP server, awaited so its own line lands while the file logger is still open, which the step after it ends.
    await closeMainServer();

    // Shut down file logger if in use. Awaited because shutdown drains the outstanding write chain before its final synchronous flush, and the process exit below
    // would otherwise cut that drain short.
    if(!usingConsoleLogging) {

      await shutdownFileLogger();
    }

    process.exit(0);
  }

  // A hangup asks the process to end as surely as an interrupt or a termination does, when the terminal or the session that started PrismCast goes away, and its
  // default action would end the process without this teardown or the exit handler, so it runs the same shutdown.
  process.on("SIGHUP", (): void => {

    void shutdown();
  });

  process.on("SIGINT", (): void => {

    void shutdown();
  });

  process.on("SIGTERM", (): void => {

    void shutdown();
  });
}

// HTTP request logging.

/* Every request's elapsed time comes from one stamp taken by the middleware below, and both readers of that time - the log line's token and the filtered mode's
 * slow-request rule - derive from it. A single stamp is what lets the two agree: a rule that consulted a different clock than the line it decides to print could
 * hold back a request the line would have reported as slow.
 *
 * process.hrtime.bigint() is the monotonic source, so a system clock adjustment mid-request cannot produce a negative or wildly inflated elapsed reading. The
 * stamps are held in a WeakMap keyed on the request object rather than on a property of it, so a request that never reaches the logger is collected with no
 * bookkeeping and no risk of a stale entry outliving its connection.
 */
const requestStartStamps = new WeakMap<IncomingMessage, bigint>();

// Requests slower than this are always logged in filtered mode, whatever their path. A second is the threshold at which a response stops feeling immediate to a
// client, which is the point at which it is worth a log line even on an endpoint the filter otherwise suppresses.
const SLOW_REQUEST_MS = 1000;

// Browser-initiated asset requests that return 404. These are noise from browsers automatically requesting files that do not exist.
const BROWSER_ASSET_PATTERNS = [ "/apple-touch-icon", "/favicon", "/robots.txt", "/site.webmanifest" ];

// High-frequency polling endpoints, skipped in filtered mode when they succeed.
const FILTERED_SKIP_PATTERNS = [ "/logs", "/health", "/favicon", "/logo.png", "/logo.svg" ];

// Streaming and management endpoints, always logged in filtered mode because they mark what the server is actually doing.
const FILTERED_IMPORTANT_PATTERNS = [ "/stream", "/streams", "/config", "/playlist", "/debug" ];

/**
 * Records a request's arrival time. The request logger's middleware calls it as a request arrives, before handing the request to morgan, so every reader of the
 * elapsed time measures from the request's arrival rather than from whenever morgan happened to see it.
 * @param req - The incoming request.
 * @param _res - The response, unused.
 * @param next - The next middleware in the chain.
 */
export function stampRequestStart(req: IncomingMessage, _res: unknown, next: () => void): void {

  requestStartStamps.set(req, process.hrtime.bigint());

  next();
}

/**
 * Renders a request's elapsed time in milliseconds with three decimals, matching the shape morgan's own timing token produces, or an empty string when the request
 * carries no stamp. An unstamped request is the ordering case: a request that reached morgan without passing the stamping middleware has no time to report, and an
 * empty rendering leaves the log line's shape intact rather than printing a fabricated zero.
 * @param req - The incoming request.
 * @returns The elapsed milliseconds as a fixed-3 string, or an empty string.
 */
export function elapsedMillis(req: IncomingMessage): string {

  const elapsed = elapsedMillisValue(req);

  return (elapsed === null) ? "" : elapsed.toFixed(3);
}

/**
 * Reads a request's elapsed time in milliseconds from its start stamp, or null when the request carries no stamp.
 * @param req - The incoming request.
 * @returns The elapsed milliseconds, or null.
 */
function elapsedMillisValue(req: IncomingMessage): Nullable<number> {

  const startedAt = requestStartStamps.get(req);

  if(startedAt === undefined) {

    return null;
  }

  return Number(process.hrtime.bigint() - startedAt) / 1000000;
}

/**
 * Decides whether errors mode skips a request. Errors mode logs 4xx and 5xx only, minus the expected non-errors: a 404 for an asset the browser asked
 * for on its own, and a 503 carrying Retry-After, which announces a temporary unavailability the server chose rather than a fault.
 * @param request - The response status, the request URL, and whether a Retry-After header is present.
 * @returns True when the request should not be logged.
 */
export function skipInErrorsMode(request: { hasRetryAfter: boolean; statusCode: number; url: string }): boolean {

  // Skip all non-error responses. In errors-only mode we log only 4xx and 5xx statuses, so any successful response is skipped here.
  if(request.statusCode < 400) {

    return true;
  }

  // Skip 404s for browser asset requests (favicon, apple-touch-icon, etc.).
  if((request.statusCode === 404) && BROWSER_ASSET_PATTERNS.some((pattern) => request.url.startsWith(pattern))) {

    return true;
  }

  // Skip 503s with Retry-After header. These indicate expected temporary unavailability (e.g., stream starting up) rather than a real error.
  return (request.statusCode === 503) && request.hasRetryAfter;
}

/**
 * Decides whether filtered mode skips a request. Errors, slow requests, and the streaming and management endpoints are always logged; the high-frequency polling
 * endpoints and the landing page are skipped when they succeed; everything else is logged. A request with no elapsed reading is treated as not slow, so the
 * remaining rules decide it.
 * @param request - The elapsed milliseconds (null when unstamped), the response status, and the request URL.
 * @returns True when the request should not be logged.
 */
export function skipInFilteredMode(request: { elapsedMs: Nullable<number>; statusCode: number; url: string }): boolean {

  // Always log errors.
  if(request.statusCode >= 400) {

    return false;
  }

  // Always log slow requests.
  if((request.elapsedMs !== null) && (request.elapsedMs > SLOW_REQUEST_MS)) {

    return false;
  }

  // Always log streaming and management endpoints.
  if(FILTERED_IMPORTANT_PATTERNS.some((pattern) => request.url.startsWith(pattern))) {

    return false;
  }

  // Skip high-frequency endpoints when successful.
  if(FILTERED_SKIP_PATTERNS.some((pattern) => request.url.startsWith(pattern))) {

    return true;
  }

  // Skip successful requests to the root landing page, and log everything else.
  return request.url === "/";
}

/**
 * Decides whether the request log skips a request at the given level: "none" skips every request, "all" logs every one, and "errors" and "filtered" apply their
 * own rules. The switch is exhaustive, and no running level reaches its default arm, because every configuration the server builds corrects a level it does not
 * recognize.
 * @param options - The level in force, the elapsed milliseconds (null when unstamped), whether a Retry-After header is present, the response status, and the
 *   request URL.
 * @returns True when the request should not be logged.
 */
export function skipRequestLog(options: { elapsedMs: Nullable<number>; hasRetryAfter: boolean; level: LoggingConfig["httpLogLevel"]; statusCode: number;
  url: string; }): boolean {

  switch(options.level) {

    case "all": {

      return false;
    }

    case "errors": {

      return skipInErrorsMode(options);
    }

    case "filtered": {

      return skipInFilteredMode(options);
    }

    case "none": {

      return true;
    }

    default: {

      assertNever(options.level);
    }
  }
}

/* The token is defined once for the process, at module load. morgan's token registry is global to the module, so registering inside the app builder would re-register
 * on every build - harmless today because the definition is constant, but a registration whose count tracks how often the app is assembled is the kind of coupling
 * that only shows up once a second build carries different state.
 */
morgan.token("elapsed", elapsedMillis);

// The request log line. Its elapsed token reads the arrival stamp stampRequestStart records.
const REQUEST_LOG_FORMAT = ":method :url from :remote-addr responded :status in :elapsed ms.";

/**
 * Builds the request logger: one morgan logger behind one middleware, each reading the configured HTTP log level per request, so a saved level applies from the
 * next request. Whether a request is observed is decided when it arrives: under "none" the middleware hands it on at once, at the cost of one property read, and
 * the request is never stamped or seen by morgan. Whether an observed request is logged is decided by the level in force when it finishes, because morgan makes
 * its skip decision as the response completes. So a long-lived stream that arrived under "none" is never logged, and one that arrived under another level is
 * judged by the level in force at its close.
 * @param stream - The stream morgan writes each line to.
 * @returns The request-logging middleware.
 */
export function createRequestLogger(stream: StreamOptions): RequestHandler {

  const logger = morgan<Request, Response>(REQUEST_LOG_FORMAT, {

    skip: (req, res): boolean => skipRequestLog({

      elapsedMs: elapsedMillisValue(req),
      hasRetryAfter: res.getHeader("Retry-After") !== undefined,
      level: CONFIG.logging.httpLogLevel,
      statusCode: res.statusCode,
      url: req.originalUrl || req.url
    }),

    stream
  });

  return (req, res, next): void => {

    if(CONFIG.logging.httpLogLevel === "none") {

      next();

      return;
    }

    stampRequestStart(req, res, () => { logger(req, res, next); });
  };
}

/**
 * Creates and configures the Express application with all middleware and routes. It is a step of its own, so the boot's tail takes it as an injected step and a
 * test substitutes a stub for it.
 * @returns The configured Express application.
 */
function buildApp(): Express {

  const app = express();

  // Trust proxy headers (X-Forwarded-Proto, X-Forwarded-Host) so that req.protocol and req.hostname reflect what the client actually used when accessing through
  // a reverse proxy. This ensures playlist URLs match the client's connection.
  app.set("trust proxy", true);

  // Enable response compression for HTML, JSON, CSS, JavaScript, and text responses. SSE is excluded because compression buffers output for better ratios, which
  // conflicts with SSE's need to deliver events immediately. Binary video data (HLS segments, MPEG-TS) is skipped automatically by the compressible MIME type check.
  app.use(compression({

    filter: (req, res) => {

      if(res.getHeader("Content-Type") === "text/event-stream") {

        return false;
      }

      return compression.filter(req, res);
    }
  }));

  // Add body parsing middleware for form submissions (configuration page).
  app.use(express.urlencoded({ extended: true }));
  app.use(express.json());

  // Log HTTP requests at the configured level, which the logger reads per request. Its output goes through the morgan stream adapter, which formats timestamps
  // the same way in console and file logging modes.
  app.use(createRequestLogger(createMorganStream()));

  // Set up all HTTP endpoints.
  setupRoutes(app);

  // The request error handler goes last, so it receives what every route above raises.
  app.use(handleRequestError);

  return app;
}

/* PrismCast instance guard. Only one server instance should run at a time - a second instance would launch a competing Chrome process, bind to the same port,
 * and corrupt shared state. The guard delegates to the runtime-identity primitive in utils/runtimeIdentity.ts, which composes PID liveness, the current boot
 * session ID and the writer's command-line fingerprint to classify the on-disk identity file. Stale records from reboots, container restarts, crashes, and
 * ungraceful shutdowns are recovered transparently: the next claim() overwrites them. A held-live record (same boot, alive PID, and that PID not proven by its
 * command-line fingerprint to be another program) is the only state that rejects a startup.
 *
 * Ownership is verified structurally inside release(): the function reads the on-disk record and only removes the file when its PID matches this process's
 * PID. The file content is itself the source of truth, so a rejected duplicate startup's exit handler cannot accidentally delete the legitimate holder's file.
 */

/**
 * Claims the server instance slot for this process. On success, the identity file at getServerPidFilePath() now holds our PID and boot session ID; subsequent
 * starts of PrismCast will recover the file as stale on the next reboot/crash. On failure, a live instance already holds the slot - we surface a precise
 * diagnostic (PID + version + start time of the holder) and exit.
 */
function claimInstanceSlot(): void {

  const result = claim(getServerPidFilePath(), { version: getPackageVersion() });

  if(result.ok) {

    return;
  }

  const conflict = result.conflict;

  // eslint-disable-next-line no-console
  console.error("Error: another PrismCast instance is already running (PID " + String(conflict.pid) + ", version " + conflict.version + ", started " +
    conflict.startedAt + "). Stop it before starting a new one.");

  process.exit(1);
}

/**
 * Releases the server instance slot if this process owns it. Called during graceful shutdown and from the process exit handler. The ownership check is
 * structural (release() reads the on-disk record and refuses to remove a file belonging to a different PID), so a rejected-duplicate startup whose exit
 * handler runs this function will correctly leave the legitimate holder's file in place. Tolerates an unresolved data directory: a startup that fails before
 * initializeDataDir() runs still reaches the exit handler, and a slot we never claimed has nothing to release.
 */
export function releaseInstanceSlot(): void {

  try {

    release(getServerPidFilePath());
  } catch {

    // The data directory may not have been initialized when this runs (early-startup failure paths). Without a resolvable path there is no slot to release; the
    // legitimate holder's file, if any, is in the configured data directory which we cannot address - so we never could have touched it. Silent no-op is safe.
  }
}

/**
 * Starts the main HTTP server and resolves only once the bind has actually succeeded. Express's app.listen callback fires even when the bind fails (it resolves
 * with a non-listening server on EADDRINUSE / EADDRNOTAVAIL), so it cannot be trusted to signal success; we detect the outcome through the explicit "listening"
 * and "error" events instead, mirroring the HDHomeRun HTTP server and the UDP responder. A bind failure rejects rather than lingering, so startServer's caller
 * logs the error and exits cleanly instead of leaving a process that printed a false "listening" line while its HTTP surface never came up.
 * @param app - The built Express application.
 * @returns The listening http.Server.
 */
async function listenMainServer(app: Express): Promise<Server> {

  const { promise, reject, resolve } = Promise.withResolvers<Server>();
  const httpServer = app.listen(CONFIG.server.port, CONFIG.server.host);

  // On a bind failure, reject with a clear, operator-actionable message. Exactly one of "error" or "listening" fires for a given bind attempt, so the promise
  // always settles.
  const onBindError = (error: NodeJS.ErrnoException): void => {

    if(error.code === "EADDRINUSE") {

      LOG.error("Cannot start PrismCast: port %s on %s is already in use. Stop the conflicting service or choose a different port.",
        CONFIG.server.port, CONFIG.server.host);
    } else {

      LOG.error("Failed to start the PrismCast HTTP server: %s.", formatError(error));
    }

    reject(error);
  };

  httpServer.once("error", onBindError);

  httpServer.once("listening", (): void => {

    // Bind succeeded: retire the bind-failure handler and attach a long-lived runtime handler so a later socket error is logged rather than crashing the process
    // on an unhandled "error" event.
    httpServer.removeListener("error", onBindError);
    httpServer.on("error", (error: NodeJS.ErrnoException): void => {

      LOG.error("PrismCast HTTP server encountered a socket error: %s.", formatError(error));
    });

    LOG.info("PrismCast is now listening on %s:%s.", CONFIG.server.host, CONFIG.server.port);

    resolve(httpServer);
  });

  return promise;
}

/**
 * Applies a saved log size limit to the open log file. The composition root owns the handler because it wires the file logger, and the file logger, a utility
 * the configuration layer builds on, cannot import that layer back. The limit comes from the candidate, because the reconcile commits CONFIG only after its
 * handlers run. The size check is started rather than awaited: the save needs only the limit, which the setter assigns before its first await, so a save never
 * waits on log-file I/O.
 * @param _changes - The change to the log size limit; the candidate carries the limit, so the handler reads that instead.
 * @param next - The candidate running configuration.
 * @returns No rejections.
 */
export async function applyLogSizeChanges(_changes: readonly ConfigChange[], next: Readonly<Config>): Promise<readonly ChangeRejection[]> {

  void setMaxLogSize(next.logging.maxSize);

  return [];
}

// Module-load side effect: register the handler once per process, as every config-change handler registers, so it is in place before the first save can reach
// the reconcile.
registerConfigChangeHandler("logging.maxSize", applyLogSizeChanges);

// The boot's tail.

/**
 * Starts the background services, each on the teardown stack graceful shutdown disposes. The boot's tail calls it through its injected steps, so a test records
 * its place in the boot's order without starting a real service.
 */
function startBackgroundServices(): void {

  // Start the background services and register each one's stop on an AsyncDisposableStack the moment it starts, so graceful shutdown can dispose them all wholesale
  // and a future service cannot be started without also being torn down. These are order-independent background loops/timers, so LIFO disposal order is immaterial.
  // HDHR is intentionally not a member (it is torn down first in shutdown so its sockets release before the rest), and the precache scheduler stays off the stack
  // as well: browser launches and saves request its cycles, and shutdown stops it separately.
  backgroundServices = new AsyncDisposableStack();

  startStalePageCleanup();
  backgroundServices.defer(stopStalePageCleanup);

  startBrowserRestartChecking();
  backgroundServices.defer(stopBrowserRestartChecking);

  startIdleCleanup();
  backgroundServices.defer(stopIdleCleanup);

  startShowInfoPolling();
  backgroundServices.defer(stopShowInfoPolling);

  startPretunePolling();
  backgroundServices.defer(stopPretunePolling);

  startUpdateChecking(getPackageVersion());
  backgroundServices.defer(stopUpdateChecking);
}

/* BootServicesDeps is the boot's tail as steps: arming the background services, building the Express application, binding its listener, attaching the CDP
 * upgrade handler, asking for the learned channels' fitted preroll variants, starting HDHomeRun emulation, and the shutdown read that decides whether the boot
 * goes on. It is injected as a default parameter, so a test substitutes recording stubs at this boundary with no loader mock, while production runs
 * defaultBootServicesDeps, built from the real functions. The CDP attach is a step of its own so a test records its place in the order without reaching the CDP
 * module's process-wide upgrade server. The members carry explicit function types, so the exported interface states each step's contract without naming a
 * private function's type.
 */
export interface BootServicesDeps {

  readonly attachCdpUpgradeHandler: (server: Server) => void;
  readonly buildApp: () => Express;
  readonly ensureLearnedPrerollVariants: () => Promise<void>;
  readonly isGracefulShutdown: () => boolean;
  readonly listenMainServer: (app: Express) => Promise<Server>;
  readonly startBackgroundServices: () => void;
  readonly startHdhrServer: () => Promise<void>;
}

export const defaultBootServicesDeps: BootServicesDeps = {

  attachCdpUpgradeHandler,
  buildApp,
  ensureLearnedPrerollVariants,
  isGracefulShutdown,
  listenMainServer,
  startBackgroundServices,
  startHdhrServer
};

/**
 * Reports whether shutdown has begun, logging the skip line when it has. It reads the graceful-shutdown state the browser module holds, which the signal handler
 * sets before its first await and nothing in production clears, and keeps no flag of its own. Each caller returns when it answers true, so the line logs at most
 * once per boot.
 *
 * Shutdown never waits on the boot, so the boot reaches a check only while shutdown is still awaiting its own steps, and where the signal lands decides what the boot has
 * armed. A signal before setupGracefulShutdown(), the data directory creation included, meets no handler of ours, and the platform's default
 * action ends the process with nothing armed. A signal during the release boot coordinator, the configuration load, the logger, the FFmpeg check,
 * the stores or the consistency probe runs shutdown while the stack and the listener are absent, so its disposal and its close have nothing to
 * act on, and with no browser to wait for, its exit ends the boot before the first check. A signal during the browser warm-up makes shutdown's
 * closeBrowser() supersede the launch in flight: the launch rejects when it settles, the warm-up rethrows, and the entry's catch, finding shutdown begun, leaves the exit
 * to shutdown, whose own exit usually comes first because the launch has seconds of work left, so the boot reaches no check whichever exit lands first. A signal during
 * the preroll or the window sync finds a ready browser, so shutdown waits for Chrome's exit, within the browser module's BROWSER_TEARDOWN_DRAIN_BOUND_MS; the window sync
 * returns at once when shutdown has begun, so a boot whose preroll finishes inside that wait reaches the first check, which stops it before the stack is armed, and a
 * boot whose preroll outlasts the wait is ended by the exit. The build is synchronous and a bind on an address crosses no event-loop turn, so between arming the stack
 * and starting HDHomeRun the one await a signal can land in is a hostname host's lookup during the bind: shutdown reads the listener only after its own awaits, so the
 * bind completes and shutdown closes the listener, and the check after the bind stops the boot before the learned-size preroll ask and HDHomeRun's start. A
 * signal during the HDHomeRun start lets shutdown's stop run before the start finishes binding, and the sockets it binds last until the exit. A signal after the
 * boot finished meets no check and shutdown tears everything down; a repeated signal is absorbed by the exit latch the handler reads; and a process restart discards the
 * state, so the next boot starts with it unset.
 * @param deps - The boot's steps, whose shutdown reader the check calls.
 * @returns True when shutdown has begun, so the caller arms nothing further.
 */
function shutdownBegan(deps: BootServicesDeps): boolean {

  if(!deps.isGracefulShutdown()) {

    return false;
  }

  LOG.info("Shutdown began during startup, so the remaining startup steps are skipped.");

  return true;
}

/**
 * Arms what the server runs for the life of the process, in order: the background services, the Express application and its listener, the CDP upgrade handler,
 * the ask for the learned channels' fitted preroll variants, and HDHomeRun emulation. The signal handlers are installed well before the boot reaches this point,
 * so a signal can run shutdown against a background stack, a listener and an HDHomeRun surface that do not exist yet, and a boot that armed them afterwards would
 * leave them running in a process that is shutting down. The boot therefore reads the shutdown state before it arms the stack, and again after the bind, the await
 * a later arming step follows, and arms nothing once shutdown has begun. The check after the bind decides only where that await yields to the event loop - a
 * hostname host's lookup - and elsewhere the first check decides. The limit is an await already in flight when the signal lands: it completes, and the process
 * exit at the end of shutdown ends whatever it started.
 * @param deps - The boot's steps: the real ones in production, and recording stubs in a test.
 * @returns A promise that resolves once the boot's tail completes or stops for a shutdown, and rejects when the build or the bind fails.
 */
export async function startBootServices(deps: BootServicesDeps = defaultBootServicesDeps): Promise<void> {

  if(shutdownBegan(deps)) {

    return;
  }

  deps.startBackgroundServices();

  // Build and start Express application.
  try {

    const app = deps.buildApp();

    // Bind the main HTTP server, detecting bind success or failure through explicit events rather than the unreliable listen callback. A bind failure throws out
    // of here so the catch below surfaces it and the process exits cleanly rather than lingering with no HTTP surface.
    server = await deps.listenMainServer(app);

    // Attach the CDP proxy upgrade handler once the underlying http.Server exists. The handler is gated on the `cdp` debug category at request time, so it sits
    // dormant until the user enables CDP via /debug. We attach unconditionally so the toggle takes effect without requiring a restart.
    deps.attachCdpUpgradeHandler(server);
  } catch(error) {

    // Covers both a buildApp failure and a listenMainServer bind failure; the latter already logged the precise, operator-actionable line before rejecting.
    LOG.error("Failed to build or start the HTTP server: %s.", formatError(error));

    throw error;
  }

  if(shutdownBegan(deps)) {

    return;
  }

  /* Ask for every learned channel's fitted preroll variants once the server is up. The asks encode in the background through the preroll scheduler, which holds
   * each encode until the capture streams have settled, so the boot never waits on them and restart time never grows with the set of learned channels. The ask
   * follows the shutdown check above, so a boot that shutdown has overtaken queues no encode into a process about to exit.
   */
  void deps.ensureLearnedPrerollVariants();

  // Start HDHomeRun emulation server if enabled. This runs independently of the main server and handles EADDRINUSE gracefully without affecting PrismCast's
  // primary functionality.
  await deps.startHdhrServer();
}

/**
 * Initializes the server and starts it: we validate configuration, clean up stale Chrome processes and warm up the browser instance, then hand the rest of the
 * boot to startBootServices, which arms the background services, builds the Express application and binds its listener, asks for the learned channels' fitted
 * preroll variants, and starts HDHomeRun emulation.
 * @param parsedArgs - Parsed command-line arguments containing flags and override values.
 */
export async function startServer(parsedArgs: ParsedArgs): Promise<void> {

  // Set logging mode early before any log calls.
  usingConsoleLogging = parsedArgs.consoleLogging;
  setConsoleLogging(parsedArgs.consoleLogging);

  // Apply timestamps to console output only when using console logging. Wraps the standard console output methods so each call prepends a timestamp matching the
  // file logger's format, ensuring console output and prismcast.log share identical timestamps. The wrappers are installed once at startup and affect every log
  // call from anywhere in the process - ours, Node's internal warnings, third-party library output - without distributing the responsibility across hundreds of
  // call sites. The no-console suppressions are intentional: the entire purpose of this block is to replace console's standard methods with timestamped wrappers.
  if(parsedArgs.consoleLogging) {

    const methods = [ "log", "info", "warn", "error" ] as const;

    for(const method of methods) {

      // eslint-disable-next-line no-console
      const original = console[method].bind(console);

      // eslint-disable-next-line no-console
      console[method] = (...args: unknown[]): void => {

        original("[" + formatTimestamp() + "]", ...args);
      };
    }
  }

  // Build CLI overrides from parsed arguments. These have the highest priority in the merge order (CLI > env > config.json > defaults).
  const cliOverrideMap: [keyof ParsedArgs, string][] = [
    [ "chromeDataDir", "paths.chromeDataDir" ],
    [ "logFile", "paths.logFile" ],
    [ "port", "server.port" ]
  ];

  const cliOverrides: CliOverrides = {};

  for(const [ argKey, configPath ] of cliOverrideMap) {

    if(parsedArgs[argKey] !== undefined) {

      cliOverrides[configPath] = parsedArgs[argKey];
    }
  }

  /* Claim the server instance slot before the boot touches anything a running instance owns: the stores the release coordinator snapshots and migrates, the
   * configuration file the configuration load corrects, the Chrome profile and the port. Without the claim first, a second start against a data directory a live
   * instance holds writes those stores before its claim refuses it, and a newer release started beside an older one migrates the older one's files out from
   * under it. The claim depends on nothing the configuration produces, since the data directory's path is fixed before the server starts, so it can stand this
   * early. The directory is created first because the identity file lives there, and creating it also removes the artifacts retired releases left behind,
   * which no release since their retirement writes. The signal handlers follow the claim directly, so the boot never holds the slot without the shutdown that
   * releases it on a signal; shutdown skips each surface the boot has not built yet. A failure later in the boot, the coordinator's or the configuration's
   * included, exits through the exit handler, whose releaseInstanceSlot() removes the identity file only when this process wrote it.
   */
  await ensureDataDirectory();
  claimInstanceSlot();
  setupGracefulShutdown();

  // Release boot coordinator: snapshot every persistence-managed file before any reads or migrations run, then apply any pending schema migrations across all
  // stores. Both operations are safe to run more than once within a release (snapshots skip when the labeled copy already exists; ensureMigrated skips when the
  // file is at the current schema version). Running them up front guarantees a restore point exists for every file at the start of every release boot, even if a
  // subsequent initialize* function or migration discovers a problem and aborts startup.
  try {

    await snapshotAllForRelease("pre-v" + getPackageVersion());
    await ensureAllMigrated();
  } catch(error) {

    LOG.error("Failed during release boot coordinator: %s.", formatError(error));

    process.exit(1);
  }

  // Initialize configuration from file and environment variables, then validate. CLI overrides are applied as the highest-priority merge pass. User profiles are
  // loaded after configuration validation but before profile validation, so that user-defined profiles and domain mappings are available for the validation pass.
  try {

    await initializeConfiguration(cliOverrides);
    validateConfiguration();

    await initializeUserProfiles();
    validateProfiles();
  } catch(error) {

    LOG.error(formatError(error));

    process.exit(1);
  }

  // Initialize file logger if not using console logging. Initialization follows configuration loading, which resolves the log file path and the size cap, and
  // ensureDataDirectory(), which creates the parent directory. Every line logged before this point is held by the logger and written by its first flush, so
  // the startup messages above are under no ordering constraint.
  if(!parsedArgs.consoleLogging) {

    await initializeFileLogger(getLogFilePath(CONFIG), CONFIG.logging.maxSize);
  }

  // Log the version and the active configuration, once the logger is up to record them.
  displayConfiguration();

  // Log the debug filter status after the file logger is ready so the message is captured.
  if(isDebugLogging()) {

    const debugEnv = getDebugEnv();

    if(debugEnv) {

      LOG.info("Debug logging enabled with filter: %s (from PRISMCAST_DEBUG).", debugEnv);
    } else if((CONFIG.logging.debugFilter.length > 0) && (getCurrentPattern() === CONFIG.logging.debugFilter)) {

      LOG.info("Debug logging enabled with filter: %s (from config).", CONFIG.logging.debugFilter);
    } else {

      LOG.info("Debug logging enabled for all categories.");
    }
  }

  // Check FFmpeg availability on every boot, because FFmpeg capture is always in effect: the configuration corrects any other capture mode as it is built. This
  // must be after file logger initialization so the log message is captured.
  const ffmpegPath = await resolveFFmpegPath();

  if(!ffmpegPath) {

    LOG.error("FFmpeg is not available. FFmpeg capture mode requires FFmpeg to be installed and in the system PATH.");
    LOG.error("Install FFmpeg and start PrismCast again.");

    process.exit(1);
  }

  LOG.info("Using FFmpeg at: %s.", ffmpegPath);

  // Load user channels from channels.json in the data directory if it exists.
  await initializeUserChannels();

  // Load persisted health state (channel health, domain auth, and delivered sizes) from health.json. The channel set loaded above is what the load sweeps the
  // delivered sizes against, so a channel deleted since the last run takes its records with it.
  await loadHealthState(getDefinedChannelKeys());

  // Load the provider channel lineups persisted by earlier sessions from provider-lineups.json. They are verify-on-use hints: they load before the browser does,
  // so a boot whose own precache walk comes back empty can still tune a channel directly instead of failing at a guide page it cannot read.
  await loadProviderLineups();

  // Install the reactive bridge that translates health/auth state changes into channel table patches over SSE. Channel row HTML has a single source of truth -
  // generateChannelRowHtml on the server - and every reactive update flows through this bridge so the client never composes channel row state imperatively.
  installHealthBridge();

  // Wire the login-end observer: when login mode ends, a domain currently marked needs-sign-in gets an automatic revalidation discovery so fresh success evidence
  // can clear the flag without waiting for the next precache cycle. Composition-root wiring - login.ts stays free of discovery knowledge, and revalidateDomainAuth
  // never rejects, so voiding the promise is safe.
  setLoginModeEndObserver((url) => void revalidateDomainAuth(url));

  // Wire the browser-ready observer: each launch that yields a capture-ready browser requests a precache cycle over every listed service, since a new browser starts
  // with every provider cache empty. Composition-root wiring - the browser module never imports precaching, so the dependency runs one way. The arrow keeps the
  // observer's no-argument signature apart from startPrecaching's injected-dependencies parameter, and the wiring precedes the warm-up launch below, so the first
  // launch finds it.
  setBrowserReadyObserver(() => startPrecaching());

  // Run the cross-store consistency probe now that every store is loaded. It logs each foreign-key-style inconsistency spanning multiple stores that an operator
  // must act on, such as a variant whose canonical is missing, and changes nothing. Errors do not block startup.
  await runConsistencyProbeAtStartup();

  // Load HLS resume state from the previous shutdown. This seeds sequence numbers so streams resume forward instead of resetting to 0.
  loadResumeState(systemClock.now());

  killStaleChrome();

  // Warm up the browser. getCurrentBrowser() launches Chrome through the capture-readiness supervisor, whose launch gate runs the real capture probe (the
  // capability tier) at every launch - including this one. So a successful warm-up already means capture is verified. A browser that cannot capture rejects the
  // warm-up and aborts startup.
  try {

    await getCurrentBrowser("page");
  } catch(error) {

    LOG.error("Failed to initialize browser during startup: %s.", formatError(error));

    throw error;
  }

  // Generate the preset's preroll variants for an immediate HLS response during stream startup; any other surface encodes on demand through the scheduler. This runs
  // after browser launch because the preroll has to be encoded in the codec capture will actually produce, and that choice reads the GPU capabilities the launch-time
  // capability probe caches.
  await generatePreroll(snapshotStreamSettings(CONFIG));

  // Settle the window against the visibility policy. Nothing is streaming yet, so this leaves it minimized: the desktop stays clear and the GPU stays idle until a
  // capture stream needs the window on screen. We defer the sync until after the browser capability probe and the launch-gate capture probe complete, because the
  // GPU probe wants an environment representative of the one capture runs in and the capture probe acquires a real capture, both of which want the window as the
  // launch left it.
  await syncWindowVisibility();

  // The boot's tail arms what runs for the life of the process - the background services, the HTTP server and HDHomeRun emulation - and asks for the learned
  // channels' fitted preroll variants.
  await startBootServices();
}

/* StartupFailureDeps is what ending a failed startup reads beyond its error: whether shutdown has begun, and how the process exits. It is injected as a default
 * parameter, after the BootServicesDeps precedent, so a test drives each branch with a recording exit while production runs defaultStartupFailureDeps.
 */
export interface StartupFailureDeps {

  readonly exit: (code: number) => void;
  readonly isGracefulShutdown: () => boolean;
}

export const defaultStartupFailureDeps: StartupFailureDeps = {

  exit: (code: number): void => {

    process.exit(code);
  },
  isGracefulShutdown
};

/**
 * Ends a startup that failed, the entry point's catch for startServer. A failure that lands once shutdown has begun is one shutdown caused, such as the browser
 * warm-up's launch that shutdown superseded, so it is shutdown's to end: shutdown owns the exit, and a second exit racing it here would cut its drain short with the
 * wrong code, so the handler logs the superseded startup and leaves the exit to it. The entry point's unhandled-rejection handler reads the same state for the
 * same reason. Any other failure is fatal, and the process exits with a failure code so a process manager sees it.
 * @param error - The error startServer rejected with.
 * @param deps - The shutdown reader and the exit: the real ones in production, and recording stubs in a test.
 */
export function handleStartupFailure(error: unknown, deps: StartupFailureDeps = defaultStartupFailureDeps): void {

  if(deps.isGracefulShutdown()) {

    LOG.info("Startup was superseded by shutdown, so the process exits through shutdown.");

    return;
  }

  LOG.error("PrismCast could not start: %s.", formatError(error));

  deps.exit(1);
}
