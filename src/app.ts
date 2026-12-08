/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * app.ts: Express application builder for PrismCast.
 */

import { CONFIG, displayConfiguration, initializeConfiguration, setConfigurationWriteObserver, validateConfiguration } from "./config/settings/configuration.ts";
import type { ChangeRejection, ConfigChange } from "./config/settings/reactivity.ts";
import type { Config, LoggingConfig, Nullable } from "./types/index.ts";
import type { Express, Request, RequestHandler, Response } from "express";
import type { IncomingMessage, Server } from "node:http";
import { LOG, assertNever, createMorganStream, formatError, formatTimestamp, getCurrentPattern, getPackageVersion, isDebugLogging, isGracefulShutdown, resolveFFmpegPath,
  setConsoleLogging, setUpdateCheckObserver, startUpdateChecking, stopUpdateChecking } from "./utils/index.ts";
import { applyServiceOrderPicks, checkLinkedSites, requestLoginCheck, resumeRequestedReads, startPrecaching } from "./browser/background/precaching.ts";
import { armSessionRenewal, resumeSessionRenewal } from "./browser/background/sessionRenewal.ts";
import { cleanupIdleStreams, serviceStreamReader } from "./streaming/capacity.ts";
import { clearStreamLimits, setServiceStreamReader } from "./config/services/demotion.ts";
import { createBrowserAdapter, defaultBrowserAdapterPorts } from "./browser/chrome/browserAdapter.ts";
import { ensureAllMigrated, snapshotAllForRelease } from "./config/persistence.ts";
import { ensureDataDirectory, getDebugEnv, getLogFilePath } from "./config/paths.ts";
import { ensureLearnedPrerollVariants, generatePreroll } from "./streaming/packaging/preroll.ts";
import { getBrowserInstance, getCurrentBrowser, installBrowserAdapter } from "./browser/chrome/browserAccess.ts";
import { initializeFileLogger, setMaxLogSize } from "./utils/logging/fileLogger.ts";
import { initializeUserChannels, setChannelsWriteObserver } from "./config/channels/store/loadedChannels.ts";
import { initializeUserProfiles, subscribeToProfileWrites } from "./config/profiles/userProfiles.ts";
import { installAutomaticLoginTrigger, noteAutomaticLoginCheck, setAutomaticLoginStopObserver } from "./browser/background/automaticLogin/automaticLogin.ts";
import { installLoginAlertBridge, refreshLoginAlert, reportLoginCheck } from "./routes/root/loginAlert.ts";
import { installOverviewFactsBridge, refreshOverviewFacts } from "./routes/root/overview/overviewFacts.ts";
import { installTvEverywhereLoginTrigger, noteTvEverywhereLoginWindowEnd, retryTvEverywhereLogins,
  setTvEverywhereLoginStopObserver } from "./browser/background/tvEverywhereLogin.ts";
import { isLoginOnScreen, setLoginModeEndObserver } from "./browser/window/loginMode.ts";
import { recheckCaptureCapability, verifyCaptureSystem } from "./streaming/setup/captureProbe.ts";
import { requestCookieCarry, startCookieCarrying, stopCookieCarrying } from "./browser/chrome/cookieCarry.ts";
import { runExitSequence, setBackgroundServices, setMainServer } from "./exitSequence.ts";
import { setAutomaticLoginCheckObserver, setLoginCheckObserver } from "./browser/background/loginCheck/providerCheck.ts";
import { setAutomaticLoginListObserver, setServiceOrderObserver } from "./config/services/services.ts";
import { startBrowserRestartChecking, stopBrowserRestartChecking } from "./browser/chrome/browserRestart.ts";
import { startPretunePolling, stopPretunePolling } from "./streaming/dvr/pretune.ts";
import { startShowInfoPolling, stopShowInfoPolling } from "./streaming/dvr/showInfo.ts";
import { startStalePageCleanup, stopStalePageCleanup } from "./browser/window/managedPages.ts";
import type { CliOverrides } from "./config/settings/configuration.ts";
import type { EventEmitter } from "node:events";
import type { ParsedArgs } from "./index.ts";
import type { StreamOptions } from "morgan";
import { armFlaggedRowReading } from "./browser/background/loginCheck/pageReading.ts";
import { attachCdpUpgradeHandler } from "./routes/endpoints/cdp.ts";
import { claimInstanceSlot } from "./instanceSlot.ts";
import compression from "compression";
import express from "express";
import { getAllStreams } from "./streaming/registry.ts";
import { getDefinedSourceKeys } from "./config/channels/userChannels.ts";
import { installHealthBridge } from "./routes/config/channels/healthBridge.ts";
import { installRequestPipeline } from "./routes/http/requestPipeline.ts";
import { killStaleChrome } from "./browser/chrome/chromeProcesses.ts";
import { loadHealthState } from "./config/services/health/healthFile.ts";
import { loadProviderLineups } from "./config/services/providerLineups.ts";
import { loadResumeState } from "./streaming/packaging/hlsResume.ts";
import morgan from "morgan";
import { noteChromeLaunchVersion } from "./config/services/health/health.ts";
import { registerConfigChangeHandler } from "./config/settings/reactivity.ts";
import { runConsistencyProbeAtStartup } from "./config/consistencyProbe.ts";
import { setupRoutes } from "./routes/setup.ts";
import { snapshotStreamSettings } from "./config/settings/streamSettings.ts";
import { startHdhrServer } from "./hdhr/emulation.ts";
import { systemClock } from "homebridge-plugin-utils";
import { terminateStream } from "./streaming/lifecycle.ts";
import { validateProfiles } from "./config/profiles/profiles.ts";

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

/* GracefulShutdownDeps is what the signal handlers reach beyond themselves: the emitter they listen on and the exit each signal runs. It is injected as a default
 * parameter, after the BootServicesDeps precedent, so a test emits each signal on an emitter of its own with a recording exit while production runs
 * defaultGracefulShutdownDeps. The members carry explicit types, so the exported interface states each port's contract without naming another module's
 * function type.
 */
export interface GracefulShutdownDeps {

  // The emitter the signal handlers are installed on.
  readonly emitter: Pick<EventEmitter, "on">;

  // The exit sequence each signal runs.
  readonly runExitSequence: (options: { message: string; relaunch?: boolean }) => Promise<void>;
}

export const defaultGracefulShutdownDeps: GracefulShutdownDeps = {

  emitter: process,
  runExitSequence
};

/**
 * Sets up signal handlers for graceful shutdown. When SIGBREAK, SIGHUP, SIGINT or SIGTERM is received, the process runs the exit sequence, which closes all
 * active streams, the browser and the HTTP server before exiting, so every resource is released cleanly. The emitter and the exit are ports so a suite reads
 * what each signal hands the sequence.
 * @param deps - The emitter the handlers listen on and the exit they run: the process and the exit sequence in production, and stand-ins in a test.
 */
export function setupGracefulShutdown(deps: GracefulShutdownDeps = defaultGracefulShutdownDeps): void {

  const exitOnSignal = async (): Promise<void> => deps.runExitSequence({ message: "Shutting down." });

  // On Windows a console break, from Ctrl+Break or from the service stop, arrives as SIGBREAK, whose default ends the process at once without this teardown.
  deps.emitter.on("SIGBREAK", (): void => {

    void exitOnSignal();
  });

  // A hangup asks the process to end as surely as an interrupt or a termination does, when the terminal or the session that started PrismCast goes away, and its
  // default action would end the process without this teardown or the exit handler, so it runs the same shutdown.
  deps.emitter.on("SIGHUP", (): void => {

    void exitOnSignal();
  });

  deps.emitter.on("SIGINT", (): void => {

    void exitOnSignal();
  });

  deps.emitter.on("SIGTERM", (): void => {

    void exitOnSignal();
  });
}

// HTTP request logging.

/* Every request's elapsed time comes from one stamp taken by the middleware below, and both readers of that time - the log line's token and the filtered mode's
 * slow-request rule - derive from it. A single stamp is what lets the two agree: a rule that consulted a different clock than the line it decides to print could
 * hold back a request the line would have reported as slow.
 *
 * The stamp and the finish each read systemClock.monotonic(), so a system clock adjustment mid-request cannot produce a negative or wildly inflated elapsed
 * reading. The stamps are held in a WeakMap keyed on the request object rather than on a property of it, so a request that never reaches the logger is collected
 * with no bookkeeping and no risk of a stale entry outliving its connection.
 */
const requestStartStamps = new WeakMap<IncomingMessage, number>();

// Requests slower than this are always logged in filtered mode, whatever their path. A second is the threshold at which a response stops feeling immediate to a
// client, which is the point at which it is worth a log line even on an endpoint the filter otherwise suppresses.
const SLOW_REQUEST_MS = 1000;

// Browser-initiated asset requests that return 404. These are noise from browsers automatically requesting files that do not exist.
const BROWSER_ASSET_PATTERNS = [ "/apple-touch-icon", "/favicon", "/robots.txt", "/site.webmanifest" ];

// High-frequency polling endpoints and the page's static assets, its module files and its stylesheets among them, skipped in filtered mode when they succeed.
const FILTERED_SKIP_PATTERNS = [ "/logs", "/health", "/favicon", "/logo.png", "/logo.svg", "/apple-touch-icon", "/icons/", "/manifest.webmanifest", "/static/",
  "/styles/" ];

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

  requestStartStamps.set(req, systemClock.monotonic());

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

  return systemClock.monotonic() - startedAt;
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

  // Log HTTP requests at the configured level, which the logger reads per request. Its output goes through the morgan stream adapter, which formats timestamps
  // the same way in console and file logging modes. The logger runs ahead of the request pipeline, so a request the body parsers refuse is logged at its status,
  // and a logged request's time includes reading its body.
  app.use(createRequestLogger(createMorganStream()));

  // The body parsers, every HTTP endpoint and the error handling, in the one order the integration harness and the unit apps share.
  installRequestPipeline(app, setupRoutes);

  return app;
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
 * Starts the background services, each on the teardown stack it is handed, which is the one the exit sequence disposes. The boot owns the stack: it builds it
 * and hands it to the exit sequence before calling this step, so the sequence holds the stack before any stop lands on it, and this step registers each stop on
 * the stack it is given. The boot's tail calls it through its injected steps, so a test records its place in the boot's order without starting a real service.
 * @param backgroundServices - The stack each service's stop is registered on.
 */
function startBackgroundServices(backgroundServices: AsyncDisposableStack): void {

  // Start the background services and register each one's stop on the stack the moment it starts, so the exit sequence can dispose them all wholesale and a
  // future service cannot be started without also being torn down. These are order-independent background loops/timers, so LIFO disposal order is immaterial.
  // HDHR is intentionally not a member (the exit sequence tears it down first so its sockets release before the rest), and the precache scheduler stays off the
  // stack as well: browser launches and its own periodic tick request its cycles, a service a list change adds, in Service Setup or from the Channels tab,
  // requests its read, the end of a login requests its login check, which resumes the requested reads, and the exit sequence stops it separately.
  startStalePageCleanup();
  backgroundServices.defer(stopStalePageCleanup);

  startBrowserRestartChecking();
  backgroundServices.defer(stopBrowserRestartChecking);

  startCookieCarrying({ clock: systemClock, getAllStreams, getBrowserInstance, isGracefulShutdown, isLoginOnScreen });
  backgroundServices.defer(stopCookieCarrying);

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
  readonly startBackgroundServices: (backgroundServices: AsyncDisposableStack) => void;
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
 * Reports whether shutdown has begun, logging the skip line when it has. It reads the graceful-shutdown state the browser module holds, which the exit sequence
 * sets as its first act after its log line, before its first await, and nothing in production clears, and keeps no flag of its own. Each caller returns when it
 * answers true, so the line logs at most once per boot.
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
 * boot finished meets no check and shutdown tears everything down; a repeated signal is absorbed by the exit latch the sequence reads; and a process restart discards the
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

  // The exit sequence holds the background services' stack before the step that starts them registers a stop on it.
  const backgroundServices = new AsyncDisposableStack();

  setBackgroundServices(backgroundServices);
  deps.startBackgroundServices(backgroundServices);

  // Build and start Express application.
  try {

    const app = deps.buildApp();

    // Bind the main HTTP server, detecting bind success or failure through explicit events rather than the unreliable listen callback. A bind failure throws out
    // of here so the catch below surfaces it and the process exits cleanly rather than lingering with no HTTP surface. The bound server goes to the exit
    // sequence, whose close step closes it.
    const mainServer = await deps.listenMainServer(app);

    setMainServer(mainServer);

    // Attach the CDP proxy upgrade handler once the underlying http.Server exists. The handler is gated on the `cdp` debug category at request time, so it sits
    // dormant until the user enables CDP via /debug. We attach unconditionally so the toggle takes effect without requiring a restart.
    deps.attachCdpUpgradeHandler(mainServer);
  } catch(error) {

    // Covers both a buildApp failure and a listenMainServer bind failure; the latter already logged the precise, operator-actionable line before rejecting.
    LOG.error("Failed to build or start the HTTP server: %s.", formatError(error));

    throw error;
  }

  if(shutdownBegan(deps)) {

    return;
  }

  /* Ask for every learned source's fitted preroll variants once the server is up. The asks encode in the background through the preroll scheduler, which holds
   * each encode until the capture streams have settled, so the boot never waits on them and restart time never grows with the set of learned sources. The ask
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

  // Check FFmpeg availability on every boot, because the startup picture is encoded with FFmpeg, every MPEG-TS stream is remuxed through it, and a capture's
  // audio is encoded with it where Chrome has no AAC encoder. This must be after file logger initialization so the log message is captured.
  const ffmpegPath = await resolveFFmpegPath();

  if(!ffmpegPath) {

    LOG.error("FFmpeg is not available. PrismCast needs FFmpeg to encode the startup picture, to serve MPEG-TS streams and to encode capture audio where " +
      "Chrome has no AAC encoder.");
    LOG.error("Install FFmpeg in the system PATH and start PrismCast again.");

    process.exit(1);
  }

  LOG.info("Using FFmpeg at: %s.", ffmpegPath);

  // Load user channels from channels.json in the data directory if it exists.
  await initializeUserChannels();

  // Load persisted health state (channel health, sign-in state, and delivered sizes) from health.json. The sources the channels loaded above list are what the load
  // sweeps the delivered sizes against, so a channel or a source deleted since the last run takes its records with it.
  await loadHealthState(getDefinedSourceKeys());

  // Load the provider channel lineups persisted by earlier sessions from provider-lineups.json. They are verify-on-use hints: they load before the browser does,
  // so a boot whose own precache walk comes back empty can still tune a channel directly instead of failing at a guide page it cannot read.
  await loadProviderLineups();

  // Install the reactive bridge that translates health/auth state changes into channel table patches over SSE. Channel row HTML has a single source of truth -
  // generateChannelRowHtml on the server - and every reactive update flows through this bridge so the client never composes channel row state imperatively.
  installHealthBridge();

  // Hand the demotion memory the stream registry's reader, so a service holding as many streams as it allows reads at its limit and its channels' next tunes try it
  // last, and the bridge above repaints each row that reads it as the reading turns. Composition-root wiring - the config layer imports no streaming code.
  setServiceStreamReader(serviceStreamReader);

  /* Install the login alert's bridge after the health bridge: it seeds the alert's last view from the health state loaded above, the view a connecting page's
   * snapshot carries, and keeps every open page's alert current as health events change which services need login. Turning a service on or off changes which of
   * them the alert names, so the service list's one observer refreshes the alert as well; the alert reads the running list, which the observer sees already
   * applied. The same observer hands the change to the precache scheduler, which reads the guide of each service the change picks at once and withdraws the
   * queued read of each it unpicks. Turning a service's automatic login on or off changes the stop words and the switch link the alert's lines carry, so the
   * automatic login list's observer refreshes the alert too, once the switch's write has landed.
   */
  installLoginAlertBridge();
  setServiceOrderObserver((change): void => { refreshLoginAlert(); applyServiceOrderPicks(change); });
  setAutomaticLoginListObserver(refreshLoginAlert);

  /* Install the Overview's facts' bridge after the login alert's, on the same terms: it seeds the last facts from the stores loaded above, the facts a connecting
   * page's snapshot carries, and keeps every open page's facts current as health events move tune results and sign-in states. A write of the configuration file,
   * a write of channels.json, a write of profiles.json and an update check's result each change facts too, so each one's observer refreshes them. The configuration
   * write's observer hears every write of the service list once it has landed, a reorder among them, so the service list's own observer stays the alert's alone.
   * The profile write's listeners run in the order they subscribed, so the service list's rebuild of its groups, which subscribes as its module loads, has run
   * by the time the facts count the channels it makes available.
   */
  installOverviewFactsBridge();
  setConfigurationWriteObserver(refreshOverviewFacts);
  setChannelsWriteObserver(refreshOverviewFacts);
  subscribeToProfileWrites(refreshOverviewFacts);
  setUpdateCheckObserver(refreshOverviewFacts);

  /* Wire the login-end observer: when login mode ends, the precache scheduler checks the login of the service the session was opened for, or of the sign-in
   * record the address of its page resolves to when it named none, whatever that record's login state - a provider's with a fresh read of its guide and a
   * sign-in row's with a reading of its page - or with a reading of the site's own page for a site no record holds, whatever the site's state, and the session
   * renewal resumes for the provider on the page's domain, the one way a renewal a signed-out session stopped is armed again. A guide read's check goes on the
   * requested-read queue ahead of the picks waiting there and behind any read holding the guard, and its request starts the run, which also runs the picks the
   * login session held back. The TV Everywhere login clears the TV provider notes of the subject the session was for and drops the provider checks it was waiting on for
   * that subject, whose own login check answers instead. A cookie carry comes last, so a sign-in the session kept in session cookies is persistent ahead of the
   * schedule's next tick. Composition-root wiring - loginMode.ts stays free of discovery, renewal, TV Everywhere login and carry knowledge.
   */
  setLoginModeEndObserver(({ service, url }): void => {

    requestLoginCheck({ service, url });
    noteTvEverywhereLoginWindowEnd({ service, url });
    resumeSessionRenewal(url);
    requestCookieCarry();
  });

  /* Wire the login check observer: each login check reaches every open page as pop-ups, Checking when the check starts and then its result, and the snapshot a
   * page receives as it connects carries a Checking for each check still running. The login alert module renders them and keeps the checks in progress from
   * the same reports, since it owns every login text and names each service as the alert does, and the status stream carries them. Composition-root wiring -
   * the precache scheduler stays free of the page.
   */
  setLoginCheckObserver(reportLoginCheck);

  /* Wire the automatic login after the login alert's bridge, so the health state it reads is loaded and the alert it refreshes is installed. The trigger turns
   * each needs-login mark into a request for an attempt, so no site that raises a mark learns of the automatic login. Each stop an attempt or its check writes
   * refreshes the alert, whose line then carries the stop's words, and then the Overview's facts, whose services read what the alert names, since a stop moves
   * no health event, so the automatic login stays free of the page. An automatic login's check reports to the automatic login alone, so the page that shows a
   * person's checks hears nothing of it and the precache scheduler stays free of what the check's answer means.
   */
  installAutomaticLoginTrigger();
  setAutomaticLoginStopObserver((): void => { refreshLoginAlert(); refreshOverviewFacts(); });
  setAutomaticLoginCheckObserver(noteAutomaticLoginCheck);

  /* Wire the TV Everywhere login beside it, on the same terms: its trigger turns the mark of a channel website at its TV provider link, or of a sign-in record
   * declaring its TV provider link, into an attempt at linking, and each stop it writes, and each walk of its retries that lifts an end, refreshes the alert and
   * then the Overview's facts. Its check of a provider is a guide read, so no check observer reaches it.
   */
  installTvEverywhereLoginTrigger();
  setTvEverywhereLoginStopObserver((): void => { refreshLoginAlert(); refreshOverviewFacts(); });

  /* Build and install the browser adapter: its Chrome-facing ports are the browser module's production set, and the root hands it the collaborators from the
   * layers above that module - the capture-readiness probe every launch gate runs, the capture re-check the restart tick runs on a marked browser whose streams
   * hold its relaunch off, the stream terminator a readiness loss tears streams down through, the ready observer, with which each launch that yields a
   * capture-ready browser refreshes the Overview's facts, forgets the stream limits the last browser learned, requests a precache cycle over every enabled
   * service, since a new browser starts with every provider cache empty, arms the startup pass that reads again the page of each sign-in row flagged as needing
   * login, asks for its startup pictures, and arms the session renewal of every provider whose short-lived sign-in needs one, the capture-restored observer, with
   * which an impairment cleared in place resumes the requested guide reads the impaired browser held, since no launch follows that clear, the quiet observer,
   * with which each restart tick that reads the browser quiet runs the background check of linked channel websites and the walk of the TV Everywhere login's
   * retries, and the version observer, with which each launch notes its Chrome's version at the read, ahead of the capture probe, so an upgrade that breaks
   * capture is still kept and logged, and refreshes the Overview's facts. Composition-root wiring - the browser module imports none of those layers, so the
   * dependency runs one way. The version observer takes the version the launch read and the others take nothing, and each body calls startPrecaching,
   * armFlaggedRowReading, armSessionRenewal, resumeRequestedReads, checkLinkedSites and retryTvEverywhereLogins without their injected-dependencies parameters.
   * The install precedes the warm-up launch below, the first thing to reach the adapter.
   */
  installBrowserAdapter(createBrowserAdapter({

    ...defaultBrowserAdapterPorts,
    captureProbe: verifyCaptureSystem,

    captureRestoredObserver: (): void => {

      resumeRequestedReads();
    },
    quietObserver: (): void => {

      // The check and the walk each read their own gates, so a quiet tick with Channel Website's switch off, another read under way or no site due starts no
      // check, and one with no TV Everywhere login's retry due lifts no end, which keeps every retry to a quiet browser and away from a stream.
      checkLinkedSites();
      retryTvEverywhereLogins();
    },
    readyObserver: (): void => {

      // A ready launch refreshes the Overview's facts, which the version observer already moved to this launch's Chrome at the read, so it sends nothing new.
      refreshOverviewFacts();

      // A new browser holds no stream on any service, so each launch forgets the stream limits the last one learned and learns each again from its screen.
      clearStreamLimits();
      startPrecaching();

      // A flag that stood across a restart or a relaunch is read again on its sign-in row's page once the launch settles, after the cycle the launch requested.
      armFlaggedRowReading();

      // A launch whose capture codec differs from the last one's needs its startup pictures encoded in the new codec, so each launch asks the scheduler for the
      // preset's and the learned sizes' variants; the scheduler answers an ask for a variant that is already ready at once, so a relaunch onto the same codec
      // encodes nothing.
      void generatePreroll(snapshotStreamSettings(CONFIG));
      void ensureLearnedPrerollVariants();

      // The renewal's arm comes last, so nothing it does can keep a launch from asking for its precache cycle or its startup pictures.
      armSessionRenewal();
    },
    recheckCapture: recheckCaptureCapability,
    streamTerminator: terminateStream,
    versionObserver: (chromeVersion): void => {

      // Each launch notes its Chrome's version against the one health.json keeps, which logs an upgrade, and the Overview's facts carry the version it leaves.
      noteChromeLaunchVersion(chromeVersion);
      refreshOverviewFacts();
    }
  }));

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

    // A refusal once shutdown has begun is the exit sequence's doing, and handleStartupFailure answers it, so only a failure outside shutdown is logged here.
    if(!isGracefulShutdown()) {

      LOG.error("Failed to initialize Chrome during startup: %s.", formatError(error));
    }

    throw error;
  }

  // Generate the preset's preroll variants for an immediate HLS response during stream startup; any other surface encodes on demand through the scheduler. This runs
  // after browser launch because the preroll has to be encoded in the codec capture will actually produce, and that choice reads the GPU capabilities the launch-time
  // capability probe caches.
  await generatePreroll(snapshotStreamSettings(CONFIG));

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
