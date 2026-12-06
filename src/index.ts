/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.ts: Entry point for PrismCast.
 */

// The explicit-resource-management globals (AsyncDisposableStack, DisposableStack, SuppressedError) ship with Node 24, while our supported floor is Node 22. This
// side-effect import installs spec-shaped constructors on runtimes that lack them and leaves newer runtimes untouched, so every construction site in the process -
// the background-services stack in app.ts and the resource stacks in the stream setup path - reads a global that exists. It must be the first import here, before
// any module that constructs one evaluates, and every launch path (the bin wrapper, the Docker entrypoint, the platform services) funnels through this file.
import "homebridge-plugin-utils/polyfills";
import { LOG, formatError, getPackageVersion, initDebugFilter, isGracefulShutdown, isSessionClosedError, setDebugLogging } from "./utils/index.ts";
import { getDebugEnv, getStartupLogFilePath, initializeDataDir } from "./config/paths.ts";
import { handleStartupFailure, startServer } from "./app.ts";
import { renderEnvironmentVariables, renderUsage } from "./cliHelp.ts";
import { flushLogBufferSync } from "./utils/logging/fileLogger.ts";
import { getEnvOverrideValue } from "./config/settings/userConfig.ts";
import { handleServiceCommand } from "./service/index.ts";
import { handleUpgradeCommand } from "./upgrade/index.ts";
import { killStaleChrome } from "./browser/chrome/chromeProcesses.ts";
import path from "node:path";
import { releaseInstanceSlot } from "./instanceSlot.ts";

/* These handlers catch unhandled promise rejections and uncaught exceptions to prevent the process from crashing. For a livestreaming server, process stability is
 * critical - a single unhandled error should not terminate all active streams. The handlers log the error and allow the process to continue. Individual stream
 * failures are handled by circuit breakers, and actual browser crashes are handled by the browser's disconnected event.
 */

process.on("unhandledRejection", (reason: unknown): void => {

  // During graceful shutdown, Chrome is killed while in-flight CDP calls may still be pending. Suppress the resulting rejections from a closed session, target or
  // frame, read as isSessionClosedError reads them.
  if(isGracefulShutdown() && isSessionClosedError(reason)) {

    return;
  }

  LOG.error("Unhandled promise rejection: %s.", formatError(reason));
});

process.on("uncaughtException", (error: Error): void => {

  LOG.error("Uncaught exception: %s.", formatError(error));
});

/* The entry point supports basic command-line arguments for common operations like changing the port, showing help, and displaying the version.
 */

/**
 * Result of parsing command-line arguments. CLI flags have the highest priority in the configuration merge order.
 */
export interface ParsedArgs {

  chromeDataDir?: string;
  consoleLogging: boolean;
  dataDir?: string;
  debugLogging: boolean;
  logFile?: string;
  port?: number;
}

/**
 * Validates that a path argument is absolute. Prints an error and exits if relative.
 * @param flag - The CLI flag name for the error message.
 * @param value - The path value to validate.
 */
function requireAbsolutePath(flag: string, value: string): void {

  // Guard against a missing value when the flag is the last argument. The caller defaults a missing `args[++i]` to an empty string via `?? ""` before calling
  // this function, so checking for falsy here catches that empty-string case.
  if(!value) {

    // eslint-disable-next-line no-console
    console.error("Error: " + flag + " requires a path argument.");

    process.exit(1);
  }

  if(!path.isAbsolute(value)) {

    // eslint-disable-next-line no-console
    console.error("Error: " + flag + " requires an absolute path, got: " + value);

    process.exit(1);
  }
}

/**
 * Parses command-line arguments into a structured result. Values are stored in ParsedArgs rather than written directly to CONFIG, so that the configuration merge
 * system can apply CLI overrides at the correct priority level (CLI > env > config.json > defaults).
 * @returns Parsed argument flags and values.
 */
function parseArgs(): ParsedArgs {

  const args = process.argv.slice(2);
  let chromeDataDir: string | undefined;
  let consoleLogging = false;
  let dataDir: string | undefined;
  let debugLogging = false;
  let logFile: string | undefined;
  let port: number | undefined;

  for(let i = 0; i < args.length; i++) {

    const arg = args[i];

    if((arg === "-c") || (arg === "--console")) {

      consoleLogging = true;
    }

    if((arg === "-d") || (arg === "--debug")) {

      debugLogging = true;
    }

    if((arg === "-h") || (arg === "--help")) {

      // eslint-disable-next-line no-console
      console.log(renderUsage());

      process.exit(0);
    }

    if((arg === "-p") || (arg === "--port")) {

      const parsed = parseInt(args[++i] ?? "");

      if(!Number.isNaN(parsed)) {

        port = parsed;
      }
    }

    if(arg === "--data-dir") {

      dataDir = args[++i] ?? "";

      requireAbsolutePath("--data-dir", dataDir);
    }

    if(arg === "--chrome-data-dir") {

      chromeDataDir = args[++i] ?? "";

      requireAbsolutePath("--chrome-data-dir", chromeDataDir);
    }

    if(arg === "--log-file") {

      logFile = args[++i] ?? "";

      requireAbsolutePath("--log-file", logFile);
    }

    if((arg === "-v") || (arg === "--version")) {

      // eslint-disable-next-line no-console
      console.log("PrismCast v" + getPackageVersion());

      process.exit(0);
    }
  }

  return { chromeDataDir, consoleLogging, dataDir, debugLogging, logFile, port };
}

/* Check for subcommands before parsing flags. Subcommands are handled separately and exit after completion.
 */

const rawArgs = process.argv.slice(2);
const subcommand = rawArgs[0];

// Initialize the data directory early so that all code paths (server and service subcommands) can resolve paths. For service subcommands, only the env var and
// default are available since --data-dir is a server flag. For the server path, parseArgs() may override this with a CLI flag.
initializeDataDir();

// Handle the 'service' subcommand for managing PrismCast as a system service.
if(subcommand === "service") {

  handleServiceCommand(rawArgs.slice(1)).then((exitCode) => {

    process.exit(exitCode);
  }).catch((error: unknown) => {

    // eslint-disable-next-line no-console
    console.error("Service command failed: " + formatError(error));

    process.exit(1);
  });
} else if(subcommand === "upgrade") {

  // Handle the 'upgrade' subcommand for self-upgrading PrismCast.
  handleUpgradeCommand(rawArgs.slice(1)).then((exitCode) => {

    process.exit(exitCode);
  }).catch((error: unknown) => {

    // eslint-disable-next-line no-console
    console.error("Upgrade command failed: " + formatError(error));

    process.exit(1);
  });
} else if(rawArgs.includes("--list-env")) {

  // Handle --list-env at the top level (like the service subcommand) to avoid starting the server.
  // eslint-disable-next-line no-console
  console.log(renderEnvironmentVariables());

  process.exit(0);
} else {

  /* The main entry point parses command-line arguments, starts the server, and handles any fatal errors that occur during initialization. If startup fails, we exit
   * with a non-zero code to signal the failure to process managers.
   */

  const parsedArgs = parseArgs();

  // Re-initialize the data directory with the CLI flag if provided. The initial initializeDataDir() call above used only the env var / default, but the CLI
  // --data-dir flag takes precedence over both.
  if(parsedArgs.dataDir) {

    initializeDataDir(parsedArgs.dataDir);
  }

  // Enable debug logging before starting the server so debug messages during startup are captured. The PRISMCAST_DEBUG environment variable takes precedence over
  // the --debug CLI flag, allowing fine-grained category selection.
  const debugEnv = getDebugEnv();

  if(debugEnv) {

    initDebugFilter(debugEnv);
  } else if(parsedArgs.debugLogging) {

    setDebugLogging(true);
  }

  // The environment's contribution to the log path, read once here for the exit handler below. The path arm of the environment parser yields a string or null
  // and never another type, so anything else is the absence of an override.
  const override = getEnvOverrideValue("paths.logFile");
  const envLogFile = (typeof override === "string") ? override : null;

  /* Safety net for server exit paths. When the process exits - whether via process.exit(1) from a fatal startup error, an unrecoverable exception, or any other
   * termination - we ensure Chrome processes are cleaned up and buffered log entries are flushed to disk. Without this, fatal exits during startup (e.g., capture
   * probe timeout) silently orphan Chrome processes and lose diagnostic messages that are still in the file logger's write buffer.
   *
   * The 'exit' event runs synchronously, so only synchronous operations are safe here. killStaleChrome() uses process.kill() for signaling and Atomics.wait()
   * for polling, and flushLogBufferSync() writes directly to the filesystem. The graceful path is the exit sequence, which the signal handlers (SIGBREAK,
   * SIGHUP, SIGINT and SIGTERM) and a scheduled restart or upgrade exit each run, and which handles cleanup through the async browser close and file logger
   * drain - this handler is a fallback for paths that bypass it.
   *
   * This is registered only in the server branch - not for service subcommands like `prismcast service status`. Running killStaleChrome() from a service
   * subcommand would kill Chrome belonging to the running PrismCast server instance.
   *
   * An exit before the file logger initialized lands the startup lines it buffered at the command line's log file, else the environment's, else the data
   * directory's default; console mode passes no path at all, because its lines go straight to the console and never enter the buffer.
   */
  process.on("exit", (): void => {

    // Flush logs first - this is the critical operation. The error messages from a failed startup are sitting in the write buffer and must reach disk before the
    // process terminates. Chrome will die when its pipes break since the parent is exiting; killing it explicitly is belt-and-suspenders.
    flushLogBufferSync(parsedArgs.consoleLogging ? undefined : getStartupLogFilePath(parsedArgs.logFile, envLogFile));

    try {

      releaseInstanceSlot();

      // killStaleChrome is safe to call unconditionally: its ownership filter (parent-pid match or parent-pid dead) leaves alone Chrome belonging to another
      // live PrismCast instance, and its holder test keeps that Chrome's profile lock files, so a rejected-duplicate startup's exit neither signals the
      // legitimate holder's Chrome nor removes its lock files.
      killStaleChrome();
    } catch {

      // Best-effort process cleanup. If signaling fails for any reason, the process is exiting anyway.
    }
  });

  // A startup failure ends through handleStartupFailure, which leaves the exit to a shutdown that has begun and otherwise exits with a failure code.
  startServer(parsedArgs).catch(handleStartupFailure);
}
