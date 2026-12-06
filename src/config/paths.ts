/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * paths.ts: Centralized filesystem path resolution for PrismCast.
 */

import type { Config, Nullable } from "../types/index.ts";
import { LOG } from "../utils/logging/logger.ts";
import { SERVICE_ID } from "../identity.ts";
import { formatError } from "../utils/errors/errors.ts";
import fs from "node:fs";
import { getPlatform } from "../utils/platform.ts";
import os from "node:os";
import path from "node:path";

const { promises: fsPromises } = fs;

/* This module is the single source of truth for all filesystem paths used by PrismCast. All other modules import path getters from here instead of computing paths
 * independently. The data directory is resolved once at startup via initializeDataDir(), before config.json is loaded - this is necessary because the data directory
 * determines where config.json lives, creating a chicken-and-egg dependency that cannot be resolved through config.json itself.
 *
 * Resolution priority for the data directory (highest to lowest):
 *   1. CLI flag (--data-dir)
 *   2. Environment variable (PRISMCAST_DATA_DIR)
 *   3. Default (~/.prismcast)
 *
 * Chrome data directory and log file paths are stored in Config (settable via config.json, env var, or CLI flag) and resolved after config loading.
 */

/**
 * An environment variable read outside config.json, so it has no CONFIG_METADATA entry: its name, the sentence that describes it, and how the help text renders
 * the value in effect when it is unset.
 */
export interface BootstrapEnvVar {

  // How the help text renders the value in effect when the variable is unset.
  readonly defaultLabel: string;

  // The sentence the help text and the environment listing print for the variable.
  readonly description: string;

  // The variable's name.
  readonly name: string;
}

/* The environment variables this module reads that live outside config.json, each named once here and read through its descriptor. The data directory variable
 * names the directory config.json lives in, so it resolves before the file can be read, and the debug variable is the filter the entry point applies at startup.
 * The command-line help prints them from BOOTSTRAP_ENV_VARS, and the service generator carries them into an installed service's environment from the same list.
 */
export const DATA_DIR_VARIABLE: BootstrapEnvVar = {

  defaultLabel: "~/.prismcast",
  description: "Data directory path, which must be an absolute path.",
  name: "PRISMCAST_DATA_DIR"
};

const DEBUG_VARIABLE: BootstrapEnvVar = {

  defaultLabel: "(disabled)",
  description: "Debug category filter (e.g., 'tuning:hulu', 'recovery', '*,-streaming:segmenter').",
  name: "PRISMCAST_DEBUG"
};

export const BOOTSTRAP_ENV_VARS: readonly BootstrapEnvVar[] = [ DATA_DIR_VARIABLE, DEBUG_VARIABLE ];

// The resolved data directory, initialized once at startup. All path getters depend on this value.
let resolvedDataDir: string | undefined;

/**
 * Resolves the data directory an environment names: its PRISMCAST_DATA_DIR when set to a non-empty value, otherwise ~/.prismcast. Startup reads the process's
 * own environment through it, and a service rebuild reads the installed service's saved environment through it, so the default is written once.
 * @param env - The environment to read.
 * @returns The data directory the environment names.
 */
export function resolveDataDir(env: Readonly<Record<string, string | undefined>>): string {

  const envDataDir = env[DATA_DIR_VARIABLE.name];

  // An empty value names no directory, so it falls to the default as an unset variable does.
  if(envDataDir) {

    return envDataDir;
  }

  return path.join(os.homedir(), ".prismcast");
}

/**
 * Initializes the data directory from the CLI flag, environment variable, or default. Must be called at startup before any config loading or path resolution. May
 * be called a second time with a CLI flag to override the initial resolution.
 * @param cliDataDir - Optional data directory from the --data-dir CLI flag.
 */
export function initializeDataDir(cliDataDir?: string): void {

  if(cliDataDir) {

    // CLI flag is already validated by requireAbsolutePath() in index.ts.
    resolvedDataDir = cliDataDir;

    return;
  }

  const envDataDir = process.env[DATA_DIR_VARIABLE.name];

  // Only a directory the environment variable names is held to an absolute path. The default follows the home directory as the platform reports it.
  if(envDataDir && !path.isAbsolute(envDataDir)) {

    // eslint-disable-next-line no-console
    console.error("Error: " + DATA_DIR_VARIABLE.name + " must be an absolute path, got: " + envDataDir);

    process.exit(1);
  }

  resolvedDataDir = resolveDataDir(process.env);
}

/**
 * Returns the resolved data directory. Throws if called before initializeDataDir().
 * @returns The absolute path to the data directory.
 */
export function getDataDir(): string {

  if(!resolvedDataDir) {

    throw new Error("Data directory not initialized. Call initializeDataDir() first.");
  }

  return resolvedDataDir;
}

/**
 * Ensures the data directory exists, creating it if necessary. This should be called during application startup before any operations that depend on the data
 * directory, browser launch above all, because the directory holds the Chrome profile data (cookies, local storage, session state).
 */
export async function ensureDataDirectory(): Promise<void> {

  try {

    await fsPromises.mkdir(getDataDir(), { recursive: true });

    LOG.debug("browser:lifecycle", "Data directory ready: %s.", getDataDir());
  } catch(error) {

    LOG.error("Failed to create data directory %s: %s.", getDataDir(), formatError(error));

    throw error;
  }

  // Purge on-disk artifacts retired in earlier releases. The data directory is the right boundary for this work - it runs once per startup, after the directory
  // exists, before any subsequent step reads it. Future retirements add an entry to RETIRED_ARTIFACTS; neither purgeLegacyArtifacts nor this call site changes.
  await purgeLegacyArtifacts();
}

/* The retirement registry. Each entry documents one on-disk artifact that earlier PrismCast versions wrote and the current code no longer maintains, along with
 * the version that retired it and a short explanation of what replaced it. Adding a future retirement is one entry appended to the list - the loop in
 * purgeLegacyArtifacts picks it up automatically and the structured metadata becomes part of the codebase's history. The list is data, not logic: the "what"
 * and "why" of every retirement is captured here in one place rather than scattered across cleanup call sites.
 */
interface RetiredArtifact {

  // The filename inside the data directory (relative path, no leading slash).
  readonly filename: string;

  // The PrismCast version in which this artifact stopped being written. Informational; appears in the debug log on successful purge.
  readonly retiredIn: string;

  // One-sentence rationale for why this artifact is no longer needed. Informational; appears in the debug log on successful purge.
  readonly replacedBy: string;
}

const RETIRED_ARTIFACTS: readonly RetiredArtifact[] = [

  {

    filename: "chrome.pid",
    replacedBy: "OS process-table discovery in utils/processInspector",
    retiredIn: "1.10.3"
  }
];

/**
 * Removes every on-disk artifact in RETIRED_ARTIFACTS. Failures are non-fatal: a missing file is the steady-state expectation (fresh installs and any
 * post-first-run startup) and any other I/O error is logged but does not interrupt startup - the user's running configuration is not at risk from a leftover
 * artifact. The data-directory boundary in ensureDataDirectory is the natural caller: it runs once per startup, after the directory exists, before any
 * subsequent step reads it.
 */
async function purgeLegacyArtifacts(): Promise<void> {

  for(const artifact of RETIRED_ARTIFACTS) {

    const filePath = path.join(getDataDir(), artifact.filename);

    try {

      // eslint-disable-next-line no-await-in-loop
      await fsPromises.unlink(filePath);

      LOG.debug("browser:lifecycle", "Purged legacy artifact %s (retired in %s, replaced by %s).", filePath, artifact.retiredIn, artifact.replacedBy);
    } catch(error: unknown) {

      if((error as NodeJS.ErrnoException).code !== "ENOENT") {

        LOG.warn("Failed to remove legacy artifact %s: %s.", filePath, formatError(error));
      }
    }
  }
}

/**
 * Returns the path to the user configuration file.
 * @returns The absolute path to config.json inside the data directory.
 */
export function getConfigFilePath(): string {

  return path.join(getDataDir(), "config.json");
}

/**
 * Returns the path to the user channels file.
 * @returns The absolute path to channels.json inside the data directory.
 */
export function getChannelsFilePath(): string {

  return path.join(getDataDir(), "channels.json");
}

/**
 * Returns the path to the health state file.
 * @returns The absolute path to health.json inside the data directory.
 */
export function getHealthFilePath(): string {

  return path.join(getDataDir(), "health.json");
}

/**
 * Returns the path to the user profiles file.
 * @returns The absolute path to profiles.json inside the data directory.
 */
export function getProfilesFilePath(): string {

  return path.join(getDataDir(), "profiles.json");
}

/**
 * Returns the path to the persisted provider channel lineups file.
 * @returns The absolute path to provider-lineups.json inside the data directory.
 */
export function getProviderLineupsFilePath(): string {

  return path.join(getDataDir(), "provider-lineups.json");
}

/**
 * Returns the path to the HLS resume state file.
 * @returns The absolute path to hls-resume.json inside the data directory.
 */
export function getResumeFilePath(): string {

  return path.join(getDataDir(), "hls-resume.json");
}

/**
 * Returns the path to the server identity file. Used to detect duplicate PrismCast instances - the file is written immediately after the instance-guard claim
 * succeeds and is checked at the start of the next launch. Orphaned Chrome processes are discovered via the OS process table (utils/processInspector) using a
 * command-line signature, so no separate Chrome PID file is needed.
 * @returns The absolute path to prismcast.pid inside the data directory.
 */
export function getServerPidFilePath(): string {

  return path.join(getDataDir(), "prismcast.pid");
}

/**
 * Returns the path to the log the Windows upgrade helper appends its progress and the upgrade command's output to.
 * @returns The absolute path to upgrade.log inside the data directory.
 */
export function getUpgradeLogPath(): string {

  return path.join(getDataDir(), "upgrade.log");
}

/**
 * Returns the path to the log the Windows restart helper appends its progress to.
 * @returns The absolute path to restart.log inside the data directory.
 */
export function getRestartLogPath(): string {

  return path.join(getDataDir(), "restart.log");
}

/**
 * Returns the platform-specific path where the service file should be installed. macOS and Linux use well-known per-user locations (Library/LaunchAgents,
 * ~/.config/systemd/user); on Windows we co-locate the PowerShell launcher script with the rest of PrismCast's runtime state inside the data directory, since
 * Windows has no equivalent per-user service registry path. The launcher carries the runtime configuration (working dir, env vars, node and entry-point paths)
 * and is the single source of truth readInstalledService in service/generators.ts reads the installed paths and saved environment from.
 * @returns The absolute path to the service file location, or "" on unsupported platforms.
 */
export function getServiceFilePath(): string {

  const homeDir = os.homedir();

  switch(getPlatform()) {

    case "darwin": {

      return path.join(homeDir, "Library", "LaunchAgents", SERVICE_ID + ".plist");
    }

    case "linux": {

      return path.join(homeDir, ".config", "systemd", "user", "prismcast.service");
    }

    case "windows": {

      return path.join(getDataDir(), "prismcast-service.ps1");
    }

    default: {

      return "";
    }
  }
}

/**
 * Returns the directory containing the service file for the current platform. May need to be created before writing the service file.
 * @returns The absolute path to the service file directory.
 */
export function getServiceFileDirectory(): string {

  return path.dirname(getServiceFilePath());
}

/**
 * Checks whether a service file exists at the expected platform-specific location. Centralized here alongside the path resolver it depends on so a single module
 * owns both the "where" and "does it exist" questions for the service file.
 * @returns True if the service file exists.
 */
export function serviceFileExists(): boolean {

  return fs.existsSync(getServiceFilePath());
}

/**
 * Returns the Chrome user data directory. When config.paths.chromeDataDir is set, that absolute path is used directly. Otherwise, the directory is chromedata
 * inside the data directory.
 * @param config - The application configuration.
 * @returns The absolute path to the Chrome data directory.
 */
export function getChromeDataDir(config: Config): string {

  return config.paths.chromeDataDir ?? path.join(getDataDir(), "chromedata");
}

/**
 * Returns the default log file path inside the data directory. The configured path's fallback and the startup path both resolve to this expression, so the
 * default location is written once.
 * @returns The absolute path to the default log file.
 */
export function getDefaultLogFilePath(): string {

  return path.join(getDataDir(), "prismcast.log");
}

/**
 * Returns the log file path. When config.paths.logFile is set, that absolute path is used directly. Otherwise, the default location inside the data directory is used.
 * @param config - The application configuration.
 * @returns The absolute path to the log file.
 */
export function getLogFilePath(config: Config): string {

  return config.paths.logFile ?? getDefaultLogFilePath();
}

/**
 * Returns the best-known log file path before the configuration file has been read, in the precedence the configuration merge itself applies: the command line
 * over the environment over the default. A relocation that lives only in config.json is unknowable here, because the file naming it is the one that has not
 * been read, so a caller writing at this point writes to the default for an operator who moved the log that way.
 * @param cliLogFile - The --log-file value, when the command line supplied one.
 * @param envLogFile - What the environment contributes, already parsed by the configuration layer that owns the variable's name: an absolute path, or null
 * for a variable set to an empty value, or undefined when it contributes nothing.
 * @returns The absolute path to the log file the process would use knowing only the command line and the environment.
 */
export function getStartupLogFilePath(cliLogFile: Nullable<string> | undefined, envLogFile: Nullable<string> | undefined): string {

  return cliLogFile ?? envLogFile ?? getDefaultLogFilePath();
}

/**
 * Returns the value of the PRISMCAST_DEBUG environment variable, if set. Centralizing this read keeps the index-signature access on process.env in one place and
 * gives tests a single place to stub.
 * @returns The PRISMCAST_DEBUG value, or undefined when unset.
 */
export function getDebugEnv(): string | undefined {

  return process.env[DEBUG_VARIABLE.name];
}
