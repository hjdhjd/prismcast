/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * platform.ts: Platform detection and service-related utilities for PrismCast.
 */

import { LOG } from "./logging/logger.ts";
import type { Nullable } from "../types/index.ts";
import fs from "node:fs";
import { isCategoryEnabled } from "./logging/debugFilter.ts";
import os from "node:os";
import path from "node:path";
import url from "node:url";

/* These utilities provide platform detection and service-related functionality. The isRunningAsService() function checks for an environment variable set by the
 * service definition, allowing the application to adapt its restart behavior based on whether it's managed by a service manager or running standalone. The
 * machine's load average is read here too, through the platform check that tells a machine with one from Windows, for the capture warnings that log it. The
 * environment an upgrade command starts with is composed here as well, beside the Node executable's path, because each answers a question about the running Node.
 */

// getPlatform() maps every recognized process.platform value to one of this union's members: "darwin" and "win32" map explicitly, and everything else (Linux,
// the BSDs, and any other Unix) collapses into "linux", so there is no separate BSD or "other" branch to represent here.
export type Platform = "darwin" | "linux" | "windows";

export type ServiceManager = "launchd" | "systemd" | "windows-scheduler";

// Environment variable name used to detect container mode.
const CONTAINER_ENV_VAR = "PRISMCAST_CONTAINER";

// Environment variable name used to detect service mode.
const SERVICE_ENV_VAR = "PRISMCAST_SERVICE";

/**
 * Returns the current platform as a normalized string.
 * @returns The platform: "darwin" for macOS, "linux" for Linux, "windows" for Windows.
 */
export function getPlatform(): Platform {

  switch(process.platform) {

    case "darwin": {

      return "darwin";
    }

    case "win32": {

      return "windows";
    }

    default: {

      return "linux";
    }
  }
}

/**
 * Returns the machine's one-minute load average, rounded to two decimals, for a diagnostic line to carry beside a glitch. Windows has no load average, and Node
 * answers zeros there, so it reads as null rather than as an idle machine.
 * @returns The one-minute load average, or null on Windows.
 */
export function getOneMinuteLoad(): Nullable<number> {

  if(getPlatform() === "windows") {

    return null;
  }

  return Math.round((os.loadavg()[0] ?? 0) * 100) / 100;
}

/**
 * Logs the machine's one-minute load beside a capture warning, at debug under streaming:capture, so a glitch in the log can be read against how busy the
 * machine was when it happened. Each capture warning that a loaded machine can cause calls this right after its own line: the capture session's audio input
 * gap, and the segmenter's audio-video timestamp spread at its episode's opening. Nothing is read while the category is off, and nothing is written on a
 * platform with no load average.
 */
export function logCaptureLoad(): void {

  if(!isCategoryEnabled("streaming:capture")) {

    return;
  }

  const load = getOneMinuteLoad();

  if(load !== null) {

    LOG.debug("streaming:capture", "Machine load at this warning: %s (one-minute average).", load.toFixed(2));
  }
}

/**
 * Returns the appropriate service manager for the current platform.
 * @returns The service manager for the current platform. Every member of the Platform union maps to a concrete service manager, so the trailing null is
 * unreachable unless the union gains a member without a corresponding case; it is retained to satisfy the Nullable return type.
 */
export function getServiceManager(): Nullable<ServiceManager> {

  switch(getPlatform()) {

    case "darwin": {

      return "launchd";
    }

    case "linux": {

      return "systemd";
    }

    case "windows": {

      return "windows-scheduler";
    }

    default: {

      return null;
    }
  }
}

/**
 * Checks whether PrismCast is running as a managed service. This is determined by the presence of the PRISMCAST_SERVICE environment variable, which is set in the
 * service definition file. This allows the application to adapt its restart behavior - when running as a service, exiting lets the service layer start it
 * again, but when running standalone, the user must restart manually.
 * @returns True if running as a managed service, false otherwise.
 */
export function isRunningAsService(): boolean {

  return process.env[SERVICE_ENV_VAR] === "1";
}

/**
 * Checks whether PrismCast is running inside a Docker container. Two-tier detection: the explicit PRISMCAST_CONTAINER environment variable set in our Dockerfile is
 * the primary signal; the /.dockerenv marker file (created by Docker in every container) is the backup for custom images that omit the environment variable.
 * @returns True if running inside a container, false otherwise.
 */
export function isRunningInContainer(): boolean {

  if(process.env[CONTAINER_ENV_VAR] === "1") {

    return true;
  }

  // Backup: Docker creates /.dockerenv in every container. This catches custom images that don't set PRISMCAST_CONTAINER.
  try {

    return fs.existsSync("/.dockerenv");
  } catch {

    return false;
  }
}

/**
 * Returns the full path to the Node.js executable. This is needed for service files which require absolute paths since the service environment may not have PATH set.
 * We prefer symlink paths (e.g., /opt/homebrew/bin/node) over resolved paths (e.g., /opt/homebrew/Cellar/node/25.4.0/bin/node) so that Homebrew and similar package
 * managers can upgrade Node without breaking the service.
 * @returns The absolute path to the node binary, preferring symlinks when available.
 */
export function getNodeExecutablePath(): string {

  const resolvedPath = process.execPath;

  // Common symlink locations for Node.js on various platforms.
  const symlinkPaths = [
    "/opt/homebrew/bin/node",
    "/usr/local/bin/node",
    "/usr/bin/node",
    "/home/linuxbrew/.linuxbrew/bin/node"
  ];

  // Check if any of the common symlink paths resolve to the same executable.
  for(const symlinkPath of symlinkPaths) {

    try {

      const resolved = fs.realpathSync(symlinkPath);

      if(resolved === resolvedPath) {

        return symlinkPath;
      }
    } catch {

      // Symlink doesn't exist or can't be resolved; try next.
    }
  }

  // No symlink found; fall back to the resolved path.
  return resolvedPath;
}

/**
 * Returns the environment for a command that must find the running Node's own npm: the input's variables, with the folder of the running Node first on the PATH.
 * A service keeps the PATH it was installed with, and under a version manager that PATH can name another Node's folder, where npm reports and installs into
 * that Node's global prefix. Composing the PATH as each command starts follows whichever Node is running and writes nothing anywhere, so no stale folder builds
 * up across Node changes. A later entry spelled exactly as the folder is dropped, and every other entry and variable is the input's. Windows names the
 * variable Path, so the one key named PATH in any letter case is read and rewritten in place, leaving the child no second key that differs from it only in
 * case, and an environment with no such key gains PATH holding the folder alone.
 * @param options - The environment and the Node executable to compose from.
 * @param options.env - The environment to compose from, this process's unless a caller states one. It is read and never changed.
 * @param options.execPath - The Node executable whose folder leads the PATH, the running Node's unless a caller states one.
 * @returns A new environment record.
 */
export function getNodeFirstEnvironment({ env = process.env, execPath = process.execPath }: { readonly env?: NodeJS.ProcessEnv;
  readonly execPath?: string; } = {}): NodeJS.ProcessEnv {

  const folder = path.dirname(execPath);
  const key = Object.keys(env).find((name) => name.toUpperCase() === "PATH") ?? "PATH";
  const value = env[key] ?? "";
  const later = (value === "") ? [] : value.split(path.delimiter).filter((entry) => entry !== folder);

  return { ...env, [key]: [ folder, ...later ].join(path.delimiter) };
}

// A Homebrew Cellar path, <prefix>/Cellar/<formula>/<version>/<rest>, with the parts its opt form <prefix>/opt/<formula>/<rest> keeps named.
const HOMEBREW_CELLAR_PATH = /^(?<prefix>.*)\/Cellar\/(?<formula>[^/]+)\/[^/]+(?<rest>\/.+)$/;

/**
 * Returns a Homebrew Cellar path in its stable opt form when that form names the same file. Homebrew installs each version of a formula in its own Cellar
 * folder and links <prefix>/opt/<formula> to the version installed, so the opt form outlives an upgrade that moves the Cellar path and removes the folder of
 * the version it upgraded from. The input and the opt form are each resolved before they are compared, because the prefix itself may sit behind a link, and
 * a link to another version, a missing link or a path outside a Cellar leaves the input unchanged.
 * @param filePath - The absolute path to map.
 * @returns The opt form of the path when it resolves to the same file as the path, otherwise the path unchanged.
 */
export function preferHomebrewOptPath(filePath: string): string {

  const optPath = filePath.replace(HOMEBREW_CELLAR_PATH, "$<prefix>/opt/$<formula>$<rest>");

  // A path outside a Cellar matches nothing and comes back unchanged.
  if(optPath === filePath) {

    return filePath;
  }

  try {

    return (fs.realpathSync(optPath) === fs.realpathSync(filePath)) ? optPath : filePath;
  } catch {

    // A path that cannot be resolved leaves the opt form unproven, so the input stands.
    return filePath;
  }
}

/**
 * Returns the full path to PrismCast's entry point (dist/index.js). This is needed for service files which require absolute paths. A Homebrew install answers in
 * the opt form preferHomebrewOptPath gives, so a service file records a path that every later Homebrew upgrade keeps.
 * @returns The absolute path to the PrismCast entry point.
 */
export function getPrismCastEntryPoint(): string {

  // Use import.meta.url to get the current file's path, then resolve to the entry point. This works regardless of how PrismCast was installed (npx, global, local).
  // At runtime, this file is dist/utils/platform.js, so we go up two levels to dist/, then add index.js.
  const currentFile = url.fileURLToPath(import.meta.url);
  const utilsDir = path.dirname(currentFile);
  const distDir = path.dirname(utilsDir);

  return preferHomebrewOptPath(path.join(distDir, "index.js"));
}

/**
 * Returns the working directory for PrismCast. This is the parent of the dist directory.
 * @returns The absolute path to the PrismCast working directory.
 */
export function getPrismCastWorkingDirectory(): string {

  const entryPoint = getPrismCastEntryPoint();

  return path.dirname(path.dirname(entryPoint));
}
