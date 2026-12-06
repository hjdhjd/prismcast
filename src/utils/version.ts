/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * version.ts: Version checking and update notification utilities.
 */

import { TimerRegistry, systemClock } from "homebridge-plugin-utils";
import type { Clock } from "homebridge-plugin-utils";
import { LOG } from "./logging/logger.ts";
import type { Nullable } from "../types/index.ts";
import { formatError } from "./errors/errors.ts";
import packageJson from "../../package.json" with { type: "json" };
import { tellObserver } from "./observer.ts";
import { timeoutSignal } from "./waits/delay.ts";

// Package name for npm registry lookups.
const NPM_PACKAGE_NAME = "prismcast";

/**
 * Gets the current package version from package.json. Resolved at module load via the JSON import attribute, so the value is structurally guaranteed and the
 * lookup is a constant-time field read.
 * @returns The current version string (e.g., "1.0.7").
 */
export function getPackageVersion(): string {

  return packageJson.version;
}

// GitHub raw URL for fetching changelog.
const CHANGELOG_URL = "https://raw.githubusercontent.com/hjdhjd/prismcast/main/Changelog.md";

// How often to check for updates (2 hours in milliseconds).
const UPDATE_CHECK_INTERVAL = 2 * 60 * 60 * 1000;

// The registry key the periodic check is armed under.
const UPDATE_TIMER_KEY = "check";

// Minimum interval between consecutive checkForUpdates() calls. Multiple invocations within this window collapse into a single check, so a caller that
// invokes startUpdateChecking() (or checkForUpdates() directly) more than once in quick succession does not fire duplicate network requests. Bypassed
// when the caller passes force=true.
const UPDATE_CHECK_DEBOUNCE = 60 * 1000;

// Cached version information.
let cachedLatestVersion: Nullable<string> = null;
let cachedChangelog: Nullable<string> = null;

/* The monotonic reading of versionClock at the last check, which the debounce measures from, or null while no check has run on the clock versionClock holds, so the
 * debounce applies only once one has. A reading of one clock means nothing on another, so it returns to null wherever versionClock changes, at a start and at a stop.
 */
let lastCheckTime: Nullable<number> = null;

// The clock whose monotonic reading the debounce reads and on which the fetch bounds arm, taken at the start and reset at the stop, so a check that begins under one
// run never mixes two clocks. The registry below exists only while checking runs, so the binding is also the statement of whether it is running.
let versionClock: Clock = systemClock;
let updateTimers: Nullable<TimerRegistry> = null;

// The update check's observer, injected by the composition root (app.ts) through setUpdateCheckObserver(), so this module stays free of what its consumers do
// with a result. Null until wired.
let updateCheckObserver: Nullable<() => void> = null;

/**
 * Registers the observer invoked each time an update check records the latest release, once getVersionInfo answers from it, whether the check was the periodic
 * one or a person's. A check that found no release, or that the debounce skipped, calls it never. The contract is fire-and-forget: a synchronous throw is
 * contained and logged, so it cannot fail the check.
 * @param observer - Function to call after each recorded result.
 */
export function setUpdateCheckObserver(observer: () => void): void {

  updateCheckObserver = observer;
}

/**
 * Normalizes a version string by stripping the leading 'v' prefix if present.
 * @param version - Version string (e.g., "v1.0.7" or "1.0.7").
 * @returns Normalized version without 'v' prefix (e.g., "1.0.7").
 */
export function normalizeVersion(version: string): string {

  return version.replace(/^v/, "");
}

/**
 * Compares two semver version strings. Returns true if version a is less than version b. Assumes versions are already normalized (no 'v' prefix).
 * @param a - First version string (e.g., "1.0.7").
 * @param b - Second version string (e.g., "1.0.8").
 * @returns True if a < b.
 */
export function isVersionLessThan(a: string, b: string): boolean {

  const partsA = a.split(".").map(Number);
  const partsB = b.split(".").map(Number);

  for(let i = 0; i < Math.max(partsA.length, partsB.length); i++) {

    const numA = partsA[i] ?? 0;
    const numB = partsB[i] ?? 0;

    if(numA < numB) {

      return true;
    }

    if(numA > numB) {

      return false;
    }
  }

  return false;
}

/**
 * Performs a timed fetch bounded by the project's one reason-carrying interrupt source. timeoutSignal owns its timer's whole lifecycle - it arms the bound on
 * the clock it is handed and disposes the handle when the caller cancels - and carries the libuv rationale for that ownership in its own comment. Cancelling in
 * `finally` is what disposes the handle while the event loop is still healthy. The behavior of the public callers is unchanged: a null return still means
 * "treat the response as unavailable", whether the cause was a network error, a non-2xx response, or a lapse of the bound.
 *
 * @param url - The URL to fetch.
 * @param timeoutMs - The hard timeout in milliseconds.
 * @param failureLogTemplate - The LOG.debug template for failures...the formatError(error) string is interpolated via the standard %s placeholder.
 * @returns The Response on a 2xx outcome, null otherwise.
 */
async function fetchWithTimeout(url: string, timeoutMs: number, failureLogTemplate: string): Promise<Nullable<Response>> {

  const bound = timeoutSignal(timeoutMs, { clock: versionClock });

  try {

    const response = await fetch(url, { signal: bound.signal });

    return response.ok ? response : null;
  } catch(error) {

    LOG.debug("config:general", failureLogTemplate, formatError(error));

    return null;
  } finally {

    bound.cancel();
  }
}

/**
 * Fetches the latest version from the npm registry.
 * @returns The latest version string, or null if the fetch failed.
 */
export async function fetchLatestVersion(): Promise<Nullable<string>> {

  // Cap the npm registry lookup at a five-second (5000 ms) hard timeout so a slow or unreachable registry cannot stall the update-check path.
  const response = await fetchWithTimeout("https://registry.npmjs.org/" + NPM_PACKAGE_NAME, 5000, "Failed to fetch latest version from npm: %s.");

  if(!response) {

    return null;
  }

  try {

    const data = await response.json() as { "dist-tags"?: { latest?: string } };
    const latest = data["dist-tags"]?.latest;

    return latest ? normalizeVersion(latest) : null;
  } catch(error) {

    LOG.debug("config:general", "Failed to parse latest version response from npm: %s.", formatError(error));

    return null;
  }
}

/**
 * Fetches the changelog from GitHub.
 * @returns The full changelog content, or null if the fetch failed.
 */
async function fetchChangelogContent(): Promise<Nullable<string>> {

  // Cap the changelog fetch at a five-second (5000 ms) hard timeout so a slow or unreachable GitHub host cannot stall the update-check path.
  const response = await fetchWithTimeout(CHANGELOG_URL, 5000, "Failed to fetch changelog from GitHub: %s.");

  if(!response) {

    return null;
  }

  try {

    return await response.text();
  } catch(error) {

    LOG.debug("config:general", "Failed to read changelog response from GitHub: %s.", formatError(error));

    return null;
  }
}

/**
 * Extracts the changelog entry for a specific version. Assumes version is already normalized (no 'v' prefix).
 * @param changelog - The full changelog content.
 * @param version - The version to extract (e.g., "1.0.8").
 * @returns The changelog entry for the version, or null if not found.
 */
function extractVersionChangelog(changelog: string, version: string): Nullable<string> {

  // Match the version header and capture everything until the next version header or end of file. The changelog format is "## 1.0.8 (date)". The end-of-string
  // sentinel uses (?![^]) instead of $ because the m flag makes $ match end-of-line, which would stop the non-greedy *? at the first line.
  const pattern = new RegExp("^## " + version.replaceAll(".", "\\.") + "\\s+\\([^)]+\\)\\s*\\n([\\s\\S]*?)(?=^## \\d|(?![^]))", "m");
  const match = changelog.match(pattern);

  if(!match) {

    return null;
  }

  // Clean up the entry: trim whitespace and remove leading/trailing blank lines.
  return match[1]?.trim() ?? null;
}

/**
 * Checks for updates and caches the results.
 * @param currentVersion - The currently running version.
 * @param force - If true, bypasses the debounce check.
 */
export async function checkForUpdates(currentVersion: string, force = false): Promise<void> {

  const now = versionClock.monotonic();

  // Skip when a check fired within the debounce window so duplicate startup paths collapse to one network request, unless force=true bypasses the guard.
  if(!force && (lastCheckTime !== null) && ((now - lastCheckTime) < UPDATE_CHECK_DEBOUNCE)) {

    return;
  }

  lastCheckTime = now;

  const current = normalizeVersion(currentVersion);
  const latest = await fetchLatestVersion();

  if(!latest) {

    return;
  }

  const previousLatest = cachedLatestVersion;

  cachedLatestVersion = latest;

  // Determine if this is a newly detected update (version changed since last check).
  const isNewUpdate = (previousLatest !== latest) && isVersionLessThan(current, latest);

  // Log if there's a newer version available.
  if(isNewUpdate) {

    LOG.info("Update available: v%s (current: v%s).", latest, current);
  }

  tellObserver("update check", updateCheckObserver);

  // Fetch changelog if we haven't yet, or refresh it when a new update is detected to ensure the new version's changelog is available.
  if(!cachedChangelog || isNewUpdate) {

    const changelog = await fetchChangelogContent();

    if(changelog) {

      cachedChangelog = changelog;
    }
  }
}

/**
 * The update state for a running version: the newest release the update check has recorded, and whether that release is ahead of what is running. latestVersion
 * is null until a check completes successfully, so consumers read the availability flag alongside the version rather than inferring one from the other.
 */
export interface VersionInfo {

  latestVersion: Nullable<string>;
  updateAvailable: boolean;
}

/**
 * Gets the cached latest version information.
 * @param currentVersion - The currently running version.
 * @returns Object with latest version and whether an update is available.
 */
export function getVersionInfo(currentVersion: string): VersionInfo {

  const current = normalizeVersion(currentVersion);
  const latest = cachedLatestVersion;

  return {

    latestVersion: latest,
    updateAvailable: (latest !== null) && isVersionLessThan(current, latest)
  };
}

/**
 * Parses a changelog entry into an array of items.
 * @param entry - The raw changelog entry text.
 * @returns Array of changelog items (bullet points), or null if no items found.
 */
function parseChangelogItems(entry: string): Nullable<string[]> {

  const lines = entry.split("\n").filter((line) => line.trim().startsWith("*"));
  const items = lines.map((line) => line.replace(/^\s*\*\s*/, ""));

  return items.length > 0 ? items : null;
}

/**
 * Gets the changelog items for a specific version as an array of strings. Uses a two-phase lookup: first checks the cache, then fetches fresh data if the
 * version isn't found. This handles both cold cache (no data yet) and stale cache (new version not in cached data) scenarios.
 * @param version - The version to get changelog items for.
 * @returns Array of changelog items (bullet points), or null if unavailable.
 */
export async function getChangelogItems(version: string): Promise<Nullable<string[]>> {

  const normalized = normalizeVersion(version);

  // Phase 1: Try to find version in cached changelog (fast path).
  if(cachedChangelog) {

    const entry = extractVersionChangelog(cachedChangelog, normalized);

    if(entry) {

      return parseChangelogItems(entry);
    }
  }

  // Phase 2: Version not in cache (or no cache). Fetch fresh changelog and try again.
  const changelog = await fetchChangelogContent();

  if(!changelog) {

    return null;
  }

  cachedChangelog = changelog;

  const entry = extractVersionChangelog(cachedChangelog, normalized);

  if(!entry) {

    return null;
  }

  return parseChangelogItems(entry);
}

/**
 * Starts periodic update checking. A start that finds no checker running takes the clock the debounce reads and the periodic check and every fetch bound arm on,
 * with no check read on it yet, so its own immediate check runs.
 * @param currentVersion - The currently running version.
 * @param clock - The clock the checker runs on; defaults to the system clock.
 */
export function startUpdateChecking(currentVersion: string, clock: Clock = systemClock): void {

  const current = normalizeVersion(currentVersion);

  /* A checker that is already running keeps the clock and the interval it started with, and still fires the immediate check every call makes, which
   * UPDATE_CHECK_DEBOUNCE collapses when the calls arrive close together.
   */
  if(updateTimers) {

    void checkForUpdates(current);

    return;
  }

  versionClock = clock;
  lastCheckTime = null;
  updateTimers = new TimerRegistry({ clock });

  // Do an initial check.
  void checkForUpdates(current);

  updateTimers.setInterval(UPDATE_TIMER_KEY, () => {

    void checkForUpdates(current);
  }, UPDATE_CHECK_INTERVAL);
}

/**
 * Stops periodic update checking. Disposing the registry drains the periodic check, and the clock returns to the system's with no check read on it, so a later
 * start decides it afresh.
 */
export function stopUpdateChecking(): void {

  updateTimers?.dispose();
  updateTimers = null;
  versionClock = systemClock;
  lastCheckTime = null;
}
