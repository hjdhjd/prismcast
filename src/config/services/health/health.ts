/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.ts: The health store's snapshot and its change subscription, and the verbs of Chrome's version record.
 */

import type { SignInStateEntry, SourceOutcome } from "./healthRecords.ts";
import { chromeVersion, flushHealthState, healthClock, healthEmitter, pruneExpiredEntries, setChromeVersion, signInStates, siteStates,
  sourceHealth } from "./healthFile.ts";
import type { ChromeVersionRecord } from "./health.shared.ts";
import type { HealthEvent } from "./healthFile.ts";
import { LOG } from "../../../utils/index.ts";
import type { Nullable } from "../../../types/index.ts";
import { copySignInState } from "./healthRecords.ts";

/* Chrome's version - the version the last launch reported, with the last upgrade a launch saw: the version kept before it and when. Chrome upgrades itself and can change
 * whenever PrismCast starts it, so each launch notes its version here and the record outlives a restart, which is what lets a later launch know an upgrade happened. No
 * TTL applies, since a version stands until a launch reports another, and a launch reporting the kept version changes nothing.
 *
 * Downgrade note: an older binary writing a v9 health file emits only the maps it knows, so it drops the record, and the next upgrade's first launch keeps its version
 * with no upgrade, as a first launch does.
 */

/**
 * Snapshot of current health state for SSE initial payload.
 */
export interface HealthSnapshot {

  // Each sign-in record's state, keyed by its id.
  signIns: Record<string, SignInStateEntry>;

  // Each site's state, keyed by its registrable domain.
  sites: Record<string, SignInStateEntry>;

  // Each source's newest result.
  sources: Record<string, { at: number; outcome: SourceOutcome }>;
}

/**
 * Notes the version of the Chrome a launch brought up against the one health.json keeps. The kept version changes nothing and writes nothing. With none kept,
 * as at the first launch after an install, the launch keeps its version with no upgrade and logs nothing, having nothing to compare. Any other version
 * replaces the kept one with the upgrade from it, stamped on the store's clock, and one line logs the kept version and the new one. The record reaches
 * health.json with the debounce, and emits no health event.
 * @param version - The version the launch reported.
 */
export function noteChromeLaunchVersion(version: string): void {

  const kept = chromeVersion;

  if(kept?.version === version) {

    return;
  }

  if(kept === null) {

    setChromeVersion({ version });
  } else {

    setChromeVersion({ upgrade: { at: healthClock.now(), from: kept.version }, version });

    LOG.info("Chrome was upgraded from %s to %s.", kept.version, version);
  }

  flushHealthState();
}

/**
 * Returns the version of Chrome the last launch reported, with the last upgrade a launch saw, as health.json keeps them.
 * @returns The record, or null until a launch has reported a version.
 */
export function getChromeVersionRecord(): Nullable<ChromeVersionRecord> {

  return chromeVersion;
}

/**
 * Returns a snapshot of current health state for SSE initial payloads: each source's newest result, every sign-in record's state and every site's. Stale entries
 * (older than HEALTH_TTL) are excluded.
 * @returns Snapshot with the source map and each state map.
 */
export function getHealthSnapshot(): HealthSnapshot {

  // Snapshots iterate the entire map, so this is the natural read-side chokepoint to shed expired entries. A long-lived process that stops mutating still drops its
  // stale state on the next SSE client connection, which is when snapshots are taken.
  pruneExpiredEntries();

  const copyStates = (states: ReadonlyMap<string, SignInStateEntry>): Record<string, SignInStateEntry> => Object.fromEntries(Array.from(states,
    ([ key, entry ]) => [ key, copySignInState(entry) ]));
  const sources: HealthSnapshot["sources"] = {};

  // An entry's results are in written order, so the last is its newest, and an entry holding a delivery alone has no result to name.
  for(const [ key, { results } ] of sourceHealth) {

    const newest = results.at(-1);

    if(newest) {

      sources[key] = { at: newest.at, outcome: newest.outcome };
    }
  }

  return { signIns: copyStates(signInStates), sites: copyStates(siteStates), sources };
}

/**
 * Subscribes a callback to receive health change events. Returns an unsubscribe function. Follows the same pattern as subscribeToStatus in statusEmitter.ts.
 * @param callback - Function to call when a source's results or a sign-in subject's state change.
 * @returns A function to unsubscribe the callback.
 */
export function subscribeToHealth(callback: (event: HealthEvent) => void): () => void {

  const handler = (event: HealthEvent): void => { callback(event); };

  healthEmitter.on("healthChanged", handler);

  return (): void => {

    healthEmitter.off("healthChanged", handler);
  };
}
