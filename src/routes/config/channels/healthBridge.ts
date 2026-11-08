/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * healthBridge.ts: Reactive bridge between the health emitter and the channel table patch stream. Listens for every health/auth state change and emits a channel
 * table patch covering the rows whose rendered state the change can affect: the channel whose health was recorded, plus every other channel sharing the event's
 * domain whether or not the listing currently shows it, since the domain-verification indicator on those rows reflects state held across the whole service.
 *
 * Enforces that channel row presentation has a single source of truth - generateChannelRowHtml on the server, whose display rows every patch carries.
 * Client code never composes channel row HTML, classes, or titles imperatively; every change flows through
 * buildChannelTablePatch...emitChannelUpdate...channelTable.applyPatch.
 */
import { buildChannelTablePatch, readChannelRecord } from "./table.ts";
import { getAuthDomainForChannel, getFirstSource } from "../../../config/services.ts";
import { getHealthSnapshot, subscribeToHealth } from "../../../config/health.ts";
import type { ChannelTablePatch } from "./table.ts";
import type { HealthEvent } from "../../../config/health.ts";
import { emitChannelUpdate } from "../../../streaming/statusEmitter.ts";
import { getChannelListing } from "../../../config/userChannels.ts";

/**
 * Reads whether a channel's row reads a domain's state: its first source's domain, which its Sources cell and, with no record standing, its login icon read, or the
 * domain of the source its standing record names, which its login icon reads then.
 * @param key - The channel key.
 * @param domain - The domain.
 * @returns True when the row reads the domain.
 */
function rowReadsDomain(key: string, domain: string): boolean {

  const firstSource = getFirstSource(key);

  if(getAuthDomainForChannel(firstSource) === domain) {

    return true;
  }

  const record = readChannelRecord(key, firstSource);

  return (record !== null) && (getAuthDomainForChannel(record.source) === domain);
}

/**
 * Resolves the channel keys whose rendered state would change as a consequence of a health event. The event's channelKey is included when present (it is empty
 * for markDomainAuth which has no channel context). Every channel whose row reads the event's domain is also included, its first source's or the source its record
 * names, since the domain auth indicator on those rows reflects shared state across the service.
 *
 * The domain sweep walks the whole channel listing rather than the visible subset. A channel the listing hides - disabled, or excluded by the service list -
 * still has a row in the rendered table, hidden by a class rather than absent from the DOM, and the client applies an update to it in place. Skipping those
 * keys would leave a stale row waiting behind the toggle that reveals it.
 * @param event - The health event.
 * @returns The set of channel keys that should be re-rendered, deduplicated and order-independent.
 */
export function resolveAffectedKeys(event: HealthEvent): string[] {

  const keys = new Set<string>();

  if(event.channelKey) {

    keys.add(event.channelKey);
  }

  if(event.domain) {

    for(const { key } of getChannelListing()) {

      if(rowReadsDomain(key, event.domain)) {

        keys.add(key);
      }
    }
  }

  return Array.from(keys);
}

/**
 * Installs the health-to-patch bridge. Subscribes to health events from config/health.ts and, for each one, emits a channel table patch via emitChannelUpdate.
 * Returns the unsubscribe function so callers can tear down the subscription if needed (production never does - the bridge lives for the process lifetime).
 * @returns The unsubscribe function from subscribeToHealth.
 */
export function installHealthBridge(): () => void {

  return subscribeToHealth((event) => {

    const affectedKeys = resolveAffectedKeys(event);

    if(affectedKeys.length === 0) {

      return;
    }

    emitChannelUpdate(buildChannelTablePatch(affectedKeys));
  });
}

/**
 * Builds a channel table patch covering every row whose visible state is influenced by the current in-memory health/auth state. Used by the SSE snapshot to
 * catch reconnecting clients up to any health changes that may have occurred while their EventSource was disconnected - the patch is bounded by the size of the
 * health snapshot rather than the total channel count, so a fresh install with no recorded state emits an empty patch.
 * @returns A channel table patch covering all rows with current health or domain auth entries.
 */
export function buildSnapshotChannelPatch(): ChannelTablePatch {

  const snapshot = getHealthSnapshot();
  const keys = new Set<string>(Object.keys(snapshot.channels));

  for(const domain of Object.keys(snapshot.domains)) {

    for(const { key } of getChannelListing()) {

      if(rowReadsDomain(key, domain)) {

        keys.add(key);
      }
    }
  }

  return buildChannelTablePatch(Array.from(keys));
}
