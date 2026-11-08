/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * healthBridge.ts: Reactive bridge between the health emitter, the demotion memory and the channel table patch stream. Listens for every health/auth state change
 * and emits a channel table patch covering the rows whose rendered state the change can affect: a source's result patches that source's channel, and a domain's
 * auth change patches every channel whose row reads that domain whether or not the listing currently shows it, since the domain-verification indicator on those
 * rows and the order their Sources cell names reflect state held across the whole service. A source's recent failure recorded, cleared or forgotten patches that
 * source's channel, and a service's at-limit reading turning on or off patches every channel whose row reads its domain. A source no channel lists any more, its
 * channel or the source removed while PrismCast runs, patches no row.
 *
 * Enforces that channel row presentation has a single source of truth - generateChannelRowHtml on the server, whose display rows every patch carries.
 * Client code never composes channel row HTML, classes, or titles imperatively; every change flows through
 * buildChannelTablePatch...emitChannelUpdate...channelTable.applyPatch.
 */
import { buildChannelTablePatch, readChannelRecord } from "./table.ts";
import { getAuthDomainForChannel, getCanonicalKey, readTuneCut } from "../../../config/services.ts";
import { getChannelListing, isDefinedSource } from "../../../config/userChannels.ts";
import { getHealthSnapshot, subscribeToHealth } from "../../../config/health.ts";
import { readDemotionKeys, subscribeToDemotion } from "../../../config/demotion.ts";
import type { ChannelTablePatch } from "./table.ts";
import type { HealthEvent } from "../../../config/health.ts";
import { emitChannelUpdate } from "../../../streaming/statusEmitter.ts";

/**
 * Reads whether a channel's row reads a domain's state: the domain of the head of its rank, which its login icon reads with no record standing, the domain of any
 * source a tune of it may try, which its Sources cell names in an order a needs-login reason moves, or the domain of the source its standing record names, which
 * its login icon reads then. The sources are the ones readTuneCut answers, which the walk only reorders, so the test reads no source's reasons, and the record is
 * the source the channel last tuned, as the row reads it.
 * @param key - The channel key.
 * @param domain - The domain.
 * @returns True when the row reads the domain.
 */
function rowReadsDomain(key: string, domain: string): boolean {

  const { first, sources } = readTuneCut(key);

  if((getAuthDomainForChannel(first) === domain) || sources.some((sourceKey) => (getAuthDomainForChannel(sourceKey) === domain))) {

    return true;
  }

  const record = readChannelRecord(key);

  return (record !== null) && (getAuthDomainForChannel(record.source) === domain);
}

/**
 * Reads the channels whose row reads a domain's state. The sweep walks the whole channel listing rather than the visible subset. A channel the listing hides -
 * disabled, or excluded by the service list - still has a row in the rendered table, hidden by a class rather than absent from the DOM, and the client applies an
 * update to it in place. Skipping those keys would leave a stale row waiting behind the toggle that reveals it.
 * @param domain - The domain.
 * @returns The channel keys, in listing order.
 */
function channelsReadingDomain(domain: string): string[] {

  return getChannelListing().filter(({ key }) => rowReadsDomain(key, domain)).map(({ key }) => key);
}

/**
 * Resolves the channel keys whose rendered state would change as a consequence of a health event. An event naming a source patches that source's channel, the
 * source alone deciding, and none when no defined channel lists the source, its channel or its place there removed while PrismCast runs, so the event patches no
 * row rather than the removal of a row the table does not draw; an event naming a channel and no source patches that channel. Every channel whose row reads the
 * event's domain is also included when the event moved that domain's auth state, its ranked head's, a source's of its walk or the one its record names, since
 * the domain auth indicator on those rows and the order their Sources cell names reflect shared state across the service. A result moves no domain, so it
 * patches its own channel alone.
 * @param event - The health event.
 * @returns The set of channel keys that should be re-rendered, deduplicated and order-independent.
 */
export function resolveAffectedKeys(event: HealthEvent): string[] {

  const keys = new Set<string>();

  if(event.source === undefined) {

    if(event.channelKey) {

      keys.add(event.channelKey);
    }
  } else if(isDefinedSource(event.source)) {

    keys.add(getCanonicalKey(event.source));
  }

  if(event.domain) {

    for(const key of channelsReadingDomain(event.domain)) {

      keys.add(key);
    }
  }

  return Array.from(keys);
}

/**
 * Installs the health-to-patch bridge. Subscribes to health events from config/health.ts and to the demotion memory's changes from config/demotion.ts and, for
 * each one, emits a channel table patch via emitChannelUpdate: a health event's affected rows, a recent failure's change in its source's channel, whose Sources
 * cell and editor read the failure, and a service's at-limit reading turning on or off in every channel whose row reads its domain, whose Sources cell and editor
 * read the reading. A change naming a source no defined channel lists emits nothing. Returns the unsubscribe function so callers can tear down the subscriptions
 * if needed (production never does - the bridge lives for the process lifetime).
 * @returns The function that ends the subscriptions.
 */
export function installHealthBridge(): () => void {

  const emitPatch = (keys: readonly string[]): void => {

    if(keys.length > 0) {

      emitChannelUpdate(buildChannelTablePatch(keys));
    }
  };

  const unsubscribeHealth = subscribeToHealth((event) => {

    emitPatch(resolveAffectedKeys(event));
  });

  const unsubscribeDemotion = subscribeToDemotion((event) => {

    if("domain" in event) {

      emitPatch(channelsReadingDomain(event.domain));
    } else if(isDefinedSource(event.sourceKey)) {

      emitPatch([getCanonicalKey(event.sourceKey)]);
    }
  });

  return (): void => {

    unsubscribeHealth();
    unsubscribeDemotion();
  };
}

/**
 * Builds a channel table patch covering every row whose visible state is influenced by the current in-memory health/auth state or the demotion memory. Used by
 * the SSE snapshot to catch reconnecting clients up to any health or demotion changes that may have occurred while their EventSource was disconnected - the
 * patch is bounded by the size of the health snapshot and the memory rather than the total channel count, so a fresh install with no recorded state emits an
 * empty patch.
 * @returns A channel table patch covering the channel of every source holding results or a failure in the memory that a defined channel lists, and every row
 *          reading a domain the health store holds auth state for or the memory holds a stream limit or a published reading for.
 */
export function buildSnapshotChannelPatch(): ChannelTablePatch {

  const snapshot = getHealthSnapshot();
  const memory = readDemotionKeys();
  const sourceKeys = [ ...Object.keys(snapshot.sources), ...memory.sourceKeys ].filter((sourceKey) => isDefinedSource(sourceKey));
  const keys = new Set<string>(sourceKeys.map((sourceKey) => getCanonicalKey(sourceKey)));

  for(const domain of new Set([ ...Object.keys(snapshot.domains), ...memory.domains ])) {

    for(const key of channelsReadingDomain(domain)) {

      keys.add(key);
    }
  }

  return buildChannelTablePatch(Array.from(keys));
}
