/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * healthBridge.ts: Reactive bridge between the health emitter, the demotion memory and the channel table patch stream. Listens for every health and sign-in state
 * change and emits a channel table patch covering the rows whose rendered state the change can affect: a source's result patches that source's channel, and a
 * sign-in subject's state change patches every channel whose row reads that subject whether or not the listing currently shows it, since the login indicator on
 * those rows, the order their Sources cell names and the login and demotion chips of their editor reflect state held across the whole service. A row reads every
 * source the row itself or its editor shows, because the page reloads an open editor the user has not touched when its row's patch arrives. Each row's sources are
 * read through the sign-in subject resolver, the one its login icon, its editor's login chips and its order read. A source's recent failure recorded, cleared or
 * forgotten patches that source's channel, and a service's at-limit reading turning on or off patches every channel whose row reads its domain, the demotion
 * memory's key. A source no channel lists any more, its channel or the source removed while PrismCast runs, patches no row.
 *
 * Enforces that channel row presentation has a single source of truth - generateChannelRowHtml on the server, whose display rows every patch carries.
 * Client code never composes channel row HTML, classes, or titles imperatively; every change flows through
 * buildChannelTablePatch...emitChannelUpdate...channelTable.applyPatch.
 */

import { getCanonicalKey, getSourceDomain, getSourceRows, getSourceSignInSubject } from "../../../config/services/services.ts";
import { getChannelListing, isDefinedSource } from "../../../config/channels/userChannels.ts";
import { getHealthSnapshot, subscribeToHealth } from "../../../config/services/health/health.ts";
import { readDemotionKeys, subscribeToDemotion } from "../../../config/services/demotion.ts";
import type { ChannelTablePatch } from "./table.shared.ts";
import type { HealthEvent } from "../../../config/services/health/healthFile.ts";
import type { SignInSubject } from "../../../types/index.ts";
import { buildChannelTablePatch } from "./table.ts";
import { emitChannelUpdate } from "../../../streaming/statusEmitter.ts";
import { sameSignInSubject } from "../../../types/index.ts";

/**
 * Reads whether a channel's row reads a source the test answers true for, where a row reads every source the row itself or its editor shows. Its editor's Sources
 * tab holds a row for each source the list holds, the ones switched off included, whose login and demotion chips read the source's state, and those rows hold
 * every source a tune of the channel may try, because the walk's sources are the same ranked sources with the switched-off ones left out. So the editor's rows
 * cover the row as well: its login icon, which reads the head of the rank unless the record names another source the walk holds, and its Sources cell, which
 * names the walk in an order a needs-login or at-limit reason moves. One read, the one the editor draws its rows from, answers both, so the two cannot name
 * different sources. A channel whose every source is on a service the list leaves out shows none: its login cell holds a placeholder and its editor lists no
 * source, naming those services in its foot line with no chip. The editor counts because the page reloads an open editor the user has not touched when its row's
 * patch arrives, so a change the editor alone shows reaches it only through that patch. getSourceRows reads no source's reasons.
 * @param key - The channel key.
 * @param reads - Answers whether the row reads what a source names.
 * @returns True when the row or its editor shows a source the test answers true for.
 */
function rowReadsSource(key: string, reads: (sourceKey: string) => boolean): boolean {

  return getSourceRows(key).some((row) => reads(row.key));
}

/**
 * Reads the channels whose row reads a source the test answers true for. The sweep walks the whole channel listing rather than the visible subset. A channel the
 * listing hides - disabled, or excluded by the service list - still has a row in the rendered table, hidden by a class rather than absent from the DOM, and the
 * client applies an update to it in place. Skipping those keys would leave a stale row waiting behind the toggle that reveals it.
 * @param reads - Answers whether a row reads what a source names.
 * @returns The channel keys, in listing order.
 */
function channelsReading(reads: (sourceKey: string) => boolean): string[] {

  return getChannelListing().filter(({ key }) => rowReadsSource(key, reads)).map(({ key }) => key);
}

/**
 * Reads the channels whose row reads a domain's state in the demotion memory, a service's at-limit reading, which the memory keeps by the registrable domain of a
 * source's URL.
 * @param domain - The domain.
 * @returns The channel keys, in listing order.
 */
function channelsReadingDomain(domain: string): string[] {

  return channelsReading((sourceKey) => (getSourceDomain(sourceKey) === domain));
}

/**
 * Reads the channels whose row reads a sign-in subject's state, each source read as the sign-in subject resolver answers for it, so a change of one subject
 * patches the rows of that subject alone, whichever other subject shares its domain.
 * @param subject - The sign-in subject.
 * @returns The channel keys, in listing order.
 */
function channelsReadingSubject(subject: SignInSubject): string[] {

  return channelsReading((sourceKey) => {

    const read = getSourceSignInSubject(sourceKey);

    return (read !== null) && sameSignInSubject(read, subject);
  });
}

/**
 * Resolves the channel keys whose rendered state would change as a consequence of a health event. An event naming a source patches that source's channel, the
 * source alone deciding, and none when no defined channel lists the source, its channel or its place there removed while PrismCast runs, so the event patches no
 * row rather than the removal of a row the table does not draw; an event naming a channel and no source patches that channel. Every channel whose row or editor
 * shows a source of the event's sign-in subject is also included when the event moved that subject's state, through a row of its editor, which holds every
 * source of its walk, since the login indicator on those rows, the order their Sources cell names and their editor's chips reflect shared state across the
 * service, and the page reloads an open editor the user has not touched when its row's patch arrives. A result moves no subject, so it patches its own channel alone.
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

  if(event.subject) {

    for(const key of channelsReadingSubject(event.subject)) {

      keys.add(key);
    }
  }

  return Array.from(keys);
}

/**
 * Installs the health-to-patch bridge. Subscribes to health events from config/services/health/health.ts and to the demotion memory's changes from
 * config/services/demotion.ts and, for each one, emits a channel table patch via emitChannelUpdate: a health event's affected rows, a recent failure's change in its
 * source's channel, whose Sources cell and editor read the failure, and a service's at-limit reading turning on or off in every channel whose row reads its domain, whose
 * Sources cell and editor read the reading. A change naming a source no defined channel lists emits nothing. Returns the unsubscribe function so callers can tear down
 * the subscriptions if needed (production never does - the bridge lives for the process lifetime).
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
 * @returns A channel table patch covering the channel of every source holding results or a failure in the memory that a defined channel lists, every row
 *          reading a sign-in subject the health store holds a state for, and every row reading a domain the memory holds a stream limit or a published reading
 *          for.
 */
export function buildSnapshotChannelPatch(): ChannelTablePatch {

  const snapshot = getHealthSnapshot();
  const memory = readDemotionKeys();
  const sourceKeys = [ ...Object.keys(snapshot.sources), ...memory.sourceKeys ].filter((sourceKey) => isDefinedSource(sourceKey));
  const keys = new Set<string>(sourceKeys.map((sourceKey) => getCanonicalKey(sourceKey)));
  const subjects = [ ...Object.keys(snapshot.signIns).map((id): SignInSubject => ({ id, kind: "signIn" })),
    ...Object.keys(snapshot.sites).map((domain): SignInSubject => ({ domain, kind: "site" })) ];
  const rows = [ ...subjects.map((subject) => channelsReadingSubject(subject)), ...Array.from(new Set(memory.domains), (domain) => channelsReadingDomain(domain)) ];

  for(const key of rows.flat()) {

    keys.add(key);
  }

  return buildChannelTablePatch(Array.from(keys));
}
