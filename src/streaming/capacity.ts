/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * capacity.ts: Stream capacity and the idle sweep, with the streams each service holds and the stream limit learned for it.
 */

import { LOG, extractDomain } from "../utils/index.ts";
import { getAllStreams, getStreamCount, isEstablishedStream } from "./registry.ts";
import { CONFIG } from "../config/settings/configuration.ts";
import type { Nullable } from "../types/index.ts";
import type { ServiceStreamReader } from "../config/services/demotion.ts";
import type { StreamRegistryEntry } from "./registry.ts";
import { emitCurrentSystemStatus } from "./systemStatus.ts";
import { getProviderForDomain } from "../browser/tuning/channelSelection.ts";
import { getStreamClock } from "./streamClock.ts";
import { recordStreamLimit } from "../config/services/demotion.ts";
import { terminateStream } from "./lifecycle.ts";

// Capacity Reservation.

/**
 * Pure predicate for the concurrent-stream capacity decision. Returns true when a new stream may be admitted given the current active count and the configured
 * limit. Extracted as a standalone function so the boundary arithmetic is asserted by a unit test without driving a browser. The count passed in must be the count
 * BEFORE the new stream's pending entry is registered, so the new stream is naturally excluded from its own capacity check; admitting the final slot
 * (active === maxConcurrent - 1) returns true.
 * @param activeCount - Number of streams currently registered, excluding the stream being admitted.
 * @param maxConcurrent - The configured concurrent-stream limit.
 * @returns True if a slot is available for the new stream.
 */
export function hasStreamCapacity(activeCount: number, maxConcurrent: number): boolean {

  return activeCount < maxConcurrent;
}

/**
 * Reserves a concurrent-stream slot at the registration site - the single source of truth for the capacity decision across both the preroll path
 * (ensureChannelStream) and the blocking path (initializeStream). It evaluates capacity against the current registry count BEFORE the new stream's pending entry is
 * registered, so the new stream is excluded from its own check. setupStream never re-checks capacity; this registration-site reservation is the sole authority for
 * the decision, so at the boundary (one slot free) the registration-site gate admits the stream and no downstream check can double-count it against its own slot.
 * When the limit is reached, a single idle stream is reclaimed to free a slot; reservation succeeds when either a slot was already free or one was reclaimed.
 * @returns True if a slot was reserved (room existed or an idle stream was reclaimed), false if the limit is reached and no idle stream could be reclaimed.
 */
export function reserveStreamSlot(): boolean {

  if(hasStreamCapacity(getStreamCount(), CONFIG.streaming.maxConcurrentStreams)) {

    return true;
  }

  // At capacity. Reclaim the longest-idle stream to make room; reservation succeeds only if one was actually freed.
  return reclaimIdleStream();
}

// Service Stream Limits.

/**
 * Learns a limit a walk's attempt met, so the next tunes try that service last while PrismCast holds as many streams there: the memory stores how many streams
 * PrismCast held on it at the settle, the walk's own stream left out, or a held-none mark when it held none. After the walk tried a source there again once
 * PrismCast's idle stream there was ended, a limit with none held records no mark, because the slot the ended stream held may not have freed by then.
 * @param options - The limit's service, the domain the walk tried a source again on, if any, and the walk's own stream.
 * @param options.domain - The domain of the URL the attempt at the limit tried.
 * @param options.reclaimedDomain - The domain of the one-stream service the walk tried a source again on once PrismCast's idle stream there was ended, or null
 *   when it tried none again.
 * @param options.streamId - The walk's own stream, which the held count leaves out.
 */
export function learnStreamLimit({ domain, reclaimedDomain, streamId }: { readonly domain: string; readonly reclaimedDomain: Nullable<string>;
  readonly streamId: number; }): void {

  const held = countHeldStreams(domain, streamId);

  if((held > 0) || (reclaimedDomain !== domain)) {

    recordStreamLimit({ domain, held });
  }
}

/**
 * Answers a stream limit screen the tune of a stream's page navigation met, as the stream's owner. With the stream's peers held on the service, the stream's own
 * left out, the limit is another stream's slot, so it ends the source and is learned with that count, as a close-first round's limit is. With none held, the
 * stream's own unfreed session and another device's screen read alike, so the owner learns nothing and marks nothing, and the navigation fails as any other.
 * @param options - The limit's service and the stream.
 * @param options.domain - The domain of the URL the navigation tuned.
 * @param options.streamId - The stream, which the held count leaves out.
 * @returns True when the limit ends the source.
 */
export function answerNavigationLimit({ domain, streamId }: { readonly domain: string; readonly streamId: number }): boolean {

  const held = countHeldStreams(domain, streamId);

  if(held === 0) {

    return false;
  }

  recordStreamLimit({ domain, held });

  return true;
}

/**
 * Reads whether a stream holds a slot on a domain's service: it is established, holding its page, and the URL its tune opened is on the domain. A stream still
 * setting up holds no page and so no slot. The reclaim's pick and the held count each read this one test, and the count reads none of the reclaim's client terms,
 * because a stream holds its slot whether or not its client has left.
 * @param stream - The stream.
 * @param domain - The service's domain.
 * @returns True when the stream holds a slot there.
 */
function holdsServiceSlot(stream: StreamRegistryEntry, domain: string): boolean {

  return isEstablishedStream(stream) && (extractDomain(stream.url) === domain);
}

/**
 * Reads the streams a domain's service declares an account plays at once: the declaration of the provider whose guide lives on the domain, the provider a tune
 * there reads its limit screen from. The tune attempt's close-first choice and the head start's choice of a source read it here, and the demotion memory and
 * automatic ranking read it through the stream reader the composition root registers, which serviceStreamReader below carries.
 * @param domain - The service's domain.
 * @returns The declared limit, or undefined when the service declares none.
 */
export function readProviderStreamLimit(domain: string): number | undefined {

  return getProviderForDomain(domain)?.streamLimit?.known;
}

/**
 * Counts the streams PrismCast holds a slot with on a domain's service. A count at validation leaves nothing out, a tune's own pending entry holding no slot, and
 * a count a limit hit records leaves out the stream that met it.
 * @param domain - The service's domain.
 * @param omitStreamId - The id of a stream the count leaves out, when one is given.
 * @returns How many streams hold a slot there.
 */
export function countHeldStreams(domain: string, omitStreamId?: number): number {

  return getAllStreams().filter((stream) => (stream.id !== omitStreamId) && holdsServiceSlot(stream, domain)).length;
}

/**
 * The reader of the streams PrismCast holds on each service, which the composition root registers with the demotion memory, so a service holding as many streams
 * as it allows reads at its limit for every channel's next tune. Exported as one value so the suites that read a service at its limit register this same reader.
 */
export const serviceStreamReader: ServiceStreamReader = { declaredLimit: readProviderStreamLimit, heldCount: countHeldStreams };

// Idle Detection.

/* How long a stream may spend setting up, measured from its registration. A tune's walk fires the stream's stop signal at it and ends the stream as failed, so no
 * client waits on a setup past it, and the idle sweep spares a stream still setting up inside it and reaps one past it, the backstop for a stream whose walk
 * could not end it. Setup's own bounds hold one establishment inside it at the default settings: the capture lock's turn wait and the acquisition's deadline, a
 * navigation timeout each, then the establishment budget past them (establishmentBudgetMs over the navigate step's retries and their backoff,
 * PLAYBACK_INIT_TIMEOUT, the interceptor's settle and its margin), with room for a second establishment a refused capture start or a direct URL's guide retry runs
 * and for the waits no bound states, a browser launch and the capture verdict among them. A walk spends it across its attempts, so a later source is tried only
 * with what an earlier one left, and settings that lengthen those bounds leave less of it to the sources after the first.
 */
export const SETUP_CEILING_MS = 300000;

/* How many of a stream's target durations may pass with no playlist or segment request before a tune at a one-stream service's limit reads that stream's client
 * as gone. A playing client fetches each segment the stream cuts, one per target duration, and every playlist and segment request stamps the stream's access, so
 * this many without one is a client that left, well inside the idle window in which a channel change on a one-stream service meets that service's limit screen.
 */
const NO_CLIENT_TARGET_DURATIONS = 3;

/**
 * Answers whether a stream has no client by the terms every reader of a stream's clients shares: it is not pretuned, which has no client by design until one
 * joins it, no MPEG-TS client is connected to it, and no playlist or segment request has stamped its access within its window. The idle sweep reads it for the
 * streams it ends and a tune's walk before trying another source, each over the idle timeout, and a tune at a one-stream service's limit over a window of the
 * stream's own target durations, so every reader applies one rule. The access stamp is a monotonic reading, so a step of the time of day neither reaps a watched
 * stream nor keeps an abandoned one.
 * @param stream - The stream.
 * @param now - The monotonic reading its window is measured against, on the timeline its access stamps are written on.
 * @param windowMs - How long the stream may go without a request before its client reads as gone. Defaults to the idle timeout.
 * @returns True when the stream has no client.
 */
export function hasNoClient(stream: StreamRegistryEntry, now: number, windowMs = CONFIG.hls.idleTimeout): boolean {

  return !stream.preTuned && (stream.mpegTsClientCount === 0) && ((now - stream.info.lastPlaylistRequest) >= windowMs);
}

/**
 * Returns all streams that have no client by the shared client terms. Pretuned streams are excluded - they have no clients by design and the pretune module
 * manages their lifecycle via a safety timeout. A stream still in setup, its entry holding no page yet, is excluded until it has been setting up for
 * SETUP_CEILING_MS: its client is waiting on the setup rather than gone, so a stop during setup is always a real stop, and past the ceiling the sweep reaps it as
 * it reaps any idle stream. The result is sorted by last access time (oldest first) so callers can efficiently pick the longest-idle stream for reclamation.
 * @param now - The monotonic reading each stream's idle window and setup ceiling are measured against.
 * @returns Idle streams sorted by last access time ascending (oldest first).
 */
function getIdleStreams(now: number): StreamRegistryEntry[] {

  return getAllStreams()
    .filter((stream) => hasNoClient(stream, now) && (isEstablishedStream(stream) || ((now - stream.startMonotonic) >= SETUP_CEILING_MS)))
    .sort((a, b) => a.info.lastPlaylistRequest - b.info.lastPlaylistRequest);
}

/**
 * Finds a stream a tune at a one-stream service's limit may end to free that service: an established stream on the service's domain whose client has left, by the
 * client terms over NO_CLIENT_TARGET_DURATIONS of the stream's own target durations, a capture stream's segment duration and a native one's manifest target. A
 * pretuned stream and one with an MPEG-TS client keep their client by those terms, and a stream still setting up, the tune's own among them, holds no page yet.
 * @param options - The service's domain and the reading the client terms are read at.
 * @param options.domain - The domain of the URL the tune at the limit tried.
 * @param options.now - The monotonic reading each stream's window is measured against.
 * @returns The stream to end, or undefined when none qualifies.
 */
export function findIdleServiceStream({ domain, now }: { readonly domain: string; readonly now: number }): StreamRegistryEntry | undefined {

  return getAllStreams().find((stream) => {

    const targetDurationSec = (stream.identity.mode === "native") ? stream.identity.nativeProxy.getTargetDuration() : stream.settings.segmentDuration;

    return holdsServiceSlot(stream, domain) && hasNoClient(stream, now, NO_CLIENT_TARGET_DURATIONS * targetDurationSec * 1000);
  });
}

/**
 * Checks for idle streams and terminates them. Called periodically by the idle detection interval.
 */
export function cleanupIdleStreams(): void {

  const idle = getIdleStreams(getStreamClock().monotonic());

  for(const stream of idle) {

    terminateStream(stream.id, stream.info.storeKey, "no active clients");
  }

  // Emit system status once after all idle streams are terminated.
  if(idle.length > 0) {

    void emitCurrentSystemStatus();
  }
}

/**
 * Attempts to reclaim a single idle stream to free capacity for a new request. Terminates the stream that has been idle the longest. This is called when the
 * concurrent stream limit is reached, allowing channel-surfing users to get new streams without being rejected while abandoned streams linger. A stream still in
 * setup is passed over inside the setup ceiling as the sweep passes over it, because preempting a client that is waiting on its setup fails that client the
 * same way reaping it would.
 * @returns True if a stream was reclaimed, false if no idle streams exist.
 */
function reclaimIdleStream(): boolean {

  const idle = getIdleStreams(getStreamClock().monotonic());

  if(idle.length === 0) {

    return false;
  }

  const oldest = idle[0];

  if(!oldest) {

    return false;
  }

  reclaimStream(oldest);

  return true;
}

/**
 * Ends a stream whose client has left so a new stream can take what it holds, a slot under the concurrent stream limit or a one-stream service's stream, with the
 * line and the end reason every reclaim states, and emits the system status that follows.
 * @param stream - The stream to end.
 */
export function reclaimStream(stream: StreamRegistryEntry): void {

  LOG.info("Reclaiming idle stream %s (%s) to free capacity.", stream.id, stream.info.storeKey);

  terminateStream(stream.id, stream.info.storeKey, "reclaimed for new stream");
  void emitCurrentSystemStatus();
}
