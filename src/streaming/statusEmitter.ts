/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * statusEmitter.ts: Event emitter for real-time stream and system status via SSE.
 */

import type { Nullable, StreamingMode } from "../types/index.ts";
import type { RenderedSystemStatus, SourceAttemptStatus, StatusEventType, StatusSnapshot, StreamRemoval, StreamStatus, SystemStatus } from "./statusEmitter.shared.ts";
import { CONFIG } from "../config/settings/configuration.ts";
import { EventEmitter } from "node:events";
import type { SourceAttempt } from "./registry.ts";
import type { VideoBitrateMode } from "../capture/index.ts";
import { extractDomain } from "../utils/index.ts";
import { isDeepStrictEqual } from "node:util";
import { resolveSiteIcon } from "../config/profiles/profiles.ts";

/**
 * Typed event map for status notifications. Ensures event names and argument types are checked at compile time. The channelUpdate payload is intentionally
 * opaque - statusEmitter is a transport for what its senders send, a channel table patch or a patch carrying the logos map alone, each applied by
 * channelTable.applyPatch, whose shapes are ChannelUpdate in routes/config/channels/table.shared.ts. The loginAlert and loginCheck payloads are opaque for the
 * same reason: their shapes are LoginAlertView and LoginCheckView in routes/root/loginAlert.shared.ts, and routes/root/loginAlert.ts renders each and decides
 * when the alert changed. So is the overviewFacts payload, OverviewFacts in routes/root/overview/overviewFacts.shared.ts, which routes/root/overview/overviewFacts.ts
 * composes and sends only when the facts changed.
 */
interface StatusEmitterEventMap {

  channelUpdate: [patch: unknown];
  loginAlert: [view: unknown];
  loginCheck: [view: unknown];
  overviewFacts: [facts: unknown];
  streamAdded: [status: StreamStatus];
  streamHealthChanged: [status: StreamStatus];
  streamRemoved: [removal: StreamRemoval];
  systemStatusChanged: [status: SystemStatus];
}

/**
 * Typed EventEmitter for status notifications. Narrows Node's untyped EventEmitter to only accept the events defined in StatusEmitterEventMap.
 */
interface StatusEmitter extends EventEmitter {

  emit<K extends keyof StatusEmitterEventMap>(event: K, ...args: StatusEmitterEventMap[K]): boolean;
  off<K extends keyof StatusEmitterEventMap>(event: K, listener: (...args: StatusEmitterEventMap[K]) => void): this;
  on<K extends keyof StatusEmitterEventMap>(event: K, listener: (...args: StatusEmitterEventMap[K]) => void): this;
}

/* A singleton EventEmitter that broadcasts status updates to all subscribed SSE clients. The emitter maintains current state for all streams, allowing new clients
 * to receive a snapshot of current status immediately upon connecting.
 */

const statusEmitter = new EventEmitter() as StatusEmitter;

// Increase the default listener limit to support many concurrent SSE connections.
statusEmitter.setMaxListeners(100);

/**
 * Counts how long a stream has run at a monotonic reading: the seconds from its monotonic start to the reading, rounded to the nearest whole second. The start
 * and the reading are each the Clock port's monotonic milliseconds, so a step of the server's clock moves no count. Every running time the server sends reads it,
 * so each send carries the count as it stands when it is sent: the monitor's statuses (emitStatusUpdate and emitNativeStatus), a new stream's first status in
 * completion.ts and a switched stream's status in failover.ts, and the stream listing and the snapshot a connecting page receives in routes/endpoints/streams.ts.
 * @param startMonotonic - The stream's monotonic start, its registry entry's, in milliseconds.
 * @param nowMonotonic - The clock's monotonic reading at the send, in milliseconds.
 * @returns The stream's running time, in whole seconds.
 */
export function streamDurationAt(startMonotonic: number, nowMonotonic: number): number {

  return Math.round((nowMonotonic - startMonotonic) / 1000);
}

/**
 * Creates the initial StreamStatus object for a new stream. This provides a consistent starting state with all health metrics at their default values.
 * @param options - The stream initialization options.
 * @returns The initial stream status.
 */
export function createInitialStreamStatus(options: {
  captureBitrate?: Nullable<number>;
  captureBitrateMode?: Nullable<VideoBitrateMode>;
  captureCodec?: Nullable<string>;
  channelName: Nullable<string>;
  duration?: number;
  hardwareAccelerated?: boolean;
  logoUrl?: string;
  numericStreamId: number;
  serviceName: string;
  sourceAttempts?: readonly SourceAttemptStatus[];
  startTime: number;
  streamingMode?: StreamingMode;
  url: string;
}): StreamStatus {

  return {

    bufferingDuration: null,
    captureBitrate: options.captureBitrate ?? null,
    captureBitrateMode: options.captureBitrateMode ?? null,
    captureCodec: options.captureCodec ?? null,
    captureFrameRate: null,
    captureResolution: null,
    captureSurfaceReason: null,
    channel: options.channelName,
    clientCount: 0,
    clients: [],
    currentTime: 0,
    duration: options.duration ?? 0,
    escalationLevel: 0,
    hardwareAccelerated: options.hardwareAccelerated ?? false,
    health: "healthy",
    id: options.numericStreamId,
    lastIssueTime: null,
    lastIssueType: null,
    lastRecoveryDurationMs: null,
    logoUrl: options.logoUrl ?? "",
    memoryBytes: 0,
    nativeBandwidth: 0,
    nativeResolution: null,
    networkState: 0,
    pageReloadsInWindow: 0,
    readyState: 0,
    recoveryAttempts: 0,
    serviceName: options.serviceName,
    showName: "",
    siteIcon: projectSiteIcon(options.url),
    sourceAttempts: options.sourceAttempts ?? [],
    sourceFrameRate: null,
    sourceResolution: null,
    startTime: new Date(options.startTime).toISOString(),
    streamingMode: options.streamingMode ?? "capture",
    url: options.url
  };
}

/**
 * Projects the site of a stream's URL into the domain and icon its status carries, the one projection every status reads, so a stream opened by URL draws its
 * site's icon as a channel stream draws its source's.
 * @param url - The stream's URL.
 * @returns The site's domain, and the icon its site entry declares, absent when none does.
 */
export function projectSiteIcon(url: string): { domain: string; iconUrl?: string } {

  return { domain: extractDomain(url), iconUrl: resolveSiteIcon(url) };
}

/**
 * Projects a stream's record of its attempts into the rows its status lists, the one projection every status reads: each settled record in the order its attempt
 * began, by its label, its icon, how long it took and the time of day it settled at, with the phrase its failure reads, or null for the attempt that played, a
 * source the stream moved off mid-stream and a failed attempt a failover walk began each marked as such. A record still running lists no row.
 * @param attempts - The stream's record of its attempts.
 * @returns The rows the stream's status lists.
 */
export function projectSourceAttempts(attempts: readonly SourceAttempt[]): SourceAttemptStatus[] {

  return attempts.flatMap(({ durationMs, failover, icon, label, outcome, settledAt }) => {

    if((outcome === null) || (settledAt === null) || (durationMs === null)) {

      return [];
    }

    const failed = outcome.kind !== "played";

    return [{ ...((outcome.kind === "failedMidStream") ? { failedMidStream: true } as const : {}), ...((failed && failover) ? { failover: true } as const : {}),
      durationMs, icon, label, phrase: failed ? outcome.phrase : null, settledAt }];
  });
}

// Current status for all active streams, keyed by stream ID.
const streamStatuses = new Map<number, StreamStatus>();

// The last system status the dedupe let through, which a connecting client's snapshot carries.
let cachedSystemStatus: Nullable<SystemStatus> = null;

/**
 * Emits a stream added event when a new stream starts.
 * @param status - The initial status of the new stream.
 */
export function emitStreamAdded(status: StreamStatus): void {

  streamStatuses.set(status.id, status);
  statusEmitter.emit("streamAdded", status);
}

/**
 * Emits a stream removed event when a stream ends.
 * @param streamId - The ID of the stream that ended.
 */
export function emitStreamRemoved(streamId: number): void {

  streamStatuses.delete(streamId);
  statusEmitter.emit("streamRemoved", { id: streamId });
}

/**
 * Emits a stream health changed event with the current stream status. Stores and emits the status to ensure SSE clients and snapshots have current data. Silently
 * drops updates for streams that have already been removed by emitStreamRemoved() to prevent zombie entries. During healthy playback the monitor calls this on
 * every health check (playback.monitorInterval) anyway, so emitting unconditionally rather than filtering by health-state change has negligible bandwidth impact
 * while eliminating staleness during recovery/buffering periods.
 * @param status - The updated stream status.
 */
export function emitStreamHealthChanged(status: StreamStatus): void {

  // Defense-in-depth: do not re-add a stream that has already been removed by emitStreamRemoved(). This guards against any future code path that might attempt to
  // update a terminated stream's status.
  if(!streamStatuses.has(status.id)) {

    return;
  }

  streamStatuses.set(status.id, status);
  statusEmitter.emit("streamHealthChanged", status);
}

/**
 * Projects a system status onto the fields the page renders. The return type is RenderedSystemStatus, so a field added to that type cannot compile until this
 * projection fills it.
 * @param status - The system status.
 * @returns The fields the page renders.
 */
function projectRenderedStatus(status: SystemStatus): RenderedSystemStatus {

  return {

    browser: { captureImpaired: status.browser.captureImpaired, connected: status.browser.connected },
    memory: status.memory,
    streams: { active: status.streams.active, limit: status.streams.limit }
  };
}

/**
 * Reports whether a status differs from the cached one in anything the page renders, comparing their projections so the comparison reads every field the
 * projection carries. It takes a non-nullable previous so the emit's own null case stays a plain guard rather than a chain of optional accesses.
 * @param previous - The status already cached.
 * @param next - The status about to replace it.
 * @returns True when the rendered state differs.
 */
function isRenderedStateChanged(previous: SystemStatus, next: SystemStatus): boolean {

  return !isDeepStrictEqual(projectRenderedStatus(previous), projectRenderedStatus(next));
}

/**
 * Emits a system status changed event when the status changes a field the page renders, caching it for the snapshot a connecting client receives.
 * @param status - The updated system status.
 */
export function emitSystemStatusChanged(status: SystemStatus): void {

  // The first emit has no cache to compare against, so it always fires; after that only a change to a field the page renders is worth waking every subscriber
  // for, which keeps a status that differs only in what no client renders off the wire.
  const previous = cachedSystemStatus;

  if(!previous || isRenderedStateChanged(previous, status)) {

    cachedSystemStatus = status;
    statusEmitter.emit("systemStatusChanged", status);
  }
}

/**
 * Gets the current status snapshot for all streams and the system.
 * @returns The current status snapshot.
 */
export function getStatusSnapshot(): StatusSnapshot {

  return {

    streams: Array.from(streamStatuses.values()),
    system: cachedSystemStatus ?? {

      browser: { captureImpaired: false, connected: false, pageCount: 0 },
      memory: 0,
      streams: { active: 0, limit: CONFIG.streaming.maxConcurrentStreams },
      uptime: 0
    }
  };
}

/**
 * Gets the current status for a specific stream.
 * @param streamId - The ID of the stream.
 * @returns The stream status, or undefined if not found.
 */
export function getStreamStatus(streamId: number): StreamStatus | undefined {

  return streamStatuses.get(streamId);
}

/**
 * Removes a stream from the status tracking without emitting an event.
 * @param streamId - The ID of the stream to remove.
 */
export function removeStreamStatus(streamId: number): void {

  streamStatuses.delete(streamId);
}

/**
 * Emits a channel table update event to every open page, which applies it via channelTable.applyPatch. The payload is what its sender built: a channel table
 * patch, with its rows, counts and render, or a patch carrying the logos map alone.
 * @param patch - The channel table patch to emit.
 */
export function emitChannelUpdate(patch: unknown): void {

  statusEmitter.emit("channelUpdate", patch);
}

/**
 * Emits the login alert's view, the strings every open page writes in place of the alert it shows. A bare transport: the login alert's refresh emits only a view
 * that differs from the last one it emitted.
 * @param view - The login alert's view.
 */
export function emitLoginAlert(view: unknown): void {

  statusEmitter.emit("loginAlert", view);
}

/**
 * Emits a login check's view, the pop-up every open page shows for where the check stands. A bare transport: every check that starts and every check's result
 * is emitted once.
 * @param view - The login check's view.
 */
export function emitLoginCheck(view: unknown): void {

  statusEmitter.emit("loginCheck", view);
}

/**
 * Emits the Overview's facts, which every open page reads its dashboard from. A bare transport: the facts' refresh emits only facts that differ from the last
 * ones it emitted.
 * @param facts - The Overview's facts.
 */
export function emitOverviewFacts(facts: unknown): void {

  statusEmitter.emit("overviewFacts", facts);
}

/**
 * Subscribes a callback to receive all status events. Returns an unsubscribe function.
 * @param callback - Function to call when a status event is emitted.
 * @returns A function to unsubscribe the callback.
 */
export function subscribeToStatus(
  callback: (event: StatusEventType, data: unknown) => void
): () => void {

  const channelUpdateHandler = (data: unknown): void => { callback("channelUpdate", data); };
  const loginAlertHandler = (data: unknown): void => { callback("loginAlert", data); };
  const loginCheckHandler = (data: unknown): void => { callback("loginCheck", data); };
  const overviewFactsHandler = (data: unknown): void => { callback("overviewFacts", data); };
  const streamAddedHandler = (data: StreamStatus): void => { callback("streamAdded", data); };
  const streamRemovedHandler = (data: StreamRemoval): void => { callback("streamRemoved", data); };
  const streamHealthChangedHandler = (data: StreamStatus): void => { callback("streamHealthChanged", data); };
  const systemStatusChangedHandler = (data: SystemStatus): void => { callback("systemStatusChanged", data); };

  statusEmitter.on("channelUpdate", channelUpdateHandler);
  statusEmitter.on("loginAlert", loginAlertHandler);
  statusEmitter.on("loginCheck", loginCheckHandler);
  statusEmitter.on("overviewFacts", overviewFactsHandler);
  statusEmitter.on("streamAdded", streamAddedHandler);
  statusEmitter.on("streamRemoved", streamRemovedHandler);
  statusEmitter.on("streamHealthChanged", streamHealthChangedHandler);
  statusEmitter.on("systemStatusChanged", systemStatusChangedHandler);

  return (): void => {

    statusEmitter.off("channelUpdate", channelUpdateHandler);
    statusEmitter.off("loginAlert", loginAlertHandler);
    statusEmitter.off("loginCheck", loginCheckHandler);
    statusEmitter.off("overviewFacts", overviewFactsHandler);
    statusEmitter.off("streamAdded", streamAddedHandler);
    statusEmitter.off("streamRemoved", streamRemovedHandler);
    statusEmitter.off("streamHealthChanged", streamHealthChangedHandler);
    statusEmitter.off("systemStatusChanged", systemStatusChangedHandler);
  };
}
