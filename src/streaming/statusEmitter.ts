/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * statusEmitter.ts: Event emitter for real-time stream and system status via SSE.
 */
import type { Nullable, StreamingMode } from "../types/index.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureSurfaceReason } from "../config/captureSurface.ts";
import type { ClientTypeCount } from "./clients.ts";
import { EventEmitter } from "node:events";
import type { SourceAttempt } from "./registry.ts";
import type { VideoBitrateMode } from "../capture/index.ts";
import { extractDomain } from "../utils/index.ts";
import { isDeepStrictEqual } from "node:util";
import { resolveSiteIcon } from "../config/profiles.ts";

/* These interfaces define the structure of status updates sent to SSE clients. StreamStatus contains per-stream health information, while SystemStatus contains
 * overall system health.
 */

/**
 * Health classification for a stream based on its current state.
 */
export type StreamHealthStatus = "buffering" | "error" | "healthy" | "recovering" | "stalled";

/**
 * One source a stream's tune tried, as the status display names it: the source's label, the phrase its failure follows the label with, and the epoch millisecond
 * instants its attempt began and settled.
 */
export interface SourceAttemptStatus {

  // The mark of a source the stream played and then moved off mid-stream, which the stream-info cell names as the source it switched from. Absent from every
  // other row.
  readonly failedMidStream?: true;

  // The mark of a failed attempt a failover walk began, a candidate tried for a stream that already played another source, which the fallback line passes over.
  // Absent from every other row.
  readonly failover?: true;

  // The domain and icon the source's service display draws from, as the channel table's Sources cell draws it, which the dashboard draws the source a stream
  // plays from by.
  readonly icon: { readonly domain: string; readonly iconUrl?: string };

  // The source's label, as the channel table's Sources cell names it.
  readonly label: string;

  // The phrase that follows the label for an attempt that failed, as in "is at its stream limit", and null for the attempt that played.
  readonly phrase: Nullable<string>;

  // The instant the attempt settled.
  readonly settledAt: number;

  // The instant the attempt began.
  readonly startedAt: number;
}

/**
 * Detailed status information for a single stream.
 */
export interface StreamStatus {

  bufferingDuration: Nullable<number>;

  // The stream's video bitrate in bits a second, the rate its capture encodes at. Null for a native stream, which encodes nothing locally.
  captureBitrate: Nullable<number>;

  // The bitrate mode the capture's encoder resolved. Null for a native stream, and for a capture stream before its capture has resolved an encoder.
  captureBitrateMode: Nullable<VideoBitrateMode>;
  captureCodec: Nullable<string>;

  // The frame rate the capture's encoder settled on for the rate the page delivers, in frames a second. Null for a native stream, and for a capture stream
  // whose measurement has not settled.
  captureFrameRate: Nullable<number>;

  // The frame size capture encodes at, as "WIDTHxHEIGHT": the surface the stream's registry entry carries. Null for a native stream, whose nativeResolution is
  // both its source and its output.
  captureResolution: Nullable<string>;

  // Why the capture surface has the size it has. Null wherever captureResolution is.
  captureSurfaceReason: Nullable<CaptureSurfaceReason>;
  channel: Nullable<string>;
  clientCount: number;
  clients: ClientTypeCount[];
  currentTime: number;
  duration: number;
  escalationLevel: number;
  hardwareAccelerated: boolean;
  health: StreamHealthStatus;
  id: number;
  lastIssueTime: Nullable<number>;
  lastIssueType: Nullable<string>;
  lastRecoveryTime: Nullable<number>;
  logoUrl: string;
  memoryBytes: number;
  nativeBandwidth: number;
  nativeResolution: Nullable<string>;
  networkState: number;
  pageReloadsInWindow: number;
  readyState: number;
  recoveryAttempts: number;
  serviceName: string;
  showName: string;

  // The domain and icon the site of the stream's URL draws from, which the dashboard draws a stream opened by URL by, since such a stream tried no source.
  siteIcon: { readonly domain: string; readonly iconUrl?: string };

  // Every source the stream's tune tried, in order, the one that played last. Empty for an ad-hoc URL stream, which has no sources.
  sourceAttempts: readonly SourceAttemptStatus[];

  // The frame rate the page delivered over the window that decided the capture encoder's latest rate report, in frames a second. Null wherever
  // captureFrameRate is.
  sourceFrameRate: Nullable<number>;

  // The intrinsic size of the page's video element as the monitor last read it, as "WIDTHxHEIGHT". Null until the first reading with non-zero dimensions, and
  // null for a native stream, which has no page video to measure.
  sourceResolution: Nullable<string>;
  startTime: string;
  streamingMode: StreamingMode;
  url: string;
}

/**
 * System-wide status information.
 */
export interface SystemStatus {

  browser: {

    // True while the browser is marked unable to start captures. Its running captures continue and new stream requests receive a 503 back-off until a periodic
    // re-check starts a capture again or the relaunch completes.
    captureImpaired: boolean;

    connected: boolean;
    pageCount: number;
  };
  memory: {

    heapUsed: number;
    rss: number;
  };
  streams: {

    active: number;
    limit: number;
  };
  uptime: number;
}

/**
 * The fields of the system status the page header renders: the browser's connection and its relaunch mark, the active stream count, and the stream limit. This
 * is the one statement of what the header renders. The client's system summary is this type and the status dedupe compares exactly these fields, so a field the
 * header starts rendering joins the comparison by joining this type. The page count, the memory figures and the uptime stay out because no client renders them,
 * so a status that differs only in them wakes no subscriber.
 */
export interface RenderedSystemStatus {

  // Whether the browser is connected, and whether it is marked unable to start captures until a re-check clears the mark or the relaunch completes.
  readonly browser: Readonly<Pick<SystemStatus["browser"], "captureImpaired" | "connected">>;

  // The active stream count and the stream limit the header shows beside it.
  readonly streams: Readonly<Pick<SystemStatus["streams"], "active" | "limit">>;
}

/**
 * Initial snapshot sent when an SSE client connects. The channel table catch-up patch, the login alert's view and the Checking views of the login checks in
 * progress are composed beside it at the route layer (routes/streams.ts) - this snapshot covers only the stream and system state that statusEmitter owns.
 */
export interface StatusSnapshot {

  streams: StreamStatus[];
  system: SystemStatus;
}

/**
 * The full set of SSE wire event types. This is broader than the events this emitter dispatches... "snapshot" originates from the route layer (routes/streams.ts)
 * rather than from the in-process status emitter, so it appears in the union but is absent from StatusEmitterEventMap.
 */
export type StatusEventType = "channelUpdate" | "loginAlert" | "loginCheck" | "snapshot" | "streamAdded" | "streamHealthChanged" | "streamRemoved" |
  "systemStatusChanged";

/**
 * Typed event map for status notifications. Ensures event names and argument types are checked at compile time. The channelUpdate payload is intentionally
 * opaque - statusEmitter is a transport for what its senders send, the health bridge's channel-table patch, a ChannelTablePatch in routes/config/channels/table.ts,
 * and the logo population's logos, a patch carrying the logos map alone, each applied by channelTable.applyPatch. The loginAlert and loginCheck payloads are
 * opaque for the same reason: their shapes are LoginAlertView and LoginCheckView in routes/root/loginAlert.ts, which renders each and decides when the alert
 * changed.
 */
interface StatusEmitterEventMap {

  channelUpdate: [patch: unknown];
  loginAlert: [view: unknown];
  loginCheck: [view: unknown];
  streamAdded: [status: StreamStatus];
  streamHealthChanged: [status: StreamStatus];
  streamRemoved: [info: { id: number }];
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
 * Creates the initial StreamStatus object for a new stream. This provides a consistent starting state with all health metrics at their default values.
 * @param options - The stream initialization options.
 * @returns The initial stream status.
 */
export function createInitialStreamStatus(options: {
  captureBitrate?: Nullable<number>;
  captureBitrateMode?: Nullable<VideoBitrateMode>;
  captureCodec?: Nullable<string>;
  channelName: Nullable<string>;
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
    duration: 0,
    escalationLevel: 0,
    hardwareAccelerated: options.hardwareAccelerated ?? false,
    health: "healthy",
    id: options.numericStreamId,
    lastIssueTime: null,
    lastIssueType: null,
    lastRecoveryTime: null,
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
 * began, by its label, its icon and its instants, with the phrase its failure reads, or null for the attempt that played, a source the stream moved off mid-stream and a
 * failed attempt a failover walk began each marked as such. A record still running lists no row.
 * @param attempts - The stream's record of its attempts.
 * @returns The rows the stream's status lists.
 */
export function projectSourceAttempts(attempts: readonly SourceAttempt[]): SourceAttemptStatus[] {

  return attempts.flatMap(({ failover, icon, label, outcome, settledAt, startedAt }) => {

    if((outcome === null) || (settledAt === null)) {

      return [];
    }

    const failed = outcome.kind !== "played";

    return [{ ...((outcome.kind === "failedMidStream") ? { failedMidStream: true } as const : {}), ...((failed && failover) ? { failover: true } as const : {}),
      icon, label, phrase: failed ? outcome.phrase : null, settledAt, startedAt }];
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
 * Projects a system status onto the fields the page header renders. The return type is RenderedSystemStatus, so a field added to that type cannot compile until
 * this projection fills it.
 * @param status - The system status.
 * @returns The fields the header renders.
 */
function projectRenderedStatus(status: SystemStatus): RenderedSystemStatus {

  return {

    browser: { captureImpaired: status.browser.captureImpaired, connected: status.browser.connected },
    streams: { active: status.streams.active, limit: status.streams.limit }
  };
}

/**
 * Reports whether a status differs from the cached one in anything the page header renders, comparing their projections so the comparison reads every field the
 * projection carries. It takes a non-nullable previous so the emit's own null case stays a plain guard rather than a chain of optional accesses.
 * @param previous - The status already cached.
 * @param next - The status about to replace it.
 * @returns True when the rendered state differs.
 */
function isRenderedStateChanged(previous: SystemStatus, next: SystemStatus): boolean {

  return !isDeepStrictEqual(projectRenderedStatus(previous), projectRenderedStatus(next));
}

/**
 * Emits a system status changed event when the status changes a field the page header renders, caching it for the snapshot a connecting client receives.
 * @param status - The updated system status.
 */
export function emitSystemStatusChanged(status: SystemStatus): void {

  // The first emit has no cache to compare against, so it always fires; after that only a change to a field the header renders is worth waking every subscriber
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
      memory: { heapUsed: 0, rss: 0 },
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
 * Emits a channel table update event. The payload is what its sender built: the health bridge's channel table patch, with its rows, counts and render, or the
 * logo population's logos patch. SSE clients that have the channels tab open apply it via channelTable.applyPatch. Used for server-initiated updates that have
 * no associated client request.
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
  const streamAddedHandler = (data: StreamStatus): void => { callback("streamAdded", data); };
  const streamRemovedHandler = (data: { id: number }): void => { callback("streamRemoved", data); };
  const streamHealthChangedHandler = (data: StreamStatus): void => { callback("streamHealthChanged", data); };
  const systemStatusChangedHandler = (data: SystemStatus): void => { callback("systemStatusChanged", data); };

  statusEmitter.on("channelUpdate", channelUpdateHandler);
  statusEmitter.on("loginAlert", loginAlertHandler);
  statusEmitter.on("loginCheck", loginCheckHandler);
  statusEmitter.on("streamAdded", streamAddedHandler);
  statusEmitter.on("streamRemoved", streamRemovedHandler);
  statusEmitter.on("streamHealthChanged", streamHealthChangedHandler);
  statusEmitter.on("systemStatusChanged", systemStatusChangedHandler);

  return (): void => {

    statusEmitter.off("channelUpdate", channelUpdateHandler);
    statusEmitter.off("loginAlert", loginAlertHandler);
    statusEmitter.off("loginCheck", loginCheckHandler);
    statusEmitter.off("streamAdded", streamAddedHandler);
    statusEmitter.off("streamRemoved", streamRemovedHandler);
    statusEmitter.off("streamHealthChanged", streamHealthChangedHandler);
    statusEmitter.off("systemStatusChanged", systemStatusChangedHandler);
  };
}
