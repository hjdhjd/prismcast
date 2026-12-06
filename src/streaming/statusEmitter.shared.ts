/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * statusEmitter.shared.ts: The wire types of the status stream: each stream's status and its removal, the system's status, the snapshot the emitter owns and the
 * event types, which the server sends and the page reads.
 */

import type { CaptureSurfaceReason } from "../config/captureSurface.shared.ts";
import type { ClientTypeCount } from "./clients.shared.ts";
import type { Nullable } from "../types/common.shared.ts";
import type { StreamingMode } from "../types/streaming.shared.ts";
import type { VIDEO_BITRATE_MODES } from "../types/config.shared.ts";

/* These interfaces define the structure of status updates sent to SSE clients. StreamStatus contains per-stream health information, while SystemStatus contains
 * overall system health.
 */

/**
 * Health classification for a stream based on its current state.
 */
export type StreamHealthStatus = "buffering" | "error" | "healthy" | "recovering" | "stalled";

/**
 * One source a stream's tune tried, as the status display names it: the source's label, the phrase its failure follows the label with, how long its attempt took
 * and the epoch millisecond instant it settled at.
 */
export interface SourceAttemptStatus {

  // How long the attempt took, in milliseconds, from its start to its settle, measured on the monotonic clock, so a step of the time of day while it ran leaves
  // the figure alone.
  readonly durationMs: number;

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

  // The time of day the attempt settled at, in epoch milliseconds.
  readonly settledAt: number;
}

/**
 * Detailed status information for a single stream.
 */
export interface StreamStatus {

  bufferingDuration: Nullable<number>;

  // The stream's video bitrate in bits a second, the rate its capture encodes at. Null for a native stream, which encodes nothing locally.
  captureBitrate: Nullable<number>;

  // The bitrate mode the capture's encoder resolved. Null for a native stream, and for a capture stream before its capture has resolved an encoder.
  captureBitrateMode: Nullable<typeof VIDEO_BITRATE_MODES[number]>;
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

  // The time of day the issue the stream's Last issue line names began, in epoch milliseconds. Null until the stream meets one.
  lastIssueTime: Nullable<number>;

  // The issue the stream's Last issue line names. Null until the stream meets one.
  lastIssueType: Nullable<string>;

  /* How long the stream's last recovery took in milliseconds, the figure its "Recovered in" line logs and the page shows in whole seconds, timed from the failure's
   * start to the recovery the monitor confirmed. Null from the moment an issue begins until a recovery is confirmed, and null on a native stream's status.
   */
  lastRecoveryDurationMs: Nullable<number>;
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

  // The process's resident memory, in whole megabytes, the figure the Overview's System card shows.
  memory: number;
  streams: {

    active: number;
    limit: number;
  };

  // How long the process has run, in seconds, which the page counts Running for on from.
  uptime: number;
}

/**
 * The fields of the system status the page renders: the browser's connection and its relaunch mark, the active stream count, the stream limit and the memory.
 * This is the one statement of what the page renders from a status. The client's system summary is this type and the status dedupe compares exactly these
 * fields, so a field the page starts rendering joins the comparison by joining this type, and the memory compares in the whole megabytes it is carried in. The
 * page count stays out because no client renders it, and the uptime because it moves every second, so the page counts Running for on from the uptime each
 * status carries rather than the dedupe sending one a second.
 */
export interface RenderedSystemStatus {

  // Whether the browser is connected, and whether it is marked unable to start captures until a re-check clears the mark or the relaunch completes.
  readonly browser: Readonly<Pick<SystemStatus["browser"], "captureImpaired" | "connected">>;

  // The process's resident memory, in whole megabytes.
  readonly memory: SystemStatus["memory"];

  // The active stream count and the stream limit the page shows beside it.
  readonly streams: Readonly<Pick<SystemStatus["streams"], "active" | "limit">>;
}

/**
 * Initial snapshot sent when an SSE client connects. The channel table catch-up patch, the login alert's view and the Checking views of the login checks in
 * progress are composed beside it at the route layer (routes/endpoints/streams.ts) - this snapshot covers only the stream and system state that statusEmitter owns.
 */
export interface StatusSnapshot {

  streams: StreamStatus[];
  system: SystemStatus;
}

/**
 * A stream's removal, sent when the stream ends: the id of the stream the page drops.
 */
export interface StreamRemoval {

  readonly id: StreamStatus["id"];
}

/**
 * The full set of SSE wire event types. This is broader than the events this emitter dispatches... "snapshot" originates from the route layer
 * (routes/endpoints/streams.ts) rather than from the in-process status emitter, so it appears in the union but is absent from the emitter's event map in
 * statusEmitter.ts.
 */
export type StatusEventType = "channelUpdate" | "loginAlert" | "loginCheck" | "overviewFacts" | "snapshot" | "streamAdded" | "streamHealthChanged" |
  "streamRemoved" | "systemStatusChanged";
