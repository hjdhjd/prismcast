/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streams.ts: Stream management routes for PrismCast.
 */

import type { Express, Request, Response } from "express";
import type { StreamHealthStatus, StreamStatus, SystemStatus } from "../../streaming/statusEmitter.shared.ts";
import { collectLoginChecks, refreshLoginAlert } from "../root/loginAlert.ts";
import { emitCurrentSystemStatus, readProcessStatus } from "../../streaming/systemStatus.ts";
import { getAllStreams, getStream, getStreamCount, getStreamMemoryUsage } from "../../streaming/registry.ts";
import { getStatusSnapshot, getStreamStatus, streamDurationAt, subscribeToStatus } from "../../streaming/statusEmitter.ts";
import { sendNotFoundError, sendSuccess, sendValidationError } from "../config/http/envelope.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { ClientTypeCount } from "../../streaming/clients.shared.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import type { SnapshotEvent } from "./streams.shared.ts";
import { buildSnapshotChannelPatch } from "../config/channels/healthBridge.ts";
import { installSseStream } from "../http/sse.ts";
import { refreshOverviewFacts } from "../root/overview/overviewFacts.ts";
import { systemClock } from "homebridge-plugin-utils";
import { terminateStream } from "../../streaming/lifecycle.ts";

/* The streams endpoint provides visibility into active streams and allows operators to terminate streams via the API. This is useful for debugging and for
 * integrations that need to manage stream lifecycle.
 */

// How often the system status is sent while a page holds the status stream, in milliseconds, so the memory an open page shows is never more than this old.
const SYSTEM_STATUS_INTERVAL_MS = 60000;

/**
 * Reads the system status a page opens on: the last one the status dedupe let through, with the process's uptime and memory read fresh. Neither moves the status
 * by itself beyond a whole megabyte, so on a quiet server the cached readings can be days old, and the page counts Running for on from the uptime it receives.
 * @returns The system status.
 */
export function readSystemStatus(): SystemStatus {

  return { ...getStatusSnapshot().system, ...readProcessStatus() };
}

/**
 * Reads the stream statuses a page opens on: each status the emitter holds, its running time counted at the connect from its stream's monotonic start, since a
 * stored status carries the count of its last send. A status whose stream has left the registry keeps its stored count, which production never meets, because a
 * stream's end removes its entry and its status in one frame. The stored statuses are left as they are.
 * @param nowMonotonic - The connect's monotonic reading, in milliseconds.
 * @returns The statuses.
 */
function readStreamStatuses(nowMonotonic: number): StreamStatus[] {

  return getStatusSnapshot().streams.map((status) => {

    const entry = getStream(status.id);

    return entry ? { ...status, duration: streamDurationAt(entry.startMonotonic, nowMonotonic) } : status;
  });
}

/**
 * Configures the stream management endpoints: listing, termination, and real-time status.
 * @param app - The Express application.
 * @param clock - The clock the stream listing and the snapshot read their monotonic reading from and the status stream's heartbeat arms on. The route
 *   aggregator omits it and takes the system clock.
 */
export function setupStreamsEndpoint(app: Express, clock: Clock = systemClock): void {

  /* The system status is emitted on a stream or Chrome event, and the dedupe lets through only a change the page renders, so while a page holds the status stream
   * a timer emits the current status once a minute, which the dedupe sends on whenever the memory has moved a whole megabyte. The timer starts with the first
   * page that opens the stream and stops when the last one closes, so a server no page watches reads nothing on a timer.
   */
  let statusPages = 0;
  let statusTimer: Nullable<Disposable> = null;

  app.get("/streams", (_req: Request, res: Response): void => {

    const nowMonotonic = clock.monotonic();

    const streams: {
      channel: Nullable<string>;
      clientCount: number;
      clients: ClientTypeCount[];
      duration: number;
      escalationLevel: number;
      health: StreamHealthStatus;
      id: number;
      logoUrl: string;
      memory: { initSegment: number; segments: number; total: number };
      recoveryAttempts: number;
      showName: string;
      startTime: string;
      url: string;
    }[] = [];

    for(const streamInfo of getAllStreams()) {

      const status = getStreamStatus(streamInfo.id);

      streams.push({

        channel: streamInfo.channelName,
        clientCount: status?.clientCount ?? 0,
        clients: status?.clients ?? [],
        duration: streamDurationAt(streamInfo.startMonotonic, nowMonotonic),
        escalationLevel: status?.escalationLevel ?? 0,
        health: status?.health ?? "healthy",
        id: streamInfo.id,
        logoUrl: status?.logoUrl ?? "",
        memory: getStreamMemoryUsage(streamInfo),
        recoveryAttempts: status?.recoveryAttempts ?? 0,
        showName: status?.showName ?? "",
        startTime: new Date(streamInfo.startTime).toISOString(),
        url: streamInfo.url
      });
    }

    res.json({

      count: getStreamCount(),
      limit: CONFIG.streaming.maxConcurrentStreams,
      streams: streams
    });
  });

  // Stream termination endpoint. Uses the authoritative terminateStream() function for consistent cleanup of all resources (segmenter, capture stream, channel
  // mapping, client tracking, SSE events).
  app.delete("/streams/:id", (req: Request, res: Response): void => {

    const streamIdParam = parseInt((req.params as { id: string }).id);

    if(Number.isNaN(streamIdParam)) {

      sendValidationError(res, "Invalid stream ID.");

      return;
    }

    const streamInfo = getStream(streamIdParam);

    if(!streamInfo) {

      sendNotFoundError(res, "Stream not found.");

      return;
    }

    terminateStream(streamIdParam, streamInfo.info.storeKey, "API request");
    void emitCurrentSystemStatus();

    sendSuccess(res, { data: { streamId: streamIdParam }, message: "Stream terminated." });
  });

  /* The /streams/status endpoint provides real-time stream and system status via Server-Sent Events. Connected clients receive an initial snapshot of all streams,
   * the system state, the channel table's catch-up, the login alert, the login checks in progress and the Overview's facts, then receive updates as streams are
   * added, removed, or their health changes, as channel rows change, as the login alert changes, as a login check starts and reports its result, and as the
   * Overview's facts change.
   */

  app.get("/streams/status", (req: Request, res: Response): void => {

    const sse = installSseStream(res, clock);

    /* Send the initial snapshot so clients have current state. The wire shape composes the stream/system snapshot owned by statusEmitter with the channel table
     * catch-up patch owned by healthBridge, the login alert's view and the Checking views of the login checks in progress, which loginAlert owns, and the
     * Overview's facts, which overviewFacts owns - assembled here at the route layer so none of those modules needs to know about the others. The Checking views
     * are collected at connect, so a page that reconnects drops a Checking whose check ended while it was away. The login alert's view and the facts each come
     * from their own refresh, which keeps what it sends as what the open pages hold, so the view a login renders after a verified sign-in's silent lapse
     * differs from it and reaches every page. Each refresh runs ahead of this page's subscription, so a change it finds reaches the pages already open while
     * this page receives it once, in the snapshot. The system status carries the process's uptime and memory as they stand at the connect rather than as the
     * dedupe last let them through, and each stream its running time as it stands at the connect.
     */
    sse.sendEvent("snapshot", { channelPatch: buildSnapshotChannelPatch(), loginAlert: refreshLoginAlert(), loginChecks: collectLoginChecks(),
      overviewFacts: refreshOverviewFacts(), streams: readStreamStatuses(clock.monotonic()), system: readSystemStatus() } satisfies SnapshotEvent);

    // Subscribe to status events and forward them to the client; the heartbeat is owned by installSseStream.
    const unsubscribe = subscribeToStatus((eventType, data) => { sse.sendEvent(eventType, data); });

    statusPages++;
    statusTimer ??= clock.schedule(() => { void emitCurrentSystemStatus(); }, SYSTEM_STATUS_INTERVAL_MS, { repeat: true });

    req.on("close", () => {

      sse.close();
      unsubscribe();
      statusPages--;

      if(statusPages === 0) {

        statusTimer?.[Symbol.dispose]();
        statusTimer = null;
      }
    });
  });
}
