/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streams.ts: Stream management routes for PrismCast.
 */
import type { Express, Request, Response } from "express";
import { collectLoginChecks, refreshLoginAlert } from "./root/loginAlert.ts";
import { getAllStreams, getStream, getStreamCount, getStreamMemoryUsage } from "../streaming/registry.ts";
import { getStatusSnapshot, getStreamStatus, subscribeToStatus } from "../streaming/statusEmitter.ts";
import { sendNotFoundError, sendSuccess, sendValidationError } from "./config/http/envelope.ts";
import { CONFIG } from "../config/index.ts";
import type { ClientTypeCount } from "../streaming/clients.shared.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import type { SnapshotEvent } from "./streams.shared.ts";
import type { StreamHealthStatus } from "../streaming/statusEmitter.shared.ts";
import { buildSnapshotChannelPatch } from "./config/channels/healthBridge.ts";
import { emitCurrentSystemStatus } from "../browser/index.ts";
import { installSseStream } from "./sse.ts";
import { systemClock } from "homebridge-plugin-utils";
import { terminateStream } from "../streaming/lifecycle.ts";

/* The streams endpoint provides visibility into active streams and allows operators to terminate streams via the API. This is useful for debugging and for
 * integrations that need to manage stream lifecycle.
 */

/**
 * Configures the stream management endpoints: listing, termination, and real-time status.
 * @param app - The Express application.
 * @param clock - The clock the stream listing reads its instant from and the status stream's heartbeat arms on. The route aggregator omits it and takes the
 *   system clock.
 */
export function setupStreamsEndpoint(app: Express, clock: Clock = systemClock): void {

  app.get("/streams", (_req: Request, res: Response): void => {

    const now = clock.now();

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
        duration: Math.round((now - streamInfo.startTime) / 1000),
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
   * the system state, the channel table's catch-up, the login alert and the login checks in progress, then receive updates as streams are added, removed, or
   * their health changes, as channel rows change, as the login alert changes, and as a login check starts and reports its result.
   */

  app.get("/streams/status", (req: Request, res: Response): void => {

    const sse = installSseStream(res, clock);

    /* Send the initial snapshot so clients have current state. The wire shape composes the stream/system snapshot owned by statusEmitter with the channel table
     * catch-up patch owned by healthBridge, and the login alert's view and the Checking views of the login checks in progress, which loginAlert owns -
     * assembled here at the route layer so none of those modules needs to know about the others. The Checking views are collected at connect, so a page that
     * reconnects drops a Checking whose check ended while it was away. The login alert's view comes from the alert's refresh, which keeps the view it sends as
     * the one the open pages hold, so the view a login renders after a verified sign-in's silent lapse differs from it and reaches every page. The refresh runs
     * ahead of this page's subscription, so a change it finds reaches the pages already open while this page receives its view once, in the snapshot.
     */
    sse.sendEvent("snapshot", { ...getStatusSnapshot(), channelPatch: buildSnapshotChannelPatch(), loginAlert: refreshLoginAlert(),
      loginChecks: collectLoginChecks() } satisfies SnapshotEvent);

    // Subscribe to status events and forward them to the client; the heartbeat is owned by installSseStream.
    const unsubscribe = subscribeToStatus((eventType, data) => { sse.sendEvent(eventType, data); });

    req.on("close", () => {

      sse.close();
      unsubscribe();
    });
  });
}
