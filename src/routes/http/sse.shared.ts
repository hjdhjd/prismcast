/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sse.shared.ts: The event streams' heartbeat, which the server's stream transport sends and the page's streams listen for and time their staleness check by.
 */

/**
 * How often the server sends the heartbeat on each event stream, in milliseconds, which keeps the connection alive through proxies and lets a page find a stream
 * gone quiet.
 */
export const HEARTBEAT_INTERVAL_MS = 30000;

/**
 * The name of the event the heartbeat is sent as.
 */
export const HEARTBEAT_EVENT = "heartbeat";
