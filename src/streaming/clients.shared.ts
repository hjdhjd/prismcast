/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * clients.shared.ts: The client types a stream's status carries, which the server and the page read.
 */

/**
 * Client type classification by protocol.
 */
export type ClientType = "hls" | "mpegts";

/**
 * Count of clients for a specific client type.
 */
export interface ClientTypeCount {

  // Number of clients of this type.
  count: number;

  // The client type.
  type: ClientType;
}
