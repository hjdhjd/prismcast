/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streaming.shared.ts: The stream session types the server and the page read.
 */

/**
 * Streaming mode for an active stream. "capture" records the tab through PrismCast's capture extension. "native" intercepts the service's HLS stream and consumes it
 * directly in Node, bypassing screen capture entirely.
 */
export type StreamingMode = "capture" | "native";
