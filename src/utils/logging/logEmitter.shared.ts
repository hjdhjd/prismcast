/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * logEmitter.shared.ts: The log entry the log viewer reads, which the log emitter streams and the logs route parses from the log file.
 */

/**
 * A structured log entry, serialized to the log viewer: each entry the log emitter streams as it is written, and each the logs route reads back from the log file.
 */
export interface LogEntry {

  categoryTag?: string;
  level: "debug" | "error" | "info" | "warn";
  message: string;
  timestamp: string;
}
