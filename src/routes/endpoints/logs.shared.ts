/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * logs.shared.ts: The logs route's answer and the levels it filters on, which the route sends and reads, the server's markup offers in the log viewer's level
 * filter, and the page's log viewer draws its history from, and the count of entries the log viewer asks the route for.
 */

import type { LogEntry } from "../../utils/logging/logEmitter.shared.ts";

/**
 * The count of the most recent log entries the log viewer asks the logs route for as it draws its history.
 */
export const LOG_VIEWER_ENTRIES = 500;

/* The levels a caller may filter on, each with the name the log viewer's level filter gives it, listed in the filter's order, most severe first, after the filter's
 * All, which asks for no level. Debug is absent because debug entries are gated at the logging source through the PRISMCAST_DEBUG category filter (see
 * utils/logging/debugFilter.ts) rather than through the route's query parameter, so asking for it there could never narrow anything.
 */
export const LOG_LEVEL_FILTERS = [

  { label: "Errors", level: "error" },
  { label: "Warnings", level: "warn" },
  { label: "Info", level: "info" }
] as const;

/**
 * A level a caller may filter the log on.
 */
export type LogLevelFilter = (typeof LOG_LEVEL_FILTERS)[number]["level"];

/**
 * The logs route's answer: the most recent entries the request asked for, how many entries the level filter kept and how many the log file held, and whether
 * PrismCast logs to the file the route reads or to the console, which keeps nothing to read.
 */
export interface LogsResponse {

  entries: LogEntry[];
  filtered: number;
  mode: "console" | "file";
  total: number;
}
