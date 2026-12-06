/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * logs.ts: Log viewing endpoint for PrismCast.
 */

import type { Express, Request, Response } from "express";
import type { LogLevelFilter, LogsResponse } from "./logs.shared.ts";
import { isConsoleLogging, subscribeToLogs } from "../../utils/index.ts";
import { sendErrorResponse, sendValidationError } from "../config/http/envelope.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import { LOG_LEVEL_FILTERS } from "./logs.shared.ts";
import type { LogEntry } from "../../utils/index.ts";
import type { Nullable } from "../../types/index.ts";
import { SERVER_FAILURE_STATUS } from "../config/http/envelope.shared.ts";
import fs from "node:fs";
import { getLogFilePath } from "../../config/paths.ts";
import { installSseStream } from "../http/sse.ts";
import { systemClock } from "homebridge-plugin-utils";

const { promises: fsPromises } = fs;

/* Log entries are parsed from the log file format: [YYYY/MM/DD HH:MM:SS.mmm [AM|PM]] [LEVEL] message. The timestamp carries a three-digit millisecond field and an
 * optional AM/PM suffix, matching the precise pattern defined at LOG_LINE_PATTERN below. The level prefix is present for debug, warn, and error entries; info entries
 * have no prefix.
 */

/* The levels a caller may filter on are the ones the log viewer offers (logs.shared.ts). A level outside them is answered as a validation error rather than
 * quietly ignored: a caller that misspells a level otherwise receives every entry and has no way to tell that its filter did nothing. The answer lists the levels
 * in alphabetical order.
 */
const VALID_LEVELS: readonly LogLevelFilter[] = LOG_LEVEL_FILTERS.map(({ level }) => level).toSorted();

/**
 * Tests whether a raw query value names a level a caller may filter on. Express types a repeated query parameter as an array, so the string check rejects
 * `?level=a&level=b` alongside any unrecognized level name.
 * @param value - The raw query parameter value.
 * @returns True when the value is one of the recognized level filters.
 */
function isLogLevelFilter(value: unknown): value is LogLevelFilter {

  return (typeof value === "string") && VALID_LEVELS.some((level) => level === value);
}

/**
 * Answers a request whose level query parameter names no recognized level. An absent or empty value is not a rejection - the log viewer's "All" option submits
 * the empty string, which means no filter at all. Each log endpoint runs this before doing any other work, which is what lets the SSE endpoint answer with a
 * plain JSON body instead of opening a stream it would have to tear down a moment later.
 * @param level - The raw level query parameter.
 * @param res - The Express response object a validation error is sent on.
 * @returns True when a validation error was sent and the caller must stop; false when the value is usable.
 */
function rejectUnrecognizedLevel(level: unknown, res: Response): boolean {

  if((level === undefined) || (level === "") || isLogLevelFilter(level)) {

    return false;
  }

  sendValidationError(res, { error: "The log level must be one the log viewer offers.", validLevels: [...VALID_LEVELS] });

  return true;
}

/* The log file uses a consistent format that can be parsed with a regular expression. Each line starts with a bracketed timestamp, optionally followed by a bracketed
 * level indicator, then the message content. Log files may contain ANSI color codes for terminal viewing, which are stripped before parsing.
 */

// Pattern to match ANSI escape sequences (SGR - Select Graphic Rendition).
// eslint-disable-next-line no-control-regex
const ANSI_PATTERN = /\x1b\[[0-9;]*m/g;

// Pattern to match log entries: [timestamp] optional [LEVEL] or [LEVEL:category] message. The timestamp includes an optional AM/PM suffix to match the 12-hour
// format produced by the file logger. The category suffix handles the DEBUG:category format while remaining backward-compatible with plain [DEBUG] entries.
const LOG_LINE_PATTERN = /^\[(\d{4}\/\d{2}\/\d{2} \d{2}:\d{2}:\d{2}\.\d{3}(?: [AP]M)?)\] (?:\[(WARN|ERROR|DEBUG(?::[^\]]+)?)\] )?(.*)$/;

/**
 * Strips ANSI escape codes from a string. Used to clean log file lines that may contain terminal color codes.
 * @param text - The text that may contain ANSI codes.
 * @returns The text with all ANSI codes removed.
 */
function stripAnsiCodes(text: string): string {

  return text.replace(ANSI_PATTERN, "");
}

/**
 * Parses a single log line into a structured entry.
 * @param line - The raw log line from the file.
 * @returns The parsed log entry, or null if the line does not match the expected format.
 */
function parseLogLine(line: string): Nullable<LogEntry> {

  // Strip ANSI color codes before parsing.
  const cleanLine = stripAnsiCodes(line);
  const match = LOG_LINE_PATTERN.exec(cleanLine);

  if(!match) {

    return null;
  }

  // LOG_LINE_PATTERN always yields exactly three capture groups in this positional order, so the cast onto a fixed tuple is sound: group 1 (timestamp) and
  // group 3 (message) always participate, while group 2 (the level) is the only optional one and is therefore typed as string | undefined.
  const [ , timestamp, levelStr, message ] = match as unknown as [string, string, string | undefined, string];

  let level: "debug" | "error" | "info" | "warn" = "info";
  let categoryTag: string | undefined;

  if(levelStr?.startsWith("DEBUG")) {

    level = "debug";

    // Extract the category suffix from "DEBUG:tuning:hulu" -> "tuning:hulu". This preserves category information for web UI rendering so file-loaded entries
    // display the same [DEBUG:category] badge as live SSE entries.
    const colonIndex = levelStr.indexOf(":");

    if(colonIndex !== -1) {

      categoryTag = levelStr.substring(colonIndex + 1);
    }
  } else if(levelStr === "WARN") {

    level = "warn";
  } else if(levelStr === "ERROR") {

    level = "error";
  }

  const entry: LogEntry = { level, message, timestamp };

  if(categoryTag) {

    entry.categoryTag = categoryTag;
  }

  return entry;
}

/**
 * Reads and parses the log file, returning the most recent entries.
 * @param lines - Maximum number of entries to return, an entry counted once however many file lines its message spans.
 * @param levelFilter - The validated level to narrow to, or null for every level.
 * @returns The parsed log entries and metadata.
 */
async function readLogEntries(lines: number, levelFilter: Nullable<LogLevelFilter>): Promise<LogsResponse> {

  // Check if using console logging mode (no file logs available).
  if(isConsoleLogging()) {

    return { entries: [], filtered: 0, mode: "console", total: 0 };
  }

  const logFilePath = getLogFilePath(CONFIG);

  try {

    const content = await fsPromises.readFile(logFilePath, "utf-8");
    const allLines = content.split("\n").filter((line) => line.trim().length > 0);

    /* A line that does not open with a timestamp is the continuation of the entry above it - a value that spans several lines, a relayed browser error, a
     * stack - so it joins that entry's message after a newline, and the entry reads back whole. A line with no entry above it has nothing to join and is
     * dropped. A last line the logger has only partly written when the file is read can miss the timestamp match and join the entry above it until a later
     * read finds it whole.
     */
    const allEntries: LogEntry[] = [];

    for(const line of allLines) {

      const entry = parseLogLine(line);
      const previous = allEntries.at(-1);

      if(entry) {

        allEntries.push(entry);
      } else if(previous) {

        previous.message += "\n" + stripAnsiCodes(line);
      }
    }

    const total = allEntries.length;

    // The total above already reflects every parsed entry; filtering below only narrows what is returned in filteredEntries.
    let filteredEntries = allEntries;

    if(levelFilter) {

      filteredEntries = allEntries.filter((entry) => entry.level === levelFilter);
    }

    const filtered = filteredEntries.length;

    // Return the most recent entries, the last N of them.
    const recentEntries = filteredEntries.slice(-lines);

    return { entries: recentEntries, filtered, mode: "file", total };
  } catch(error) {

    // File does not exist or is unreadable.
    if((error as NodeJS.ErrnoException).code === "ENOENT") {

      return { entries: [], filtered: 0, mode: "file", total: 0 };
    }

    throw error;
  }
}

/* The /logs endpoint provides access to recent application log entries. It supports query parameters for filtering and limiting results, and returns JSON data
 * suitable for both API consumption and the landing page log viewer.
 */

/**
 * The count of parsed log entries a request answers with when it names no count, or one outside the bounds.
 */
export const DEFAULT_LOG_ENTRIES = 100;

/**
 * The most parsed log entries one request answers with, which bounds how much of the log a single JSON answer carries.
 */
export const MAX_LOG_ENTRIES = 1000;

/**
 * Creates the logs endpoint for viewing application log entries.
 * @param app - The Express application.
 * @param clock - The clock the log stream's heartbeat arms on. The route aggregator omits it and takes the system clock.
 */
export function setupLogsEndpoint(app: Express, clock: Clock = systemClock): void {

  app.get("/logs", async (req: Request, res: Response): Promise<void> => {

    // Parse query parameters. A count that is no number, or one outside the bounds, answers the default.
    const linesParam = parseInt(req.query["lines"] as string, 10);
    const lines = (!Number.isNaN(linesParam) && (linesParam > 0) && (linesParam <= MAX_LOG_ENTRIES)) ? linesParam : DEFAULT_LOG_ENTRIES;
    const level = req.query["level"];

    if(rejectUnrecognizedLevel(level, res)) {

      return;
    }

    try {

      const logsResponse = await readLogEntries(lines, isLogLevelFilter(level) ? level : null);

      // GET /logs success path is a data response, not an envelope - the client (loadLogs in webui/logs/logs.ts) consumes `data.mode` and `data.entries`
      // directly. We deliberately do not wrap with sendSuccess here, since adding `success: true` would change the response contract from "data shape" to
      // "envelope shape" on a read-only endpoint without any consumer needing the marker. The error path below DOES carry the envelope marker because that is
      // the disambiguator clients (and the cross-tree drift sweep at test/integration/routes/error-envelope.test.ts) use to detect failure responses across the surface.
      res.json(logsResponse);
    } catch {

      // We ship the failure response with the same field shape the success path uses (entries/filtered/mode/total) plus the canonical envelope marker so the
      // log viewer can render an empty state without branching on response shape. The polymorphic sendErrorResponse rich-payload form attaches `success: false`
      // and ships at 500 verbatim.
      sendErrorResponse(res, { entries: [], error: "Failed to read log file.", filtered: 0, mode: "file", total: 0 }, SERVER_FAILURE_STATUS);
    }
  });

  /* The /logs/stream endpoint provides real-time log entries via Server-Sent Events. Connected clients receive log entries as they are written, eliminating the need
   * for polling. The connection remains open until the client disconnects.
   */

  app.get("/logs/stream", (req: Request, res: Response): void => {

    const level = req.query["level"];

    // The level is validated ahead of installSseStream so a rejected request answers with an ordinary JSON error instead of an event stream whose headers are
    // already on the wire, which an EventSource client would surface as a connection that opened and then went silent.
    if(rejectUnrecognizedLevel(level, res)) {

      return;
    }

    const filterLevel = isLogLevelFilter(level) ? level : null;
    const sse = installSseStream(res, clock);

    // Subscribe to log entries and forward them as unnamed SSE data events; the heartbeat is owned by installSseStream.
    const unsubscribe = subscribeToLogs((entry) => {

      if(filterLevel && (entry.level !== filterLevel)) {

        return;
      }

      sse.sendEvent(null, entry);
    });

    // Unsubscribe from the shared log emitter and stop the SSE heartbeat when the client disconnects, so a departed client does not leave a listener
    // registered on subscribeToLogs or receive writes attempted against an already-closed connection.
    req.on("close", () => {

      sse.close();
      unsubscribe();
    });
  });
}
