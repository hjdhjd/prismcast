/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * endings.ts: Each way a monitor gives up on a source, and which of them another source could fix.
 */

/* The reason each way the monitor gives up on a source names, keyed by the ending it hands the stream's owner. A termination names it in the stream's end line, so
 * the log says which failure ended each stream, and the endings that share a reason read it from one entry.
 */
export const STREAM_END_REASONS = {

  breakerTripped: "recovery kept failing",
  captureStalled: "capture stalled",
  fallbackUnavailable: "capture fallback unavailable",
  recordingEnded: "recording ended",
  rendererCrashed: "renderer crashed",
  replacementFailed: "tab replacement failed",
  streamLimit: "stream limit reached",
  tabClosed: "tab closed",
  tabStayedStuck: "tab stayed stuck",
  tabUnresponsive: "tab stopped responding",
  videoNeverReady: "video never became ready",
  videoNotFound: "video player not found"
} as const;

// Each way the monitor gives up on the source a stream plays, the ending it hands the stream's owner.
export type StreamEndKind = keyof typeof STREAM_END_REASONS;

/* The endings another source could fix, each with the phrase that follows the source's label when a stream moves off it: each says the source itself stopped
 * playing, which a tune of another source answers. A stream limit screen a recovery meets is fixable as well, since a source on another service answers it, and
 * takes the phrase a tune names a limit by, which the stream's owner reads from the tune's own phrase table, so a limit reads alike at a tune and mid-stream.
 * Every other ending is reached only when no replacement can start, which on a stream given a replacement handler is a browser that can start no capture, and
 * so ends the stream, since another source's tune would meet the same browser.
 */
export const SOURCE_FAILURE_PHRASES = {

  breakerTripped: "kept failing its recovery",
  replacementFailed: "could not replace its tab",
  tabStayedStuck: "stayed stuck through its tab replacements",
  videoNeverReady: "had no video ready to play",
  videoNotFound: "lost its video player"
} as const satisfies Partial<Record<StreamEndKind, string>>;

// An ending another source could fix: one whose phrase the monitor names, or the stream limit screen a recovery met.
export type FixableEnding = keyof typeof SOURCE_FAILURE_PHRASES | "streamLimit";

/**
 * Reads whether another source could fix an ending, the one test the stream's owner applies before it moves a stream.
 * @param ending - The ending the monitor handed.
 * @returns True when the ending is one another source could fix.
 */
export function isFixableEnding(ending: StreamEndKind): ending is FixableEnding {

  return (ending === "streamLimit") || Object.hasOwn(SOURCE_FAILURE_PHRASES, ending);
}
