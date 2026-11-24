/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * theme.shared.ts: The theme choice each browser keeps and the stream health colors, which the server's stylesheet and the page's code read.
 */

/**
 * The theme choice each browser keeps. A forced mode is the value of the root element's attribute and of the stored choice, and Auto is the absence of each, so
 * the page follows the operating system. The page's entry applies the stored choice before the first paint, the stylesheet forces each mode through color-scheme,
 * and the header's theme control steps from Auto through the modes in the order listed here and back to Auto.
 */
export const THEME_CHOICE = {

  attribute: "data-theme",
  modes: [ "light", "dark" ],
  storageKey: "prismcast-theme"
} as const;

/**
 * The stream health colors: each health state's CSS variable reference, which a status dot's style names, so the browser resolves it for the mode the page shows.
 */
export const STREAM_HEALTH_COLORS = {

  buffering: "var(--stream-buffering)",
  error: "var(--stream-error)",
  healthy: "var(--stream-healthy)",
  recovering: "var(--stream-recovering)",
  stalled: "var(--stream-stalled)"
} as const;

/**
 * Returns CSS variable references for stream health colors, mapping each health state to its corresponding CSS variable name, for a reader that indexes the map
 * by a state the wire carries as a string.
 * @returns A fresh copy of the stream health colors.
 */
export function getStreamHealthColorVars(): Record<string, string> {

  return { ...STREAM_HEALTH_COLORS };
}
