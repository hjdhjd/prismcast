/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * theme.shared.ts: The theme choice each browser keeps with the modes it forces, the stream health colors and the attribute that names a health state, which the
 * server's stylesheet and theme control and the page's code read.
 */
import type { StreamHealthStatus } from "../streaming/statusEmitter.shared.ts";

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
 * A mode the theme choice forces.
 */
export type ThemeMode = (typeof THEME_CHOICE.modes)[number];

/**
 * The attribute that names the health state an element shows, a status dot or a stream's row. The server's markup and the page's code write the state here, and
 * the stylesheet colors the element from it.
 */
export const HEALTH_ATTRIBUTE = "data-health";

/**
 * The stream health colors: each health state the status stream sends, with its CSS variable reference. The stylesheet writes from them the rule that colors a
 * status dot naming the state and the rule that tints a stream's row in every state but healthy, so the browser resolves each for the mode the page shows.
 */
export const STREAM_HEALTH_COLORS = {

  buffering: "var(--stream-buffering)",
  error: "var(--stream-error)",
  healthy: "var(--stream-healthy)",
  recovering: "var(--stream-recovering)",
  stalled: "var(--stream-stalled)"
} as const satisfies Readonly<Record<StreamHealthStatus, string>>;
