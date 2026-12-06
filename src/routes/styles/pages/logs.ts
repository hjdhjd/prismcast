/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * logs.ts: The rules of the pages layer for Logs: its controls on one line, and the log viewer, dark in every mode and filling the window beneath them.
 */

import { MAIN_TAB_GROUP, panelIdOf } from "../../root/tabGroups.shared.ts";
import { PANEL_BLOCK_INSET, selectsTab } from "../frame.ts";

/**
 * The root element while Logs is the main tab it selects, which Logs' own rules key off, as does each surface that draws opaque over the log viewer while it
 * shows.
 */
export const ON_LOGS = ":root" + selectsTab(MAIN_TAB_GROUP, "logs");

/**
 * Generates Logs' rules in the pages layer.
 * @returns CSS rules as a string.
 */
export function generateLogsStyles(): string {

  return [

    /* While Logs shows, the page is a column at least the window's height: the tab's panel takes what the bar leaves, and the viewer takes what the panel's
     * title and controls leave, so the viewer ends at the window's foot less the panel's own foot room, however many lines the bar wraps to. A window too short
     * for that leaves the viewer at its least height, and the page scrolls.
     */
    ON_LOGS + " body { display: flex; flex-direction: column; min-height: 100dvh; }",
    ON_LOGS + " #" + panelIdOf(MAIN_TAB_GROUP, "logs") + " { display: flex; flex: auto; flex-direction: column; width: 100%; }",

    // The controls on one line that wraps: the level's label beside its segmented control, Reload History, and the stream's state at the line's end.
    ".log-controls { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; margin: 0 " + PANEL_BLOCK_INSET + " 16px; }",
    ".log-level { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; }",
    ".log-level-label { color: var(--text-secondary); font-size: var(--type-control); font-weight: 600; }",
    ".log-stream-state { margin-left: auto; font-size: var(--type-control); font-weight: 500; white-space: nowrap; }",

    /* The viewer is a card on the dark surface in every mode, which scrolls its lines. A line sets its text in the mono stack and wraps wherever it must, so a long
     * address never widens the viewer. Its time stands quiet in the muted color, an ordinary line's words stand in white beside it, and a level's color takes
     * the rest of its line. It scrolls under the system's own scrollbar in the viewer's colors, over a track that draws nothing, because a track of the
     * viewer's own would draw square across the corners the card rounds.
     */
    ".log-viewer { flex: 1 1 0; min-height: 340px; overflow-y: auto; padding: 14px 16px; background: var(--dark-surface-bg); color: var(--dark-text-primary); " +
      "font-family: var(--font-mono); font-size: var(--type-hint); line-height: 1.6; white-space: pre-wrap; overflow-wrap: anywhere; " +
      "scrollbar-color: var(--dark-scrollbar-thumb) transparent; }",
    ".log-error { color: var(--dark-text-error); }",
    ".log-warn { color: var(--dark-text-warn); }",
    ".log-debug { color: var(--dark-text-debug); }",
    ".log-time, .log-muted, .log-connecting { color: var(--dark-text-muted); }"
  ].join("\n");
}
