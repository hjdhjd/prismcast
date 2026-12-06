/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * segmented.ts: The rules of the components layer for the segmented control the subtab bars, the channel editor's tabs and the log viewer's level draw as.
 */

import { CHANNELS_SUBTAB_GROUP, CONFIG_SUBTAB_GROUP } from "../../root/tabGroups.shared.ts";
import { EDITOR_TABS } from "../../config/channels/editor.shared.ts";
import { selectedButtonSelector } from "../frame.ts";

/* Each bar of tabs inside a page draws as one segmented control: a quiet track holding its tabs as segments, the chosen segment lifted onto the card surface in
 * the heading color. Each bar keeps its markup, its roles and its arrow keys, so the look reads the selection each bar already carries: a subtab bar's from the
 * root element's attribute for its group, which the page sets before the first paint, and the editor's from its tabs' aria-selected. A bar wraps its segments
 * rather than cutting one at a narrow width.
 *
 * The log viewer's level is a radio group drawn the same way, each choice a segment whose radio lies unseen over it, so the radio takes the press, the focus and
 * the arrow keys a radio group's choices take, and draws the focus ring at the segment's edge, while the segment holding the checked radio reads as chosen.
 */

/**
 * Generates the rules of the segmented control.
 * @returns CSS rules as a string.
 */
export function generateSegmentedStyles(): string {

  // Each segment: a subtab bar's button, an editor tab's and a log level's choice.
  const segments = [ CONFIG_SUBTAB_GROUP.buttonClass, CHANNELS_SUBTAB_GROUP.buttonClass, EDITOR_TABS.buttonClass, "log-level-choice" ].map((name) => "." + name);
  const chosen = [

    selectedButtonSelector(CONFIG_SUBTAB_GROUP),
    selectedButtonSelector(CHANNELS_SUBTAB_GROUP),
    "." + EDITOR_TABS.buttonClass + "[aria-selected=\"true\"]",
    ".log-level-choice:has(> .log-level-radio:checked)"
  ].join(", ");

  return [

    ".subtab-bar, .channels-subtab-bar, .channel-editor-tabs, .log-level-choices { display: flex; flex-wrap: wrap; gap: 2px; box-sizing: border-box; " +
      "width: fit-content; max-width: 100%; padding: 3px; border-radius: var(--radius-lg); background: var(--surface-quiet); }",
    ".channel-editor-tabs { margin-bottom: 16px; }",
    segments.join(", ") + " { padding: 5px 14px; border: none; border-radius: var(--radius-md); background: none; " +
      "color: var(--text-secondary); font: inherit; font-size: var(--type-control); font-weight: 500; cursor: pointer; transition: color 0.2s, background-color 0.2s; }",
    segments.map((segment) => segment + ":hover").join(", ") + " { color: var(--text-primary); }",
    chosen + " { background: var(--surface-card); color: var(--text-heading); font-weight: 600; box-shadow: 0 1px 2px var(--shadow-segment); }",
    ".log-level-choice { position: relative; }",
    ".log-level-radio { position: absolute; inset: 0; width: 100%; height: 100%; margin: 0; border-radius: inherit; appearance: none; cursor: inherit; }"
  ].join("\n");
}
