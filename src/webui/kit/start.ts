/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * start.ts: The kit's start-up, which the entry runs ahead of every feature, so the kit's listeners stand before any feature's.
 */
import { startActions } from "./actions.ts";
import { startChannelTable } from "./channelTable.ts";
import { startDropdowns } from "./dropdowns.ts";
import { startImageFallback } from "./render.ts";
import { startModalDialog } from "./modal.ts";
import { startQuestion } from "./question.ts";
import { startServiceLists } from "./serviceList.ts";
import { startThemeControl } from "./themeControl.ts";

/**
 * Starts the kit: the action dispatcher's listeners first, so they stand ahead of every feature's document listener, then each kit feature's own start-up, which
 * registers the actions that feature owns and adds its listeners: the menus, the modal dialogs, the question dialog, the service lists, the image fallback, the
 * channel table and the header's theme control.
 * @param signal - The page's signal, which owns every listener the kit adds.
 */
export function startKit(signal: AbortSignal): void {

  startActions(signal);
  startDropdowns(signal);
  startModalDialog(signal);
  startQuestion();
  startServiceLists(signal);
  startImageFallback(signal);
  startChannelTable(signal);
  startThemeControl();
}
