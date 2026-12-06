/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * start.ts: The kit's start-ups, which the entry runs ahead of every feature, so the kit's listeners stand before any feature's.
 */

import type { StartUp } from "./startUps.ts";
import { startActions } from "../actions/actions.ts";
import { startChannelTable } from "../channelTable/channelTable.ts";
import { startDropdowns } from "../dropdowns.ts";
import { startImageFallback } from "../render.ts";
import { startModalDialog } from "../dialogs/modal.ts";
import { startQuestion } from "../dialogs/question.ts";
import { startServiceLists } from "../rankedRows/serviceList.ts";
import { startThemeControl } from "../theme/themeControl.ts";
import { startTouchTooltip } from "../tooltip.ts";

/**
 * The kit's start-ups, in the order they run: the action dispatcher's listeners first, so they stand ahead of every feature's document listener, then each kit
 * feature's own start-up, which registers the actions that feature owns and adds its listeners: the menus, the modal dialogs, the question dialog, the service
 * lists, the image fallback, the channel table, the header's theme control and the tooltip a touch screen shows under an icon button. The entry spreads them
 * into its own start-ups, so the page's runner runs each in its own try and one that throws leaves every start-up after it running.
 */
export const KIT_START_UPS: readonly StartUp[] = [

  startActions,
  startDropdowns,
  startModalDialog,
  startQuestion,
  startServiceLists,
  startImageFallback,
  startChannelTable,
  startThemeControl,
  startTouchTooltip
];
