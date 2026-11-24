/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * icons.ts: The drawing of every channel logo and service icon the server rendered into the page as it loads.
 */
import { channelTable } from "../kit/channelTable.ts";
import { processServiceDisplays } from "../kit/render.ts";

/**
 * Draws every channel logo and service icon the page holds as it loads, the Services panel's among them, which the Services tab then keeps a copy of, so a panel
 * it puts back holds drawn icons. Each change that adds rows or places a panel draws its own again through the same functions.
 */
export function startIcons(): void {

  channelTable.processLogos();
  processServiceDisplays();
}
