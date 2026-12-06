/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * icons.ts: The drawing of every service icon the server rendered into the page as it loads. The server draws each channel logo into its row itself.
 */

import { processServiceDisplays } from "../kit/render.ts";

/**
 * Draws every service icon the page holds as it loads, the Services panel's among them, which the Services tab then keeps a copy of, so a panel it puts back
 * holds drawn icons. Each change that adds spans draws its own again through the same function, and each channel logo arrives drawn in its row.
 */
export function startIcons(): void {

  processServiceDisplays();
}
