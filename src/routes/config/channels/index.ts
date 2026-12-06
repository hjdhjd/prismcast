/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.ts: Barrel re-export for the channels subdirectory.
 */

export type { ChannelTableCounts, ChannelTablePatch } from "./table.shared.ts";
export { OPTIONAL_COLUMNS, VALID_OPTIONAL_COLUMNS, buildChannelTablePatch, buildChannelTableState, generateChannelRowHtml, generateChannelSummary,
  generateChannelToolbar, generateChannelsPanel, generateTagFilterContent, generateTagManagerBody } from "./table.ts";
export { generateServicesLink, generateServicesPanel } from "./servicesPanel.ts";
export { setupChannelRoutes } from "./setup.ts";
