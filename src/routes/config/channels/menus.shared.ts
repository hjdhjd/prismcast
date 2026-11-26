/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * menus.shared.ts: The ids of the channel table's menus, which the server renders once beside the table and the page's channel modules open and fill.
 */

/**
 * The ids of the channel table's menus: the copy menu, the inline tag menu and the Log in and Channel health panel, which every row shares, and the tag filter's
 * menu and the playlist address's menu, which the Tags header opens.
 */
export const CHANNEL_MENU_IDS = {

  copy: "channel-copy-menu",
  playlistHint: "playlist-hint-menu",
  rowTags: "inline-tag-portal",
  sourcePanel: "channel-source-panel",
  tagFilter: "tag-filter-menu"
} as const;
