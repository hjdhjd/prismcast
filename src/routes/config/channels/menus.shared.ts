/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * menus.shared.ts: The ids of the channel table's menus, which the server renders once beside the table and the page's channel modules open and fill, and the
 * attribute a row's More button names its channel's act by.
 */

/**
 * The ids of the channel table's menus: the More menu, the inline tag menu and the Log in and Channel health panel, which every row shares, and the tag filter's
 * menu and the playlist address's menu, which the Tags header opens.
 */
export const CHANNEL_MENU_IDS = {

  more: "channel-more-menu",
  playlistHint: "playlist-hint-menu",
  rowTags: "inline-tag-portal",
  sourcePanel: "channel-source-panel",
  tagFilter: "tag-filter-menu"
} as const;

/**
 * The attribute a row's More button names the act its channel takes by, and each of the More menu's channel items names its own act by, so the menu shows the one
 * item the row's channel takes.
 */
export const CHANNEL_ACT_ATTRIBUTE = "data-channel-act";
