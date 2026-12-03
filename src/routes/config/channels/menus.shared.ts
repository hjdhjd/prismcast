/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * menus.shared.ts: The ids of the channel table's menus, of its Quick Actions sections an optional column gates, of its one editor shell, of the Tag Manager and
 * of the Service Setup and Browse Channels dialogs, with the name of Service Setup's flag, which the server renders once beside the table and the page's channel
 * and services modules open, fill, show and read, the tag filter's toggle with the words it shows, which the server renders and the page's channel table
 * redraws, Show disabled's box and the class the table takes while it hides disabled channels, which the server renders, the page writes and the stylesheet
 * hides rows by, the attribute a row's More button names its channel's act by, and the predefined channel scopes with the names the Quick Actions menu shows
 * them by, which the server renders the menu's rows from and accepts a bulk toggle's scope by, the page's toast names a scope's channels by and Help's guide
 * names the menu's rows by.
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
 * Show disabled's names: the id of its box in the table options, and the class the channel table carries while it hides the disabled predefined channels, which
 * the server renders, the page's toggle and its start-up write as the box reads, and the channel table's stylesheet hides those rows by.
 */
export const SHOW_DISABLED = {

  box: "show-disabled-toggle",
  hidingClass: "hide-disabled"
} as const;

/**
 * The attribute a row's More button names the act its channel takes by, and each of the More menu's channel items names its own act by, so the menu shows the one
 * item the row's channel takes.
 */
export const CHANNEL_ACT_ATTRIBUTE = "data-channel-act";

/**
 * The ids of the Quick Actions sections an optional column gates, by the column's field, and of the divider above them, which shows while any of them shows, and
 * under the Tags column's field the ids of its Tag Channels section and of that section's own divider, which the server renders only while the tag vocabulary
 * holds a tag. The shared divider counts the sections under sections alone, since a shared divider showing above the Tags divider would stack one rule on
 * another. The server renders each section and the Tags divider hidden while its column is, and the page's column picker shows and hides them as their columns
 * change.
 */
export const QUICK_ACTION_IDS = {

  divider: "quick-action-divider",
  sections: {

    channelNumber: "quick-action-autonumber",
    hdhrEnabled: "quick-action-hdhr"
  },
  tags: {

    divider: "quick-action-tags-divider",
    section: "quick-action-tags"
  }
} as const;

/**
 * The predefined channel scopes the Quick Actions menu toggles, each key the scope a toggle sends with the name the menu shows it under, in the menu's order. The
 * server renders the menu's rows from it and accepts a bulk toggle's scope only as a string it holds as its own key, the page's toast and its Undo's restored
 * words name a scope's channels by the menu's name, and Help's guide names the menu's rows by it.
 */
export const PREDEFINED_SCOPES = {

  all: "All Predefined",
  east: "East Variants",
  pacific: "Pacific Variants"
} as const;

/**
 * A predefined channel scope a bulk toggle names.
 */
export type PredefinedScope = keyof typeof PREDEFINED_SCOPES;

/**
 * The ids of the one channel editor shell every row opens in, its content and its title, which the server passes to the shell's render, and of the one profile
 * reference panel, which the add form's and the editor's links name and the page moves beside the link that shows it.
 */
export const CHANNEL_EDITOR_IDS = {

  content: "channel-editor-content",
  profileReference: "profile-reference",
  shell: "channel-editor",
  title: "channel-editor-title"
} as const;

/**
 * The ids of the Tag Manager's dialog, its content, its new tag input and its error line, which the server passes to the dialog's render and writes into its body,
 * and the page's tags open, fill and read.
 */
export const TAG_MANAGER_IDS = {

  content: "tag-manager-modal-content",
  error: "tag-manager-error",
  input: "tag-manager-input",
  modal: "tag-manager-modal"
} as const;

/**
 * The ids of Service Setup's dialog and of the parts its page module reads: the content each step draws into, the error line, the step indicator, the title, the
 * service list and the navigation buttons the steps show and hide, which the server passes to the dialog's render and writes into its body.
 */
export const SETUP_DIALOG_IDS = {

  back: "setup-back",
  content: "setup-content",
  dialog: "setup-modal",
  error: "setup-error",
  finish: "setup-finish",
  list: "setup-service-list",
  next: "setup-next",
  skip: "setup-skip",
  steps: "setup-steps",
  title: "setup-title"
} as const;

/**
 * The name of Service Setup's flag saying whether the setup was completed, which the server passes as a data attribute of the setup dialog, whose render writes it
 * with its data- prefix, and which the page reads with that prefix to open the setup on a first visit and to hold the upgrade prompt back while it is owed.
 */
export const SETUP_COMPLETED_FLAG = "setup-completed";

/**
 * The ids of Browse Channels' dialog and of the parts its page module reads: the content each step draws into, the title, Back and Apply, which the server passes
 * to the dialog's render.
 */
export const BROWSE_DIALOG_IDS = {

  apply: "browse-add-btn",
  back: "browse-back",
  content: "browse-content",
  dialog: "browse-modal",
  title: "browse-title"
} as const;

/**
 * The tag filter menu's toggle: its id, and the words it shows, which name what a press does. It shows Show None while every tag's box is checked, as the server
 * renders every box, and Show All while any is unchecked.
 */
export const TAG_FILTER_TOGGLE = {

  id: "tag-filter-toggle",
  showAll: "Show All",
  showNone: "Show None"
} as const;
