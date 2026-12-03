/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dialogs.shared.ts: The ids of the login box and of What's new, the dialogs the landing page's server renders once at page level, which the page's login client
 * opens and hides and the page's changelog client opens, fills and closes.
 */

/**
 * The id of the login box, which a started login shows over whichever tab is showing and its Done or the session's end hides.
 */
export const LOGIN_DIALOG_ID = "login-modal";

/**
 * The ids of What's new: its dialog, and its Upgrade button, which the server renders hidden and the page shows while an update is on offer.
 */
export const CHANGELOG_DIALOG_IDS = {

  dialog: "changelog-modal",
  upgrade: "changelog-upgrade-btn"
} as const;
