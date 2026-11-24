/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * vocabulary.shared.ts: The names the settings page's markup and the page's code share: the pending marker's attribute and the Save button's label.
 */

// The attribute a pending-marker slot carries, naming its setting's path. Both sides of the slot, the server that renders it and the script that fills it, read
// the attribute's name from this one constant.
export const PENDING_PATH_ATTRIBUTE = "data-pending-path";

// The Save button's label, the same in every mode because each field's badge says when a save of it takes effect. The button and every client message that
// names it read this one constant, so a message cannot name a button the page does not show.
export const SAVE_SETTINGS_LABEL = "Save Settings";
