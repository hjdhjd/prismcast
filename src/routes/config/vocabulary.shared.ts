/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * vocabulary.shared.ts: The names the page's code shares with the server's markup, stylesheets and answers, each read from this one module: the pending
 * marker's attributes, a dependent field's attribute and grey-out class, a field's default's attribute, a checkbox list's hidden input's attribute and its grid's
 * class with the read and the write of the list's value, the ids of the settings form and of Backup's controls, the Save button's label, Restart Required's
 * opening sentences, the count of settings, and the custom properties Edit Channel's foot, the save bar and the bar keep their heights in.
 */

import { plural } from "../../utils/rules/words.shared.ts";

// The attribute a pending-marker slot carries, naming its setting's path. Both sides of the slot, the server that renders it and the script that fills it, read
// the attribute's name from this one constant.
export const PENDING_PATH_ATTRIBUTE = "data-pending-path";

// The attribute a pending-marker slot carries while it shows a marker, naming the marker's kind, so the page reads from the slots whether a save would retry a
// value the server could not apply. The server that renders a slot and the script that rewrites it from a save's answer read its name from this one constant.
export const PENDING_KIND_ATTRIBUTE = "data-pending-kind";

// The attribute a settings field's group carries when the field depends on a checkbox, naming the checkbox's id, and the class the group carries while that
// checkbox is unchecked, which greys the field out. The server renders both as the form loads and the page toggles the class at each change of the checkbox, so
// each reads the names from these constants.
export const DEPENDS_ON_ATTRIBUTE = "data-depends-on";
export const DEPENDS_DISABLED_CLASS = "depends-disabled";

// The attribute a field's control carries holding the value its reset puts back. The server's settings and channel forms write it, and the page's resets and
// its reading of a changed field read it.
export const DEFAULT_VALUE_ATTRIBUTE = "data-default";

// The attribute that marks a checkbox list's hidden input, which holds the list's value and its name, and the class of the grid of boxes beside it that a
// person checks. The server renders the input and the grid, and the page and the stylesheet read their names from these constants.
export const CHECKBOX_LIST_ATTRIBUTE = "data-checkbox-list";
export const CHECKBOX_LIST_GRID_CLASS = "checkbox-list-grid";

/**
 * Reads a checkbox list's value as its hidden input holds it on the page: the JSON array of the values its grid checks, an empty value reading as none. The
 * settings save reads a posted list by its own strict parse, which refuses an empty value as well as one that is no JSON.
 * @param value - The hidden input's value.
 * @returns The values the list holds.
 */
export function readCheckboxList(value: string): readonly string[] {

  return JSON.parse(value || "[]") as readonly string[];
}

/**
 * Writes a checkbox list's value as its hidden input holds it, which the server renders and the page writes as a box of the grid changes.
 * @param values - The values the list holds.
 * @returns The hidden input's value.
 */
export function writeCheckboxList(values: readonly string[]): string {

  return JSON.stringify(values);
}

/**
 * The ids of the settings form and of Backup's controls, which the server renders and the page's settings modules find: the form, the save bar with its count of
 * unsaved settings, Discard Changes and Save, and the hidden pickers of the settings, channels and M3U imports with the M3U import's replace-duplicates box. The
 * M3U import's picker and box stand in the channel toolbar, beside Import M3U Playlist.
 */
export const SETTINGS_IDS = {

  backup: {

    channelsPicker: "import-channels-file",
    m3uPicker: "import-m3u-file",
    m3uReplaceDuplicates: "m3u-replace-duplicates",
    settingsPicker: "import-settings-file"
  },
  buttons: "settings-buttons",
  discard: "discard-btn",
  form: "settings-form",
  save: "save-btn",
  unsavedCount: "unsaved-count"
} as const;

// The Save button's label, the same in every mode because each field's badge says when a save of it takes effect. The button and every client message that
// names it read this one constant, so a message cannot name a button the page does not show.
export const SAVE_SETTINGS_LABEL = "Save Settings";

// The sentence Restart Required opens with, which says why the restart waits for its answer: after a save, that the save landed, and from the Overview's
// Restart, that saved settings wait on a restart. The server renders the save's into the dialog, and the page writes its opener's each time it opens it.
export const RESTART_OPENINGS = { saved: "Settings saved.", waiting: "Saved settings are waiting on a restart." } as const;

// The custom property Edit Channel keeps its foot's measured height in, the foot being the bar of the form's acts that floats over its controls. The foot's
// measure writes it on the dialog's content, which scrolls the form, and the room the content keeps clear at its foot reads it, so the stylesheet and the script
// that measures the foot read its name from this one constant.
export const FOOT_HEIGHT_PROPERTY = "--foot-height";

// The custom property the page keeps the save bar's measured height in. The bar's measure writes it on the root, and the room the page keeps clear at the
// window's foot while Settings shows the bar reads it, so the stylesheet and the script that measures the bar read its name from this one constant.
export const SAVE_BAR_HEIGHT_PROPERTY = "--save-bar-height";

// The custom property the page keeps the bar's measured height in. The bar's measure writes it on the root, and the channel table's heading cells stick under the
// bar at it, so the stylesheet and the script that measures the bar read its name from this one constant.
export const BAR_HEIGHT_PROPERTY = "--bar-height";

/**
 * Reads a count of settings for a person, "1 setting" or "2 settings". Every count of settings the page or a save message states reads this one phrase.
 * @param count - The number of settings.
 * @returns The count with its noun agreeing in number.
 */
export function formatSettingCount(count: number): string {

  return plural(count, "setting");
}
