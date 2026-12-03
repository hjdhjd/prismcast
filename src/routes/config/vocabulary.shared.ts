/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * vocabulary.shared.ts: The names the page's code shares with the server's markup, stylesheets and answers, each read from this one module: the pending
 * marker's attributes, the Save button's label, Restart Required's opening sentences, the count of settings, and the custom properties Edit Channel's foot, the
 * save bar and the bar keep their heights in.
 */

// The attribute a pending-marker slot carries, naming its setting's path. Both sides of the slot, the server that renders it and the script that fills it, read
// the attribute's name from this one constant.
export const PENDING_PATH_ATTRIBUTE = "data-pending-path";

// The attribute a pending-marker slot carries while it shows a marker, naming the marker's kind, so the page reads from the slots whether a save would retry a
// value the server could not apply. The server that renders a slot and the script that rewrites it from a save's answer read its name from this one constant.
export const PENDING_KIND_ATTRIBUTE = "data-pending-kind";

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

  return String(count) + " setting" + ((count === 1) ? "" : "s");
}
