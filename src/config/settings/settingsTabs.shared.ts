/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settingsTabs.shared.ts: The Settings tab's subtabs that hold settings, each by the id the address, the saved choice and the markup carry and the name its tab shows.
 */

// The General tab, which holds the options most users change. Its id is settings, the id the address and the saved choice carry for it.
export const SETTINGS_TAB = { displayName: "General", id: "settings" } as const;

// The Advanced tab, which holds the tuning a person changes only when something misbehaves.
export const ADVANCED_TAB = { displayName: "Advanced", id: "advanced" } as const;

// The settings tabs, in the order the Settings tab's subtab bar shows them. The settings sections table fills each with its sections, and the subtab bar lists
// them ahead of Backup.
export const SETTINGS_TABS = [ SETTINGS_TAB, ADVANCED_TAB ] as const;

// The id of a settings tab, which each section of the settings sections table names as the subtab it stands on.
export type SettingsTabId = (typeof SETTINGS_TABS)[number]["id"];
