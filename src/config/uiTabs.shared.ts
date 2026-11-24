/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * uiTabs.shared.ts: The configuration interface's settings tabs, each by the id the address, the saved choice and the markup carry and the name its tab shows.
 */

// The Settings tab, which holds the options most users change.
export const SETTINGS_TAB = { displayName: "Settings", id: "settings" } as const;

// The Advanced tab, which holds every other option, grouped by its storage category.
export const ADVANCED_TAB = { displayName: "Advanced", id: "advanced" } as const;

// The settings tabs, in the order the Configuration tab's subtab bar shows them. The configuration metadata fills each with its settings, and the subtab bar
// lists them ahead of Backup.
export const SETTINGS_TABS = [ SETTINGS_TAB, ADVANCED_TAB ] as const;
