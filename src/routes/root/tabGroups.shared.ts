/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabGroups.shared.ts: The landing page's tab groups: the main tabs and the subtabs of the Channels and Configuration tabs, which the server's markup and the
 * page's tab selection read.
 */
import { SETTINGS_TABS } from "../../config/uiTabs.shared.ts";

/**
 * A set of tabs that show one at a time: the main tabs, or one tab's subtabs. The page records the group's selected tab as an attribute on its root element, which
 * the page's tab selection sets before the first paint and the group's switcher sets after, and the group's style rules read that attribute to show the selected panel
 * and mark the selected button. The attribute is the one record of the selection.
 */
export interface TabGroup {

  // The root element attribute that records the selected tab.
  readonly attribute: string;

  // The tab ids in the order the tab bar shows them. The first is the default, selected when neither the address nor the saved choice names one of them.
  readonly ids: readonly string[];

  // The main tab a subtab group belongs to. The address names a subtab in its second segment, and only while its first segment names this tab ("#config/backup").
  // A group without one is the main group, which the address names in its first segment.
  readonly parent?: string;

  // The localStorage key that keeps the selection for the next visit.
  readonly storageKey: string;
}

/**
 * A tab's subtabs as a group: a tab group that always names the main tab it belongs to.
 */
export interface SubtabGroup extends TabGroup {

  readonly parent: string;
}

/**
 * A tab as its group lists it: the id the address, the saved choice and the markup carry, and the label its button shows.
 */
export interface TabEntry {

  readonly id: string;
  readonly label: string;
}

// The main tabs, in the order the tab bar shows them.
export const MAIN_TABS = [

  { id: "overview", label: "Overview" },
  { id: "channels", label: "Channels" },
  { id: "logs", label: "Logs" },
  { id: "config", label: "Configuration" },
  { id: "api", label: "API Reference" },
  { id: "help", label: "Help" }
] as const satisfies readonly TabEntry[];

export type MainTabId = (typeof MAIN_TABS)[number]["id"];

export const MAIN_TAB_GROUP: TabGroup = {

  attribute: "data-active-tab",
  ids: MAIN_TABS.map((tab) => tab.id),
  storageKey: "prismcast-home-tab"
};

// The Channels tab's subtabs, in the order its subtab bar shows them.
export const CHANNELS_SUBTABS: readonly TabEntry[] = [

  { id: "channels", label: "Channels" },
  { id: "services", label: "Services" },
  { id: "custom-profiles", label: "Custom Profiles" }
];

export const CHANNELS_SUBTAB_GROUP: SubtabGroup = {

  attribute: "data-active-channels-subtab",
  ids: CHANNELS_SUBTABS.map((tab) => tab.id),
  parent: "channels",
  storageKey: "prismcast-channels-subtab"
};

// The Configuration tab's subtabs: the settings tabs, then Backup.
export const CONFIG_SUBTABS: readonly TabEntry[] = [ ...SETTINGS_TABS.map((tab) => ({ id: tab.id, label: tab.displayName })), { id: "backup", label: "Backup" } ];

export const CONFIG_SUBTAB_GROUP: SubtabGroup = {

  attribute: "data-active-config-subtab",
  ids: CONFIG_SUBTABS.map((tab) => tab.id),
  parent: "config",
  storageKey: "prismcast-config-subtab"
};

// Every tab group on the landing page, each of which the page's tab selection resolves before the page draws.
export const TAB_GROUPS: readonly TabGroup[] = [ MAIN_TAB_GROUP, CHANNELS_SUBTAB_GROUP, CONFIG_SUBTAB_GROUP ];
