/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabGroups.ts: The landing page's tab groups: the main tabs and the subtabs of the Channels and Configuration tabs.
 */
import type { TabGroup } from "../ui.ts";
import { getUITabs } from "../../config/userConfig.ts";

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

export const CHANNELS_SUBTAB_GROUP: TabGroup = {

  attribute: "data-active-channels-subtab",
  ids: CHANNELS_SUBTABS.map((tab) => tab.id),
  parent: "channels",
  storageKey: "prismcast-channels-subtab"
};

// The Configuration tab's subtabs: the settings tabs the configuration metadata defines, then Backup.
export const CONFIG_SUBTABS: readonly TabEntry[] = [ ...getUITabs().map((tab) => ({ id: tab.id, label: tab.displayName })), { id: "backup", label: "Backup" } ];

export const CONFIG_SUBTAB_GROUP: TabGroup = {

  attribute: "data-active-config-subtab",
  ids: CONFIG_SUBTABS.map((tab) => tab.id),
  parent: "config",
  storageKey: "prismcast-config-subtab"
};

// Every tab group on the landing page, each of which the selection script resolves before the page draws.
export const TAB_GROUPS: readonly TabGroup[] = [ MAIN_TAB_GROUP, CHANNELS_SUBTAB_GROUP, CONFIG_SUBTAB_GROUP ];
