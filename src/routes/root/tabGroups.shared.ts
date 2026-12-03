/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabGroups.shared.ts: The landing page's tab groups: the main tabs, the subtabs of the Channels and Settings tabs and Help's pieces, which the server's markup
 * and the page's tab selection read.
 */
import { HELP_HOME, HELP_PIECE_IDS } from "./help/outline.shared.ts";
import type { HelpView } from "./help/outline.shared.ts";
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

  // What opens the id of each tab's panel, the tab's id following it ("panel-channels"), by which the stylesheet shows the selected tab's panel and the page
  // reads the tab whose panel holds an element an address names.
  readonly panelPrefix: string;

  // The main tab a subtab group belongs to. The address names a subtab in its second segment, and only while its first segment names this tab ("#config/backup").
  // A group without one is the main group, which the address names in its first segment.
  readonly parent?: string;

  // The localStorage key that keeps the selection for the next visit, absent for a group that keeps no choice, which a load opens on its first tab unless the
  // address names another.
  readonly storageKey?: string;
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
  { id: "config", label: "Settings" },
  { id: "help", label: "Help" }
] as const satisfies readonly TabEntry[];

export type MainTabId = (typeof MAIN_TABS)[number]["id"];

// Each group that keeps its choice is a constant that satisfies its type, rather than one annotated with it, so its storage key reads as a string where the type
// holds the key optional.
export const MAIN_TAB_GROUP = {

  attribute: "data-active-tab",
  ids: MAIN_TABS.map((tab) => tab.id),
  panelPrefix: "panel-",
  storageKey: "prismcast-home-tab"
} as const satisfies TabGroup;

// The Channels tab's subtabs, in the order its subtab bar shows them.
export const CHANNELS_SUBTABS: readonly TabEntry[] = [

  { id: "channels", label: "Channels" },
  { id: "services", label: "Services" },
  { id: "custom-profiles", label: "Custom Profiles" }
];

export const CHANNELS_SUBTAB_GROUP = {

  attribute: "data-active-channels-subtab",
  ids: CHANNELS_SUBTABS.map((tab) => tab.id),
  panelPrefix: "channels-subtab-",
  parent: "channels",
  storageKey: "prismcast-channels-subtab"
} as const satisfies SubtabGroup;

// The Settings tab's subtabs: the settings tabs, then Backup.
export const CONFIG_SUBTABS: readonly TabEntry[] = [ ...SETTINGS_TABS.map((tab) => ({ id: tab.id, label: tab.displayName })), { id: "backup", label: "Backup" } ];

export const CONFIG_SUBTAB_GROUP = {

  attribute: "data-active-config-subtab",
  ids: CONFIG_SUBTABS.map((tab) => tab.id),
  panelPrefix: "subtab-",
  parent: "config",
  storageKey: "prismcast-config-subtab"
} as const satisfies SubtabGroup;

/* Help's views as a group under the Help tab: its home first, then every piece. The view Help shows stands on the root element while the page is open, as each
 * group's selection does, so a press on Help's tab returns to the view it last showed, and the group keeps no choice for the next visit, so a load at Help's tab
 * alone opens the home. Help's list writes no address of its own: each of its entries is a link to its piece's address, which the page's link handler opens as
 * it opens any link to a view.
 */
export const HELP_PIECE_GROUP: SubtabGroup = {

  attribute: "data-active-help-piece",
  ids: [ HELP_HOME, ...HELP_PIECE_IDS ],
  panelPrefix: "help-piece-",
  parent: "help"
};

/**
 * Composes the address of a view of Help, its home or a piece, which every link into Help names.
 * @param view - The view.
 * @returns The address's hash, its "#" included.
 */
export function helpAddress(view: HelpView): string {

  return "#" + HELP_PIECE_GROUP.parent + "/" + view;
}

// Every tab group on the landing page, each of which the page's tab selection resolves before the page draws.
export const TAB_GROUPS: readonly TabGroup[] = [ MAIN_TAB_GROUP, CHANNELS_SUBTAB_GROUP, CONFIG_SUBTAB_GROUP, HELP_PIECE_GROUP ];
