/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtabs.ts: The page's one tab bar model: the marking every tab bar's switch writes, the selection a tab group's switch records, the step every tab bar's keys
 * take, the actions a tab bar's buttons and keys run, and the switch a subtab bar's buttons, its keys and its address changes run, shared by the Channels and
 * Settings subtab bars.
 */

import type { SubtabGroup, TabBarGroup, TabBarNames } from "../../../routes/root/tabGroups.shared.ts";
import type { ActionName } from "../../../routes/kit/clientActions.shared.ts";
import type { Nullable } from "../../../types/common.shared.ts";
import { attributeOf } from "../dom.ts";
import { isShortcutKey } from "../focus.ts";
import { modalDialog } from "../dialogs/modal.ts";
import { openAddress } from "./history.ts";
import { registerAction } from "../actions/actionRegistry.ts";
import { safeStorageSet } from "../storage.ts";
import { selectedTab } from "./selectedTab.ts";
import { subtabAddressOf } from "../../../routes/root/tabGroups.shared.ts";

/* Every tab bar of the page works one way. The server renders each from one description, a tablist holding a button for each tab, and the selected tab alone
 * is a Tab stop, so Tab enters a bar at its selected tab and the next Tab leaves the bar. Left and Right step from the selected tab to the one beside it,
 * wrapping at the bar's ends, and Home and End reach the first tab and the last, the focus and the selection moving to the tab reached. The bar's selection is the
 * tab its marking holds selected, so a tab a script focused without a switch is never a step's start.
 */

/**
 * A tab bar as its marking reads it: the main tab bar, each subtab bar and Edit Channel's tabs.
 */
export type TabBar = Pick<TabBarNames, "buttonAttribute" | "buttonClass">;

/**
 * A tab group whose bar's switch keeps its choice: the main tab bar's group and each subtab bar's.
 */
export type KeptTabBarGroup = TabBarGroup & { readonly storageKey: string };

/**
 * A subtab bar: its group, which names the main tab it stands under, with its bar's names and the key its choice is kept under.
 */
export type SubtabBar = KeptTabBarGroup & SubtabGroup;

/**
 * The actions a tab bar's markup carries: the one a key on the bar runs, which steps its tabs, and the one a press of a tab runs.
 */
export interface TabBarActions {

  readonly move: ActionName;
  readonly press: ActionName;
}

/**
 * Switches a subtab bar to a subtab, writing the address unless updateUrl is false.
 */
export type SubtabSwitch = (subtab: string, updateUrl?: boolean) => void;

// The keys a tab bar steps by, each reading the index of the tab it reaches from the selected tab's index and the bar's count of tabs.
const TAB_STEPS: ReadonlyMap<string, (index: number, count: number) => number> = new Map([

  [ "ArrowLeft", (index: number, count: number): number => (index + count - 1) % count ],
  [ "ArrowRight", (index: number, count: number): number => (index + 1) % count ],
  [ "End", (_index: number, count: number): number => count - 1 ],
  [ "Home", (): number => 0 ]
]);

/**
 * Marks a tab bar's buttons for a selection, the one writer of a tab's state: the selected button reads selected and is the bar's one Tab stop, and every other
 * reads unselected and is reached by the bar's keys alone.
 * @param bar - The bar.
 * @param selected - The id of the tab selected, or null for none.
 * @param holder - The node the bar's buttons stand in, the document when absent.
 */
export function markTabs(bar: TabBar, selected: Nullable<string>, holder: ParentNode = document): void {

  for(const button of holder.querySelectorAll("." + bar.buttonClass)) {

    const isSelected = attributeOf(button, bar.buttonAttribute) === selected;

    button.setAttribute("aria-selected", isSelected ? "true" : "false");
    button.setAttribute("tabindex", isSelected ? "0" : "-1");
  }
}

/**
 * Selects a tab of a group whose bar's switch keeps its choice, as each such switch does before what is its own: records it on the root element, marks the bar's
 * buttons and keeps the choice in storage.
 * @param group - The group.
 * @param tab - The tab's id.
 */
export function selectTab(group: KeptTabBarGroup, tab: string): void {

  document.documentElement.setAttribute(group.attribute, tab);
  markTabs(group, tab);
  safeStorageSet(group.storageKey, tab);
}

/**
 * Creates a subtab bar's switch, which selects the subtab, reads which dialog the page shows now that its panels changed, and opens the subtab's address as a
 * history entry through the page's one writer, the view shown from its top. The page's tab selection chose each group's subtab before the page drew, so creating
 * the switch only marks that subtab's button, and never resolves the selection a second time. Each bar's buttons carry their feature's action, which reaches the
 * switch through the dispatcher.
 * @param bar - The bar.
 * @returns The switch.
 */
export function createSubtabSwitch(bar: SubtabBar): SubtabSwitch {

  const switchSubtab: SubtabSwitch = (subtab, updateUrl) => {

    selectTab(bar, subtab);
    modalDialog.refresh();

    if(updateUrl === false) {

      return;
    }

    openAddress(subtabAddressOf(bar, subtab));
  };

  markTabs(bar, selectedTab(bar));

  return switchSubtab;
}

/**
 * Steps a tab bar for a key on it, from the tab the bar selects: Left and Right to the tab beside it, wrapping at the bar's ends, and Home and End to the first tab
 * and the last. A shortcut key, as isShortcutKey reads one, is the browser's, as the menus' keys leave it, and so is every other key. A key the bar takes is marked
 * handled, so Home and End never scroll the page, the focus moves to the tab reached, and the bar's switch selects it.
 * @param tablist - The bar's tablist, which holds its tabs.
 * @param event - The key's event.
 * @param switchTab - The bar's switch, handed the tab the step reaches.
 */
export function stepTabBar(tablist: Element, event: Event, switchTab: (tab: HTMLElement) => void): void {

  const step = ((event instanceof KeyboardEvent) && !isShortcutKey(event)) ? TAB_STEPS.get(event.key) : undefined;

  if(!step) {

    return;
  }

  const tabs = Array.from(tablist.querySelectorAll<HTMLElement>("[role=\"tab\"]"));
  const reached = tabs.at(step(tabs.findIndex((tab) => tab.getAttribute("aria-selected") === "true"), tabs.length));

  if(!reached) {

    return;
  }

  event.preventDefault();
  reached.focus();
  switchTab(reached);
}

/**
 * Registers the actions a tab bar's markup carries: a key on the bar steps it, its switch selecting the tab the step reaches, and a press of a tab runs its switch
 * with the tab the press names.
 * @param bar - The bar.
 * @param actions - The bar's actions.
 * @param switchTab - The bar's switch, handed the id of the tab to select.
 */
export function registerTabBarActions(bar: TabBar, actions: TabBarActions, switchTab: (tab: string) => void): void {

  registerAction(actions.move, (target, event) => {

    stepTabBar(target, event, (tab) => {

      switchTab(attributeOf(tab, bar.buttonAttribute));
    });
  });

  registerAction(actions.press, (target) => {

    switchTab(attributeOf(target, bar.buttonAttribute));
  });
}
