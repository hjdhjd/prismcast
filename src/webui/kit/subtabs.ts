/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtabs.ts: The page's one tab bar model: the marking every tab bar's switch writes, the step every tab bar's keys take, and the switch a subtab bar's buttons,
 * its keys and its address changes run, shared by the Channels and Settings subtab bars.
 */
import type { Nullable } from "../../types/common.shared.ts";
import { attributeOf } from "./dom.ts";
import { modalDialog } from "./modal.ts";
import { openAddress } from "./history.ts";
import { safeStorageSet } from "./storage.ts";

/* Every tab bar of the page works one way. The server renders each from one description, a tablist holding a button for each tab, and the selected tab alone
 * is a Tab stop, so Tab enters a bar at its selected tab and the next Tab leaves the bar. Left and Right step from the selected tab to the one beside it,
 * wrapping at the bar's ends, and Home and End reach the first tab and the last, the focus and the selection moving to the tab reached. The bar's selection is the
 * tab its marking holds selected, so a tab a script focused without a switch is never a step's start.
 */

/**
 * A tab bar as its marking reads it: the main tab bar, each subtab bar and Edit Channel's tabs.
 */
export interface TabBar {

  // The attribute each button names its tab in.
  readonly buttonAttribute: string;

  // The selector of the bar's buttons.
  readonly buttonSelector: string;
}

/**
 * A subtab bar.
 */
export interface SubtabBar extends TabBar {

  // Composes the address a subtab is shown at.
  readonly addressOf: (subtab: string) => string;

  // The root element's attribute the bar's group records its selection in, which the stylesheet reads to show the panel and mark the button.
  readonly attribute: string;

  // The storage key the group's choice is kept under.
  readonly storageKey: string;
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

  for(const button of holder.querySelectorAll(bar.buttonSelector)) {

    const isSelected = attributeOf(button, bar.buttonAttribute) === selected;

    button.setAttribute("aria-selected", isSelected ? "true" : "false");
    button.setAttribute("tabindex", isSelected ? "0" : "-1");
  }
}

/**
 * Creates a subtab bar's switch, which records the selection on the root element, marks the bar's buttons, keeps the choice in storage and opens the subtab's
 * address as a history entry through the page's one writer, the view shown from its top. The page's tab selection chose each group's subtab before the page drew,
 * so creating the switch only marks that subtab's button, and never resolves the selection a second time. Each bar's buttons carry their feature's action, which
 * reaches the switch through the dispatcher.
 * @param bar - The bar.
 * @returns The switch.
 */
export function createSubtabSwitch(bar: SubtabBar): SubtabSwitch {

  const switchSubtab: SubtabSwitch = (subtab, updateUrl) => {

    document.documentElement.setAttribute(bar.attribute, subtab);
    markTabs(bar, subtab);
    modalDialog.refresh();
    safeStorageSet(bar.storageKey, subtab);

    if(updateUrl === false) {

      return;
    }

    openAddress(bar.addressOf(subtab));
  };

  markTabs(bar, document.documentElement.getAttribute(bar.attribute));

  return switchSubtab;
}

/**
 * Steps a tab bar for a key on it, from the tab the bar selects: Left and Right to the tab beside it, wrapping at the bar's ends, and Home and End to the first tab
 * and the last. A key held with Alt, Control or Meta is the browser's, as the menus' keys leave it, and so is every other key. A key the bar takes is marked
 * handled, so Home and End never scroll the page, the focus moves to the tab reached, and the bar's switch selects it.
 * @param tablist - The bar's tablist, which holds its tabs.
 * @param event - The key's event.
 * @param switchTab - The bar's switch, handed the tab the step reaches.
 */
export function stepTabBar(tablist: Element, event: Event, switchTab: (tab: HTMLElement) => void): void {

  const step = ((event instanceof KeyboardEvent) && !event.altKey && !event.ctrlKey && !event.metaKey) ? TAB_STEPS.get(event.key) : undefined;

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
