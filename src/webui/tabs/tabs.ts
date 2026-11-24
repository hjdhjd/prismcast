/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabs.ts: The landing page's main tab bar: the switch its buttons, its arrow keys and the address run, the address it writes, the tab it announces, and the row
 * step that locates the Services tab row an address names.
 */
import { addressOf, parseAddress } from "./address.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { MAIN_TAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { SubtabSwitch } from "../kit/subtabs.ts";
import { TAB_ACTIVATED } from "../kit/tabActivated.ts";
import { attributeOf } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { safeStorageSet } from "../kit/storage.ts";

/* The main tab's selection is the root element's attribute, which the entry's tab selection records before the first paint and each switch here records after,
 * so the stylesheet shows the selected panel from the first frame and nothing resolves the selection again. A switch marks the buttons for assistive technology
 * and the keyboard, keeps the choice, writes the address and announces the tab on the document as tabactivated, which the features that start or stop with their
 * tab listen for: the log viewer connects its stream while Logs shows, and the modal stack finds which dialog the page shows.
 *
 * A switch writes the address by assignment, which the browser answers with a hashchange, so the switch marks its own write and the hashchange it causes is left
 * alone. A hashchange no switch caused, Back or a followed link, switches to the tab the address names and to its subtab through the switch the subtab bar's
 * feature registers, because each subtab bar's feature stands above the tabs.
 *
 * The row step locates the Services tab row a row address names, the login alert's link to a service's automatic login switch, once the tab and its subtab are
 * open, through the locator the Services tab registers, then writes the address back less its row through history.replaceState. That replaces the row
 * address's own history entry and fires no hashchange, so the row address never stays in the history or the address bar, Back from the Services tab returns to
 * the page the link was followed from, and a reload locates no row again. A write by assignment would push an entry instead, and Back would land on the row
 * address, locate the row once more and push again, so Back could never leave the tab. The step runs after each hashchange's switch and once at load, the
 * entry's last start-up, when every feature has started and the Services tab's rows stand in the document.
 */

/**
 * What a tabactivated event carries: the main tab it shows.
 */
export interface TabActivated {

  readonly category: string;
}

/**
 * How a main tab switch runs.
 */
export interface MainTabSwitchOptions {

  // Whether the switch writes the address, as it does when absent; a switch the address itself caused writes none.
  readonly updateUrl?: boolean;
}

// Each subtab bar's switch, by the main tab the bar stands under, as each bar's feature registers it.
const subtabSwitches = new Map<string, SubtabSwitch>();

// The Services tab's locator of a row by its tag, which the row step calls, or null until the Services tab registers it.
let rowLocator: Nullable<(tag: string) => void> = null;

// Whether a switch is writing the address, whose hashchange the switch has already answered.
let writingAddress = false;

/**
 * Registers a subtab bar's switch, which a hashchange naming the bar's subtab runs.
 * @param tab - The main tab the bar stands under.
 * @param switchSubtab - The bar's switch.
 */
export function registerSubtabSwitch(tab: string, switchSubtab: SubtabSwitch): void {

  subtabSwitches.set(tab, switchSubtab);
}

/**
 * Registers the Services tab's locator of a row by its tag, which the row step calls.
 * @param locate - The locator.
 */
export function registerRowLocator(locate: (tag: string) => void): void {

  rowLocator = locate;
}

/**
 * Reads the tab a tabactivated event shows.
 * @param event - The event.
 * @returns The tab's id.
 */
export function activatedTab(event: Event): string {

  // A tab switch dispatches tabactivated as a CustomEvent carrying the tab it shows, so its detail is read as that shape here and nowhere else.
  return (event as CustomEvent<TabActivated>).detail.category;
}

/**
 * Writes the address of a tab and its subtab, marking the write so the hashchange it causes is left alone.
 * @param tab - The tab's id.
 * @param subtab - The subtab's id, or null for the tab alone.
 */
function writeAddress(tab: string, subtab: Nullable<string>): void {

  writingAddress = true;

  const address = addressOf(tab, subtab);

  if(window.location.hash !== address) {

    window.location.hash = address;
  }

  // The browser runs an assignment's hashchange as a task queued ahead of this timer's, so the mark stands through it.
  window.setTimeout(() => {

    writingAddress = false;
  }, 0);
}

/**
 * Switches the main tab bar to a tab: records it on the root element, marks each button's aria-selected and tabindex, keeps the choice, writes the address unless
 * told not to, and announces the tab.
 * @param tab - The tab's id.
 * @param options - Whether the switch writes the address, which it does with none.
 */
export function switchMainTab(tab: string, { updateUrl = true }: MainTabSwitchOptions = {}): void {

  document.documentElement.setAttribute(MAIN_TAB_GROUP.attribute, tab);

  for(const button of document.querySelectorAll(".tab-btn")) {

    const selected = attributeOf(button, "data-category") === tab;

    button.setAttribute("aria-selected", selected ? "true" : "false");
    button.setAttribute("tabindex", selected ? "0" : "-1");
  }

  safeStorageSet(MAIN_TAB_GROUP.storageKey, tab);

  if(updateUrl) {

    // A subtab belongs to the tab the address names, so it carries only while the switch stays on that tab, and a switch to another tab writes the tab alone,
    // the other tab's subtab bar keeping the subtab it already shows.
    const address = parseAddress(window.location.hash);

    writeAddress(tab, (tab === address.tab) ? address.subtab : null);
  }

  document.dispatchEvent(new CustomEvent<TabActivated>(TAB_ACTIVATED, { detail: { category: tab } }));
}

/**
 * Steps the main tab bar one tab for the Left or Right arrow, wrapping at either end, from the tab the root element selects, and moves the focus to the tab it
 * reaches. Any other key is left to the page.
 * @param event - The key's event.
 */
function moveMainTab(event: Event): void {

  if(!(event instanceof KeyboardEvent) || ![ "ArrowLeft", "ArrowRight" ].includes(event.key)) {

    return;
  }

  const buttons = Array.from(document.querySelectorAll<HTMLElement>(".tab-btn"));
  const selected = attributeOf(document.documentElement, MAIN_TAB_GROUP.attribute);
  const index = buttons.findIndex((button) => attributeOf(button, "data-category") === selected);
  const reached = buttons[(index + ((event.key === "ArrowRight") ? 1 : -1) + buttons.length) % buttons.length];

  if(!reached) {

    return;
  }

  reached.focus();
  switchMainTab(attributeOf(reached, "data-category"));
}

/**
 * Locates the Services tab row the address names, once its tab and subtab are open, and writes the address back less its row. An address naming no row is left
 * as it stands.
 * @throws An Error when the Services tab has registered no locator.
 */
export function showAddressedRow(): void {

  const address = parseAddress(window.location.hash);

  if((address.tab !== "channels") || (address.subtab !== "services") || (address.row === null)) {

    return;
  }

  if(!rowLocator) {

    throw new Error("The page holds no Services tab row locator.");
  }

  rowLocator(address.row);
  history.replaceState(history.state, "", addressOf(address.tab, address.subtab));
}

/**
 * Starts the main tab bar: the actions its buttons and its arrow keys run, and the switch a hashchange runs, then the switch to the tab the entry's tab selection
 * chose before the page drew, which marks its button, writes the address when the address names no tab, and announces the tab, as a press would.
 * @param signal - The page's signal, which owns the hashchange listener.
 */
export function startTabs(signal: AbortSignal): void {

  registerAction(ACTIONS.moveMainTab, (_target, event) => {

    moveMainTab(event);
  });

  registerAction(ACTIONS.switchMainTab, (target) => {

    switchMainTab(attributeOf(target, "data-category"));
  });

  window.addEventListener("hashchange", () => {

    if(writingAddress) {

      return;
    }

    const address = parseAddress(window.location.hash);

    if((address.tab === null) || !document.querySelector(".tab-btn[data-category=\"" + address.tab + "\"]")) {

      return;
    }

    switchMainTab(address.tab, { updateUrl: false });

    if(address.subtab !== null) {

      subtabSwitches.get(address.tab)?.(address.subtab, false);
    }

    showAddressedRow();
  }, { signal });

  switchMainTab(attributeOf(document.documentElement, MAIN_TAB_GROUP.attribute), { updateUrl: parseAddress(window.location.hash).tab === null });
}
