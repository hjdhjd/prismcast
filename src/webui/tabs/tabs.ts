/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabs.ts: The landing page's main tab bar: the switch its buttons, its arrow keys and the address run, the address it writes, the tab it announces, the
 * followed links within the page it takes from the browser, and the row step that locates the Services tab row an address names.
 */
import { MAIN_TAB_GROUP, TAB_GROUPS } from "../../routes/root/tabGroups.shared.ts";
import type { SubtabSwitch, TabBar } from "../kit/subtabs.ts";
import { addressOf, parseAddress, readPageAddress } from "./address.ts";
import { openAddress, writeAddress } from "../kit/history.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { AddressView } from "./address.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { TAB_ACTIVATED } from "../kit/tabActivated.ts";
import { attributeOf } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { safeStorageSet } from "../kit/storage.ts";
import { stepTabBar } from "../kit/subtabs.ts";

/* The main tab's selection is the root element's attribute, which the entry's tab selection records before the first paint and each switch here records after,
 * so the stylesheet shows the selected panel from the first frame and nothing resolves the selection again. A switch marks the buttons for assistive technology
 * and the keyboard, keeps the choice, writes the address and announces the tab on the document as tabactivated, which the features that start or stop with their
 * tab listen for: the log viewer connects its stream while Logs shows, and the modal stack finds which dialog the page shows.
 *
 * Each address the page writes names the whole view it shows: the main tab and, where a subtab bar stands under it, the subtab that bar shows
 * ("#channels/channels"), so Back to an entry or a bookmark of it shows what showed when it was written. Every write goes through the kit's one writer, as a
 * history entry, since a navigation of the address loads the whole document again in Safari on iPadOS and iOS. A press opens its view as an entry, shown from
 * its top, and the load, at an address naming less than the whole view it shows, the tab alone or no tab at all, writes the whole view in place of the entry
 * the page opened at, so one Back leaves a page just opened. A followed link within the page is taken from the browser for the same reason: a plain press on
 * a link to a tab opens the whole view it shows, and one to an element of the page writes the link's address as an entry, shows the view holding the element
 * and scrolls it into view, the element taking the focus, so the next Tab goes on inside it as it does after the browser's own navigation to it. A history
 * write fires no event, so the address listener runs on popstate and hears only what the page did not write: Back and Forward, since every traversal between
 * entries of the document fires popstate, an entry with an equal address included, and a hash typed in the address bar. It shows what the address names,
 * through the switch each subtab bar's feature registers, because each subtab bar's feature stands above the tabs, leaving the scroll to the browser's own
 * restoration, which Chrome makes before the page shows the entry's view, so the scroll it restores is clamped to the height of the view Back leaves, and it
 * writes the whole view in place only where the address names less of it. The load's selection, the address listener and the link handler read an address
 * through the one reading in address.ts, so each shows what the others would.
 *
 * The row step locates the Services tab row a row address names, the login alert's link to a service's automatic login switch, once the tab and its subtab are
 * open, through the locator the Services tab registers, then writes the address back less its row in place of the row address's own history entry, so the row
 * address never stays in the history or the address bar, Back from the Services tab returns to the page the link was followed from, and a reload locates no
 * row again. A write that added an entry would leave the row address behind it, and Back would land on the row address, locate the row once more and add the
 * entry again, so Back could never leave the tab. The step runs after each switch the address causes, a followed link's among them, and once at load, the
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

  // How the switch writes the address: opening the tab's whole view as a press does, as it does when absent, or not at all, for a switch the address itself
  // caused, whose address the caller settles.
  readonly write?: "none" | "push";
}

// The main tab bar, which its switch marks and its arrow keys step.
const MAIN_TAB_BAR: TabBar = {

  attribute: MAIN_TAB_GROUP.attribute,
  buttonAttribute: "data-category",
  buttonSelector: ".tab-btn"
};

// Each subtab bar's switch, by the main tab the bar stands under, as each bar's feature registers it.
const subtabSwitches = new Map<string, SubtabSwitch>();

// The Services tab's locator of a row by its tag, which the row step calls, or null until the Services tab registers it.
let rowLocator: Nullable<(tag: string) => void> = null;

/**
 * Registers a subtab bar's switch, which an address naming the bar's subtab runs as Back, Forward or a followed link reaches it.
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
 * Composes the address of the whole view a main tab shows: the tab, and the subtab its subtab bar shows where a subtab group stands under it.
 * @param tab - The main tab's id.
 * @returns The address's hash, its "#" included.
 */
function viewAddressOf(tab: string): string {

  const group = TAB_GROUPS.find((each) => each.parent === tab);

  return addressOf(tab, group ? document.documentElement.getAttribute(group.attribute) : null);
}

/**
 * Switches the main tab bar to a tab: records it on the root element, marks each button's aria-selected and tabindex, keeps the choice, writes the address as
 * the options ask, and announces the tab.
 * @param tab - The tab's id.
 * @param options - How the switch writes the address, opening the tab's whole view as a press does with none.
 */
export function switchMainTab(tab: string, { write = "push" }: MainTabSwitchOptions = {}): void {

  document.documentElement.setAttribute(MAIN_TAB_GROUP.attribute, tab);

  for(const button of document.querySelectorAll(MAIN_TAB_BAR.buttonSelector)) {

    const selected = attributeOf(button, MAIN_TAB_BAR.buttonAttribute) === tab;

    button.setAttribute("aria-selected", selected ? "true" : "false");
    button.setAttribute("tabindex", selected ? "0" : "-1");
  }

  safeStorageSet(MAIN_TAB_GROUP.storageKey, tab);

  // A switch to another tab shows the subtab that tab's bar already shows, so the address names that subtab beside the tab.
  if(write === "push") {

    openAddress(viewAddressOf(tab));
  }

  document.dispatchEvent(new CustomEvent<TabActivated>(TAB_ACTIVATED, { detail: { category: tab } }));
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
  writeAddress(addressOf(address.tab, address.subtab), { replace: true });
}

/**
 * Reads whether an address names a view: a tab of some group, or an element of the page.
 * @param view - What the address shows.
 * @returns Whether it names one.
 */
function namesView(view: AddressView): boolean {

  return (view.element !== null) || (view.tabs.size > 0);
}

/**
 * Composes the address of the whole view an address shows once it shows, with the Services tab row the address names past it, which the row step takes.
 * @param view - What the address shows.
 * @returns The address's hash, its "#" included.
 */
function wholeAddressOf(view: AddressView): string {

  const whole = viewAddressOf(attributeOf(document.documentElement, MAIN_TAB_GROUP.attribute));

  return (view.row === null) ? whole : (whole + "/" + view.row);
}

/**
 * Shows what an address names, writing nothing: the tab of each group it names, the main tab through its own switch and each subtab through the switch its
 * bar's feature registers.
 * @param view - What the address shows.
 */
function showAddressView(view: AddressView): void {

  for(const group of TAB_GROUPS) {

    const id = view.tabs.get(group.attribute);

    if(id === undefined) {

      continue;
    }

    if(group.parent === undefined) {

      switchMainTab(id, { write: "none" });
    } else {

      subtabSwitches.get(group.parent)?.(id, false);
    }
  }
}

/**
 * Writes the whole view an address shows in place of the address, where the address names less of it: a tab alone whose subtab bar shows a subtab, a part
 * naming a tab its group does not hold, or no tab at all. The address of an element names the view holding it, so it stands as it is.
 * @param view - What the page's address shows, read before the view showed.
 */
function settleAddress(view: AddressView): void {

  if(view.element === null) {

    writeAddress(wholeAddressOf(view), { replace: true });
  }
}

/**
 * Takes a followed link within the page from the browser: a press of the primary button with no modifier key held, its default not prevented, on a link that
 * downloads nothing and opens in the page, whose address is the page's own but for a hash naming a tab or an element of the page. What the link names is
 * shown. A link to a tab opens the whole view it shows as a press does, and the row step takes a row it names; a link to an element writes its address as a
 * new history entry, and the element is scrolled into view and takes the focus. Every other press is the browser's.
 * @param event - The press.
 */
function followLink(event: MouseEvent): void {

  if(event.defaultPrevented || (event.button !== 0) || event.altKey || event.ctrlKey || event.metaKey || event.shiftKey || !(event.target instanceof Element)) {

    return;
  }

  const link = event.target.closest("a[href]");

  if(!(link instanceof HTMLAnchorElement) || link.hasAttribute("download") || ![ "", "_self" ].includes(link.target)) {

    return;
  }

  const url = new URL(link.href);
  const view = ((url.origin === window.location.origin) && (url.pathname === window.location.pathname) && (url.search === window.location.search) &&
    (url.hash !== "")) ? readPageAddress(url.hash) : null;

  if(!view || !namesView(view)) {

    return;
  }

  event.preventDefault();
  showAddressView(view);

  if(view.element === null) {

    openAddress(wholeAddressOf(view));
    showAddressedRow();

    return;
  }

  writeAddress(url.hash);
  view.element.scrollIntoView();
  view.element.focus({ preventScroll: true });
}

/**
 * Starts the main tab bar: the actions its buttons and its arrow keys run, the address listener a traversal runs and the handler that takes a followed link
 * within the page, then the switch to the tab the entry's tab selection chose before the page drew, which marks its button and announces the tab, as a press
 * would, and the whole view's address written in place of the page's own entry where the address names less of it.
 * @param signal - The page's signal, which owns the address listener and the link handler.
 */
export function startTabs(signal: AbortSignal): void {

  registerAction(ACTIONS.moveMainTab, (_target, event) => {

    stepTabBar(MAIN_TAB_BAR, event, switchMainTab);
  });

  registerAction(ACTIONS.switchMainTab, (target) => {

    switchMainTab(attributeOf(target, "data-category"));
  });

  window.addEventListener("popstate", () => {

    const view = readPageAddress(window.location.hash);

    if(!namesView(view)) {

      return;
    }

    showAddressView(view);
    settleAddress(view);
    showAddressedRow();
  }, { signal });

  document.addEventListener("click", followLink, { signal });

  const view = readPageAddress(window.location.hash);

  switchMainTab(attributeOf(document.documentElement, MAIN_TAB_GROUP.attribute), { write: "none" });
  settleAddress(view);
}
