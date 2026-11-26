/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabs.ts: The landing page's main tab bar: the switch its buttons, its arrow keys and the address run, the address it writes, the tab it announces, the
 * followed links within the page it takes from the browser, and the row step that locates the Services tab row an address names.
 */
import type { SubtabSwitch, TabBar } from "../kit/subtabs.ts";
import { addressOf, parseAddress } from "./address.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Address } from "./address.ts";
import { MAIN_TAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { TAB_ACTIVATED } from "../kit/tabActivated.ts";
import { attributeOf } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { safeStorageSet } from "../kit/storage.ts";
import { stepTabBar } from "../kit/subtabs.ts";
import { writeAddress } from "../kit/history.ts";

/* The main tab's selection is the root element's attribute, which the entry's tab selection records before the first paint and each switch here records after,
 * so the stylesheet shows the selected panel from the first frame and nothing resolves the selection again. A switch marks the buttons for assistive technology
 * and the keyboard, keeps the choice, writes the address and announces the tab on the document as tabactivated, which the features that start or stop with their
 * tab listen for: the log viewer connects its stream while Logs shows, and the modal stack finds which dialog the page shows.
 *
 * Every write of the address goes through the kit's one writer, as a history entry, since a navigation of the address loads the whole document again in Safari
 * on iPadOS and iOS. A press adds an entry, and the load's switch, at an address naming no tab, writes the tab in place of the entry the page opened at, so one
 * Back leaves a page just opened. A followed link within the page is taken from the browser for the same reason: a plain press on a link to a tab or to an
 * element of the page writes the link's address as an entry and shows what it names, and an element is scrolled into view and takes the focus, so the next Tab
 * goes on inside it as it does after the browser's own navigation to it. A history write fires no event, so the address listener runs on popstate and hears
 * only what the page did not write: Back and Forward, since every traversal between entries of the document fires popstate, an entry with an equal address
 * included, and a hash typed in the address bar. It shows what the address names, writing nothing: the tab and its subtab, through the switch the subtab bar's
 * feature registers, because each subtab bar's feature stands above the tabs, or the tab whose panel holds the element the address names, leaving the scroll to
 * the browser's own restoration.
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

  // How the switch writes the address: as a new history entry, as it does when absent; in place of the current entry, as the load's switch does at an address
  // naming no tab; or not at all, for a switch the address itself caused.
  readonly write?: "none" | "push" | "replace";
}

/**
 * What an address shows: a main tab, with the subtab and the Services tab row the address names beside it, or an element of the page, which its tab's panel
 * holds.
 */
type AddressView = { readonly address: Address; readonly kind: "tab"; readonly tab: string } | { readonly element: HTMLElement; readonly kind: "element" };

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
 * Switches the main tab bar to a tab: records it on the root element, marks each button's aria-selected and tabindex, keeps the choice, writes the address as
 * the options ask, and announces the tab.
 * @param tab - The tab's id.
 * @param options - How the switch writes the address, as a new history entry with none.
 */
export function switchMainTab(tab: string, { write = "push" }: MainTabSwitchOptions = {}): void {

  document.documentElement.setAttribute(MAIN_TAB_GROUP.attribute, tab);

  for(const button of document.querySelectorAll(MAIN_TAB_BAR.buttonSelector)) {

    const selected = attributeOf(button, MAIN_TAB_BAR.buttonAttribute) === tab;

    button.setAttribute("aria-selected", selected ? "true" : "false");
    button.setAttribute("tabindex", selected ? "0" : "-1");
  }

  safeStorageSet(MAIN_TAB_GROUP.storageKey, tab);

  if(write !== "none") {

    // A subtab belongs to the tab the address names, so it carries only while the switch stays on that tab, and a switch to another tab writes the tab alone,
    // the other tab's subtab bar keeping the subtab it already shows.
    const address = parseAddress(window.location.hash);

    writeAddress(addressOf(tab, (tab === address.tab) ? address.subtab : null), { replace: write === "replace" });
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
 * Reads what an address shows, the one reading the address listener and the link handler share: a tab of the main tab bar first, then the element of the page
 * whose id the address names, found by its id rather than by a selector, which an address such as "#channels/services" is not.
 * @param hash - The address's hash, its "#" included, or empty.
 * @returns What the address shows, or null for an address naming neither.
 */
function readAddressView(hash: string): Nullable<AddressView> {

  const address = parseAddress(hash);

  if((address.tab !== null) && MAIN_TAB_GROUP.ids.includes(address.tab)) {

    return { address, kind: "tab", tab: address.tab };
  }

  const element = document.getElementById(hash.slice(1));

  return element ? { element, kind: "element" } : null;
}

/**
 * Shows what an address names, writing nothing: the tab, its subtab and the row step for a tab, or the tab whose panel holds an element.
 * @param view - What the address shows.
 */
function showAddressView(view: AddressView): void {

  if(view.kind === "element") {

    // A main tab's panel carries its tab's id after the panel's prefix (src/routes/ui.ts).
    const panel = view.element.closest(".tab-panel");

    if(panel) {

      switchMainTab(panel.id.replace(/^panel-/, ""), { write: "none" });
    }

    return;
  }

  switchMainTab(view.tab, { write: "none" });

  if(view.address.subtab !== null) {

    subtabSwitches.get(view.tab)?.(view.address.subtab, false);
  }

  showAddressedRow();
}

/**
 * Takes a followed link within the page from the browser: a press of the primary button with no modifier key held, its default not prevented, on a link that
 * downloads nothing and opens in the page, whose address is the page's own but for a hash naming a tab or an element of the page. The link's address is
 * written as a new history entry and what it names is shown, and an element is scrolled into view and takes the focus. Every other press is the browser's.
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
    (url.hash !== "")) ? readAddressView(url.hash) : null;

  if(!view) {

    return;
  }

  event.preventDefault();
  writeAddress(url.hash);
  showAddressView(view);

  if(view.kind === "element") {

    view.element.scrollIntoView();
    view.element.focus({ preventScroll: true });
  }
}

/**
 * Starts the main tab bar: the actions its buttons and its arrow keys run, the address listener a traversal runs and the handler that takes a followed link
 * within the page, then the switch to the tab the entry's tab selection chose before the page drew, which marks its button, writes the address in place of the
 * page's own entry when the address names no tab, and announces the tab, as a press would.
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

    const view = readAddressView(window.location.hash);

    if(view) {

      showAddressView(view);
    }
  }, { signal });

  document.addEventListener("click", followLink, { signal });

  switchMainTab(attributeOf(document.documentElement, MAIN_TAB_GROUP.attribute), { write: (parseAddress(window.location.hash).tab === null) ? "replace" : "none" });
}
