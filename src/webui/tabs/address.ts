/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * address.ts: The landing page's address: the one reading of the view an address shows, which the tab selection, the address listener and the link handler
 * share, and the addresses the tabs, the subtab bars and the row step compose.
 */
import type { SubtabGroup, TabGroup } from "../../routes/root/tabGroups.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { TAB_GROUPS } from "../../routes/root/tabGroups.shared.ts";

/**
 * What the page's address names: a main tab in its first part, that tab's subtab in its second, and a Services tab row in its third, which only the login alert's
 * link to a service's automatic login switch carries ("#channels/services/<tag>"). Each is null where the address names none, an empty part naming none as an absent
 * one does.
 */
export interface Address {

  readonly row: Nullable<string>;
  readonly subtab: Nullable<string>;
  readonly tab: Nullable<string>;
}

/**
 * What an address shows: the tab of each group it names, and the element of the page it names where it names no tab. An address names nothing when it holds
 * neither.
 */
export interface AddressView {

  // The element of the page whose id the address is, or null for an address whose first part names a main tab or one naming no element.
  readonly element: Nullable<HTMLElement>;

  // The Services tab row the address names past its tab and subtab, or null.
  readonly row: Nullable<string>;

  // The tab each group shows, by the group's root attribute, for every group the address names a tab of.
  readonly tabs: ReadonlyMap<string, string>;
}

/**
 * Reads what an address names.
 * @param hash - The address's hash, its "#" included, or empty.
 * @returns The tab, the subtab and the row it names.
 */
export function parseAddress(hash: string): Address {

  const [ tab, subtab, row ] = hash.slice(1).split("/").map((part) => (part === "") ? null : part);

  return { row: row ?? null, subtab: subtab ?? null, tab: tab ?? null };
}

/**
 * Reads what an address shows, every tab group read alike. An address whose first part names a main tab names that tab, and it names a subtab group's tab by
 * its second part while its first names the group's parent tab. Any other address names the element of the page whose id it is, found by its id rather than by
 * a selector, which an address such as "#channels/services" is not, and the element names the tab of each group whose panel holds it, so the address of an
 * element opens the view the element stands in. A part naming a tab its group does not hold names nothing of that group.
 * @param groups - The tab groups.
 * @param hash - The address's hash, its "#" included, or empty.
 * @param findElement - Finds an element of the page by its id.
 * @returns What the address shows.
 */
export function readAddress(groups: readonly TabGroup[], hash: string, findElement: (id: string) => Nullable<HTMLElement>): AddressView {

  const { row, subtab, tab } = parseAddress(hash);
  const named = new Map(groups.flatMap((group) => {

    const id = (group.parent === undefined) ? tab : ((tab === group.parent) ? subtab : null);

    return ((id !== null) && group.ids.includes(id)) ? [[ group.attribute, id ] as const] : [];
  }));

  /* A subtab names its tab only beneath its parent, so the address names a tab of some group exactly when its first part names a main tab. A row is read only
   * past a subtab its group holds, so the whole view's address, which names that subtab, carries it in the same place.
   */
  if(named.size > 0) {

    return { element: null, row: groups.some((group) => (group.parent !== undefined) && named.has(group.attribute)) ? row : null, tabs: named };
  }

  const element = (hash.length > 1) ? findElement(hash.slice(1)) : null;

  if(!element) {

    return { element: null, row: null, tabs: new Map() };
  }

  return { element, row: null, tabs: new Map(groups.flatMap((group) => {

    const id = group.ids.find((each) => findElement(group.panelPrefix + each)?.contains(element) ?? false);

    return (id === undefined) ? [] : [[ group.attribute, id ] as const];
  })) };
}

/**
 * Reads what an address shows among the landing page's tab groups and the elements of its document.
 * @param hash - The address's hash, its "#" included, or empty.
 * @returns What the address shows.
 */
export function readPageAddress(hash: string): AddressView {

  return readAddress(TAB_GROUPS, hash, (id) => document.getElementById(id));
}

/**
 * Composes the address of a tab and, when one is named, its subtab.
 * @param tab - The tab's id.
 * @param subtab - The subtab's id, or null for the tab alone.
 * @returns The address's hash, its "#" included.
 */
export function addressOf(tab: string, subtab: Nullable<string>): string {

  return "#" + tab + ((subtab === null) ? "" : "/" + subtab);
}

/**
 * Composes the address of a subtab from its group: the group's main tab and the subtab, so the address names the whole view the subtab shows ("#channels/channels").
 * @param group - The subtab's group.
 * @param subtab - The subtab's id.
 * @returns The address's hash, its "#" included.
 */
export function subtabAddressOf(group: SubtabGroup, subtab: string): string {

  return addressOf(group.parent, subtab);
}
