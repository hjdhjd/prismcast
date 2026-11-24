/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * address.ts: The landing page's address, the tab, the subtab and the Services tab row its hash names, read and composed in one place for the tab selection, the
 * tabs and the subtab bars.
 */
import type { Nullable } from "../../types/common.shared.ts";
import type { SubtabGroup } from "../../routes/root/tabGroups.shared.ts";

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
 * Reads what an address names.
 * @param hash - The address's hash, its "#" included, or empty.
 * @returns The tab, the subtab and the row it names.
 */
export function parseAddress(hash: string): Address {

  const [ tab, subtab, row ] = hash.slice(1).split("/").map((part) => (part === "") ? null : part);

  return { row: row ?? null, subtab: subtab ?? null, tab: tab ?? null };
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
 * Composes the address of a subtab from its group: the group's main tab and the subtab, a subtab that shares its main tab's id written as the tab alone, as the
 * Channels tab's own subtab is ("#channels").
 * @param group - The subtab's group.
 * @param subtab - The subtab's id.
 * @returns The address's hash, its "#" included.
 */
export function subtabAddressOf(group: SubtabGroup, subtab: string): string {

  return addressOf(group.parent, (subtab === group.parent) ? null : subtab);
}
