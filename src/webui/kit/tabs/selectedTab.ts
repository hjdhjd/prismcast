/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * selectedTab.ts: The tab a tab group shows, read from the root element's record of it, the one record of a group's selection.
 */

import type { Nullable } from "../../../types/common.shared.ts";
import type { TabGroup } from "../../../routes/root/tabGroups.shared.ts";
import { attributeOf } from "../dom.ts";

/**
 * Reads the tab a group shows.
 * @param group - The group.
 * @param root - The root element that records the selection, the page's own when absent.
 * @returns The tab's id, or null while the root element records none, as after a tab selection that threw.
 */
export function selectedTab(group: Pick<TabGroup, "attribute">, root: Element = document.documentElement): Nullable<string> {

  return root.getAttribute(group.attribute);
}

/**
 * Reads the tab a group shows, which the page's tab selection recorded before any feature started.
 * @param group - The group.
 * @returns The tab's id.
 * @throws An Error naming the group's attribute when the root element records no selection for it.
 */
export function requireSelectedTab(group: Pick<TabGroup, "attribute">): string {

  return attributeOf(document.documentElement, group.attribute);
}
