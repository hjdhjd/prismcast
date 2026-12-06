/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * selection.ts: The selection of each tab group's tab, recorded on the root element before the first paint.
 */

import type { AddressView } from "./address.ts";
import { LOAD_NOTICE_CLASS } from "../../routes/root/loadNotice.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { TAB_GROUPS } from "../../routes/root/tabGroups.shared.ts";
import type { TabGroup } from "../../routes/root/tabGroups.shared.ts";
import { pageElement } from "../kit/dom.ts";
import { readPageAddress } from "./address.ts";
import { safeStorageGet } from "../kit/storage.ts";

/* Each group's selection is an attribute on the root element, which the stylesheet reads to show the selected panel and mark the selected button, so the entry
 * records every group's selection before the first paint and the page draws the selected tabs in its first frame. The switchers read the selection from there
 * and never resolve it again. The selection reads the address as the address listener does, through the one reading in address.ts, so a load at an address
 * that names a view shows what Back or Forward to it would. Recording the main tab is also what tells the stylesheet the page loaded, so the start-up removes
 * the load notice only once it has, and a selection that throws leaves the notice showing.
 */

/**
 * Selects each group's tab: the one the address shows, then the saved choice of a group that keeps one, then the group's first tab.
 * @param groups - The tab groups.
 * @param view - What the address shows, as readAddress reads it over the same groups.
 * @param readSaved - Reads a group's saved choice by its storage key.
 * @returns Each group's root attribute and the tab it selects, in the order of the groups.
 * @throws An Error naming the group's attribute when a group lists no tab.
 */
export function selectTabs(groups: readonly TabGroup[], view: AddressView, readSaved: (key: string) => Nullable<string>): Map<string, string> {

  return new Map(groups.map((group) => {

    const saved = (group.storageKey === undefined) ? null : readSaved(group.storageKey);
    const id = [ view.tabs.get(group.attribute) ?? null, saved ].find((candidate) => (candidate !== null) && group.ids.includes(candidate)) ?? group.ids[0];

    if(id === undefined) {

      throw new Error("The tab group recorded under " + group.attribute + " lists no tab.");
    }

    return [ group.attribute, id ];
  }));
}

/**
 * Starts the tab selection: records each group's selected tab on the root element, then removes the load notice.
 */
export function startTabSelection(): void {

  for(const [ attribute, id ] of selectTabs(TAB_GROUPS, readPageAddress(window.location.hash), safeStorageGet)) {

    document.documentElement.setAttribute(attribute, id);
  }

  pageElement("." + LOAD_NOTICE_CLASS, HTMLElement).remove();
}
