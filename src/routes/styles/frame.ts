/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * frame.ts: The landing page's frame in the base layer: each tab's panel under the bar, its widths, its title and its footer, a subtab's lede, and the selectors
 * a rule reads a tab group's selection by.
 */

import { MAIN_TAB_GROUP, panelIdOf } from "../root/tabGroups.shared.ts";
import type { MainTabId, TabBarGroup, TabGroup } from "../root/tabGroups.shared.ts";
import { MEDIA } from "./widths.ts";

/**
 * Builds the attribute selector the root element matches while a group selects a tab, which a rule joins to :root. The id is checked against the group's tabs where
 * the group lists them as literals.
 * @param group - The tab group.
 * @param id - The tab's id.
 * @returns The attribute selector.
 */
export function selectsTab<Id extends string>(group: Pick<TabGroup, "attribute"> & { readonly ids: readonly Id[] }, id: NoInfer<Id>): string {

  return "[" + group.attribute + "=\"" + id + "\"]";
}

/**
 * Builds the selector list that matches the element a selector names for whichever tab is the group's selection. A selector cannot compare the root attribute with
 * an attribute of the element it matches, so the list holds one entry per tab, and a style rule for the selected panel or button keys off the list.
 * @param group - The tab group.
 * @param selectorFor - Returns the selector for one tab's element.
 * @returns The selector list.
 */
export function selectedTabSelector(group: TabGroup, selectorFor: (id: string) => string): string {

  return group.ids.map((id) => ":root" + selectsTab(group, id) + " " + selectorFor(id)).join(", ");
}

/**
 * Builds the selector list that matches the panel of whichever tab is the group's selection, which a rule shows.
 * @param group - The tab group.
 * @returns The selector list.
 */
export function selectedPanelSelector(group: TabGroup): string {

  return selectedTabSelector(group, (id) => "#" + panelIdOf(group, id));
}

/**
 * Builds the selector list that matches the button of whichever tab is the group's selection, which a rule marks selected.
 * @param group - The tab group, with its bar's names.
 * @returns The selector list.
 */
export function selectedButtonSelector(group: TabBarGroup): string {

  return selectedTabSelector(group, (id) => "." + group.buttonClass + "[" + group.buttonAttribute + "=\"" + id + "\"]");
}

/**
 * The gutter a tab's panel keeps inside each side past a phone's width.
 */
export const PANEL_GUTTER = "28px";

/**
 * The narrower gutter a tab's panel keeps inside each side at a phone's width.
 */
export const PHONE_PANEL_GUTTER = "16px";

/**
 * The room a panel's blocks of text, its title and a subtab's lede among them, keep inside the gutter on each side.
 */
export const PANEL_BLOCK_INSET = "4px";

/**
 * The widest a subtab's lede reads at, a comfortable line of text.
 */
export const LEDE_WIDTH = "96ch";

// The tabs whose panels hold a table, which earns the whole window, where every other tab keeps a reading width.
const TABLE_TABS: readonly MainTabId[] = [ "channels", "logs" ];

/**
 * Generates the landing page's frame rules, which its sheet composes into the base layer after the base every page shares.
 * @returns CSS rules as a string.
 */
export function generateFrameStyles(): string {

  return [

    // Each tab's panel is the page under the bar, shown while the root element selects its tab: centered in the window at a reading width, its gutters inside it.
    "." + MAIN_TAB_GROUP.panelClass + " { display: none; box-sizing: border-box; max-width: 1140px; margin: 0 auto; padding: 36px " + PANEL_GUTTER + " 56px; }",
    selectedPanelSelector(MAIN_TAB_GROUP) + " { display: block; }",
    TABLE_TABS.map((id) => "#" + panelIdOf(MAIN_TAB_GROUP, id)).join(", ") + " { max-width: 1800px; }",

    // A panel opens with its tab's title, which the base layer draws at the page step.
    ".tab-title { margin: 0 " + PANEL_BLOCK_INSET + " 20px; }",

    /* A panel closes with the footer: the version and the links in the muted text at the hint step, centered under the tab's content, each link lighting to the
     * primary text under the pointer, its selector outranking the base link hover's so a link never underlines.
     */
    ".page-footer { margin-top: 44px; color: var(--text-muted); font-size: var(--type-hint); text-align: center; }",
    ".page-footer a { color: inherit; transition: color 0.2s; }",
    ".page-footer a:hover { color: var(--text-primary); text-decoration: none; }",

    // A subtab's panel opens with its lede, beneath the subtab row and level with it, in the secondary text, its paragraphs one under the next.
    ".settings-panel-description { max-width: " + LEDE_WIDTH + "; margin: -6px " + PANEL_BLOCK_INSET + " 18px; color: var(--text-secondary); " +
      "font-size: var(--type-row); }",
    ".settings-panel-description p { margin: 0; }",

    // At a phone's width the gutters narrow. The room at a panel's foot is the phone tab bar's, which the bar's rules hold.
    MEDIA.phone + " { ." + MAIN_TAB_GROUP.panelClass + " { padding-inline: " + PHONE_PANEL_GUTTER + "; padding-top: 22px; } }"
  ].join("\n");
}
