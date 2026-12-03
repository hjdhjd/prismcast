/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtabs.ts: The switch a subtab bar's buttons, its arrow keys and its address changes run, shared by the Channels and Settings subtab bars, and the step
 * every tab bar's arrow keys take, the main tab bar's among them.
 */
import type { Nullable } from "../../types/common.shared.ts";
import { attributeOf } from "./dom.ts";
import { modalDialog } from "./modal.ts";
import { openAddress } from "./history.ts";
import { safeStorageSet } from "./storage.ts";

/**
 * A tab bar as its arrow keys step it: the main tab bar and each subtab bar.
 */
export interface TabBar {

  // The root element's attribute the bar's group records its selection in, which the stylesheet reads to show the panel and mark the button.
  readonly attribute: string;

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

  // The storage key the group's choice is kept under.
  readonly storageKey: string;
}

/**
 * Switches a subtab bar to a subtab, writing the address unless updateUrl is false.
 */
export type SubtabSwitch = (subtab: string, updateUrl?: boolean) => void;

/**
 * Creates a subtab bar's switch, which records the selection on the root element, sets each button's aria-selected, keeps the choice in storage and opens the
 * subtab's address as a history entry through the page's one writer, the view shown from its top. The page's tab selection chose each group's subtab before
 * the page drew, so creating the switch only marks that subtab's button for assistive technology, and never resolves the selection a second time. Each bar's
 * buttons carry their feature's action, which reaches the switch through the dispatcher.
 * @param bar - The bar.
 * @returns The switch.
 */
export function createSubtabSwitch(bar: SubtabBar): SubtabSwitch {

  const markButtons = (subtab: Nullable<string>): void => {

    for(const button of document.querySelectorAll(bar.buttonSelector)) {

      button.setAttribute("aria-selected", (attributeOf(button, bar.buttonAttribute) === subtab) ? "true" : "false");
    }
  };

  const switchSubtab: SubtabSwitch = (subtab, updateUrl) => {

    document.documentElement.setAttribute(bar.attribute, subtab);
    markButtons(subtab);
    modalDialog.refresh();
    safeStorageSet(bar.storageKey, subtab);

    if(updateUrl === false) {

      return;
    }

    openAddress(bar.addressOf(subtab));
  };

  markButtons(document.documentElement.getAttribute(bar.attribute));

  return switchSubtab;
}

/**
 * Steps a tab bar one tab for the Left or Right arrow, wrapping at either end, from the tab the root element selects for the bar's group, so a button the focus
 * reached without a switch is never the step's start. The focus moves to the tab the step reaches, and the bar's switch opens it. Any other key, Home and End
 * among them, is left to the page.
 * @param bar - The bar.
 * @param event - The key's event.
 * @param switchTab - The bar's switch, handed the id of the tab the step reaches.
 */
export function stepTabBar(bar: TabBar, event: Event, switchTab: (id: string) => void): void {

  if(!(event instanceof KeyboardEvent) || ![ "ArrowLeft", "ArrowRight" ].includes(event.key)) {

    return;
  }

  const buttons = Array.from(document.querySelectorAll<HTMLElement>(bar.buttonSelector));
  const selected = attributeOf(document.documentElement, bar.attribute);
  const index = buttons.findIndex((button) => attributeOf(button, bar.buttonAttribute) === selected);
  const reached = buttons[(index + ((event.key === "ArrowRight") ? 1 : -1) + buttons.length) % buttons.length];

  if(!reached) {

    return;
  }

  reached.focus();
  switchTab(attributeOf(reached, bar.buttonAttribute));
}
