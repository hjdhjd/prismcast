/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtabs.ts: The switch a subtab bar's buttons and its address changes run, shared by the Channels and Configuration subtab bars.
 */
import type { Nullable } from "../../types/common.shared.ts";
import { attributeOf } from "./dom.ts";
import { modalDialog } from "./modal.ts";
import { safeStorageSet } from "./storage.ts";

/**
 * A subtab bar.
 */
export interface SubtabBar {

  // The root element's attribute the group's selection is recorded in, which the stylesheet reads to show the panel and mark the button.
  readonly attribute: string;

  // The selector of the bar's buttons.
  readonly btnSelector: string;

  // The attribute each button names its subtab in.
  readonly dataAttr: string;

  // Composes the address a subtab is shown at.
  readonly hashFn: (subtab: string) => string;

  // The storage key the group's choice is kept under.
  readonly storageKey: string;
}

/**
 * Switches a subtab bar to a subtab, writing the address unless updateUrl is false.
 */
export type SubtabSwitch = (subtab: string, updateUrl?: boolean) => void;

/**
 * Creates a subtab bar's switch, which records the selection on the root element, sets each button's aria-selected, keeps the choice in storage and writes the
 * address. The page's tab selection chose each group's subtab before the page drew, so creating the switch only marks that subtab's button for assistive
 * technology, and never resolves the selection a second time. Each bar's buttons carry their feature's action, which reaches the switch through the dispatcher.
 * @param bar - The bar.
 * @returns The switch.
 */
export function createSubtabSwitch(bar: SubtabBar): SubtabSwitch {

  const markButtons = (subtab: Nullable<string>): void => {

    for(const button of document.querySelectorAll(bar.btnSelector)) {

      button.setAttribute("aria-selected", (attributeOf(button, bar.dataAttr) === subtab) ? "true" : "false");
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

    const hash = bar.hashFn(subtab);

    if(window.location.hash !== hash) {

      window.location.hash = hash;
    }
  };

  markButtons(document.documentElement.getAttribute(bar.attribute));

  return switchSubtab;
}
