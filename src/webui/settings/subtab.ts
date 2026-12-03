/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtab.ts: The Settings tab's subtab bar: the switch its buttons, its keys and an address naming a Settings subtab run.
 */
import type { SubtabBar, SubtabSwitch } from "../kit/subtabs.ts";
import { createSubtabSwitch, stepTabBar } from "../kit/subtabs.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { CONFIG_SUBTAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { attributeOf } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { registerSubtabSwitch } from "../tabs/tabs.ts";
import { subtabAddressOf } from "../tabs/address.ts";

// The bar, which its switch marks and its actions read.
const configSubtabBar: SubtabBar = {

  addressOf: (subtab) => subtabAddressOf(CONFIG_SUBTAB_GROUP, subtab),
  attribute: CONFIG_SUBTAB_GROUP.attribute,
  buttonAttribute: "data-subtab",
  buttonSelector: ".subtab-btn",
  storageKey: CONFIG_SUBTAB_GROUP.storageKey
};

// The bar's switch, once the bar has started.
let configSubtabSwitch: Nullable<SubtabSwitch> = null;

/**
 * Switches the Settings subtab bar to a subtab. The stylesheet hides the settings form's buttons and the subtab row's Reset to Defaults on the Backup
 * subtab from the root element's record of it, and the Reset to Defaults resets the subtab that record names.
 * @param subtab - The subtab's id.
 * @param updateUrl - Whether the switch writes the address, as it does unless this is false.
 * @throws An Error when the bar has not started.
 */
export function switchConfigSubtab(subtab: string, updateUrl?: boolean): void {

  if(!configSubtabSwitch) {

    throw new Error("The Settings subtab bar has not started.");
  }

  configSubtabSwitch(subtab, updateUrl);
}

/**
 * Starts the Settings subtab bar: its switch, the actions its buttons and its keys run and the switch the tabs run for an address naming a
 * Settings subtab.
 */
export function startConfigSubtab(): void {

  configSubtabSwitch = createSubtabSwitch(configSubtabBar);

  registerAction(ACTIONS.moveConfigSubtab, (target, event) => {

    stepTabBar(target, event, (tab) => {

      switchConfigSubtab(attributeOf(tab, configSubtabBar.buttonAttribute));
    });
  });

  registerAction(ACTIONS.switchConfigSubtab, (target) => {

    switchConfigSubtab(attributeOf(target, configSubtabBar.buttonAttribute));
  });

  registerSubtabSwitch(CONFIG_SUBTAB_GROUP.parent, switchConfigSubtab);
}
