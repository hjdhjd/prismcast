/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtab.ts: The Configuration tab's subtab bar: the switch its buttons, its arrow keys and an address naming a Configuration subtab run.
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

// The bar, which its switch and its arrow keys read.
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
 * Switches the Configuration subtab bar to a subtab. The stylesheet hides the settings form's buttons and the subtab row's Reset to Defaults on the Backup
 * subtab from the root element's record of it, and the Reset to Defaults resets the subtab that record names.
 * @param subtab - The subtab's id.
 * @param updateUrl - Whether the switch writes the address, as it does unless this is false.
 * @throws An Error when the bar has not started.
 */
export function switchConfigSubtab(subtab: string, updateUrl?: boolean): void {

  if(!configSubtabSwitch) {

    throw new Error("The Configuration subtab bar has not started.");
  }

  configSubtabSwitch(subtab, updateUrl);
}

/**
 * Starts the Configuration subtab bar: its switch, the actions its buttons and its arrow keys run and the switch the tabs run for an address naming a
 * Configuration subtab.
 */
export function startConfigSubtab(): void {

  configSubtabSwitch = createSubtabSwitch(configSubtabBar);

  registerAction(ACTIONS.moveConfigSubtab, (_target, event) => {

    stepTabBar(configSubtabBar, event, switchConfigSubtab);
  });

  registerAction(ACTIONS.switchConfigSubtab, (target) => {

    switchConfigSubtab(attributeOf(target, "data-subtab"));
  });

  registerSubtabSwitch(CONFIG_SUBTAB_GROUP.parent, switchConfigSubtab);
}
