/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtab.ts: The Configuration tab's subtab bar: the switch its buttons and an address naming a Configuration subtab run.
 */
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { CONFIG_SUBTAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { SubtabSwitch } from "../kit/subtabs.ts";
import { attributeOf } from "../kit/dom.ts";
import { createSubtabSwitch } from "../kit/subtabs.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { registerSubtabSwitch } from "../tabs/tabs.ts";
import { subtabAddressOf } from "../tabs/address.ts";

// The bar's switch, once the bar has started.
let configSubtabSwitch: Nullable<SubtabSwitch> = null;

/**
 * Switches the Configuration subtab bar to a subtab. The stylesheet hides the settings form's buttons on the Backup subtab from the root element's record of it.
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
 * Starts the Configuration subtab bar: its switch, the action its buttons run and the switch the tabs run for an address naming a Configuration subtab.
 */
export function startConfigSubtab(): void {

  configSubtabSwitch = createSubtabSwitch({

    attribute: CONFIG_SUBTAB_GROUP.attribute,
    btnSelector: ".subtab-btn",
    dataAttr: "data-subtab",
    hashFn: (subtab) => subtabAddressOf(CONFIG_SUBTAB_GROUP, subtab),
    storageKey: CONFIG_SUBTAB_GROUP.storageKey
  });

  registerAction(ACTIONS.switchConfigSubtab, (target) => {

    switchConfigSubtab(attributeOf(target, "data-subtab"));
  });

  registerSubtabSwitch(CONFIG_SUBTAB_GROUP.parent, switchConfigSubtab);
}
