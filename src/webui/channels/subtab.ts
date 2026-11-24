/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtab.ts: The Channels tab's subtab bar: the switch its buttons and an address naming a Channels subtab run.
 */
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { CHANNELS_SUBTAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { SubtabSwitch } from "../kit/subtabs.ts";
import { attributeOf } from "../kit/dom.ts";
import { createSubtabSwitch } from "../kit/subtabs.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { registerSubtabSwitch } from "../tabs/tabs.ts";
import { subtabAddressOf } from "../tabs/address.ts";

// The bar's switch, once the bar has started.
let channelsSubtabSwitch: Nullable<SubtabSwitch> = null;

/**
 * Switches the Channels subtab bar to a subtab.
 * @param subtab - The subtab's id.
 * @param updateUrl - Whether the switch writes the address, as it does unless this is false.
 * @throws An Error when the bar has not started.
 */
export function switchChannelsSubtab(subtab: string, updateUrl?: boolean): void {

  if(!channelsSubtabSwitch) {

    throw new Error("The Channels subtab bar has not started.");
  }

  channelsSubtabSwitch(subtab, updateUrl);
}

/**
 * Starts the Channels subtab bar: its switch, the action its buttons run and the switch the tabs run for an address naming a Channels subtab.
 */
export function startChannelsSubtab(): void {

  channelsSubtabSwitch = createSubtabSwitch({

    attribute: CHANNELS_SUBTAB_GROUP.attribute,
    btnSelector: ".channels-subtab-btn",
    dataAttr: "data-channels-subtab",
    hashFn: (subtab) => subtabAddressOf(CHANNELS_SUBTAB_GROUP, subtab),
    storageKey: CHANNELS_SUBTAB_GROUP.storageKey
  });

  registerAction(ACTIONS.switchChannelsSubtab, (target) => {

    switchChannelsSubtab(attributeOf(target, "data-channels-subtab"));
  });

  registerSubtabSwitch(CHANNELS_SUBTAB_GROUP.parent, switchChannelsSubtab);
}
