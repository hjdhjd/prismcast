/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtab.ts: The Channels tab's subtab bar: the switch its buttons, its keys and an address naming a Channels subtab run.
 */
import type { SubtabBar, SubtabSwitch } from "../kit/subtabs.ts";
import { createSubtabSwitch, stepTabBar } from "../kit/subtabs.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { CHANNELS_SUBTAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { attributeOf } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { registerSubtabSwitch } from "../tabs/tabs.ts";
import { subtabAddressOf } from "../tabs/address.ts";

// The bar, which its switch marks and its actions read.
const channelsSubtabBar: SubtabBar = {

  addressOf: (subtab) => subtabAddressOf(CHANNELS_SUBTAB_GROUP, subtab),
  attribute: CHANNELS_SUBTAB_GROUP.attribute,
  buttonAttribute: "data-channels-subtab",
  buttonSelector: ".channels-subtab-btn",
  storageKey: CHANNELS_SUBTAB_GROUP.storageKey
};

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
 * Starts the Channels subtab bar: its switch, the actions its buttons and its keys run and the switch the tabs run for an address naming a Channels
 * subtab.
 */
export function startChannelsSubtab(): void {

  channelsSubtabSwitch = createSubtabSwitch(channelsSubtabBar);

  registerAction(ACTIONS.moveChannelsSubtab, (target, event) => {

    stepTabBar(target, event, (tab) => {

      switchChannelsSubtab(attributeOf(tab, channelsSubtabBar.buttonAttribute));
    });
  });

  registerAction(ACTIONS.switchChannelsSubtab, (target) => {

    switchChannelsSubtab(attributeOf(target, channelsSubtabBar.buttonAttribute));
  });

  registerSubtabSwitch(CHANNELS_SUBTAB_GROUP.parent, switchChannelsSubtab);
}
