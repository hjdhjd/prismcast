/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtab.ts: The Channels tab's subtab bar: the switch its buttons, its keys and an address naming a Channels subtab run.
 */

import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import { CHANNELS_SUBTAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import { declareSubtabBar } from "../tabs/subtabBar.ts";

// The bar, its buttons and its keys carrying the Channels subtab actions.
const channelsSubtabBar = declareSubtabBar(CHANNELS_SUBTAB_GROUP, { move: ACTIONS.moveChannelsSubtab, press: ACTIONS.switchChannelsSubtab });

/**
 * Switches the Channels subtab bar to a subtab.
 * @param subtab - The subtab's id.
 * @param updateUrl - Whether the switch writes the address, as it does unless this is false.
 * @throws An Error when the bar has not started.
 */
export const switchChannelsSubtab = channelsSubtabBar.switchTo;

/**
 * Starts the Channels subtab bar: its switch, the actions its buttons and its keys run and the switch the tabs run for an address naming a Channels
 * subtab.
 */
export const startChannelsSubtab = channelsSubtabBar.start;
