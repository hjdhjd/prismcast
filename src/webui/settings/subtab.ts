/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtab.ts: The Settings tab's subtab bar: the switch its buttons, its keys and an address naming a Settings subtab run.
 */

import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import { CONFIG_SUBTAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import { declareSubtabBar } from "../tabs/subtabBar.ts";

// The bar, its buttons and its keys carrying the Settings subtab actions.
const configSubtabBar = declareSubtabBar(CONFIG_SUBTAB_GROUP, { move: ACTIONS.moveConfigSubtab, press: ACTIONS.switchConfigSubtab });

/**
 * Switches the Settings subtab bar to a subtab. The stylesheet hides the settings form's buttons and the subtab row's Reset to Defaults on the Backup
 * subtab from the root element's record of it, and the Reset to Defaults resets the subtab that record names.
 * @param subtab - The subtab's id.
 * @param updateUrl - Whether the switch writes the address, as it does unless this is false.
 * @throws An Error when the bar has not started.
 */
export const switchConfigSubtab = configSubtabBar.switchTo;

/**
 * Starts the Settings subtab bar: its switch, the actions its buttons and its keys run and the switch the tabs run for an address naming a
 * Settings subtab.
 */
export const startConfigSubtab = configSubtabBar.start;
