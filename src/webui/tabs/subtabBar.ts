/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * subtabBar.ts: A subtab bar as its feature declares it: the start-up that creates its switch, registers the actions its buttons and its keys run and registers the
 * switch the tabs run for an address naming one of its subtabs, and the switch itself, which runs once the bar has started.
 */

import type { SubtabBar, SubtabSwitch, TabBarActions } from "../kit/tabs/subtabs.ts";
import { createSubtabSwitch, registerTabBarActions } from "../kit/tabs/subtabs.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { registerSubtabSwitch } from "./tabs.ts";
import { subtabBarName } from "../../routes/root/tabGroups.shared.ts";

/**
 * A subtab bar a feature declares: the start-up the page runs, and the bar's switch.
 */
export interface DeclaredSubtabBar {

  // Starts the bar: its switch, the actions its buttons and its keys run and the switch the tabs run for an address naming one of its subtabs.
  readonly start: () => void;

  // Switches the bar to a subtab, writing the address unless updateUrl is false, and throws an Error when the bar has not started.
  readonly switchTo: SubtabSwitch;
}

/**
 * Declares a subtab bar.
 * @param bar - The bar's group.
 * @param actions - The actions its markup carries.
 * @returns The bar's start-up and its switch.
 */
export function declareSubtabBar(bar: SubtabBar, actions: TabBarActions): DeclaredSubtabBar {

  // The bar's switch, once the bar has started.
  let switchSubtab: Nullable<SubtabSwitch> = null;

  const switchTo: SubtabSwitch = (subtab, updateUrl) => {

    if(!switchSubtab) {

      throw new Error("The " + subtabBarName(bar) + " subtab bar has not started.");
    }

    switchSubtab(subtab, updateUrl);
  };

  return {

    start: (): void => {

      switchSubtab = createSubtabSwitch(bar);
      registerTabBarActions(bar, actions, switchTo);
      registerSubtabSwitch(bar.parent, switchTo);
    },
    switchTo
  };
}
