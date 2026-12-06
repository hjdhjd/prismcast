/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * themeControl.ts: The landing page header's theme control, which steps the theme choice and stores it.
 */

import { appliedTheme, applyTheme } from "./theme.ts";
import { ACTIONS } from "../../../routes/kit/clientActions.shared.ts";
import { THEME_CHOICE } from "../../../routes/kit/theme.shared.ts";
import { registerAction } from "../actions/actionRegistry.ts";
import { safeStorageSet } from "../storage.ts";

/* The control stands apart from the theme itself because the debug page starts the theme on a page with no theme control and no action dispatcher, so its entry
 * holds neither the dispatcher's registry nor the action ids in its graph.
 */

/**
 * Steps the header's theme control from the mode the page shows to the next choice, from Auto through each forced mode and back to Auto, applying it and storing
 * it together, Auto removing each. The stylesheet shows the control's icon for the choice the root's attribute holds, so nothing else is written.
 */
export function cycleTheme(): void {

  const cycle = [ null, ...THEME_CHOICE.modes ];
  const next = cycle[(cycle.indexOf(appliedTheme()) + 1) % cycle.length] ?? null;

  applyTheme(next);
  safeStorageSet(THEME_CHOICE.storageKey, next);
}

/**
 * Starts the header's theme control: the action its press runs.
 */
export function startThemeControl(): void {

  registerAction(ACTIONS.cycleTheme, cycleTheme);
}
