/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * theme.ts: The theme choice each browser keeps, applied to the root element and the head's theme-color tags before the first paint and kept in step with the
 * choice the browser stores.
 */

import { THEME_CHOICE, THEME_COLOR_MODE_ATTRIBUTE, themeModeQuery } from "../../../routes/kit/theme.shared.ts";
import type { Nullable } from "../../../types/common.shared.ts";
import type { ThemeMode } from "../../../routes/kit/theme.shared.ts";
import { safeStorageGet } from "../storage.ts";

/* A forced mode is the root element's attribute and the stored choice, and Auto is the absence of each, so the page follows the operating system. The start-up
 * applies the stored choice as the entry runs, ahead of the first paint, and applies what storage holds again whenever it may have moved without this page: a
 * choice another tab stores arrives as a storage event, and a page the browser restores from its back-forward cache may have missed that event while it was
 * away. Each applies what storage holds rather than a value the event carries, so tabs that change the choice at once settle on the last one stored, and a
 * cleared storage, whose event names no key, reads as Auto.
 *
 * The page head's theme-color tags, one for each mode, each with the page background's color in its mode as the server wrote it, follow the same choice, which
 * an installed app's window takes its color from. applyTheme, the one place the mode is written, sets where each tag applies beside the root's attribute: on
 * Auto each tag applies under its own mode's media query, and under a forced mode that mode's tag applies everywhere and every other nowhere. The script holds no
 * color, so the palette stays the server's alone.
 */

/**
 * Reads the mode a theme choice forces.
 * @param choice - The choice, as storage keeps it or the root element's attribute holds it.
 * @returns The mode, or null for Auto: no choice, or one that names no mode.
 */
export function themeChoice(choice: Nullable<string>): Nullable<ThemeMode> {

  return THEME_CHOICE.modes.find((mode) => mode === choice) ?? null;
}

/**
 * Reads the mode the page shows, as the root element's attribute holds it.
 * @returns The mode, or null for Auto.
 */
export function appliedTheme(): Nullable<ThemeMode> {

  return themeChoice(document.documentElement.getAttribute(THEME_CHOICE.attribute));
}

/**
 * Applies a theme choice to the root element and the head's theme-color tags: a mode forces it, and anything else leaves the page on Auto.
 * @param choice - The choice.
 */
export function applyTheme(choice: Nullable<string>): void {

  const mode = themeChoice(choice);

  if(mode) {

    document.documentElement.setAttribute(THEME_CHOICE.attribute, mode);
  } else {

    document.documentElement.removeAttribute(THEME_CHOICE.attribute);
  }

  for(const tag of document.querySelectorAll("meta[name=\"theme-color\"][" + THEME_COLOR_MODE_ATTRIBUTE + "]")) {

    const own = themeChoice(tag.getAttribute(THEME_COLOR_MODE_ATTRIBUTE));

    if(own) {

      tag.setAttribute("media", mode ? ((own === mode) ? "all" : "not all") : themeModeQuery(own));
    }
  }
}

/**
 * Starts the theme: applies the stored choice, then applies it again when another tab stores a choice and when the browser restores the page.
 * @param signal - The page's signal, which owns the listeners.
 */
export function startTheme(signal: AbortSignal): void {

  const applyStored = (): void => {

    applyTheme(safeStorageGet(THEME_CHOICE.storageKey));
  };

  applyStored();

  window.addEventListener("storage", (event) => {

    if((event.key === null) || (event.key === THEME_CHOICE.storageKey)) {

      applyStored();
    }
  }, { signal });

  window.addEventListener("pageshow", (event) => {

    if(event.persisted) {

      applyStored();
    }
  }, { signal });
}
