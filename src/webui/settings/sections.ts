/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sections.ts: The Advanced subtab's collapsible sections, each a details element its summary opens and closes, with the open state a person chose kept in the
 * browser's storage.
 */

import { safeStorageGetJson, safeStorageSetJson } from "../kit/storage.ts";
import { attributeOf } from "../kit/dom.ts";
import { settingsForm } from "./fields.ts";

// The storage key the sections' open state is kept under, one boolean a section id.
const SECTIONS_KEY = "prismcast-advanced-sections";

/* The open state the page last knew for each section, by its id: as the server rendered it or the start-up opened it, then as each person's toggle left it. The
 * browser fires a section's toggle after the change that caused it, so the toggle of a rendered open or of the start-up's own open arrives with the section as the
 * page already knows it, and writes nothing, as neither writes. The sections are rendered once and live as long as the page, so nothing else resets this.
 */
const knownOpen = new Map<string, boolean>();

// Reads the kept open state of each section, by its id, or none when the kept state is missing or does not parse. The one reading of the key, which a toggle reads
// before it writes and the start-up reads alone.
function readSectionState(): Record<string, boolean> {

  return safeStorageGetJson<Record<string, boolean>>(SECTIONS_KEY, {});
}

// Keep the state a person's toggle left a section in, beside every other section's, unless the section stands as the page already knew it.
function storeToggle(section: HTMLDetailsElement): void {

  const sectionId = attributeOf(section, "data-section");

  if(knownOpen.get(sectionId) === section.open) {

    return;
  }

  knownOpen.set(sectionId, section.open);

  const state = readSectionState();

  state[sectionId] = section.open;
  safeStorageSetJson(SECTIONS_KEY, state);
}

/**
 * Starts the collapsible sections: keeps the state of each section a person opens or closes, and opens each section the kept state holds open. A section kept
 * closed is passed over rather than closed, so one the server opened for a pending setting stays open.
 * @param signal - The page's signal, which owns the settings form's toggle listener.
 */
export function startSettingsSections(signal: AbortSignal): void {

  const form = settingsForm();

  // A toggle does not bubble, so the form hears each section's in its capture phase.
  form.addEventListener("toggle", (event) => {

    if((event.target instanceof HTMLDetailsElement) && event.target.matches(".advanced-section")) {

      storeToggle(event.target);
    }
  }, { capture: true, signal });

  const stored = readSectionState();

  for(const section of form.querySelectorAll<HTMLDetailsElement>("details.advanced-section")) {

    const sectionId = attributeOf(section, "data-section");
    const open = section.open || (stored[sectionId] === true);

    knownOpen.set(sectionId, open);
    section.open = open;
  }
}
