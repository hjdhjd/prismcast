/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sections.ts: The Advanced subtab's collapsible sections, each opened or closed by its header, with the open ones kept in the browser's storage.
 */
import { attributeOf, elementIn } from "../kit/dom.ts";
import { safeStorageGet, safeStorageSet } from "../kit/storage.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { setDisclosure } from "../kit/controls.ts";

// The storage key the sections' open state is kept under, one boolean a section id.
const SECTIONS_KEY = "prismcast-advanced-sections";

// Reads the kept open state of each section, by its id, or none when the kept state is missing or does not parse. The one reading of the key, which a toggle reads
// before it writes and the load reads alone.
function readSectionState(): Record<string, boolean> {

  const stored = safeStorageGet(SECTIONS_KEY);

  if(!stored) {

    return {};
  }

  try {

    // The page keeps the state itself, as booleans by section id, so what it reads back is read as that shape.
    return JSON.parse(stored) as Record<string, boolean>;
  } catch(error) {

    // eslint-disable-next-line no-console -- The sections open as the server rendered them, so the console alone says the kept state could not be read.
    console.warn("Advanced section state failed to parse.", error);

    return {};
  }
}

// Reads the collapsible section a section id names, or null when the page holds none.
function sectionOf(sectionId: string): Nullable<HTMLElement> {

  return document.querySelector<HTMLElement>(".advanced-section[data-section=\"" + sectionId + "\"]");
}

/**
 * Opens a collapsible section that is closed, or closes one that is open, and keeps its state beside every other section's.
 * @param sectionId - The section's id.
 */
export function toggleSection(sectionId: string): void {

  const section = sectionOf(sectionId);

  if(!section) {

    return;
  }

  const content = elementIn(section, ".section-content", HTMLElement);
  const open = !content.classList.contains("expanded");

  setDisclosure(content, { button: elementIn(section, ".section-header", HTMLElement), open, openClass: "expanded" });

  const state = readSectionState();

  state[sectionId] = open;
  safeStorageSet(SECTIONS_KEY, JSON.stringify(state));
}

/**
 * Starts the collapsible sections: opens each section the kept state holds open, and registers the action of each section's header. A section kept closed is
 * passed over rather than closed, so one the server opened for a pending setting stays open.
 */
export function startSettingsSections(): void {

  for(const [ sectionId, open ] of Object.entries(readSectionState())) {

    const section = open ? sectionOf(sectionId) : null;

    if(section) {

      setDisclosure(elementIn(section, ".section-content", HTMLElement), { button: elementIn(section, ".section-header", HTMLElement), open: true,
        openClass: "expanded" });
    }
  }

  registerAction(ACTIONS.toggleSection, (target) => {

    toggleSection(attributeOf(target, "data-section-id"));
  });
}
