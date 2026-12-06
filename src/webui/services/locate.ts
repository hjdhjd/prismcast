/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * locate.ts: The location of a Services tab row an address names, which the login alert's link to a service's automatic login switch reaches.
 */

import { SERVICE_CONTROL, serviceControlSelector } from "../../routes/config/channels/servicesPanel.shared.ts";
import { serviceRowOf, servicesSection } from "./saveQueue.ts";
import { ROW_LOCATED_CLASS } from "../../routes/styles/components/rankedRows.shared.ts";
import { modalDialog } from "../kit/dialogs/modal.ts";
import { prefersReducedMotion } from "../kit/motion.ts";
import { registerRowLocator } from "../tabs/tabs.ts";

/**
 * Locates a service's row for the login alert's link to its automatic login switch, which the page's tabs call once they have opened the Services tab and its
 * subtab for an address naming the row, so nothing here opens a tab. The row is found by its tag as every row of the tab is, so an address can name its own row or
 * none, and a tag with no row or no switch locates nothing. The row scrolls to the middle of the view, smoothly unless the reader prefers reduced motion, and takes
 * its highlight afresh, the class taken off and a reflow forced before it goes back on, so a second link to the same row restarts it. The switch takes the focus
 * with the scroll left standing, as the page's other scripted focuses do, but never while the modal stack serves a modal, which keeps the focus.
 * @param tag - The service's tag.
 */
export function showServiceRow(tag: string): void {

  const row = serviceRowOf(servicesSection(), tag);
  const control = row?.querySelector<HTMLElement>(serviceControlSelector(SERVICE_CONTROL.marks.login));

  if(!row || !control) {

    return;
  }

  row.scrollIntoView({ behavior: prefersReducedMotion() ? "auto" : "smooth", block: "center" });
  row.classList.remove(ROW_LOCATED_CLASS);

  // Measuring the row forces the reflow that lets the class's animation start again when it goes back on.
  row.getBoundingClientRect();

  row.classList.add(ROW_LOCATED_CLASS);

  if(!modalDialog.isServing()) {

    control.focus({ preventScroll: true });
  }
}

/**
 * Starts the location of a Services tab row: the locator the tabs' row step calls, and the end of a located row's highlight. The highlight is its class's one
 * animation, so the class leaves the row when that animation ends, whatever the motion preference, or is cancelled, as a tab or subtab switch that hides the panel
 * cancels it, so in a browser that fires animationcancel the highlight never replays on the panel's return. One listener on the section hears each event for every
 * row, so a row the panel replaces leaves nothing behind.
 * @param signal - The page's signal, which owns the section's listeners.
 */
export function startRowLocator(signal: AbortSignal): void {

  const section = servicesSection();
  const endRowLocated = (event: Event): void => {

    if((event.target instanceof Element) && event.target.classList.contains(ROW_LOCATED_CLASS)) {

      event.target.classList.remove(ROW_LOCATED_CLASS);
    }
  };

  registerRowLocator(showServiceRow);
  section.addEventListener("animationend", endRowLocated, { signal });
  section.addEventListener("animationcancel", endRowLocated, { signal });
}
