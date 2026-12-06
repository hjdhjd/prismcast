/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tooltip.ts: The tooltip a touch screen shows under an icon button, naming it where the browser draws no hover text of its own.
 */

import type { Nullable } from "../../types/common.shared.ts";
import { TOUCH_TOOLTIP_CLASS } from "../../routes/kit/components.shared.ts";

/* Where the primary input cannot hover, as on an iPad, the page appends one manual popover carrying the tooltip's class to the body and shows it at each hover of
 * an icon button that carries a label, naming the button by its title, else its aria-label. A tap's hover starts at the compatibility mouseover the browser sends
 * for it and ends at the next mouseover or pointerdown whose target stands outside the button, so the tooltip hides at the next touch elsewhere. A touch
 * pointer's own pointerout and pointerleave fire as the tap lifts and its pointermove only while the touch moves, while the compatibility mouse position stays on
 * the tapped button until the next touch elsewhere, so none of them marks the hover's end.
 *
 * The tooltip is open only while a hover stands, so each hover's start shows it anew, which puts it on top of the top layer, above a dialog or a menu opened
 * since. It shows with the button as its source, which makes the button its implicit anchor, so the stylesheet places it against the button and draws nothing
 * while the button is gone or hidden, and the source adds no relation a screen reader reads to a button nobody presses through it. The script reads no box and no
 * scroll offset, and the popover's open state is the one statement of whether the tooltip shows, which the stylesheet's fades key off. What ends the tooltip is
 * its hover's end: a tab switch is a press, and a page the browser restores from its back-forward cache keeps an open tooltip until the next pointer event.
 */

// The popover's show options, declared as an overload of the DOM typings' own showPopover so the show below can name its source: the source makes the element it
// names the popover's implicit anchor.
declare global {

  interface HTMLElement {

    showPopover(options?: { readonly source?: HTMLElement }): void;
  }
}

/**
 * Starts the touch tooltip for the page's life where the primary input cannot hover: the one tooltip appended to the body, the hover's start at a mouseover of an
 * icon button that carries a label, and its end at the next mouseover or pointerdown outside that button, each heard by one listener on the document.
 * @param signal - The page's signal, which owns the document's listeners.
 */
export function startTouchTooltip(signal: AbortSignal): void {

  if(!window.matchMedia("(hover: none)").matches) {

    return;
  }

  const tooltip = document.createElement("div");

  // The button the hover stands on, null once the hover has ended.
  let hovered: Nullable<HTMLElement> = null;

  tooltip.className = TOUCH_TOOLTIP_CLASS;
  tooltip.setAttribute("popover", "manual");
  document.body.append(tooltip);

  // End the hover at an event whose target stands outside the hovered button.
  const endHover = (event: Event): void => {

    if(!hovered || ((event.target instanceof Node) && hovered.contains(event.target))) {

      return;
    }

    hovered = null;
    tooltip.hidePopover();
  };

  document.addEventListener("pointerdown", endHover, { capture: true, signal });
  document.addEventListener("mouseover", (event) => {

    endHover(event);

    const button = (event.target instanceof Element) ? event.target.closest<HTMLElement>(".btn-icon[aria-label]") : null;
    const label = button?.getAttribute("title") ?? button?.getAttribute("aria-label");

    if(!button || !label || (button === hovered)) {

      return;
    }

    hovered = button;
    tooltip.textContent = label;
    tooltip.showPopover({ source: button });
  }, { capture: true, signal });
}
