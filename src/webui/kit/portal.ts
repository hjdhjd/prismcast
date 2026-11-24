/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * portal.ts: The one placement of a menu or panel the page moves out to the body, beside the control it opened from.
 */

// How far a placed menu stays inside the window's edges, in pixels.
const EDGE_INSET = 4;

// The gap between a menu and its anchor, in pixels.
const ANCHOR_GAP = 2;

/**
 * Places a menu beside its anchor: below it, or above it when the room below is short, held inside the window's edges, at absolute coordinates carrying the scroll
 * offsets so it stands right at every zoom level. The menu must be shown for its size to be measured. Before it measures, the menu's whole box, its padding and
 * border read from its computed style among it, is capped at the window's height less the inset held at each edge, so a menu taller than the window scrolls inside
 * itself with its last control whole, and a scroll that reaches its end stays in the menu rather than scrolling the page, which would close it. A menu that fits
 * opens where it would with no cap.
 * @param menu - The menu, shown.
 * @param anchor - The control it opens from, read only through its box, so an object answering a box kept from that control stands in for it.
 */
export function positionPortal(menu: HTMLElement, anchor: Pick<Element, "getBoundingClientRect">): void {

  const frame = window.getComputedStyle(menu);
  const edges = parseFloat(frame.paddingTop) + parseFloat(frame.paddingBottom) + parseFloat(frame.borderTopWidth) + parseFloat(frame.borderBottomWidth);

  menu.style.maxHeight = String(window.innerHeight - edges - (EDGE_INSET * 2)) + "px";
  menu.style.overflowY = "auto";
  menu.style.overscrollBehavior = "contain";

  const rect = anchor.getBoundingClientRect();
  let top = rect.bottom + ANCHOR_GAP;
  let left = rect.left;

  if((left + menu.offsetWidth) > (window.innerWidth - EDGE_INSET)) {

    left = rect.right - menu.offsetWidth;
  }

  if(left < EDGE_INSET) {

    left = EDGE_INSET;
  }

  if((top + menu.offsetHeight) > (window.innerHeight - EDGE_INSET)) {

    top = rect.top - menu.offsetHeight - ANCHOR_GAP;
  }

  if(top < EDGE_INSET) {

    top = EDGE_INSET;
  }

  menu.style.top = String(top + window.scrollY) + "px";
  menu.style.left = String(left + window.scrollX) + "px";
}
