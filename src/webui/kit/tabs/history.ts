/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * history.ts: The page's one writer of its address, which the main tab switch, each subtab switch, the row step and a followed link within the page write
 * through, and the opening of a view a press asks for.
 */

/* The page writes its address through the history and never by navigation. Safari on iPadOS and iOS answers a navigation of the address, an assignment to the
 * hash or a followed link among them, by loading the whole document again, and answers a history write with no load at all.
 */

/**
 * How the page's address is written.
 */
export interface AddressWriteOptions {

  // Whether the write replaces the current history entry. Absent, the write adds an entry after it.
  readonly replace?: boolean;
}

/**
 * Writes the page's address as a history entry carrying the state the current entry holds, or in place of the current entry when asked. An address the page
 * already shows is left as it stands, so a switch to what already shows adds no entry.
 * @param hash - The address's hash, its "#" included.
 * @param options - Whether the write replaces the current entry.
 */
export function writeAddress(hash: string, { replace = false }: AddressWriteOptions = {}): void {

  if(window.location.hash === hash) {

    return;
  }

  if(replace) {

    history.replaceState(history.state, "", hash);

    return;
  }

  history.pushState(history.state, "", hash);
}

/**
 * Opens the view a press asks for: writes its address as a history entry and shows the view from its top, as a navigation to a page of its own would, a press
 * on the view already showing among them. Back and Forward open no view here, and leave the scroll to the browser's own restoration, which Chrome makes before
 * the page shows the entry's view, so the scroll it restores is clamped to the height of the view Back leaves.
 * @param hash - The view's address, its "#" included.
 */
export function openAddress(hash: string): void {

  writeAddress(hash);
  window.scrollTo(0, 0);
}
