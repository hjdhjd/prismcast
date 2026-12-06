/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabActivated.ts: The event the page announces a main tab on, which the features that start or stop with their tab listen for: its name, what it carries, its
 * one writer and its one reader.
 */

/**
 * The event a main tab's switch dispatches on the document, carrying the tab it shows: the main tab bar dispatches it at each switch, and the status display at a
 * page shown again after a long while hidden, so the log viewer reconnects its stream and the modal stack reads which dialog the page shows.
 */
export const TAB_ACTIVATED = "tabactivated";

/**
 * What a tabactivated event carries: the main tab it shows.
 */
export interface TabActivated {

  readonly category: string;
}

/**
 * Announces a main tab on a document as tabactivated.
 * @param document - The document.
 * @param tab - The main tab's id.
 */
export function announceTabActivated(document: Document, tab: string): void {

  document.dispatchEvent(new CustomEvent<TabActivated>(TAB_ACTIVATED, { detail: { category: tab } }));
}

/**
 * Reads the tab a tabactivated event shows.
 * @param event - The event.
 * @returns The tab's id.
 */
export function activatedTab(event: Event): string {

  // The announcement dispatches tabactivated as a CustomEvent carrying the tab it shows, so its detail is read as that shape here and nowhere else.
  return (event as CustomEvent<TabActivated>).detail.category;
}
