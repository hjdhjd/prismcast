/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * announce.ts: The page's one screen reader announcer, which everything the page speaks goes through.
 */

/* What the page says to a screen reader beyond the words a focus reads goes through ariaNotify here, made on the element the words belong to, and never through a
 * hidden live region, so each sentence is heard once. High priority speaks ahead of what a screen reader is already saying, for what a person must not miss, and
 * normal waits its turn.
 */

/**
 * How urgently an announcement speaks.
 */
export type AnnouncementPriority = "high" | "normal";

/**
 * What an announcement says, and how urgently.
 */
export interface Announcement {

  // How urgently the words speak, normal when absent.
  readonly priority?: AnnouncementPriority;

  // The words a screen reader speaks.
  readonly words: string;
}

/**
 * The announcement ariaNotify makes, which Chrome and Safari carry on every element and the DOM types the page compiles against do not declare.
 */
interface Announcing {

  ariaNotify(announcement: string, options: { readonly priority: AnnouncementPriority }): void;
}

/**
 * Speaks words to a screen reader, on the element they belong to.
 * @param element - The element the words belong to, which a screen reader reads them against.
 * @param announcement - The words and how urgently they speak.
 */
export function announce(element: Element, { priority = "normal", words }: Announcement): void {

  // The element is read through the view that declares ariaNotify, which every element of a supported browser carries.
  (element as Element & Announcing).ariaNotify(words, { priority });
}
