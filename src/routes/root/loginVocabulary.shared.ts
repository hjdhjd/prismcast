/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginVocabulary.shared.ts: The words the page's login screens share.
 */

/* This module holds the sentences the page's login screens share, so a rule each screen states is composed from one statement of it. The module imports
 * nothing, so it is a leaf no module-initialization cycle can reach, and every consumer imports it directly rather than through a barrel.
 */

/**
 * Reads the warning a login screen shows while login mode holds new streams back, naming the buttons on that screen that end login mode. The login box's markup
 * and the Setup Wizard's module each read it, so every screen that warns of the hold states the same rule in the same words.
 * @param buttons - The labels of the screen's buttons that end login mode, in the order the screen shows them.
 * @returns The warning, one sentence.
 */
export function formatNewStreamsWarning(buttons: readonly string[]): string {

  return "PrismCast starts no new streams, recordings included, until you click " + buttons.join(" or ") + ".";
}
