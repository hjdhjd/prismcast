/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelName.shared.ts: The one form PrismCast compares channel names in, for every layer that keeps or looks up a channel by name, the page's among them.
 */

/**
 * Normalizes a channel name for case-insensitive, whitespace-tolerant comparison. Trims leading and trailing whitespace, collapses internal whitespace sequences
 * (including non-breaking spaces, tabs, and other Unicode whitespace matched by \s) into a single regular space, reads the curly apostrophes U+2018 and U+2019
 * as the straight one, and lowercases. This handles data-testid values with trailing spaces, double spaces, or non-breaking space characters, and a name a guide
 * writes with a curly apostrophe where a selector has a straight one, that would otherwise cause exact match failures. The body references only its parameter,
 * because browser/tuning/shared.ts serializes it into the page through its installChannelNameNormalizer. The landing page's Browse window and Help each import
 * it for their search.
 * @param name - The raw channel name to normalize.
 * @returns The normalized channel name.
 */
export function normalizeChannelName(name: string): string {

  return name.trim().replace(/\s+/g, " ").replace(/[\u2018\u2019]/g, "'").toLowerCase();
}
