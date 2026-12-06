/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tags.ts: The tag text rules: the sort, the normalizer, the input parse, the match, and the registry's sorted copy and vocabulary.
 */

import { compareTags, splitTagField } from "./userChannels.shared.ts";
import { PREDEFINED_TAGS } from "./catalog.ts";
import type { TagRegistry } from "./userChannels.shared.ts";
import { sanitizeString } from "../../utils/index.ts";

// A registry with each of its lists in the one order storage keeps, read without changing the registry given.
export function sortedRegistry(registry: Readonly<TagRegistry>): TagRegistry {

  return { deletedTags: sortTags(registry.deletedTags), tags: sortTags(registry.tags) };
}

// The tag vocabulary a registry names, which getActiveTagVocabulary reads from the registry as written and a restore from the one it is writing.
export function tagVocabulary(registry: Readonly<TagRegistry>): string[] {

  const active = PREDEFINED_TAGS.filter((tag) => !registry.deletedTags.some((d) => tagsMatch(d, tag)));

  // Merge user tags, deduplicate case-insensitively (in case a user tag matches a non-deleted predefined tag), and sort. When a predefined and user tag
  // collide case-insensitively, the predefined form wins since it appears first in the Map.
  const seen = new Map<string, string>();

  for(const tag of [ ...active, ...registry.tags ]) {

    const lower = tag.toLowerCase();

    if(!seen.has(lower)) {

      seen.set(lower, tag);
    }
  }

  return sortTags(seen.values());
}

/**
 * Case-insensitive tag comparison. Tags are freeform strings with preserved casing, but all matching throughout the system is case-insensitive. This function
 * is the single source of truth for that policy - all tag identity checks should use it rather than inline toLowerCase() calls.
 * @param a - The first tag.
 * @param b - The second tag.
 * @returns True if the tags match case-insensitively.
 */
export function tagsMatch(a: string, b: string): boolean {

  return a.toLowerCase() === b.toLowerCase();
}

/**
 * Sorts tags in the one tag order, compareTags's English collation, which the page's channel editor writes its tags field in too. This is the server's one sort of
 * tags. Every write path (parseTagInput, PATCH handlers, computePredefinedDelta, transformChannelTags, setTagRegistry) and the vocabulary route through this so
 * stored tag arrays share one canonical ordering. The channels normalizer depends on that ordering guarantee - it uses sortTags on both sides when comparing a
 * delta's tags against a predefined's tags, making the isDeepStrictEqual comparison canonical regardless of how either side was originally populated.
 * @param tags - Any iterable of tag strings (array, Set, generator). Not mutated.
 * @returns A new array with the same elements in the one tag order.
 */
export function sortTags(tags: Iterable<string>): string[] {

  return Array.from(tags).toSorted(compareTags);
}

/**
 * Normalizes a list of submitted tags into the stored form. Reads each tag through sanitizeString, which strips its invisible characters and trims it, drops
 * empty ones, deduplicates case-sensitively via Set (so distinct casings survive as distinct tags), then sorts via sortTags. parseTagInput calls it for the
 * channel form's comma-separated input and PATCH /config/channels/:key for the inline editor's tag list, so every tag list a channel edit stores takes the same
 * normalized form.
 * @param tags - The submitted tags, in any order.
 * @returns Sorted, case-sensitively-deduplicated array of sanitized, non-empty tags.
 */
export function normalizeTags(tags: Iterable<string>): string[] {

  return sortTags(new Set(Array.from(tags, sanitizeString).filter((t) => t.length > 0)));
}

/**
 * Parses a comma-separated tag input string into a normalized tag array: the field read as splitTagField reads the channel form's tags field, then normalizeTags.
 * @param raw - The channel form's comma-separated tag input, read by POST and PUT on /config/channels. An empty or whitespace-only string returns an empty array.
 * @returns Sorted, case-sensitively-deduplicated array of sanitized tag strings.
 */
export function parseTagInput(raw: string): string[] {

  if(!raw) {

    return [];
  }

  return normalizeTags(splitTagField(raw));
}
