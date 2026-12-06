/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tagRegistry.ts: The tag registry and the vocabulary, read and written over the loaded channels.
 */

import type { ChannelListingEntry, ResolvedChannel } from "../../types/index.ts";
import { loadedTagRegistry, mutateChannels } from "./store/loadedChannels.ts";
import { sortTags, sortedRegistry, tagVocabulary, tagsMatch } from "./tags.ts";
import type { ChannelsWriteRecord } from "./store/writeRecords.ts";
import type { TagRegistry } from "./userChannels.shared.ts";
import { getChannelListing } from "./userChannels.ts";
import { isDeepStrictEqual } from "node:util";
import { mutateChannelsRecorded } from "./store/undo.ts";
import { ownEntry } from "../../utils/index.ts";

/**
 * Returns the current tag registry state.
 * @returns A copy of the tag registry with user-created tags and deleted predefined tags.
 */
export function getTagRegistry(): TagRegistry {

  return { deletedTags: [...loadedTagRegistry.deletedTags], tags: [...loadedTagRegistry.tags] };
}

/**
 * Persists a new tag registry state. Goes through mutateChannels so the file write, integrity validation, and post-mutate cache hydration all run uniformly -
 * after the call returns, both disk and module-state cache reflect the new value. The caller's input arrays are not mutated; both are sorted non-destructively
 * via sortTags so storage shares one canonical ordering.
 * @param registry - The new tag registry state.
 * @throws FileStoreParseError if channels.json contains invalid JSON and the .bak rotation is also unparseable.
 */
export async function setTagRegistry(registry: TagRegistry): Promise<void> {

  const sorted = sortedRegistry(registry);

  await mutateChannels((data) => {

    data.tagRegistry = sorted;
  });
}

/**
 * Returns the active tag vocabulary: predefined tags minus user-deleted tags, plus user-created tags, sorted alphabetically. This is the single source of truth
 * for which tags are visible, assignable, and queryable throughout the system. Tags not in this list are invisible to the UI and rejected by the ?tag= query
 * parameter, even if they exist on channel definitions (vocabulary-as-lens model).
 * @returns Sorted array of active tag strings.
 */
export function getActiveTagVocabulary(): string[] {

  return tagVocabulary(loadedTagRegistry);
}

/**
 * Returns a channel's effective tags - the intersection of the channel's assigned tags with the active vocabulary. Tags that exist on the channel but are not in
 * the active vocabulary are filtered out, ensuring only assignable and queryable tags are visible in the UI and playlist responses. Output preserves the source
 * order of channel.tags; every write path (sortTags) keeps that source order canonical, so in practice the returned array is sorted.
 * @param channel - The channel to get effective tags for.
 * @returns Effective tag strings in source order, or empty array if the channel has no tags or none are in the active vocabulary.
 */
export function getChannelEffectiveTags(channel: ResolvedChannel): string[] {

  if(!channel.tags || (channel.tags.length === 0)) {

    return [];
  }

  const vocabulary = getActiveTagVocabulary();

  return channel.tags.filter((tag) => vocabulary.some((v) => tagsMatch(v, tag)));
}

/**
 * Checks whether a tag is present in the active vocabulary under case-insensitive identity. This is the single source of truth for "does this tag exist?"
 * questions - tag endpoints (create/rename collision, bulk-tags vocabulary check) route through this instead of ad-hoc Set+toLowerCase comparisons so the
 * case-insensitive policy lives in exactly one place (tagsMatch), not in parallel implementations.
 * @param tag - The tag to check.
 * @returns True if the active vocabulary contains a tag matching case-insensitively.
 */
export function isInVocabulary(tag: string): boolean {

  return getActiveTagVocabulary().some((v) => tagsMatch(v, tag));
}

/**
 * Applies a tag transformation across channels and persists the result. This is the single source of truth for batch tag mutations - delete, rename, and bulk
 * toggle all route through this function. The caller provides a filter (which channels to transform) and a transform (how to modify each channel's tags). This
 * function handles loading stored channel data, applying the transform, and saving. Delta normalization in mutateChannels() handles predefined channel
 * delta computation automatically - callers do not need to reason about deltas vs. full definitions. A change to the tag registry that goes with the cascade, as
 * a tag's delete makes, runs in the same write, so the record of that one write holds the registry change with the cascade and an Undo puts them back together.
 * @param filter - Predicate selecting which listing entries to transform. Receives each ChannelListingEntry from getChannelListing().
 * @param transform - Pure function mapping a channel's current resolved tags to its new tags. Receives the channel's current tags array (may be empty, ordering
 *   not guaranteed). Must return the desired tags array (may be empty to clear all tags). The returned array is sorted before storage.
 * @param registry - The registry change the write makes with the cascade, if any: handed the registry as the file holds it inside the write, it answers the
 *   registry to store, whose lists are sorted as setTagRegistry sorts them.
 * @returns Object with the affected channel keys and the record of the write, for an Undo.
 * @throws FileStoreRefusalError if the channels file could not be parsed or read, with nothing written, which a route answers through its error envelope.
 */
export async function transformChannelTags(
  filter: (entry: ChannelListingEntry) => boolean,
  transform: (tags: string[]) => string[],
  registry?: (registry: Readonly<TagRegistry>) => TagRegistry
): Promise<{ affectedKeys: string[]; record: ChannelsWriteRecord }> {

  const affectedKeys: string[] = [];

  const record = await mutateChannelsRecorded((data) => {

    if(registry) {

      data.tagRegistry = sortedRegistry(registry(data.tagRegistry));
    }

    for(const entry of getChannelListing()) {

      if(!filter(entry)) {

        continue;
      }

      const currentTags = entry.channel.tags ?? [];

      // Route both the transform result and the "no change" comparison through sortTags so tag storage shares one canonical ordering with the rest of the
      // system. sortTags is non-mutating, which matters here because for predefined-only listing entries, entry.channel is the PREDEFINED_CHANNELS reference
      // directly - a raw .sort() on entry.channel.tags would rearrange the predefined array in process memory.
      const newTags = sortTags(transform(currentTags));

      if(isDeepStrictEqual(newTags, sortTags(currentTags))) {

        continue;
      }

      // A fresh entry carries the new tags, since a write replaces a stored entry it changes. Callers use null uniformly for "clear/empty" - the normalizer in
      // mutateChannels() handles the storage conventions: delta normalization for predefined channels (comparing against raw definitions), null-stripping for
      // user channels.
      data.channels[entry.key] = { ...(ownEntry(data.channels, entry.key) ?? {}), tags: (newTags.length > 0) ? newTags : null };
      affectedKeys.push(entry.key);
    }
  });

  return { affectedKeys, record };
}
