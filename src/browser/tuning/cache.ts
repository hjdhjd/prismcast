/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cache.ts: Channel-cache data lifecycle shared by the provider tuning strategies. The page and DOM mechanics a strategy drives - installs, scrolling, clicking,
 * guide recovery - live in shared.ts. What lives here is the other half: the map a provider's channel entries sit in, the mark that says its lineup is complete,
 * the projection that turns those entries into the discovery output its consumers read, and the draft a guide read fills before it replaces the lineup.
 *
 * The division of labor is deliberate. A cache instance owns lifecycle - holding, gating, emptying, projecting - and never matching policy. How a provider finds
 * an entry (Hulu's fuzzy key resolution, Spectrum's callsign tiers, the prefix-plus-digit affiliate lookups) and how it fills the cache stay in the provider,
 * which is why the raw map is part of the instance's surface rather than hidden behind it.
 */

import type { DiscoveredChannel, Nullable } from "../../types/index.ts";
import { normalizeChannelName } from "../../utils/index.ts";

/**
 * Reduces a provider's cached entry values to one occurrence per entry object. Every provider's tiered matching writes alias keys - several cache keys pointing at
 * one entry object - so iterating a cache map's values without this pass reports one channel as several. A cache holding no aliases still gets a correct result
 * and pays only the Set membership pass. This is the single expression of that rule, shared by the discovery projection below and by every provider hook that
 * reads its own cache for a shape the projection cannot carry.
 * @param entries - The cache's entry values, in whatever order the map holds them.
 * @returns The entries in map order, one per distinct entry object.
 */
export function dedupeCacheEntries<Entry>(entries: Iterable<Entry>): Entry[] {

  const unique: Entry[] = [];
  const seen = new Set<Entry>();

  for(const entry of entries) {

    if(seen.has(entry)) {

      continue;
    }

    seen.add(entry);
    unique.push(entry);
  }

  return unique;
}

/**
 * Projects a provider's cached channel entries into the discovery output its consumers read, deduplicated by entry reference and sorted by name.
 * @param entries - The cache's entry values, in whatever order the map holds them.
 * @param toDiscovered - Projects one cached entry onto the discovered-channel shape the provider reports for it.
 * @returns Sorted, deduplicated discovered channels.
 */
export function buildDiscoveredChannelsFromCache<Entry>(entries: Iterable<Entry>, toDiscovered: (entry: Entry) => DiscoveredChannel): DiscoveredChannel[] {

  const channels = dedupeCacheEntries(entries).map(toDiscovered);

  channels.sort((a, b) => a.name.localeCompare(b.name));

  return channels;
}

/**
 * One guide read's own copy of a provider's cache: an entry map and a completeness mark the read fills while the live cache goes on answering every reader, and
 * the commit that hands the finished read to the live cache.
 */
export interface ProviderChannelCacheDraft<Entry> {

  /**
   * Replaces the live cache's entries with this draft's and takes this draft's completeness mark, when every one of these holds: no clear has run on the live
   * cache since this draft was taken, this draft holds entries, and this draft is complete or the live cache is not. Otherwise the live cache stands as it is, so
   * a read that found nothing never wipes what tunes filled, and a partial read never replaces a complete lineup. The replacement happens in place: the live map
   * stays the same object, and every key this draft holds is copied with its entry object, aliases included, so an alias the read filed points at the entry the
   * live cache holds after the commit.
   */
  readonly commit: () => void;

  /**
   * Answers whether this draft has been marked complete.
   */
  readonly complete: () => boolean;

  /**
   * Projects this draft's entries into discovery output, through the projection the live cache uses.
   */
  readonly discovered: () => DiscoveredChannel[];

  /**
   * This draft's entry map, which the read's writers fill.
   */
  readonly map: Map<string, Entry>;

  /**
   * Marks this draft complete, at the point the read knows it has enumerated the whole lineup.
   */
  readonly markComplete: () => void;
}

/**
 * What a writer filling a cache from a guide read reaches: the entry map, and the completeness mark for a writer that knows when it has read the whole lineup. The
 * live cache and a draft both carry these, so one writer fills the live cache on a tune and a walk's own draft on a discovery walk.
 */
export type ProviderChannelCacheTarget<Entry> = Pick<ProviderChannelCacheDraft<Entry>, "map" | "markComplete">;

/**
 * One provider's channel cache: the entry map, the completeness mark that gates cached reads, the projection over both, and the drafts a guide read fills before
 * it replaces the lineup. Every discovery walk reads into a draft that commits only while its page is open, a tune whose single read is the whole lineup takes a
 * draft and commits it once filled, and a tune's page listeners fill the live cache.
 */
export interface ProviderChannelCache<Entry> {

  /**
   * Returns the discovery output when the lineup has been marked complete and the map holds entries, and null otherwise. Null is the answer the discovery route
   * reads as "nothing enumerated yet, go load the guide" - a partially-filled cache must never be served as though it were the whole lineup.
   */
  readonly cached: () => Nullable<DiscoveredChannel[]>;

  /**
   * Empties the map in place, drops the completeness mark, and advances the generation every draft records when it is taken. A browser restart runs it. Advancing
   * the generation is what keeps a draft taken before the clear from ever committing, so a read begun in a browser session that has since ended never hands its
   * lineup to the next one.
   */
  readonly clear: () => void;

  /**
   * Projects the current entries into discovery output regardless of the completeness mark, for the paths that have just filled the cache themselves.
   */
  readonly discovered: () => DiscoveredChannel[];

  /**
   * Drops the entry filed under the normalized selector, for a cached URL that failed to produce a working stream. A provider whose lookup resolves a selector to
   * a key some other way wraps the map directly instead, so that a delete finds the key exactly as its lookup does.
   */
  readonly invalidate: (channelSelector: string) => void;

  /**
   * The entry map itself. Matching, alias writes, frontier scans, and populate loops all need full map access, so the instance hands it over rather than
   * wrapping it: what the instance owns is the lifecycle around the map, not the policy applied to its contents.
   */
  readonly map: Map<string, Entry>;

  /**
   * Marks the lineup complete, which is what lets cached() start answering. Belongs at the point a provider knows it has enumerated everything.
   */
  readonly markComplete: () => void;

  /**
   * Takes a draft for one guide read, which the read fills while the live cache goes on serving the lineup it holds, and whose commit replaces that lineup whole,
   * dropping every channel the new read lacks. Every discovery walk reads into one, whether its read arrives in pieces through page events or as one read, and
   * commits it only while its page is open, so a walk that fails, finds nothing, or is stopped leaves the held lineup in place. A tune whose single read is the
   * whole lineup takes one when its read begins and commits it once filled, so a browser restart in between keeps that read out of the next session. A tune's
   * page listeners fill the live cache itself, entry by entry as the page delivers them.
   */
  readonly refresh: () => ProviderChannelCacheDraft<Entry>;
}

/**
 * Creates a channel cache for one provider. The map and the completeness mark live in the returned instance's closure, so every provider - and every invocation
 * of a factory that serves several providers off one platform - holds state nothing else can reach or reset.
 *
 * The map is created once and emptied in place for the instance's whole lifetime, never swapped for a fresh one. Providers capture entry references and file them
 * under additional alias keys, and a populate pass that updates an existing entry in place relies on every one of those aliases still pointing at the object it
 * updated. Handing back a fresh map on a clear would orphan all of them, which is why a draft's commit copies its keys into this map rather than installing its own.
 * @param toDiscovered - Projects one cached entry onto the discovered-channel shape this provider reports for it.
 * @returns A cache instance holding this provider's entries.
 */
export function createProviderChannelCache<Entry>(toDiscovered: (entry: Entry) => DiscoveredChannel): ProviderChannelCache<Entry> {

  const map = new Map<string, Entry>();

  let complete = false;

  // The count of clears this cache has run. A draft records it when it is taken, and a commit that finds it moved knows the live cache was cleared after the draft
  // began.
  let generation = 0;

  const discovered = (): DiscoveredChannel[] => buildDiscoveredChannelsFromCache(map.values(), toDiscovered);

  const refresh = (): ProviderChannelCacheDraft<Entry> => {

    const draftMap = new Map<string, Entry>();
    const takenAt = generation;

    let draftComplete = false;

    return {

      commit: (): void => {

        if((generation !== takenAt) || (draftMap.size === 0) || (complete && !draftComplete)) {

          return;
        }

        map.clear();

        for(const [ key, entry ] of draftMap) {

          map.set(key, entry);
        }

        complete = draftComplete;
      },
      complete: (): boolean => draftComplete,
      discovered: (): DiscoveredChannel[] => buildDiscoveredChannelsFromCache(draftMap.values(), toDiscovered),
      map: draftMap,
      markComplete: (): void => {

        draftComplete = true;
      }
    };
  };

  return {

    cached: (): Nullable<DiscoveredChannel[]> => (complete && (map.size > 0)) ? discovered() : null,
    clear: (): void => {

      map.clear();

      complete = false;
      generation++;
    },
    discovered,
    invalidate: (channelSelector: string): void => {

      map.delete(normalizeChannelName(channelSelector));
    },
    map,
    markComplete: (): void => {

      complete = true;
    },
    refresh
  };
}
