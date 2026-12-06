/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userChannels.ts: The user channels as the server reads them: the channel listing, the defined keys, visibility, the stored-entry edits and HDHomeRun inclusion.
 */

import type { Channel, ChannelDelta, ChannelListingEntry, Nullable, ResolvedChannel, ResolvedChannelMap, StoredChannel, StoredChannelMap } from "../../types/index.ts";
import { getCanonicalKey, getFirstSource, getResolvedChannel, getSourceSignInSubject, isChannelAvailableByService, isServiceTagEnabled, isServiceVariant,
  listChannelSources, wouldBeCustomSource } from "../services/services.ts";
import { PREDEFINED_CHANNELS } from "./catalog.ts";
import { isPredefinedChannel } from "./predefinedChannels.ts";
import { isPredefinedChannelDisabled } from "./pageState.ts";
import { loadedUserChannels } from "./store/loadedChannels.ts";
import { ownEntry } from "../../utils/index.ts";
import { pickBindingFields } from "./channelIdentity.ts";
import { resolveStoredChannel } from "./channelResolution.ts";

/* PrismCast allows users to define custom channels in channels.json inside the data directory. These user channels are merged with the predefined channels,
 * with user channels taking precedence when there are key conflicts. This allows users to:
 *
 * 1. Add new channels not included in the default set
 * 2. Override predefined channels with custom URLs or profiles
 * 3. Customize channel metadata like display names or station IDs
 */

/* User channels have the same structure as predefined channels. The UserChannel type is equivalent to Channel but defined here for clarity in the context of user
 * configuration.
 */

/**
 * User-defined channel with all channel properties.
 */
export type UserChannel = Channel;

/**
 * Removes a channel the user added: its key and every stored entry whose canonicalKey names it, a copy its group folds included, so no entry is left naming a channel
 * that is gone. The caller holds the key to such a channel, because on a catalog key this would take the user's variants of a channel that stands.
 * @param channels - The stored channels map, mutated in place.
 * @param key - The channel's key.
 */
export function removeUserChannel(channels: StoredChannelMap, key: string): void {

  Reflect.deleteProperty(channels, key);

  for(const [ entryKey, stored ] of Object.entries(channels)) {

    if((stored as Channel).canonicalKey === key) {

      Reflect.deleteProperty(channels, entryKey);
    }
  }
}

// A channel's stored entries on the catalog's variants, each holding the user's change to a source the catalog gave the channel.
function storedCatalogVariants(channels: StoredChannelMap, canonicalKey: string): string[] {

  return Object.keys(channels).filter((key) => ownEntry(PREDEFINED_CHANNELS, key)?.canonicalKey === canonicalKey);
}

// The binding fields of a catalog channel's stored entry that make the source the user added, which a revert keeps, or nothing when they sit on a service the channel
// reaches.
const addedSourceBinding = (canonicalKey: string, stored: StoredChannel): ChannelDelta => wouldBeCustomSource(canonicalKey, resolveStoredChannel(canonicalKey, stored)) ?
  pickBindingFields(stored) : {};

/**
 * Reverts a catalog channel to the catalog's values, as far as those values reach: its identity fields and the catalog variants' stored bindings go, and what the user
 * added stands, a custom binding on the channel's own entry and each user-keyed variant. The order and the switches stand too, because no source they can name goes, and
 * a reset of them is its own act.
 *
 * Callers wrap the call in mutateChannels() and pass the resulting StoredChannelMap, so a revert stays one atomic write with anything beside it.
 * @param channels - The stored channels map to mutate in place.
 * @param canonicalKey - The canonical channel key.
 * @returns The channel's own stored entry as it stood before, which says what the playlist reload hint needs. Undefined when it held none.
 */
export function clearSourceOverrides(channels: StoredChannelMap, canonicalKey: string): StoredChannel | undefined {

  const stored = ownEntry(channels, canonicalKey);
  const added = stored ? addedSourceBinding(canonicalKey, stored) : {};

  if(Object.keys(added).length > 0) {

    channels[canonicalKey] = added;
  } else {

    Reflect.deleteProperty(channels, canonicalKey);
  }

  for(const variantKey of storedCatalogVariants(channels, canonicalKey)) {

    Reflect.deleteProperty(channels, variantKey);
  }

  return stored;
}

/**
 * Reports whether a revert would change a channel: it is a catalog channel holding a stored field on any of its catalog sources, and a custom binding alone is no such
 * field, because a revert keeps it.
 * @param canonicalKey - The canonical channel key.
 * @returns True when the channel holds something a revert clears.
 */
export function hasChannelOverrides(canonicalKey: string): boolean {

  if(!isPredefinedChannel(canonicalKey)) {

    return false;
  }

  const stored = ownEntry(loadedUserChannels, canonicalKey);
  const added = stored ? addedSourceBinding(canonicalKey, stored) : {};

  return Object.keys(stored ?? {}).some((field) => !Object.hasOwn(added, field)) || (storedCatalogVariants(loadedUserChannels, canonicalKey).length > 0);
}

/**
 * Merges a partial ChannelDelta into a stored entry. Returns a new entry with the existing fields preserved and the delta's fields layered on top. It handles
 * the "no entry exists yet" case (uses an empty record) and the "entry exists with prior overrides" case (preserves them), so no call site writes the spread +
 * assign by hand.
 *
 * The merged entry is returned in StoredChannel shape; callers assign it back to data.channels[key]. The post-mutation normalizer (filterToDeltaSurface +
 * normalizeEntryAgainstBase) handles delta minimization and shape enforcement, so callers can pass arbitrary ChannelDelta keys without pre-validating them.
 * @param stored - The existing stored entry, or undefined when the channel has no prior overrides.
 * @param delta - Fields to assign onto the entry. Null values flow through unchanged for the delta-clear semantic.
 * @returns The merged stored entry.
 */
export function applyChannelDelta(stored: StoredChannel | undefined, delta: ChannelDelta): StoredChannel {

  return { ...stored, ...delta };
}

/* The getChannelListing() function is the single source of truth for merging predefined channels with user channels. It returns enriched entries with source
 * classification and enabled status. All other channel retrieval functions that need merged data build on top of it.
 */

/**
 * Returns the full channel listing with source classification and enabled status. This is the authoritative merge point for predefined and user channels - all
 * code that needs a merged view of channels should use this function (or getAllChannels() which delegates to it).
 *
 * For each channel key, the source is classified as:
 * - "predefined": exists only in predefined channels
 * - "user": exists only in user channels
 * - "override": exists in both (user channel data takes precedence)
 *
 * The enabled field reflects whether the channel is available for streaming. A predefined channel, whether or not it carries an override, is disabled exactly
 * when its key is in disabledPredefined; standalone user channels are always enabled.
 *
 * Service variants (non-canonical keys in service groups) are filtered out from this listing - they are reached through their canonical's sources instead.
 *
 * Override entries produce a new resolved Channel object (via resolveStoredChannel()), which is a different reference from PREDEFINED_CHANNELS[key]. The service
 * system (services.ts) relies on this reference difference to detect user overrides via isUserOverride(). Predefined-only entries preserve the original reference.
 *
 * The returned channel field is service-resolved: when a non-default service is selected for a channel, the entry's channel reflects the selected variant's
 * binding (URL, channelSelector, profile), while identity such as stationId and channelNumber stays the canonical's. The entry's key always remains the
 * canonical key.
 * @returns Sorted array of channel listing entries.
 */
export function getChannelListing(): ChannelListingEntry[] {

  const allKeys = new Set(Object.keys(PREDEFINED_CHANNELS)).union(new Set(Object.keys(loadedUserChannels)));
  const listing: ChannelListingEntry[] = [];

  for(const key of allKeys) {

    // Skip service variants - they're reached as a canonical's sources, not as separate channels.
    if(isServiceVariant(key)) {

      continue;
    }

    const isPredefined = isPredefinedChannel(key);
    const isUser = isUserChannel(key);

    // Determine source classification. User channel data takes precedence on key conflicts.
    let source: "override" | "predefined" | "user";

    if(isPredefined && isUser) {

      source = "override";
    } else if(isUser) {

      source = "user";
    } else {

      source = "predefined";
    }

    // For user entries (including overrides), resolve the stored delta/definition into a full Channel. The resolved object is a new reference, which preserves
    // the isUserOverride() contract in services.ts (reference comparison against PREDEFINED_CHANNELS[key]). Predefined-only entries keep the original reference.
    const userEntry = isUser ? loadedUserChannels[key] : undefined;
    const predefinedEntry = isPredefined ? PREDEFINED_CHANNELS[key] : undefined;
    const resolvedBase = userEntry ? resolveStoredChannel(key, userEntry) : predefinedEntry;

    if(!resolvedBase) {

      // Defensive: the entry exists in at least one source per the allKeys construction, so this branch is unreachable.
      continue;
    }

    // Variants are filtered out at the top of this loop via isServiceVariant, so resolvedBase reaching here is structurally canonical-shaped (a CanonicalChannel
    // from the catalog or a fully-resolved stored entry). Type as ResolvedChannel so the boundary rule in types/channels.ts holds: post-resolution values are
    // typed ResolvedChannel.
    const channel: ResolvedChannel = resolvedBase;

    // When the first source is not the canonical, resolve the variant so consumers see its binding (URL, channelSelector, profile) under the canonical's identity. We
    // skip resolution when the resolved key matches the canonical key - the channel object is already correct and preserving its reference avoids a redundant lookup.
    const resolvedKey = getFirstSource(key);
    const resolvedChannel = (resolvedKey !== key) ? getResolvedChannel(resolvedKey) : undefined;

    listing.push({

      availableByService: isChannelAvailableByService(key),
      channel: resolvedChannel ?? channel,
      enabled: !isPredefinedChannelDisabled(key),
      key,
      source
    });
  }

  // Sort alphabetically by key for consistent ordering across all callers.
  listing.sort((a, b) => a.key.localeCompare(b.key));

  return listing;
}

/**
 * Returns the canonical key of every channel getChannelListing() lists, disabled channels included and service variants excluded. This is the set an import's
 * key diff reads, the channels a write adds or removes.
 * @returns The defined channel keys.
 */
export function getDefinedChannelKeys(): ReadonlySet<string> {

  return new Set(getChannelListing().map((entry) => entry.key));
}

/**
 * Returns every source key the defined channels list: each listed channel's sources, disabled channels included, its service variants, its original and its custom
 * sources among them. This is the set the boot's health sweep keeps, because sizes are learned and results recorded per source: a disabled channel or a source
 * switched off is still defined and may play again, so its learned sizes and results survive, while a deleted channel's or a removed source's go with it.
 * @returns The defined source keys.
 */
export function getDefinedSourceKeys(): ReadonlySet<string> {

  return new Set(getChannelListing().flatMap((entry) => listChannelSources(entry.key).map(({ key }) => key)));
}

/**
 * Answers whether the defined channels list a source, the one rule getDefinedSourceKeys reads as a set, read here for one key: the set is what the load's eviction
 * reads, and this the health bridge, for each source an event or a snapshot names. The listing is read first, because listChannelSources answers a key no channel
 * lists as a one-entry list of that key: the channel the source's canonical key names is one the listing holds, every predefined and user channel by its canonical
 * key, and that channel's sources hold the key. A source whose channel was deleted, or which was removed from its channel, while PrismCast runs reads false.
 * @param sourceKey - The source's key: a canonical key, a variant key or a :predefined key.
 * @returns True when a defined channel lists the source.
 */
export function isDefinedSource(sourceKey: string): boolean {

  const key = getCanonicalKey(sourceKey);

  return (isPredefinedChannel(key) || isUserChannel(key)) && listChannelSources(key).some((source) => source.key === sourceKey);
}

/**
 * The sign-in subjects the channels list a source of, each with the channel a page of the subject is read as: the sign-in records by id and the sites by
 * domain, apart, as the health store keeps their states.
 */
export interface ListedSubjectChannels {

  // Each listed sign-in record's channel, keyed by the record's id.
  readonly signIns: ReadonlyMap<string, Nullable<ResolvedChannel>>;

  // Each listed site's channel, keyed by the site's registrable domain.
  readonly sites: ReadonlyMap<string, Nullable<ResolvedChannel>>;
}

/**
 * Reads the sign-in subjects a channel lists a source of under a tag the running list enables, Channel Website's always among them, each resolved as the health
 * store keys a needs-login flag by, with the channel a page of that subject is read as: the resolved channel of the first source of the subject, in the
 * listing's order and each channel's own source order, that resolves to one, or null when none of them does. A source that resolves to no channel or URL has
 * no subject and lists none. The read walks every channel's sources, so a caller makes it once for all the subjects it asks about.
 * @returns Each listed sign-in record and each listed site with its channel, or null.
 */
export function readListedSubjectChannels(): ListedSubjectChannels {

  const signIns = new Map<string, Nullable<ResolvedChannel>>();
  const sites = new Map<string, Nullable<ResolvedChannel>>();

  for(const { key } of getChannelListing()) {

    for(const source of listChannelSources(key)) {

      const subject = isServiceTagEnabled(source.listTag) ? getSourceSignInSubject(source.key) : null;

      if(!subject) {

        continue;
      }

      const [ channels, subjectKey ] = (subject.kind === "signIn") ? [ signIns, subject.id ] : [ sites, subject.domain ];

      channels.set(subjectKey, channels.get(subjectKey) ?? getResolvedChannel(source.key) ?? null);
    }
  }

  return { signIns, sites };
}

/**
 * Predicate for "visible" channels - entries that are both enabled and available under the current service list. This is the single source of truth for what
 * "visible" means across bulk operations, the playlist, and the merged channel map. Every site that filters the listing by visibility routes through this
 * predicate so the definition lives in exactly one place.
 * @param entry - The listing entry to test.
 * @returns True when the channel is enabled and passes the service list.
 */
export function isVisibleChannel(entry: ChannelListingEntry): boolean {

  return entry.enabled && entry.availableByService;
}

/**
 * Returns the subset of getChannelListing() that is enabled and available under the current service list. Built on top of isVisibleChannel so the visibility
 * predicate lives in one place.
 * @returns Listing entries that pass the visibility predicate.
 */
export function getVisibleChannels(): ChannelListingEntry[] {

  return getChannelListing().filter(isVisibleChannel);
}

/**
 * Returns the visible channels (predefined + user), with user channels taking precedence on key conflicts. A channel is visible when it is enabled and available
 * under the current service list, as isVisibleChannel decides. Built on top of getChannelListing() to ensure a single merging code path.
 * @returns The merged channel map holding only the visible channels.
 */
export function getAllChannels(): ResolvedChannelMap {

  const result: ResolvedChannelMap = {};

  for(const entry of getVisibleChannels()) {

    result[entry.key] = entry.channel;
  }

  return result;
}

/**
 * Returns a copy of the raw stored user channels map - the unresolved entries as they exist in channels.json. Used by the consistency probe to check
 * cross-store consistency rules without applying delta resolution. Callers should not rely on the shape for anything beyond key/canonicalKey inspection.
 * @returns Shallow copy of the loaded user channels.
 */
export function getStoredUserChannels(): StoredChannelMap {

  return { ...loadedUserChannels };
}

/**
 * Returns the raw stored channel data (without predefined channels). Entries may be full Channel definitions or ChannelDelta overrides.
 * @returns The stored channel map.
 */
export function getUserChannels(): StoredChannelMap {

  return { ...loadedUserChannels };
}

/**
 * Returns whether a channel is effectively included in the HDHomeRun lineup. Codifies the sparse-storage convention that absent or true means included, and only
 * an explicit `false` means excluded. This is the single source of truth for the convention - every site that needs to ask "is HDHR enabled for this channel?"
 * routes through this helper rather than reaching for the inline `channel.hdhrEnabled !== false` pattern. Storage-shape inspections that ask a different
 * question ("did the client send literal false?", "did the user override?") stay inline because they are not asking about effective state.
 * @param channel - The channel to evaluate.
 * @returns True when the channel is effectively included in the HDHR lineup.
 */
export function getEffectiveHdhrEnabled(channel: ResolvedChannel): boolean {

  return channel.hdhrEnabled !== false;
}

/**
 * Checks if a channel key exists in the user channels. A key is user data, so membership is an own entry of the store: an inherited name such as constructor or
 * toString names no channel the store holds.
 * @param key - The channel key to check.
 * @returns True if the channel store holds an entry under the key: a channel a user added, a predefined channel a user changed, or a selector entry a tune stored.
 */
export function isUserChannel(key: string): boolean {

  return Object.hasOwn(loadedUserChannels, key);
}

/**
 * Checks if a channel is available for streaming. A channel is available if it exists in the merged channel map returned by getAllChannels(), which holds only
 * the visible channels: enabled, and available under the current service list.
 * @param key - The channel key to check.
 * @returns True if the channel can be streamed.
 */
export function isChannelAvailable(key: string): boolean {

  return Object.hasOwn(getAllChannels(), key);
}
