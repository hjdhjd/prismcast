/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * storedSources.ts: The sources a write names from the stored channels, and the helpers that write a channel's source choice.
 */

import { CUSTOM_SOURCE_TOKEN, composeChannelSources, holdsCustomSource, isServiceTagEnabled, mapChoiceSources, rankListedSources, readNameCarry,
  shortestFirst } from "../../services/services.ts";
import type { Channel, ChannelSourceChoice, Nullable, ResolvedChannel, StoredChannel, StoredChannelMap } from "../../../types/index.ts";
import { PREDEFINED_CHANNELS, getCatalogVariantKeys } from "../catalog.ts";
import { classifyEntry, resolveStoredChannel, resolveVariant } from "../channelResolution.ts";
import type { ChannelsFileData } from "./channelsFile.ts";
import type { SourceEntry } from "../../services/services.ts";
import { isPredefinedChannel } from "../predefinedChannels.ts";
import { ownEntry } from "../../../utils/index.ts";

/**
 * Moves a source to the front of a channel's named sources and out of its switched-off ones, which is what a user's naming a source first means.
 * @param data - The channels file data, mutated in place.
 * @param canonicalKey - The canonical channel key.
 * @param sourceKey - The source to name first.
 */
export function promoteSource(data: ChannelsFileData, canonicalKey: string, sourceKey: string): void {

  const choice = ownEntry(data.channelSources, canonicalKey) ?? {};
  const off = choice.off?.filter((key) => key !== sourceKey);

  data.channelSources[canonicalKey] = { ...choice, first: [ sourceKey, ...(choice.first ?? []).filter((key) => key !== sourceKey) ], ...(off ? { off } : {}) };
}

// What a write of a channel's own order changes, for applySourceOrder.
export interface SourceOrderWrite {

  // The channel's own anchors for the sources the list holds, each true or false where it differs from its service's, leaving the stored anchors when absent. They
  // replace the stored anchors of those sources, and an unlisted source's stored anchor stands.
  readonly anchors?: Readonly<Record<string, boolean>>;

  // The channel's automatic-ranking choice: true or false to set it, null to clear it so the channel follows the Services tab, and absent to keep what is stored.
  readonly automaticRanking?: boolean | null;

  // The sources to switch off, leaving the stored switches when absent.
  readonly off?: readonly string[];

  // The order asked for, leaving the stored order when absent. Listed sources it leaves out follow it in rank.
  readonly order?: readonly string[];

  // Clears the stored order, switches and anchors, the names of unlisted sources included, before anything else applies.
  readonly reset?: boolean;

  // The channel's entries as this write leaves them, in group order.
  readonly sources: readonly SourceEntry[];
}

/**
 * Reads what a write of a channel's own order and switches leaves of its choice. The order is stored as the shortest `first` that reproduces it, so a channel following
 * the list stores nothing and a service checked later still moves through the rest. The rank reads the caller's entries, which the write has just left, so a changed URL
 * names nothing on its own. A source the running list leaves out cannot take a place in the order, so a stored name of one stands beside what is asked, ready for the
 * service's return, and only a reset clears it, as a stored anchor of one stands beside the anchors a write asks. The channel's automatic-ranking choice stands
 * unless the write sets or clears it, so no reset of an order touches it.
 * @param stored - The choice the channel holds.
 * @param write - What the write changes, and the channel's entries.
 * @returns The choice the write leaves.
 */
export function readSourceOrderWrite(stored: Readonly<ChannelSourceChoice> | undefined,
  { anchors, automaticRanking, off, order, reset = false, sources }: SourceOrderWrite): ChannelSourceChoice {

  const storedAnchors = reset ? [] : Object.entries(stored?.anchors ?? {});
  const storedFirst = reset ? [] : (stored?.first ?? []);
  const storedOff = reset ? [] : (stored?.off ?? []);
  const unlisted = new Set(sources.filter((source) => !isServiceTagEnabled(source.listTag)).map((source) => source.key));
  const anchorEntries = anchors ? [ ...storedAnchors.filter(([key]) => unlisted.has(key)), ...Object.entries(anchors) ] : storedAnchors;
  const first = order ? [ ...shortestFirst(rankListedSources(sources, order).map((source) => source.key), sources), ...storedFirst.filter((key) => unlisted.has(key)) ] :
    storedFirst;
  const switchedOff = off ? [...new Set([ ...off, ...storedOff.filter((key) => unlisted.has(key)) ])] : storedOff;
  const ranking = (automaticRanking === undefined) ? stored?.automaticRanking : (automaticRanking ?? undefined);

  return {

    ...((anchorEntries.length > 0) ? { anchors: Object.fromEntries(anchorEntries) } : {}),
    ...((ranking === undefined) ? {} : { automaticRanking: ranking }),
    ...((first.length > 0) ? { first } : {}),
    ...((switchedOff.length > 0) ? { off: switchedOff } : {})
  };
}

/**
 * Writes a channel's own order and switches over a draft, the one helper each write of them shares.
 * @param data - The channels file data, mutated in place.
 * @param canonicalKey - The canonical channel key.
 * @param write - What the write changes, and the channel's entries.
 */
export function applySourceOrder(data: ChannelsFileData, canonicalKey: string, write: SourceOrderWrite): void {

  data.channelSources[canonicalKey] = readSourceOrderWrite(ownEntry(data.channelSources, canonicalKey), write);
}

// Rebuilds a channel's stored choice over a draft, the choice going when the rebuild leaves it holding nothing.
export function mapStoredChoice(data: ChannelsFileData, canonicalKey: string, rebuild: (choice: Readonly<ChannelSourceChoice>) => Nullable<ChannelSourceChoice>): void {

  const choice = ownEntry(data.channelSources, canonicalKey);

  if(!choice) {

    return;
  }

  const mapped = rebuild(choice);

  if(mapped) {

    data.channelSources[canonicalKey] = mapped;
  } else {

    Reflect.deleteProperty(data.channelSources, canonicalKey);
  }
}

/**
 * Reads a list of source names a request asks in the naming of the sources it was validated against, through the rename a save's settle answers, so each names
 * the source it meant in the naming the write leaves.
 * @param names - The source keys.
 * @param rename - The key each name becomes, or undefined for a name that names no source the write leaves.
 * @returns The names as the rename leaves them, each keeping its place, a name the rename answers undefined for gone.
 */
export function renamedSourceKeys(names: readonly string[], rename: (sourceKey: string) => string | undefined): string[] {

  return names.flatMap((name) => rename(name) ?? []);
}

/**
 * Reads a record of anchors keyed by source a request asks through the rename a save's settle answers, as renamedSourceKeys reads a list.
 * @param anchors - Each source's anchor, keyed by its key.
 * @param rename - The key each name becomes, or undefined for a name that names no source the write leaves.
 * @returns The anchors as the rename leaves them, each under its source's new key, an anchor whose name the rename answers undefined for gone.
 */
export function renamedAnchors(anchors: Readonly<Record<string, boolean>>, rename: (sourceKey: string) => string | undefined): Record<string, boolean> {

  return Object.fromEntries(Object.entries(anchors).flatMap(([ name, anchored ]) => {

    const renamed = rename(name);

    return (renamed === undefined) ? [] : [[ renamed, anchored ] as const];
  }));
}

/* A write names a channel's sources from its own data, the draft it holds or the stored map as it found it, rather than from the service groups the last write
 * built, so no naming leans on the cache being in step with the file. Each reading merges the channel by getMergedChannelMap's rule and composes it through
 * composeChannelSources, the composition the service groups are built with, so a write and the build read one channel alike.
 */

// The channel a stored key is a source of, as classifyEntry reads it: the entry's stored canonicalKey, else the catalog's, a standalone entry's being its own key.
export function storedCanonicalOf(key: string, stored: StoredChannel | undefined): string {

  if(!stored && !isPredefinedChannel(key)) {

    return key;
  }

  const classification = classifyEntry(key, stored);

  return (classification.kind === "variant") ? classification.canonicalKey : key;
}

// Each channel's variants of the person's own in a stored map, by the channel's key: every stored entry naming another channel as its canonicalKey. One walk of
// the map serves a reading of any number of channels.
export function indexStoredVariants(channels: StoredChannelMap): ReadonlyMap<string, readonly string[]> {

  const index = new Map<string, string[]>();

  for(const [ key, stored ] of Object.entries(channels)) {

    const canonicalKey = (stored as Channel).canonicalKey;

    if(!canonicalKey || (canonicalKey === key)) {

      continue;
    }

    const keys = index.get(canonicalKey);

    if(keys) {

      keys.push(key);
    } else {

      index.set(canonicalKey, [key]);
    }
  }

  return index;
}

// A channel's merged entry in a stored map by getMergedChannelMap's rule: the stored entry resolved over the catalog's for a key the map holds, the catalog's own
// object for a catalog key it does not, or undefined when the map lacks the key as a channel, a key neither holds or one that reads as a variant.
function readStoredCanonical(channels: StoredChannelMap, key: string): ResolvedChannel | undefined {

  const stored = ownEntry(channels, key);
  const predefined = ownEntry(PREDEFINED_CHANNELS, key);

  if((!stored && !predefined) || (classifyEntry(key, stored).kind === "variant")) {

    return undefined;
  }

  return stored ? resolveStoredChannel(key, stored) : predefined;
}

// A channel's sources in a stored map, its own variants read from the map's index. A channel's variants are its catalog variants a stored entry does not redirect
// and every stored entry naming it, each resolved over the channel's merged entry. A variant key answers its canonical's sources while the map holds that
// canonical, and its own entry, composed as a channel of its own with no variants, while it does not, which is what the build answers for such a key.
export function composeStoredSources(channels: StoredChannelMap, key: string, variantIndex: ReadonlyMap<string, readonly string[]>): SourceEntry[] {

  const canonical = readStoredCanonical(channels, key);

  if(canonical) {

    const variantKeys = new Set([ ...getCatalogVariantKeys(key), ...(variantIndex.get(key) ?? []) ]);
    const variants = Array.from(variantKeys).filter((variantKey) => storedCanonicalOf(variantKey, ownEntry(channels, variantKey)) === key)
      .map((variantKey) => [ variantKey, resolveVariant(canonical, ownEntry(PREDEFINED_CHANNELS, variantKey), ownEntry(channels, variantKey)) ] as const);

    return composeChannelSources(key, canonical, variants);
  }

  const stored = ownEntry(channels, key);
  const predefined = ownEntry(PREDEFINED_CHANNELS, key);

  if(!stored && !predefined) {

    return composeChannelSources(key, undefined, []);
  }

  const canonicalKey = storedCanonicalOf(key, stored);

  return readStoredCanonical(channels, canonicalKey) ? composeStoredSources(channels, canonicalKey, variantIndex) :
    composeChannelSources(key, stored ? resolveStoredChannel(key, stored) : predefined, []);
}

/**
 * Reads a channel's sources from a stored map, the draft a write holds or the stored map as a write found it: the channel's own entry merged by
 * getMergedChannelMap's rule, each variant resolved through resolveVariant over it, and the whole composed through composeChannelSources, so the reading answers
 * what listChannelSources answers once a write leaves the map. A variant key answers its canonical's sources, and a key that resolves to no channel the unlabeled
 * entry. The labels and tags read the profile and domain lookups, which inside a write hold that write's profiles, as the hydration reads them.
 * @param channels - The stored map.
 * @param canonicalKey - The channel's key.
 * @returns The channel's sources in group order.
 */
export function readStoredSources(channels: StoredChannelMap, canonicalKey: string): SourceEntry[] {

  return composeStoredSources(channels, canonicalKey, indexStoredVariants(channels));
}

/**
 * Settles a channel's choice over a draft whose entries a write has just written: composes the sources the draft leaves the channel, carries the channel's choice
 * from the naming of the sources the write found to theirs, and answers how the names a request asks, which name the sources as the write found them, read in
 * the naming the write leaves. A custom source the write begins takes the channel's key, so a request's row for it, named by the custom source token, reads as
 * the key.
 * @param data - The channels file data, mutated in place.
 * @param canonicalKey - The canonical channel key.
 * @param found - The channel's sources as the write found them.
 * @returns The name each found name and the custom source token become, undefined for one that names no source the write leaves, and the sources it leaves.
 */
export function settleChannelSources(data: ChannelsFileData, canonicalKey: string, found: readonly SourceEntry[]): {
  readonly rename: (sourceKey: string) => string | undefined; readonly sources: SourceEntry[]; } {

  const sources = readStoredSources(data.channels, canonicalKey);
  const carry = readNameCarry(canonicalKey, found, sources);
  const begun = !holdsCustomSource(found, canonicalKey) && holdsCustomSource(sources, canonicalKey);

  mapStoredChoice(data, canonicalKey, (choice) => mapChoiceSources(choice, carry));

  return { rename: (sourceKey: string): string | undefined => ((begun && (sourceKey === CUSTOM_SOURCE_TOKEN)) ? canonicalKey : carry(sourceKey)), sources };
}
