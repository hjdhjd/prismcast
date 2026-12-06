/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * predefinedChannels.ts: The catalog's channels as the server reads them: membership, the predefined lookup, the Pacific and East keys and the scope counts.
 */

import type { ChannelMap, ResolvedChannel } from "../../types/index.ts";
import { LOG, ownEntry } from "../../utils/index.ts";
import { hasPredefinedSuffix, isChannelAvailableByService, isServiceVariant } from "../services/services.ts";
import { CONFIG } from "../settings/configuration.ts";
import { PREDEFINED_CHANNELS } from "./catalog.ts";
import type { SourceEntry } from "../services/services.ts";
import { overlayVariantBinding } from "./channelResolution.ts";

/* Dangling-canonical warning dedup for getPredefinedChannel. The catalog flattener should make a missing canonical structurally impossible, so observing one
 * indicates real data corruption that an operator needs to know about. We log once per variant key for the lifetime of this process - a tight loop calling
 * getPredefinedChannel on the corrupt entry would otherwise spam the log on every form render.
 */
const warnedMissingCanonicalForPredefined = new Set<string>();

/**
 * Returns the predefined channel definition for a key as a fully-resolved view. For predefined variant entries (which carry only service-specific fields plus
 * canonicalKey), overlays the variant's binding onto its predefined canonical so callers receive the resolved view - canonical identity inherited onto the
 * variant. This matches what the user sees in the form/table and is the correct base for delta-from-predefined computations in crud.ts and channelForm.ts.
 *
 * Always returns ResolvedChannel-shaped data: identity fields (name, tags, hdhrEnabled, etc.) are always available, sourced from the canonical when this key is
 * a variant. CanonicalChannel and VariantChannel both assign structurally to ResolvedChannel since the identity fields are optional in both types.
 *
 * Returns undefined when the key is not predefined OR when the catalog is internally inconsistent (variant references a missing canonical). The latter case is
 * structurally impossible by construction of the flattener, so observing it is a real corruption indicator: the function logs once per offending key and
 * returns undefined rather than fabricating a half-resolved view that would lie about its identity fields.
 * @param key - The channel key to look up.
 * @returns The resolved predefined channel, or undefined if the key is not predefined or the catalog is inconsistent.
 */
export function getPredefinedChannel(key: string): ResolvedChannel | undefined {

  const entry = ownEntry(PREDEFINED_CHANNELS, key);

  if(!entry) {

    return undefined;
  }

  // Canonical entries have full identity already; return as-is. CanonicalChannel assigns to ResolvedChannel structurally (canonicalKey: never is assignable to
  // canonicalKey?: string).
  if(!entry.canonicalKey || (entry.canonicalKey === key)) {

    return entry;
  }

  // Predefined variant: overlay its binding fields onto the canonical so callers see the resolved view with canonical identity. Variant overlays apply
  // binding fields only per the architectural principle - matches resolveVariant's behavior so callers get the same view regardless of which path produced it.
  const canonical = ownEntry(PREDEFINED_CHANNELS, entry.canonicalKey);

  if(!canonical) {

    // Catalog inconsistency. Log once per offending key, then return undefined. Returning a half-resolved view (the variant typed as ResolvedChannel) would
    // lie about which identity fields are reachable and silently hide the corruption from consumers.
    if(!warnedMissingCanonicalForPredefined.has(key)) {

      warnedMissingCanonicalForPredefined.add(key);

      LOG.warn("Catalog inconsistency: predefined variant '%s' references missing canonical '%s'. Returning undefined; the flattener should make this impossible.",
        key, entry.canonicalKey);
    }

    return undefined;
  }

  return overlayVariantBinding(canonical, entry);
}

/**
 * Checks if a channel key exists in the predefined channels. A key is user data, so membership is an own entry of the catalog: an inherited name such as
 * constructor or toString names no predefined channel.
 * @param key - The channel key to check.
 * @returns True if the channel is predefined.
 */
export function isPredefinedChannel(key: string): boolean {

  return Object.hasOwn(PREDEFINED_CHANNELS, key);
}

/**
 * Reports whether a source is one the user added, so a save can remove it: a channel's custom source, or a variant the user keyed. A catalog source and the original
 * beside a custom source are not the user's, and the key of a channel the user added is the channel itself.
 * @param canonicalKey - The canonical channel key.
 * @param source - The source.
 * @returns True when a save can remove the source.
 */
export function isRemovableSource(canonicalKey: string, { custom, key }: Pick<SourceEntry, "custom" | "key">): boolean {

  return custom || ((key !== canonicalKey) && !hasPredefinedSuffix(key) && !isPredefinedChannel(key));
}

/**
 * Checks if PrismCast holds a channel under a key: the predefined catalog or a channel map holds it as its own entry. A write passes the map its mutation reads,
 * so the answer reflects every write the store's queue ran before it, and a channel a concurrent delete removed reads as not held; a read outside a write passes
 * the stored map it reads.
 * @param key - The channel key to check.
 * @param channels - The channel map to read, as the caller's write or read holds it.
 * @returns True if the catalog or the map holds a channel under the key.
 */
export function isHeldChannel(key: string, channels: Readonly<Record<string, unknown>>): boolean {

  return isPredefinedChannel(key) || Object.hasOwn(channels, key);
}

/**
 * Returns all predefined channels regardless of disabled state, excluding service variants. Used by the UI to show all predefined channels including disabled ones.
 * Service variants are internal implementation details of channel delivery and are not channels themselves.
 * @returns The predefined channel map with canonical entries only.
 */
export function getPredefinedChannels(): ChannelMap {

  const result: ChannelMap = {};

  for(const [ key, channel ] of Object.entries(PREDEFINED_CHANNELS)) {

    if(isServiceVariant(key)) {

      continue;
    }

    result[key] = channel;
  }

  return result;
}

/* Pacific and East key identification share the same structural logic: iterate canonical predefined keys and test whether each participates in the Pacific
 * timezone naming convention. The helper below centralizes this so the two exported functions differ only in which side of the East/Pacific pair they select.
 */

/**
 * Filters predefined channel keys by their relationship to the Pacific timezone naming convention. For "pacific" mode, returns keys that end in "p" and
 * whose East counterpart (key minus trailing "p") exists. For "east" mode, returns keys that do NOT end in "p" and whose Pacific counterpart (key plus "p")
 * exists. Service variants are excluded - only canonical keys are returned.
 * @param side - Which side of the East/Pacific pair to select.
 * @returns Sorted array of matching canonical predefined channel keys.
 */
function filterPredefinedKeysByTimezone(side: "east" | "pacific"): string[] {

  const keys: string[] = [];

  for(const key of Object.keys(PREDEFINED_CHANNELS)) {

    // Skip service variants - they are internal implementation details, not channels.
    if(isServiceVariant(key)) {

      continue;
    }

    if(side === "pacific") {

      // Pacific: key ends in "p" and the East counterpart exists.
      if(key.endsWith("p") && isPredefinedChannel(key.slice(0, -1))) {

        keys.push(key);
      }
    } else {

      // East: key does NOT end in "p" and the Pacific counterpart exists.
      if(!key.endsWith("p") && isPredefinedChannel(key + "p")) {

        keys.push(key);
      }
    }
  }

  return keys.sort();
}

/**
 * Returns the keys of all predefined channels that are Pacific entries (canonical keys only). A key is Pacific if it ends in "p" and the East counterpart
 * (key minus trailing "p") exists in PREDEFINED_CHANNELS.
 * @returns Sorted array of canonical Pacific predefined channel keys.
 */
export function getPacificPredefinedKeys(): string[] {

  return filterPredefinedKeysByTimezone("pacific");
}

/**
 * Returns the keys of all predefined East channels that have Pacific counterparts (canonical keys only). A key qualifies if it does NOT end in "p" and
 * the Pacific counterpart (key plus "p") exists in PREDEFINED_CHANNELS.
 * @returns Sorted array of canonical East predefined channel keys that have Pacific counterparts.
 */
export function getEastWithPacificPredefinedKeys(): string[] {

  return filterPredefinedKeysByTimezone("east");
}

/**
 * Computes enabled/total counts for each predefined channel scope (all, east, pacific) against the current disabled set. Both the enabled count and
 * the total take only the channels a tune could try, so a channel with every source off shows in the channel table while staying outside them. Used by the server-side
 * HTML renderer and by buildChannelTableState, so every channel table patch carries them.
 * @returns An object with `all`, `east`, and `pacific` keys, each containing `{ enabled, total }`.
 */
export function getPredefinedScopeCounts(): { all: { enabled: number; total: number }; east: { enabled: number; total: number };
  pacific: { enabled: number; total: number }; } {

  const allKeys = Object.keys(getPredefinedChannels()).filter((k) => isChannelAvailableByService(k));
  const eastKeys = getEastWithPacificPredefinedKeys().filter((k) => isChannelAvailableByService(k));
  const pacificKeys = getPacificPredefinedKeys().filter((k) => isChannelAvailableByService(k));
  const disabled = new Set(CONFIG.channels.disabledPredefined);

  return {

    all: { enabled: allKeys.filter((k) => !disabled.has(k)).length, total: allKeys.length },
    east: { enabled: eastKeys.filter((k) => !disabled.has(k)).length, total: eastKeys.length },
    pacific: { enabled: pacificKeys.filter((k) => !disabled.has(k)).length, total: pacificKeys.length }
  };
}
