/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * migrations.ts: The channels file's schema version and the migrations that bring a file up to it.
 */

import type { Channel, StoredChannelMap } from "../../../types/index.ts";
import type { Migration, MigrationNote } from "../../persistence.ts";
import { buildResolvedCanonicals, classifyEntry, filterToDeltaSurface, resolveVariant } from "../channelResolution.ts";
import { CHANNEL_IDENTITY_KEYS } from "../../../types/index.ts";
import type { ChannelsFileData } from "./channelsFile.ts";
import { PREDEFINED_CHANNELS } from "../catalog.ts";
import { isDeepStrictEqual } from "node:util";
import { mapChoiceSources } from "../../services/services.ts";
import { mapStoredChoice } from "./storedSources.ts";
import { migrateStoredProfileName } from "../../profiles/siteProfiles.ts";
import { ownEntry } from "../../../utils/index.ts";
import { plural } from "../../../utils/rules/words.shared.ts";
import { sortTags } from "../tags.ts";
import { tuningOf } from "../channelIdentity.ts";

/* Current schema version for channels.json. Migrations are declared in channelsMigrations below; the framework runs them in order from the file's stored
 * version up to this constant, stamps the new version after each, and records the audit trail in migrationsApplied.
 *
 * Version history:
 *   1 - Pre-delta-model user variants. Identity fields stored redundantly on variants and stripped eagerly at load time.
 *   2 - Delta-model user variants. Variants store only fields that differ from their canonical. The v1 -> v2 migration converts legacy-shaped variants by
 *       stamping canonicalKey on entries whose identity fields match the canonical (shape-compatible with a legitimate variant) and skipping entries whose
 *       fields differ (user standalones that happened to share a hyphenated key with a predefined canonical).
 *   3 - Foxone-era service naming. The v2 -> v3 migration renames "foxcom" -> "foxone" in service selections and channel keys, and the special-case
 *       "fox-site" -> "fox-foxone" rename for the FoxOne variant stored under the "fox-site" key. Bumping this version also flushes parser-side legacy field
 *       cleanups (provider -> service field, providerSelections -> serviceSelections key) to disk on the same write that lands the foxone rename.
 *   4 - Provable duplicates removed. The v3 -> v4 migration removes each user-keyed variant that tunes exactly as another entry of its channel, and moves a selection
 *       naming it to the entry that stays.
 *   5 - Channel sources. The v4 -> v5 migration resets every service selection, which channelSources replaces, with one warning naming the count.
 *   6 - Current builtin profile names. The v5 -> v6 migration gives each stored profile the name migrateStoredProfileName gives it, then removes each user-keyed
 *       variant that tunes exactly as another entry of its channel, as v4 does, and moves the channel's source choices naming it to the entry that stays.
 */
export const CURRENT_CHANNELS_SCHEMA_VERSION = 6;

/* Declarative schema migrations. The file store framework runs these in order from the file's stored schemaVersion up to CURRENT_CHANNELS_SCHEMA_VERSION,
 * stamping the new version and recording the description in migrationsApplied after each application. Apply functions mutate the data in place. Any new
 * migration is a single entry below; the framework wires the rest.
 */
export const channelsMigrations: Record<number, Migration<ChannelsFileData>> = {

  2: {

    apply: (data: ChannelsFileData): void => {

      // Stamp canonicalKey on hyphenated user channel entries whose identity matches a predefined canonical (shape-compatible variants). Conservative
      // classifier - entries whose identity diverges are treated as user standalones and left alone.
      const stampedKeys = collectLegacyVariantStamps(data.channels);

      for(const key of stampedKeys) {

        const channel = data.channels[key];

        if(!channel) {

          continue;
        }

        const hyphenIndex = key.indexOf("-");

        (channel as Channel).canonicalKey = key.substring(0, hyphenIndex);
      }
    },
    description: "Stamp canonicalKey on legacy user channel variant entries"
  },
  3: {

    apply: (data: ChannelsFileData): void => {

      // Rename foxcom -> foxone in service selections, the special-case fox-site -> fox-foxone, and corresponding channel keys. Bumping to v3 also flushes
      // any parser-side legacy field cleanups (provider -> service field, providerSelections -> serviceSelections key) since the migration runner triggers a
      // persist that writes the cleaned shape via prepareChannelsForWrite.
      for(const [ canonicalKey, selectedVariant ] of Object.entries(data.legacySelections)) {

        if(selectedVariant.endsWith("-foxcom")) {

          // Strip only "foxcom" (6 chars), not the full "-foxcom" guard (7), so the separating hyphen survives into the foxone-suffixed result.
          data.legacySelections[canonicalKey] = selectedVariant.slice(0, -6) + "foxone";
        }

        if((canonicalKey === "fox") && (selectedVariant === "fox-site")) {

          data.legacySelections[canonicalKey] = "fox-foxone";
        }
      }

      for(const [ key, value ] of Object.entries(data.channels)) {

        if(key.endsWith("-foxcom")) {

          // Strip only "foxcom" (6 chars), not the full "-foxcom" guard (7), so the separating hyphen survives into the foxone-suffixed result.
          data.channels[key.slice(0, -6) + "foxone"] = value;
          Reflect.deleteProperty(data.channels, key);
        }
      }
    },
    description: "Rename foxcom service references to foxone and persist legacy field name cleanup"
  },
  4: {

    apply: (data: ChannelsFileData, notes: MigrationNote[] = []): void => {

      for(const { canonicalKey, kept, removed } of collectDuplicateVariants(data.channels)) {

        Reflect.deleteProperty(data.channels, removed);

        if(data.legacySelections[canonicalKey] === removed) {

          // Selecting the canonical is stored as no selection in a file from before schema 5.
          if(kept === canonicalKey) {

            Reflect.deleteProperty(data.legacySelections, canonicalKey);
          } else {

            data.legacySelections[canonicalKey] = kept;
          }
        }

        notes.push(duplicateVariantNote({ kept, removed }));
      }
    },
    description: "Remove duplicate channel variants and repoint their selections"
  },
  5: {

    apply: (data: ChannelsFileData, notes: MigrationNote[] = []): void => {

      // This runs after the duplicates step, so the count reads the selections that step left.
      const resetCount = Object.keys(data.legacySelections).length;

      data.legacySelections = {};

      if(resetCount > 0) {

        notes.push({ level: "warn", message: "The upgrade to channel sources reset the service choice of " + plural(resetCount, "channel") +
          ". Set your service order on the Services tab." });
      }
    },
    description: "Reset every channel's service selection to the new source order"
  },
  6: {

    apply: (data: ChannelsFileData, notes: MigrationNote[] = []): void => {

      // Every stored profile, on a user channel, a delta over a catalog channel or a variant, takes the name it carries under the current builtin names.
      for(const channel of Object.values(data.channels)) {

        if(typeof channel.profile === "string") {

          channel.profile = migrateStoredProfileName(channel.profile);
        }
      }

      /* Variants whose profiles named different former names of one builtin tune exactly alike once renamed, so the duplicates step runs again over the renamed map,
       * removing every provable duplicate as v4 does. A channel's source choices live in channelSources at this version, and the service selections v4 repointed are
       * empty since v5, so the channel's choice moves from the removed key to the kept one, each field on its own, because one choice can name the removed key in
       * one field and the kept key in another. In the sources put first, the ones switched off and the anchors, the removed key takes the kept key's name where that
       * field does not already name the kept key, and leaves the field where it does, so the kept key's own place and anchor stand. The removed variant tunes as
       * the kept one does, so a kept key the move leaves first and also switched off stays first, the place the user gave that tuning.
       */
      for(const duplicate of collectDuplicateVariants(data.channels)) {

        const { canonicalKey, kept, removed } = duplicate;
        const repointKey = (sourceKey: string, fieldKeys: readonly string[]): string[] => ((sourceKey !== removed) ? [sourceKey] :
          (fieldKeys.includes(kept) ? [] : [kept]));
        const repoint = (fieldKeys: readonly string[] = []): string[] => fieldKeys.flatMap((sourceKey) => repointKey(sourceKey, fieldKeys));

        Reflect.deleteProperty(data.channels, removed);
        mapStoredChoice(data, canonicalKey, (choice) => {

          const anchors = Object.entries(choice.anchors ?? {});
          const anchorKeys = anchors.map(([sourceKey]) => sourceKey);
          const first = repoint(choice.first);

          return mapChoiceSources({

            ...choice,
            anchors: Object.fromEntries(anchors.flatMap(([ sourceKey, anchored ]) => repointKey(sourceKey, anchorKeys).map((key) => [ key, anchored ] as const))),
            first,
            off: repoint(choice.off).filter((sourceKey) => (sourceKey !== kept) || !first.includes(kept))
          });
        });

        notes.push(duplicateVariantNote(duplicate));
      }
    },
    description: "Rename stored profiles to the current builtin names and remove the variants that leaves duplicated"
  }
};

/**
 * Classifies which stored entries are legitimate legacy variants eligible for canonicalKey stamping. A legitimate legacy variant has a hyphenated key whose
 * prefix matches a predefined canonical AND every stored identity field either is absent or matches the canonical's value. Entries with diverging identity
 * are user-created standalones that happen to share the hyphenated key shape (e.g., "abc-kabc" as a local affiliate with its own channel number and station
 * ID) and must be left alone - stamping them would mark them for delta normalization and silently destroy the user's custom identity.
 *
 * Array-valued identity fields (tags) compare via isDeepStrictEqual after sortTags canonicalizes both sides, so historical write order does not defeat the match.
 * @param channels - The raw stored channel entries.
 * @returns Keys that should receive a canonicalKey stamp. Empty when nothing needs migrating.
 */
export function collectLegacyVariantStamps(channels: StoredChannelMap): string[] {

  const stamps: string[] = [];

  for(const [ key, stored ] of Object.entries(channels)) {

    // Entries that already declare canonicalKey are already on the new model - skip.
    if((stored as Channel).canonicalKey) {

      continue;
    }

    const hyphenIndex = key.indexOf("-");

    if(hyphenIndex === -1) {

      continue;
    }

    const prefix = key.substring(0, hyphenIndex);
    const canonical = ownEntry(PREDEFINED_CHANNELS, prefix);

    if(!canonical) {

      continue;
    }

    // Safe classifier: stamp only when every stored identity field is either absent or matches the canonical exactly. Any divergence signals a user-created
    // standalone that happens to share the variant-shaped key; stamping would trigger delta normalization and destroy the user's custom identity.
    let shapeCompatible = true;

    for(const field of CHANNEL_IDENTITY_KEYS) {

      const storedValue = (stored as Record<string, unknown>)[field];

      if(storedValue === undefined) {

        continue;
      }

      const canonicalValue = (canonical as unknown as Record<string, unknown>)[field];

      if(Array.isArray(storedValue) && Array.isArray(canonicalValue)) {

        if(!isDeepStrictEqual(sortTags(storedValue as string[]), sortTags(canonicalValue as string[]))) {

          shapeCompatible = false;

          break;
        }

        continue;
      }

      if(storedValue !== canonicalValue) {

        shapeCompatible = false;

        break;
      }
    }

    if(shapeCompatible) {

      stamps.push(key);
    }
  }

  return stamps;
}

/**
 * A stored variant a duplicates step of the channels schema, v4 or v6, removes, with what it needs to report the removal and move a selection or a source choice
 * naming it.
 */
interface DuplicateVariant {

  // The canonical key of the channel the entries belong to, under which a selection is stored.
  canonicalKey: string;

  // The key of the entry that stays, which tunes exactly as the removed one.
  kept: string;

  // The key of the stored variant to remove.
  removed: string;
}

/**
 * Finds the stored variants that tune exactly as another entry of their channel: equal effective url, channelSelector and profile, an absent field equal to an absent
 * one. Each entry is the canonical or a catalog or stored variant, resolved as the merged map resolves it. Between equal entries the canonical is kept, then a builtin
 * key, then the lexically first key, and only a user-keyed stored variant is removed, so a catalog entry and a canonical always stay. A key another entry's
 * canonicalKey names stays, because that entry depends on it, and so does a variant storing a field past its canonicalKey and the fields compared, which may be a
 * customization. A :predefined original is no entry here: it exists only in a service group's custom-URL scenario, which this read would have to restate, so a copy
 * beside it stays.
 *
 * Pure function of the stored map. The user domains are not loaded when a schema step runs, and equal url and profile give equal service tags under any domains.
 * @param channels - The stored channels map.
 * @returns Each removal, with the entry it duplicates. Empty when nothing is provably a duplicate.
 */
export function collectDuplicateVariants(channels: StoredChannelMap): DuplicateVariant[] {

  const canonicals = buildResolvedCanonicals(channels);
  const variantKeysByCanonical = new Map<string, string[]>();

  for(const key of new Set(Object.keys(PREDEFINED_CHANNELS)).union(new Set(Object.keys(channels)))) {

    const classification = classifyEntry(key, ownEntry(channels, key));

    if(classification.kind === "variant") {

      variantKeysByCanonical.set(classification.canonicalKey, [ ...(variantKeysByCanonical.get(classification.canonicalKey) ?? []), key ]);
    }
  }

  // Between equal variants a builtin key comes first, so it is the one kept.
  const keyRank = (key: string): number => (Object.hasOwn(PREDEFINED_CHANNELS, key) ? 0 : 1);
  const duplicates: DuplicateVariant[] = [];

  for(const [ canonicalKey, variantKeys ] of variantKeysByCanonical) {

    const canonical = ownEntry(canonicals, canonicalKey);

    // A variant whose canonical is missing has no channel to duplicate an entry of.
    if(!canonical) {

      continue;
    }

    const keptByTuning = new Map([[ tuningOf(canonical), canonicalKey ]]);

    for(const key of variantKeys.toSorted((a, b) => (keyRank(a) - keyRank(b)) || ((a < b) ? -1 : 1))) {

      const predefined = ownEntry(PREDEFINED_CHANNELS, key);
      const stored = ownEntry(channels, key);
      const tuning = tuningOf(resolveVariant(canonical, predefined, stored));
      const kept = keptByTuning.get(tuning);

      if(!kept) {

        keptByTuning.set(tuning, key);

        continue;
      }

      if(!predefined && stored && !variantKeysByCanonical.has(key) && (filterToDeltaSurface(key, stored).stripped.length === 0)) {

        duplicates.push({ canonicalKey, kept, removed: key });
      }
    }
  }

  return duplicates;
}

/**
 * The line a duplicates step writes about one variant it removed.
 * @param duplicate - The removed variant and the entry it duplicates.
 * @returns The note.
 */
function duplicateVariantNote({ kept, removed }: Pick<DuplicateVariant, "kept" | "removed">): MigrationNote {

  return { level: "info", message: "Removed the duplicate channel variant '" + removed + "', which tunes exactly as '" + kept + "'." };
}
