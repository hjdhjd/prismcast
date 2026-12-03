/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userChannels.ts: User channel file management for PrismCast.
 */
import { CHANNEL_BINDING_KEYS, CHANNEL_IDENTITY_KEYS, DELTA_ELIGIBLE_BINDING_KEYS, DELTA_ELIGIBLE_IDENTITY_KEYS } from "../types/index.ts";
import { CONFIG, writeProcessFields } from "./index.ts";
import { CUSTOM_SOURCE_TOKEN, PREDEFINED_SUFFIX, applyServiceOrder, buildServiceGroups, choiceNames, composeChannelSources, defaultServiceOrder, getCanonicalKey,
  getChannelSources, getFirstSource, getResolvedChannel, getSourceSignInSubject, hasPredefinedSuffix, holdsCustomSource, isChannelAvailableByService, isSameNaming,
  isSameService, isServiceTagEnabled, isServiceVariant, listChannelSources, mapChoiceSources, pruneChoice, rankListedSources, readEligibleSources, readNameCarry,
  setChannelSources, shortestFirst, wouldBeCustomSource } from "./services.ts";
import type { Channel, ChannelDelta, ChannelListingEntry, ChannelMap, ChannelSortField, ChannelSourceChoice, CustomizableField, Nullable, ResolvedChannel,
  ResolvedChannelMap, SortDirection, StoredChannel, StoredChannelMap } from "../types/index.ts";
import { LOG, containsNonPrintable, extractDomain, hasWebScheme, isPlainObject, ownEntry, sanitizeString, tellObserver } from "../utils/index.ts";
import type { Migration, MigrationNote, ValidationIssue } from "./persistence.ts";
import { PREDEFINED_CHANNELS, PREDEFINED_TAGS, getCatalogVariantKeys } from "../channels/index.ts";
import { compareTags, splitTagField } from "./userChannels.shared.ts";
import { pickBindingFields, pickIdentity, pickIdentityFields, tuningOf } from "./channelIdentity.ts";
import type { ProcessFieldPath } from "./userConfig.ts";
import type { ProcessWriteResult } from "./index.ts";
import type { SourceEntry } from "./services.ts";
import type { TagRegistry } from "./userChannels.shared.ts";
import { createFileStore } from "./persistence.ts";
import { getChannelsFilePath } from "./paths.ts";
import { isDeepStrictEqual } from "node:util";
import { migrateStoredProfileName } from "./sites.ts";
import { plural } from "../utils/words.shared.ts";

/* PrismCast allows users to define custom channels in channels.json inside the data directory. These user channels are merged with the predefined channels,
 * with user channels taking precedence when there are key conflicts. This allows users to:
 *
 * 1. Add new channels not included in the default set
 * 2. Override predefined channels with custom URLs or profiles
 * 3. Customize channel metadata like display names or station IDs
 *
 * The channels file is separate from the config file to keep channel definitions independent of server settings. Changes made through the web UI take effect
 * immediately for new stream requests.
 */

/* User channels have the same structure as predefined channels. The UserChannel type is equivalent to Channel but defined here for clarity in the context of user
 * configuration.
 */

/**
 * User-defined channel with all channel properties.
 */
export type UserChannel = Channel;

/**
 * Map of channel keys to stored channel data (full definitions or deltas). This is the raw file format for channels.json.
 */
export type UserChannelMap = StoredChannelMap;

/**
 * Result of loading user channels from the file.
 */
export interface UserChannelsLoadResult {

  // The loaded user channels (empty object if file doesn't exist or parse error). Already migrated to the current schema version by the file store framework.
  channels: StoredChannelMap;

  // True if the file exists but contains invalid JSON.
  parseError: boolean;

  // Error message if parseError is true.
  parseErrorMessage?: string;

  // Each channel's source choices loaded from the file.
  channelSources: Record<string, ChannelSourceChoice>;

  // Tag registry state (user-created tags and deleted predefined tags).
  tagRegistry: TagRegistry;
}

/* The channels file path is resolved via the centralized paths module (config/paths.ts). The data directory is initialized at startup before channel loading.
 */

/**
 * Returns the path to the user channels file.
 * @returns The absolute path to channels.json inside the data directory.
 */
export function getUserChannelsFilePath(): string {

  return getChannelsFilePath();
}

/* These functions handle reading and writing the channels file. All operations are async and handle errors gracefully.
 */

// Module-level storage for loaded user channels. This is populated at startup and used by getAllChannels(). Entries can be full Channel definitions or
// ChannelDelta overrides for predefined channels.
let loadedUserChannels: StoredChannelMap = {};
let userChannelsParseError = false;
let userChannelsParseErrorMessage: string | undefined;

// Module-level tag registry state. Tracks user-created tags and user-deleted predefined tags. The runtime vocabulary is computed by getActiveTagVocabulary().
let loadedTagRegistry: TagRegistry = { deletedTags: [], tags: [] };

/**
 * Returns whether the user channels file had a parse error.
 * @returns True if the channels file exists but contains invalid JSON.
 */
export function hasChannelsParseError(): boolean {

  return userChannelsParseError;
}

/**
 * Returns the parse error message if the channels file had a parse error.
 * @returns The error message or undefined.
 */
export function getChannelsParseErrorMessage(): string | undefined {

  return userChannelsParseErrorMessage;
}

/* Transactional store for channels.json. The store uses a compound type that carries channel data alongside metadata (channelSources, tagRegistry). The parse
 * function extracts the channel data and its metadata fields from the JSON file. The mutateChannels() wrapper normalizes predefined channel deltas before the
 * write and adapts the compound type so callers work directly with StoredChannelMap. The beforeWrite hook (prepareChannelsForWrite) derives every field of the
 * on-disk shape from the mutation's data envelope itself, never from module state.
 */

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
const CURRENT_CHANNELS_SCHEMA_VERSION = 6;

/**
 * Compound data type for the channels file store. Carries channel entries alongside the metadata keys that are stored in the same JSON file. The framework
 * uses schemaVersion and migrationsApplied for migration tracking; everything else is application-owned. Exported so test code that drives the in-place
 * normalizer (which mutates both channels and channelSources atomically) can build a minimal envelope without depending on parseChannelsFile.
 */
export interface ChannelsFileData {

  channelSources: Record<string, ChannelSourceChoice>;
  channels: StoredChannelMap;

  // The service selections of a file from before schema 5, read for the steps that carry and reset them and never written.
  legacySelections: Record<string, string>;
  migrationsApplied: string[];
  schemaVersion: number;
  tagRegistry: TagRegistry;
}

/**
 * Reads a channels file's source choices, from channels.json or an export of it, keeping each choice's known fields of the right type and passing over everything else.
 * @param value - The raw value of the file's channelSources member.
 * @returns The choices, keyed by canonical channel key.
 */
export function parseChannelSources(value: unknown): Record<string, ChannelSourceChoice> {

  const parsed: Record<string, ChannelSourceChoice> = {};

  if(!isPlainObject(value)) {

    return parsed;
  }

  for(const [ key, raw ] of Object.entries(value)) {

    // A choice is stored under the channel key the file names, so an inherited name such as __proto__ never lands on the record.
    if((key === "__proto__") || !isPlainObject(raw)) {

      continue;
    }

    const entry = raw;
    const choice: ChannelSourceChoice = {};
    const anchors = entry["anchors"];

    // An anchor is stored under the source key the file names, so an inherited name such as __proto__ never lands on the anchors.
    if(isPlainObject(anchors)) {

      choice.anchors = Object.fromEntries(Object.entries(anchors).filter((anchor): anchor is [ string, boolean ] => (anchor[0] !== "__proto__") &&
        (typeof anchor[1] === "boolean")));
    }

    if(typeof entry["automaticRanking"] === "boolean") {

      choice.automaticRanking = entry["automaticRanking"];
    }

    for(const field of [ "first", "off" ] as const) {

      const list = entry[field];

      if(Array.isArray(list)) {

        choice[field] = list.filter((item): item is string => typeof item === "string");
      }
    }

    // A field the file leaves empty, or holds nothing of its type in, is stored as no field, through the rebuild every stored choice takes.
    parsed[key] = mapChoiceSources(choice) ?? {};
  }

  return parsed;
}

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
function mapStoredChoice(data: ChannelsFileData, canonicalKey: string, rebuild: (choice: Readonly<ChannelSourceChoice>) => Nullable<ChannelSourceChoice>): void {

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

/**
 * Parses raw channels.json content into the compound data type. Extracts channel entries, source choices, a file's service selections from before schema 5, tag
 * registry, and framework metadata (schemaVersion, migrationsApplied) from the top-level JSON object. Also performs structural normalization for legacy field/key naming
 * so consumer code only sees the current shape; the schemaVersion progression governs when the cleanup is persisted to disk via the migration framework.
 * @param raw - The raw JSON string from the file.
 * @returns The parsed compound data.
 */
function parseChannelsFile(raw: string): ChannelsFileData {

  const parsed = JSON.parse(raw) as Record<string, unknown>;
  const channelSources: Record<string, ChannelSourceChoice> = {};
  const channels: StoredChannelMap = {};
  const legacySelections: Record<string, string> = {};
  const tagRegistry: TagRegistry = { deletedTags: [], tags: [] };
  const migrationsApplied: string[] = [];

  // Files predating the schemaVersion field are treated as version 1. The migration runner in the file store framework upgrades them to the current version.
  let schemaVersion = 1;

  for(const [ key, value ] of Object.entries(parsed)) {

    if(key === "schemaVersion") {

      // Tolerate bad data by falling back to version 1 - any plausibly-legacy value is fine, since migrations are a no-op when no work is needed.
      if((typeof value === "number") && Number.isFinite(value) && (value >= 1)) {

        schemaVersion = Math.floor(value);
      }
    } else if(key === "migrationsApplied") {

      // Audit trail of migrations that have already been applied to this file. Strings only; non-string entries are dropped silently.
      if(Array.isArray(value)) {

        for(const entry of value) {

          if(typeof entry === "string") {

            migrationsApplied.push(entry);
          }
        }
      }
    } else if((key === "serviceSelections") || (key === "providerSelections")) {

      // Copy service selections if it is an object. Accepts the legacy "providerSelections" key for structural compatibility - the v2 -> v3 schema migration
      // ensures the file is rewritten under the current key on next persist.
      if(isPlainObject(value)) {

        for(const [ selKey, selValue ] of Object.entries(value)) {

          if(typeof selValue === "string") {

            legacySelections[selKey] = selValue;
          }
        }
      }
    } else if(key === "channelSources") {

      Object.assign(channelSources, parseChannelSources(value));
    } else if(key === "tagRegistry") {

      // Extract tag registry with defensive validation. String array fields (tags, deletedTags) drop non-string elements silently, and each reads in the one
      // tag order sortTags stores every registry write in, so a later write that passes the registry through stores it as it was.
      if(isPlainObject(value)) {

        const rawRegistry = value;

        if(Array.isArray(rawRegistry["tags"])) {

          tagRegistry.tags = sortTags(rawRegistry["tags"].filter((t): t is string => typeof t === "string"));
        }

        if(Array.isArray(rawRegistry["deletedTags"])) {

          tagRegistry.deletedTags = sortTags(rawRegistry["deletedTags"].filter((t): t is string => typeof t === "string"));
        }
      }
    } else if(isPlainObject(value)) {

      // It is a channel definition or delta override. An entry named __proto__ is skipped with a warning, because assigning that name replaces the map's
      // prototype rather than adding a channel, so the map keeps Object.prototype and every other channel.
      if(key === "__proto__") {

        LOG.warn("PrismCast skips the channel named __proto__ in the channels file, because that name cannot be a channel key.");

        continue;
      }

      channels[key] = value;
    }
  }

  // Structural normalization: rename legacy "provider" field to "service" on channel entries. The legacy field holds the display name override for a
  // source; new installs always write "service". The schema migration to v3 stamps the version after this normalization is in memory,
  // ensuring the persist on next write drops the legacy field from disk.
  for(const channel of Object.values(channels)) {

    const legacy = channel as Record<string, unknown>;

    if("provider" in legacy) {

      if(!("service" in legacy)) {

        legacy["service"] = legacy["provider"];
      }

      Reflect.deleteProperty(legacy, "provider");
    }
  }

  return { channelSources, channels, legacySelections, migrationsApplied, schemaVersion, tagRegistry };
}

/* Array-valued ChannelDelta fields whose equality requires both sides sorted in the one tag order before structural comparison via isDeepStrictEqual. The set
 * declares which array fields have unordered-set semantics rather than order-significant lists; equality for these fields runs both sides through sortTags so
 * authoring-order differences do not defeat the match. The set holds every array field with unordered-set semantics, and any such field belongs in it.
 * The `satisfies` constraint keeps the list in sync with ChannelDelta's actual keys at compile time - renaming or removing a field forces this tuple to be updated.
 */
const CANONICAL_SORTED_ARRAY_FIELDS = new Set<keyof ChannelDelta>(
  ["tags"] as const satisfies readonly (keyof ChannelDelta)[]
);

/**
 * Normalizes a single stored entry as a delta against a base channel. Delta fields are dropped when they are no-ops: undefined values, nulls against a base
 * that has no such field, and values that match the base exactly. Array-valued fields use isDeepStrictEqual for structural equality, with sortTags applied to
 * both sides for the fields listed in CANONICAL_SORTED_ARRAY_FIELDS so authoring-order differences do not defeat the match. Non-delta fields (e.g.,
 * canonicalKey) pass through unchanged so the stored entry retains its relationship metadata.
 * @param stored - The raw stored entry.
 * @param base - The base Channel to diff against (predefined definition for overrides, resolved canonical for variants).
 * @returns The normalized entry, or null when every field is a no-op and the entry would carry no information.
 */
function normalizeEntryAgainstBase(stored: StoredChannel, base: Channel): StoredChannel | null {

  const cleaned: Record<string, unknown> = {};
  let hasFields = false;

  for(const [ field, value ] of Object.entries(stored)) {

    // Non-delta fields (like canonicalKey) pass through so the stored entry keeps its relationship metadata - except when the base already declares the same
    // value. For example, a user override of a predefined variant doesn't need to store canonicalKey because the predefined variant entry already declares it;
    // stripping the redundant copy keeps the stored record minimal and lets an empty override collapse to nothing.
    if(!DELTA_ALLOWED_FIELDS.has(field)) {

      if(value === undefined) {

        continue;
      }

      const baseValue = (base as unknown as Record<string, unknown>)[field];

      if(baseValue !== value) {

        cleaned[field] = value;
        hasFields = true;
      }

      continue;
    }

    // Undefined delta values are no-ops.
    if(value === undefined) {

      continue;
    }

    // Null means "clear this field on the base." When the base does not have the field, the clear is a no-op and gets dropped. Otherwise null is preserved so
    // the clear survives.
    if(value === null) {

      if((field as keyof Channel) in base) {

        cleaned[field] = null;
        hasFields = true;
      }

      continue;
    }

    // Values that match the base exactly are redundant. Arrays compare structurally via isDeepStrictEqual; fields in CANONICAL_SORTED_ARRAY_FIELDS are routed
    // through sortTags on both sides first so the equality check is order-independent.
    const baseValue = (base as unknown as Record<string, unknown>)[field];

    if(Array.isArray(value)) {

      const canonical = CANONICAL_SORTED_ARRAY_FIELDS.has(field as keyof ChannelDelta);
      const left = canonical ? sortTags(value as string[]) : value;
      const right = canonical ? sortTags((baseValue ?? []) as string[]) : baseValue;

      if(isDeepStrictEqual(left, right)) {

        continue;
      }
    } else if(baseValue === value) {

      continue;
    }

    cleaned[field] = value;
    hasFields = true;
  }

  return hasFields ? (cleaned) : null;
}

/* Every channel entry falls into one of the classifier's kinds. The classifier is the single source of truth for this taxonomy; every consumer (resolution,
 * normalization, export) routes through it so the rules live in one place. The variant case splits into "predefined variant" and "user variant" based on which
 * source declared canonicalKey, but both paths go through the same layered overlay at resolution time - so the union collapses them into one kind.
 */

/**
 * Classification of a channel entry. Canonical and variant cases carry enough context (predefined entry, stored entry, canonicalKey for variants) that callers
 * do not need to re-read the source maps.
 */
type EntryClassification =
  { kind: "canonical"; predefined: Channel; stored: StoredChannel | undefined } |
  { kind: "variant"; canonicalKey: string; predefined: Channel | undefined; stored: StoredChannel | undefined } |
  { kind: "standalone"; stored: StoredChannel };

/**
 * Classifies a channel entry by consulting both the predefined catalog and the user's stored map. The kind determines how the entry is resolved, normalized, and
 * displayed.
 *
 * Precondition: at least one of the predefined catalog or the stored map must have the key. Callers iterate over the union of key sets and therefore always
 * satisfy this. Violating the precondition throws rather than returning a nullable - the alternative is a defensive undefined check at every call site for a
 * case that never occurs, which is both dead code and a misleading contract.
 * @param key - The channel key.
 * @param stored - The stored entry from the user's channels map (if any).
 * @returns The classification. Never undefined; see the precondition.
 * @throws Error when neither PREDEFINED_CHANNELS nor the caller's stored map contains the key.
 */
function classifyEntry(key: string, stored: StoredChannel | undefined): EntryClassification {

  // A channel key is user data, so every read of the catalog by one takes only an own entry: a stored channel keyed with an inherited name such as constructor
  // would otherwise classify against the Object constructor.
  const predefined = ownEntry(PREDEFINED_CHANNELS, key);
  const userCanonicalKey = stored ? (stored as Channel).canonicalKey : undefined;
  const canonicalKey = userCanonicalKey ?? predefined?.canonicalKey;

  // Variant: either source declares canonicalKey pointing at a different entry.
  if(canonicalKey && (canonicalKey !== key)) {

    return { canonicalKey, kind: "variant", predefined, stored };
  }

  // Canonical: a predefined entry exists (optionally with a user override on top).
  if(predefined) {

    return { kind: "canonical", predefined, stored };
  }

  // Standalone: user-only entry. Stored must be defined here; predefined is falsy (else canonical branch caught) and the neither-side-present state violates
  // the precondition.
  if(stored) {

    return { kind: "standalone", stored };
  }

  throw new Error("classifyEntry called with key '" + key + "' that exists in neither PREDEFINED_CHANNELS nor the stored map.");
}

/**
 * Computes the field-name allowlist for a stored entry's expected shape. Stored entries fall into two structural shapes determined by classification:
 *
 *  - Canonical-shaped (kind = canonical or standalone): allowed fields are DELTA_ELIGIBLE_IDENTITY_KEYS ∪ DELTA_ELIGIBLE_BINDING_KEYS. The full delta surface.
 *  - Variant-shaped (kind = variant): allowed fields are DELTA_ELIGIBLE_BINDING_KEYS plus the structural canonicalKey field that marks the kind. Identity
 *    inherits from the canonical and must not appear on variants per the architectural principle.
 *
 * Single source of truth for the shape rule. Used by filterToDeltaSurface (normalizer pre-strip) and by the customization accessor's per-pass walks. Routes
 * shape determination through classifyEntry so any caller automatically picks up classifier improvements - no parallel logic for "is this a variant?".
 * @param key - The channel key for classification.
 * @param stored - The stored entry for classification.
 * @returns The set of field names allowed for this entry's shape.
 */
function getAllowedFieldsForShape(key: string, stored: StoredChannel): ReadonlySet<string> {

  const isVariant = classifyEntry(key, stored).kind === "variant";

  if(isVariant) {

    return new Set<string>([ ...DELTA_ELIGIBLE_BINDING_KEYS, "canonicalKey" ]);
  }

  return new Set<string>([ ...DELTA_ELIGIBLE_IDENTITY_KEYS, ...DELTA_ELIGIBLE_BINDING_KEYS ]);
}

/**
 * Filters a stored entry to its expected delta surface, stripping any field outside the allowed shape. Returns both the filtered entry and the names of any
 * fields that were stripped, so callers can surface diagnostics.
 *
 * The shape rule is enforced here at storage-write time (called from normalizeChannelDeltas) so legacy data with orphan fields - non-delta-eligible identity
 * (pacificStationId), non-delta-eligible binding (DOM hooks), or identity-on-variants - cleans up automatically on next save. The `stripped` array lets the
 * caller log a warning when cleanup happens, giving operators visibility into the violation.
 * @param key - The channel key for shape classification.
 * @param stored - The stored entry to filter.
 * @returns The filtered entry plus the list of stripped field names.
 */
function filterToDeltaSurface(key: string, stored: StoredChannel): { filtered: StoredChannel; stripped: readonly string[] } {

  const allowed = getAllowedFieldsForShape(key, stored);
  const filtered: Record<string, unknown> = {};
  const stripped: string[] = [];

  for(const [ field, value ] of Object.entries(stored)) {

    if(allowed.has(field)) {

      filtered[field] = value;
    } else {

      stripped.push(field);
    }
  }

  return { filtered, stripped };
}

/**
 * Resolves a variant by layering canonical identity, the predefined variant entry (service binding), and the user delta in order. The canonical contributes
 * ONLY identity (name, stationId, channelNumber, tags, etc.) - its service binding is for the canonical service and would be structurally wrong for any other
 * service variant. The variant's binding is supplied by the predefined variant entry (typically: discovery-driven channelSelector, service-specific URL,
 * profile overrides) and the user's stored delta.
 *
 * Fields propagate through the delta-overlay kernel so null-means-clear and undefined-means-inherit semantics apply uniformly at every layer.
 *
 * Precondition: at least one of predefined or stored must be defined. A variant with no binding source has nothing to resolve; the result would have no URL
 * and no selector, and downstream consumers would fail at the consumption site. classifyEntry only returns a "variant" classification when at least one
 * source carries canonicalKey, so the precondition is satisfied by the only in-tree caller (getMergedChannelMap). Other callers must guarantee the same.
 * @param canonical - The resolved canonical channel. Variant identity inherits from here; canonical binding is intentionally stripped via pickIdentity.
 * @param predefined - The predefined variant entry, if the key has one. Contributes the service-binding fields; any identity field on it is dropped by the
 * binding-only overlay.
 * @param stored - The user's stored delta for this variant, if any. Applied last so user edits win over predefined variant fields.
 * @returns The fully resolved variant.
 */
function resolveVariant(canonical: ResolvedChannel, predefined: Channel | undefined, stored: StoredChannel | undefined): ResolvedChannel {

  // Identity-only base. The url field (required on ResolvedChannel) is supplied by the predefined variant or stored delta below; the cast acknowledges that
  // intermediate state. After the chain completes, the result has url populated when at least one of the binding-bearing layers (predefined or stored) is
  // present - which is the documented guarantee for any well-formed variant entry.
  let resolved = pickIdentity(canonical) as ResolvedChannel;

  // Variant overlays apply binding fields only - identity stays from the canonical per the architectural principle that variants are pure tuning data. Both
  // the predefined variant and the user's stored variant entry use the same binding-only overlay.
  if(predefined) {

    resolved = overlayVariantBinding(resolved, predefined);
  }

  if(stored) {

    resolved = overlayVariantBinding(resolved, stored);
  }

  return resolved;
}

/* Dangling-canonical warning dedup. When a variant's canonicalKey points at a missing canonical, getMergedChannelMap preserves the variant as best it can but
 * the user deserves a diagnostic - their data references something that is not there, and silently carrying on would hide a real data-integrity issue. We log
 * once per (variant, canonical) pair to surface the problem without spamming the log on every mutation. When the canonical later reappears (user re-creates
 * it, predefined gets restored), the pair is cleared from the set so a future regression re-warns.
 */
const warnedDanglingVariants = new Set<string>();

/**
 * Composes a stable token identifying a dangling-variant relationship for the warning dedup set.
 * @param variantKey - The variant channel key.
 * @param canonicalKey - The canonical key the variant references.
 * @returns The composite token.
 */
function danglingToken(variantKey: string, canonicalKey: string): string {

  return variantKey + " -> " + canonicalKey;
}

/**
 * Emits a dangling-canonical warning at most once per (variant, canonical) pair for the lifetime of this process. Called from getMergedChannelMap whenever a
 * variant references a canonical that is not present in the resolved map.
 * @param variantKey - The variant key whose canonicalKey points at a missing canonical.
 * @param canonicalKey - The missing canonical key.
 */
function warnDanglingCanonical(variantKey: string, canonicalKey: string): void {

  const token = danglingToken(variantKey, canonicalKey);

  if(warnedDanglingVariants.has(token)) {

    return;
  }

  warnedDanglingVariants.add(token);

  LOG.warn("Channel variant '%s' references missing canonical '%s'. Preserving the variant as-is; restore the canonical or remove the variant to clear this.",
    variantKey, canonicalKey);
}

/**
 * Builds the Pass 1 resolved-canonical map for a given stored map. Iterates every key present in either the predefined catalog or the stored map, resolves
 * non-variant entries (canonicals and standalones), and returns the resulting ChannelMap. Variants are deliberately skipped - they depend on this map and are
 * resolved in Pass 2 by the caller.
 *
 * This is shared by getMergedChannelMap (which uses the map directly as the starting point for its full resolution) and normalizeChannelDeltas (which uses the
 * map as a source of bases for diffing variant deltas).
 * @param stored - The stored channels map.
 * @returns The resolved-canonical map, keyed by channel key.
 */
function buildResolvedCanonicals(stored: StoredChannelMap): ResolvedChannelMap {

  const result: ResolvedChannelMap = {};
  const allKeys = new Set(Object.keys(PREDEFINED_CHANNELS)).union(new Set(Object.keys(stored)));

  for(const key of allKeys) {

    const classification = classifyEntry(key, stored[key]);

    if(classification.kind === "variant") {

      continue;
    }

    if(classification.kind === "canonical") {

      result[key] = classification.stored ? overlayDelta(classification.predefined, classification.stored) : classification.predefined;

      continue;
    }

    // Standalone: defensive copy so downstream mutation cannot leak back into loadedUserChannels. A standalone is structurally equivalent to a CanonicalChannel
    // (identity + binding, no canonicalKey).
    const copy = { ...classification.stored } as ResolvedChannel;

    copy.tags &&= copy.tags.slice();
    result[key] = copy;
  }

  return result;
}

/**
 * Strips null fields from a stored entry. Null is a delta-only convention meaning "clear this field on the base"; without a base to clear against, nulls
 * have no meaning and get dropped. Used by normalizeChannelDeltas for standalone user channels and for dangling-canonical variants that fall back to
 * standalone-style normalization.
 * @param stored - The raw stored entry.
 * @returns The entry with null-valued fields removed.
 */
function stripNulls(stored: StoredChannel): StoredChannel {

  return Object.fromEntries(Object.entries(stored).filter(([ , v ]) => v !== null));
}

/**
 * Applies a binding delta to an existing variant entry with replace semantics: any prior binding fields on the existing entry are stripped first, then the
 * new delta's binding fields are applied. Non-binding fields (notably canonicalKey) on the existing entry are preserved. Returns null when the resulting
 * entry would be empty.
 *
 * Used by the producer (the save in routes/config/channels/endpoints/crud.ts) when the user submits explicit values - they are the authoritative declaration of the
 * variant's binding state, so any pre-existing binding override on the variant entry is wiped.
 *
 * Pair with mergeVariantBinding (preserve-existing semantics) below. The two functions name the precedence rule explicitly so future callers pick the right
 * semantic for their context.
 * @param existing - The existing variant entry, if any.
 * @param delta - The new binding-only delta. The producer is asserting these are the authoritative values.
 * @returns The merged stored entry, or null when the result would be empty.
 */
export function replaceVariantBinding(existing: StoredChannel | undefined, delta: ChannelDelta): StoredChannel | null {

  const next: Record<string, unknown> = { ...(existing as Record<string, unknown> | undefined) };

  // Strip prior binding-field overrides; the new delta is authoritative for this category.
  for(const field of CHANNEL_BINDING_KEYS) {

    Reflect.deleteProperty(next, field);
  }

  // Apply the new binding-field overrides.
  Object.assign(next, delta);

  return (Object.keys(next).length > 0) ? next : null;
}

/**
 * Merges a binding delta into an existing variant entry with preserve-existing semantics: existing variant fields win on conflicts; the delta only fills
 * fields the variant doesn't already declare. Always returns a non-empty entry (caller is expected to invoke this only when delta has something to contribute).
 *
 * Used by the storage normalizer's canonical-binding overlap heal. The heal context is healing legacy data, not recording a new explicit user intent - the
 * variant's prior customization is more recent or at least equally legitimate as the canonical-side stored binding being moved over, so the variant wins.
 *
 * Pair with replaceVariantBinding (replace semantics) above. The two functions name the precedence rule explicitly.
 * @param existing - The existing variant entry, if any. Existing fields take precedence on conflicts.
 * @param delta - The binding-only delta whose fields fill any gaps the existing entry doesn't declare.
 * @returns The merged stored entry. Always non-empty (delta contributes at least the keys the existing didn't have).
 */
export function mergeVariantBinding(existing: StoredChannel | undefined, delta: ChannelDelta): StoredChannel {

  const merged: Record<string, unknown> = { ...(delta as Record<string, unknown>) };

  if(existing) {

    Object.assign(merged, existing as Record<string, unknown>);
  }

  return merged;
}

/**
 * Intersects a binding delta with a criterion delta by key, returning a new binding-only delta containing fields that appear in BOTH and using values from
 * the primary delta. Used by the URL-inferred branch of the per-field write router: when a user submits a form with no pre-selected variant but a URL that
 * implies a sibling, the producer must avoid treating unset form fields as explicit clears against the inferred variant's predefined defaults. Restricting
 * the variant-relative delta to fields the user actually changed (relative to the canonical) prevents that silent destruction of tuning data.
 *
 * Pure function - operates on two deltas independently of any storage state. Generic over the criterion: any binding field present on `criterion` makes
 * `primary`'s value for that field eligible to land on the result.
 * @param primary - The delta whose values populate the result.
 * @param criterion - The delta whose key set restricts which fields propagate.
 * @returns A new binding-only delta with primary's values for keys present in both, restricted to CHANNEL_BINDING_KEYS.
 */
export function intersectBindingDeltas(primary: ChannelDelta, criterion: ChannelDelta): ChannelDelta {

  const restricted: Record<string, unknown> = {};

  for(const field of CHANNEL_BINDING_KEYS) {

    if((field in criterion) && (field in primary)) {

      restricted[field] = (primary as Record<string, unknown>)[field];
    }
  }

  return restricted;
}

/**
 * Given a canonical key and a binding, returns the sibling variant key whose effective URL extracts to the same domain and whose effective binding reads the same
 * service. Returns undefined when no sibling matches - that is the legitimate "Custom URL" case where the user genuinely has a non-predefined URL, and an override
 * whose profile puts it on a service of its own is one, whatever domain its URL shares with a sibling.
 *
 * Used by both the producer (the save in routes/config/channels/endpoints/crud.ts) and the storage normalizer (normalizeChannelDeltas) to enforce
 * the rule that a canonical override's binding fields must not duplicate a sibling variant's service. When a sibling matches, the user's intent is "default this
 * channel to the sibling's service" - architecturally expressed via channelSources, not via overriding the canonical URL. Both call sites share this single
 * helper so the inference rule lives in exactly one place.
 *
 * Reads no channel store. Reads the channel's catalog variants and walks its user-stored siblings, sorts by key for determinism (multiple variants with the same
 * domain pick the alphabetically-first one), and returns the first match. The effective URL and profile are the user-stored values when they are strings; a null or
 * absent stored value falls back to the predefined variant's.
 * @param canonicalKey - The canonical channel key whose siblings should be searched.
 * @param submittedUrl - The URL being matched. Empty/undefined returns undefined.
 * @param channels - The stored channels map snapshot for finding user-defined sibling variants.
 * @param submittedProfile - The profile submitted beside the URL, which decides its service when a user domain maps it to one.
 * @returns The matching variant key, or undefined when no sibling on the same domain reads the same service.
 */
export function inferTargetVariant(canonicalKey: string, submittedUrl: string | null | undefined, channels: StoredChannelMap,
  submittedProfile: string | null | undefined): string | undefined {

  if((submittedUrl === undefined) || (submittedUrl === null) || (submittedUrl === "")) {

    return undefined;
  }

  const userDomain = extractDomain(submittedUrl);

  // Enumerate sibling variant keys: predefined variants and user-stored variants whose canonicalKey points at this canonical. Excludes the canonical itself.
  // Dedupe via Set since a key may appear in both maps (user override of a predefined variant).
  const siblingKeys = new Set<string>(getCatalogVariantKeys(canonicalKey));

  for(const [ storedKey, storedChannel ] of Object.entries(channels)) {

    if((storedKey !== canonicalKey) && ((storedChannel as Channel).canonicalKey === canonicalKey)) {

      siblingKeys.add(storedKey);
    }
  }

  // Sort for deterministic pick when multiple siblings share a domain.
  const sortedKeys = Array.from(siblingKeys).toSorted();

  for(const siblingKey of sortedKeys) {

    // Effective URL: user override (when string-valued) takes precedence over the predefined variant's URL. A null delta value clears the field, falling back
    // to the predefined; an absent field inherits, also falling back. Both collapse to "use the predefined URL."
    const stored = channels[siblingKey];
    const predefined = ownEntry(PREDEFINED_CHANNELS, siblingKey);
    const storedUrl = stored ? (stored as ChannelDelta).url : undefined;
    const effectiveUrl = (typeof storedUrl === "string") ? storedUrl : predefined?.url;

    if(!effectiveUrl) {

      continue;
    }

    const storedProfile = stored ? (stored as ChannelDelta).profile : undefined;
    const effectiveProfile = (typeof storedProfile === "string") ? storedProfile : predefined?.profile;

    if((extractDomain(effectiveUrl) === userDomain) &&
      isSameService({ profile: submittedProfile ?? undefined, url: submittedUrl }, { profile: effectiveProfile, url: effectiveUrl })) {

      return siblingKey;
    }
  }

  return undefined;
}

/**
 * Detects whether any canonical override in the stored map carries binding whose URL extracts to a sibling variant's domain and reads its service. Used by
 * initializeUserChannels to conditionally trigger a one-shot startup heal pass via mutateChannels - the normalizer does the actual work, this probe just decides whether
 * the trigger is needed so unaffected users incur no boot-time write.
 *
 * Cheap walk: classify, check stored URL, call inferTargetVariant. Returns on the first match - we only need to know whether at least one entry needs healing.
 * @param channels - The stored channels map snapshot to probe.
 * @returns True when at least one canonical override would be redirected by the normalizer.
 */
function hasCanonicalBindingOverlap(channels: StoredChannelMap): boolean {

  for(const [ key, stored ] of Object.entries(channels)) {

    const classification = classifyEntry(key, stored);

    if(classification.kind !== "canonical") {

      continue;
    }

    const url = (stored as ChannelDelta).url;

    if(typeof url !== "string") {

      continue;
    }

    if(inferTargetVariant(key, url, channels, (stored as ChannelDelta).profile)) {

      return true;
    }
  }

  return false;
}

/**
 * Normalizes the stored channels map to its minimal delta form. Each entry is classified, diffed against its applicable base, and any no-op fields are
 * stripped. Standalone user channels have no base, so nulls are stripped but everything else is preserved. Mutates the data in place so the caller's reference
 * (the file store framework's data envelope) reflects normalized state on return - matching the migration `apply` convention so the same shape is used wherever
 * the framework runs writes.
 *
 * The flow is uniform across kinds:
 *
 * - Canonical (predefined with user override): base is the predefined channel. Before delta minimization, any binding fields whose URL extracts to a sibling
 *   variant's domain and reads its service are healed by routing them to the matching variant entry and naming it first in channelSources - the same per-field routing
 *   the producer (the save in routes/config/channels/endpoints/crud.ts) performs at write time. This makes the rule "canonical overrides only carry canonical-service
 *   binding" structurally self-healing for any data path that misses the producer (legacy data, hand-edited files, future producers).
 * - Variant: base is the resolved canonical layered with the predefined variant's service fields (the view the user sees in the form/table, so the delta
 *   records only what differs from that).
 * - Standalone: no base, null values are stripped as a storage convention.
 *
 * Entries whose normalized delta is empty collapse to nothing and get dropped - a redundant override carries no information, and resolution falls through to
 * the default.
 *
 * The heal moves the canonical's binding, so the channel's sources change their naming, and the write calls carry with each channel it moves once the canonical's
 * entry and the sibling's binding are written, before the sibling is named first, so the choice the write found is carried into the naming the heal gives and the
 * sibling is named in it. Called with no carry, the heal moves no name.
 * @param data - The full channels file data envelope. Channels and channelSources are both mutated in place.
 * @param carry - Called with each channel the heal moves, before its sibling is named first.
 */
function normalizeChannelDeltas(data: ChannelsFileData, carry?: (canonicalKey: string) => void): void {

  const resolvedCanonicals = buildResolvedCanonicals(data.channels);

  // Snapshot keys before iteration: the canonical-binding heal may write new variant entries to data.channels (heal-created variants when the matched sibling
  // had no prior user override), and we don't want to re-process those in this pass. Heal-created entries are written in already-minimal delta shape, so
  // skipping them is correct.
  const initialKeys = Object.keys(data.channels);

  for(const key of initialKeys) {

    const stored = data.channels[key];

    if(!stored) {

      continue;
    }

    // Step 1: enforce the expected stored shape via filterToDeltaSurface. Strips orphan fields (non-delta-eligible identity, non-delta-eligible binding,
    // identity-on-variants) before any diff computation. When fields are stripped, log a warning so operators see when their data is being cleaned. The shape
    // rule is the same regardless of classification kind - distinguished by canonicalKey through filterToDeltaSurface internally.
    const { filtered: shapeFiltered, stripped } = filterToDeltaSurface(key, stored);

    if(stripped.length > 0) {

      const isVariant = classifyEntry(key, stored).kind === "variant";

      LOG.warn("Channel '%s' (%s-shaped) carried fields outside the delta surface: [%s]. Stripped during normalization.",
        key, isVariant ? "variant" : "canonical", stripped.join(", "));
    }

    // Step 2: classification-driven delta minimization against the appropriate base.
    const classification = classifyEntry(key, shapeFiltered);

    if(classification.kind === "canonical") {

      // Step 2a: canonical-binding overlap heal. When the canonical override carries binding whose URL extracts to a sibling variant's domain and reads its service, the
      // user's intent is "default this channel to the sibling's service" - architecturally expressed via channelSources, not via overriding the canonical URL.
      // Strip the binding fields from the canonical, propagate any binding that diverges from the matching variant's predefined defaults to the variant
      // entry via mergeVariantBinding (preserve-existing semantics: the variant's prior user customization wins on field conflicts), and record the
      // redirect. Distinct from the producer's replaceVariantBinding semantic - the heal is healing legacy data, not recording a new explicit user intent.
      const canonicalDelta = shapeFiltered as ChannelDelta;
      const targetVariantKey = inferTargetVariant(key, canonicalDelta.url, data.channels, canonicalDelta.profile);

      if(targetVariantKey) {

        const targetPredefinedVariant = ownEntry(PREDEFINED_CHANNELS, targetVariantKey);

        // For predefined siblings, diff the canonical's binding against the predefined variant's binding so only divergent fields land on the variant entry.
        // For user-only siblings (no predefined entry), the matched variant already has its own binding from when the user created it; the canonical's
        // binding simply represents redundant duplication and is dropped without modifying the variant entry.
        if(targetPredefinedVariant) {

          const bindingOnly = pickBindingFields(canonicalDelta);
          const variantDelta = normalizeEntryAgainstBase(bindingOnly, targetPredefinedVariant);

          if(variantDelta) {

            data.channels[targetVariantKey] = mergeVariantBinding(data.channels[targetVariantKey], variantDelta);
          }
        }

        // Continue normalization with the binding-stripped canonical delta. If only identity remains and matches the predefined canonical, the entry collapses.
        const identityOnly = pickIdentityFields(canonicalDelta);
        const normalizedIdentity = normalizeEntryAgainstBase(identityOnly, classification.predefined);

        if(normalizedIdentity) {

          data.channels[key] = normalizedIdentity;
        } else {

          Reflect.deleteProperty(data.channels, key);
        }

        carry?.(key);
        promoteSource(data, key, targetVariantKey);

        LOG.info("Resolved canonical-binding overlap for '%s'; redirected default service to variant '%s'.", key, targetVariantKey);

        continue;
      }

      const normalized = normalizeEntryAgainstBase(shapeFiltered, classification.predefined);

      if(normalized) {

        data.channels[key] = normalized;
      } else {

        Reflect.deleteProperty(data.channels, key);
      }

      continue;
    }

    if(classification.kind === "standalone") {

      data.channels[key] = stripNulls(shapeFiltered);

      continue;
    }

    // Variant. The normalization base is identity-from-canonical layered with the predefined variant's binding (if any) - the same shape the user sees in the
    // form/table, so the delta records only what differs from that. This matches the inheritance shape used by resolveVariant: identity from
    // canonical, binding from variant. Without the pickIdentity strip, the canonical service's binding would leak into the normalization base and stored
    // overrides matching the canonical's binding would be incorrectly stripped as no-ops. A dangling canonical falls back to standalone-style normalization so
    // the user does not silently lose data.
    const canonical = ownEntry(resolvedCanonicals, classification.canonicalKey);

    if(!canonical) {

      data.channels[key] = stripNulls(shapeFiltered);

      continue;
    }

    const identityBase = pickIdentity(canonical) as ResolvedChannel;
    // Mirror the resolveVariant chain: predefined-variant overlay applies binding fields only. The base computed here is what a stored variant entry should
    // be diffed against - using a category-aware overlay keeps normalization symmetric with resolution.
    const base = classification.predefined ? overlayVariantBinding(identityBase, classification.predefined) : identityBase;
    const normalized = normalizeEntryAgainstBase(shapeFiltered, base);

    if(normalized) {

      data.channels[key] = normalized;
    } else {

      Reflect.deleteProperty(data.channels, key);
    }
  }
}

/**
 * Prepares channels data for writing to disk. This is a pure function of the passed envelope: channels, schemaVersion, migrationsApplied, channelSources,
 * and tagRegistry are all sourced from `data`, never from module-state caches. The framework guarantees `data` is the source of truth at write time, so reading
 * module state here would be a side channel that breaks correctness when the boot persist runs before module state is populated. Delta normalization is handled
 * by mutateChannels() before the data reaches this hook.
 * @param data - The compound channels data with already-normalized channels.
 * @returns The serializable output with channels and current metadata.
 */
function prepareChannelsForWrite(data: ChannelsFileData): unknown {

  // Pure function of data. The framework guarantees data is the source of truth at write time - channelSources and tagRegistry come from data, never from
  // module state. Module-state caches in services.ts and userChannels.ts are downstream of this writer (hydrated post-mutate from the same data), so reading
  // them here would be a side channel that breaks correctness when the boot persist runs before module state is populated.
  const output: Record<string, unknown> = { schemaVersion: data.schemaVersion, ...data.channels };

  if(data.migrationsApplied.length > 0) {

    output["migrationsApplied"] = data.migrationsApplied;
  }

  if(Object.keys(data.channelSources).length > 0) {

    output["channelSources"] = data.channelSources;
  }

  if((data.tagRegistry.tags.length > 0) || (data.tagRegistry.deletedTags.length > 0)) {

    output["tagRegistry"] = data.tagRegistry;
  }

  return output;
}

/* Declarative schema migrations. The file store framework runs these in order from the file's stored schemaVersion up to CURRENT_CHANNELS_SCHEMA_VERSION,
 * stamping the new version and recording the description in migrationsApplied after each application. Apply functions mutate the data in place. Any new
 * migration is a single entry below; the framework wires the rest.
 */
const channelsMigrations: Record<number, Migration<ChannelsFileData>> = {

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
 * Pre-write integrity validator for the channels store. It flags identity-field loss: a stored channel's identity field went from set to undefined without
 * canonical fallback, which catches code that accidentally drops user-authored channel data while normalizing or transforming entries.
 *
 * The check is log-only - each issue surfaces as a warning without blocking the write. It reads channel entries alone: the selection map and the tag registry
 * lists empty through ordinary keyed edits (reverting the last service selection, deleting or restoring the last tag), and no writer clears them wholesale, so an
 * emptied collection says nothing suspicious about the mutation that emptied it.
 * @param prev - Pre-mutation snapshot of the file data.
 * @param next - Post-mutation, post-normalize file data.
 * @returns Issues found, or empty array.
 */
function validateChannelsIntegrity(prev: ChannelsFileData, next: ChannelsFileData): ValidationIssue[] {

  return detectIdentityFieldLoss(prev.channels, next.channels).map((loss): ValidationIssue => ({

    category: "identity-field-loss",
    description: loss + " would be silently cleared without canonical fallback",
    severity: "warning"
  }));
}

// Transactional store instance for channels.json.
const channelsStore = createFileStore<ChannelsFileData>({

  beforeWrite: prepareChannelsForWrite,
  currentSchemaVersion: CURRENT_CHANNELS_SCHEMA_VERSION,
  defaultValue: (): ChannelsFileData => ({

    channelSources: {},
    channels: {},
    legacySelections: {},
    migrationsApplied: [],
    schemaVersion: CURRENT_CHANNELS_SCHEMA_VERSION,
    tagRegistry: { deletedTags: [], tags: [] }
  }),
  getSchemaVersion: (data: ChannelsFileData): number => data.schemaVersion,
  label: "channels",
  migrations: channelsMigrations,
  parse: parseChannelsFile,
  path: getChannelsFilePath,
  recordMigration: (data: ChannelsFileData, description: string): void => { data.migrationsApplied.push(description); },
  setSchemaVersion: (data: ChannelsFileData, version: number): void => { data.schemaVersion = version; },
  validate: validateChannelsIntegrity
});

/**
 * Reads the current channels from disk without acquiring the serialization lock. Returns the parsed channels with metadata and parse status. Use this for
 * read-only access and startup initialization. For modifications, use mutateChannels() instead.
 * @returns The loaded channels with parse status, service selections, and tag registry.
 */
export async function readChannels(): Promise<UserChannelsLoadResult> {

  const result = await channelsStore.read();

  return {

    channelSources: result.data.channelSources,
    channels: result.data.channels,
    parseError: result.parseError,
    parseErrorMessage: result.parseErrorMessage,
    tagRegistry: result.data.tagRegistry
  };
}

/**
 * Pre-write integrity guard. Compares the channels map captured immediately after parse against the channels map about to be written, and reports identity
 * fields that have been silently dropped without a canonical fallback.
 *
 * Allowed transitions for any identity field:
 *   - value -> same value  (no change)
 *   - value -> different value (legitimate update)
 *   - value -> null (explicit clear; null is the codebase-wide "clear this field" signal)
 *   - field absent -> any value (new data)
 *
 * Forbidden transition (what this guard catches):
 *   - value -> undefined / missing  WHERE the canonical (for variants and predefined-overrides) does not provide the same value
 *
 * Variant inheritance is honored: stripping a stored field that matches the canonical's value is delta minimization, not data loss, and is allowed. The check
 * is non-blocking: it surfaces suspicious patterns for operator review without aborting legitimate code paths.
 * @param before - The channels map captured immediately after parse, before the caller's mutation ran.
 * @param after - The channels map after the caller's mutation and delta normalization.
 * @returns A list of "key.field" strings naming each detected silent drop. Empty list means no losses.
 */
function detectIdentityFieldLoss(before: StoredChannelMap, after: StoredChannelMap): string[] {

  const losses: string[] = [];

  for(const [ key, beforeEntry ] of Object.entries(before)) {

    const afterEntry = ownEntry(after, key);

    // Whole entry removed - this is intentional deletion (removeUserChannel, clearSourceOverrides), not a silent drop.
    if(!afterEntry) {

      continue;
    }

    // Determine the canonical fallback. For variants the canonicalKey field points at it; for overrides of predefined channels the entry's key is the
    // canonical. For standalones (no predefined match, no canonicalKey) there is no fallback - any drop is a loss.
    const canonicalKey = (afterEntry as Channel).canonicalKey ?? key;
    const canonical = ownEntry(PREDEFINED_CHANNELS, canonicalKey);

    for(const field of CHANNEL_IDENTITY_KEYS) {

      const beforeValue = (beforeEntry as Record<string, unknown>)[field];
      const afterValue = (afterEntry as Record<string, unknown>)[field];

      // Field was not set before - any post state is fine.
      if((beforeValue === undefined) || (beforeValue === null)) {

        continue;
      }

      // Field is still present after (with any value, including null which means explicit clear) - allowed.
      if(afterValue !== undefined) {

        continue;
      }

      // Field went value -> undefined. Check whether the canonical provides the same value, in which case this is variant inheritance / delta minimization
      // and not data loss. Array-valued fields (notably tags) are compared structurally via isDeepStrictEqual since reference equality would always fail
      // across freshly-deserialized arrays.
      const canonicalValue = canonical ? (canonical as unknown as Record<string, unknown>)[field] : undefined;

      if(canonicalValue !== undefined) {

        const sameValue = (Array.isArray(beforeValue) && Array.isArray(canonicalValue)) ?
          isDeepStrictEqual(beforeValue, canonicalValue) :
          (beforeValue === canonicalValue);

        if(sameValue) {

          continue;
        }
      }

      losses.push(key + "." + field);
    }
  }

  return losses;
}

/**
 * Serialized read-modify-write operation on channels.json. The mutation function receives the full file data (channels + channelSources + tagRegistry +
 * framework metadata) and modifies it in place, replacing each stored entry or choice it changes with a fresh one: a write that edits a stored entry or choice
 * in place is refused before anything is written, because the store's own passes read an entry or a choice the write left standing as one it did not touch.
 * The maps, the envelope and the tag registry are edited in place. The store handles atomicity, serialization, corruption guard, backup, schema migrations,
 * and pre-write integrity validation. Delta normalization is applied to data.channels after the caller's mutation and before the file write so that the
 * normalized result is available for the post-write cache hydration. Every write then keeps the switch names of each channel whose sources it moved meaning the
 * sources the person set, and switches a predefined channel's original back on when the write took away every source that was on, so no caller translates a
 * stored choice.
 *
 * After a successful write, the in-memory caches that mirror persisted state (loadedUserChannels, loadedTagRegistry, services.ts channelSources Map,
 * runtime service groups) are hydrated from the just-written normalized data. This is the single direction caches flow: data is the source of truth, caches
 * are derived. Callers must never poke caches directly and rely on a later save to pick up the change - all mutations go through this function.
 * @param fn - Mutation function. Receives the full file data. Modify the maps in place and replace each entry or choice it changes; return value is ignored.
 * @throws FileStoreParseError if channels.json contains invalid JSON and the .bak rotation is also unparseable.
 * @throws Error naming the channel's key if the function edited a stored entry or choice in place, with nothing written.
 */
export async function mutateChannels(fn: (data: ChannelsFileData) => void): Promise<void> {

  await writeChannels(fn);
}

/**
 * Runs mutateChannels and answers the record of what the write changed, read after the normalizer, the settle of the moved channels' names and the prune, so the
 * record holds what the file holds.
 * @param fn - Mutation function, as mutateChannels takes it.
 * @returns The record of the write, empty for a write that changed nothing.
 * @throws FileStoreParseError if channels.json contains invalid JSON and the .bak rotation is also unparseable.
 */
export async function mutateChannelsRecorded(fn: (data: ChannelsFileData) => void): Promise<ChannelsWriteRecord> {

  let record = UNCHANGED_RECORD;

  await writeChannels(fn, { recorder: (before) => (after): void => {

    record = recordChannelsWrite(before, after);
  } });

  return record;
}

/**
 * Puts back what a recorded write changed, in one write, by the rules of each kind of entry: an entry of channels the write removed returns only while its key is
 * free, and one removed along with a channel, a variant naming it or its choice, only with that channel's own entry; a field returns to an entry only while the
 * entry stands, a catalog key's entry always standing; a choice returns merged over the choice its channel holds while the channel is held; a tags value returns
 * less any name the vocabulary no longer holds; and a registry name returns unless a tag of that name stands. Each field the write added goes, a channel's
 * entry left empty is dropped, and a choice left empty goes with the prune. A record keeps each changed field as it stood before its write, so the record's choices
 * are in the naming the recorded write found, and each is merged once the entries put back have given its channel's sources that naming again. The write switches
 * no original back on, because it puts a channel back as it stood.
 * @param record - The record, as the write that made it answered it.
 * @returns What went back and what was passed over.
 * @throws FileStoreParseError if channels.json contains invalid JSON and the .bak rotation is also unparseable.
 */
export async function restoreChannelsWrite(record: ChannelsWriteRecord): Promise<ChannelsRestore> {

  let restore: ChannelsRestore = { choices: [], entries: [], fields: [], passedOver: 0, registry: false, restored: 0, whole: false };

  await writeChannels((data) => {

    restore = putBackChannelsWrite(data, record);
  }, { restore: true });

  return restore;
}

// How a write behind mutateChannels, mutateChannelsRecorded and restoreChannelsWrite runs beside the caller's function.
interface ChannelsWriteOptions {

  // Handed the store's snapshot of the data as read, before the caller's change, which it reads and never edits, it answers what to run on the data as
  // written, after the normalizer, the settle and the prune.
  readonly recorder?: (before: ChannelsFileData) => (after: ChannelsFileData) => void;

  // Whether the write puts back a record, whose choices hold the naming they go back to, so the settle switches no original back on.
  readonly restore?: boolean;
}

/* What a write of the channels file found, kept for that write alone: made before the caller's function, read by the walk of what the function touched, the heal's
 * carry and the settle, and dropped when the write returns or throws, so nothing of it outlives the write, and a boot, a restart, a failed write and a profile or
 * service list change have nothing of it to invalidate. The choices map and each stored choice are kept by reference, because every writer assigns a fresh choice,
 * so a choice the draft holds as found is one no writer touched, in the naming the write found. The stored map is a shallow copy, because every writer that changes
 * an entry assigns a fresh one, so the copy's entries hold the bindings the write found. refuseEditsInPlace refuses a write whose function edits a found entry
 * or choice in place.
 */
interface FoundChannels {

  // The stored map as found.
  readonly channels: StoredChannelMap;

  // Each stored choice as found, by canonical key.
  readonly choices: Readonly<Record<string, ChannelSourceChoice>>;

  // The choices map as found.
  readonly map: Record<string, ChannelSourceChoice>;

  // A channel's sources as found, composed from the copy.
  readonly sources: (canonicalKey: string) => SourceEntry[];
}

// Reads what a write finds, before the caller's function. The copy's own variants are indexed on the first composition, so a write that moves no channel holding a
// choice walks the copy no further.
function readFoundChannels(data: ChannelsFileData): FoundChannels {

  const channels = { ...data.channels };
  let variants: ReadonlyMap<string, readonly string[]> | undefined;

  return {

    channels,
    choices: { ...data.channelSources },
    map: data.channelSources,
    sources: (canonicalKey: string): SourceEntry[] => {

      variants ??= indexStoredVariants(channels);

      return composeStoredSources(channels, canonicalKey, variants);
    }
  };
}

// A channel's choice when the draft still holds it as the write found it, in the naming the write found, or undefined for a choice a writer assigned or a map a
// writer replaced, each already in the naming the write leaves.
function readCarriedChoice(data: ChannelsFileData, found: FoundChannels, canonicalKey: string): ChannelSourceChoice | undefined {

  const choice = ownEntry(data.channelSources, canonicalKey);

  return ((data.channelSources === found.map) && (choice !== undefined) && (choice === ownEntry(found.choices, canonicalKey))) ? choice : undefined;
}

// The channels a caller's function touched: each channel at whose own key, or at a key whose canonical it is, the map the function leaves holds another entry than
// the write found, compared by reference over every key the copy or the map holds, the canonical read as each side holds the key. The map is read as the function
// leaves it, so a map it replaced is the one walked.
function readTouchedChannels(found: StoredChannelMap, channels: StoredChannelMap): Set<string> {

  const touched = new Set<string>();

  const compare = (key: string): void => {

    const was = ownEntry(found, key);
    const now = ownEntry(channels, key);

    if(was === now) {

      return;
    }

    for(const stored of [ was, now ]) {

      if(stored) {

        touched.add(storedCanonicalOf(key, stored));
      }
    }
  };

  for(const key of Object.keys(found)) {

    compare(key);
  }

  for(const key of Object.keys(channels)) {

    if(!Object.hasOwn(found, key)) {

      compare(key);
    }
  }

  return touched;
}

// Whether a source a write found on a channel has ended in the draft: the draft's map no longer holds its key as a source of the channel, the key absent or its
// canonical another channel, or the key no longer reads as custom. A copy folded into a catalog variant has not ended, since the map still holds it as the channel's.
function hasSourceEnded(channels: StoredChannelMap, canonicalKey: string, source: SourceEntry, now: readonly SourceEntry[]): boolean {

  const stored = ownEntry(channels, source.key);

  return !stored || (storedCanonicalOf(source.key, stored) !== canonicalKey) || (source.custom && !holdsCustomSource(now, canonicalKey));
}

/**
 * Switches a predefined channel's original back on when a write took away every source that was on: a source of the person's own that was on as found has
 * ended, nothing is on in the draft, and no source that was on as found stands switched off in the draft, each found source read through the carry's name
 * function. A source that ended stands off nowhere, so a write that ends the last source of the person's own brings the original back, while one that also
 * switches off the original or another source that was on keeps each as the person set it, and a write that ends no source of the person's own never reaches
 * the original.
 * @param data - The channels file data, mutated in place.
 * @param canonicalKey - The canonical channel key.
 * @param reading - The write's reading of the channel.
 * @param reading.carry - The name each found name carries to.
 * @param reading.found - The channel's sources as the write found them.
 * @param reading.foundChoice - The channel's choice as the write found it.
 * @param reading.now - The channel's sources as the write leaves them.
 */
function restoreOriginalSource(data: ChannelsFileData, canonicalKey: string, { carry, found, foundChoice, now }: {
  readonly carry: (sourceKey: string) => string | undefined; readonly found: readonly SourceEntry[]; readonly foundChoice: Readonly<ChannelSourceChoice>;
  readonly now: readonly SourceEntry[]; }): void {

  if(!isPredefinedChannel(canonicalKey)) {

    return;
  }

  const choice = ownEntry(data.channelSources, canonicalKey);
  const onAsFound = readEligibleSources(found, foundChoice);
  const off = new Set(choice?.off);
  const stillOff = (source: SourceEntry): boolean => {

    const name = carry(source.key);

    return (name !== undefined) && off.has(name);
  };

  if(!onAsFound.some((source) => isRemovableSource(canonicalKey, source) && hasSourceEnded(data.channels, canonicalKey, source, now)) ||
    (readEligibleSources(now, choice).length > 0) || onAsFound.some(stillOff)) {

    return;
  }

  const original = holdsCustomSource(now, canonicalKey) ? canonicalKey + PREDEFINED_SUFFIX : canonicalKey;

  mapStoredChoice(data, canonicalKey, (stored) => mapChoiceSources({ ...stored,
    ...(stored.off ? { off: stored.off.filter((sourceKey) => sourceKey !== original) } : {}) }));
}

/**
 * Keeps the switch names of every channel a write touched meaning the sources the person set, once the normalizer has written the draft. Each touched channel
 * that held a choice as found and is held has its sources composed as found and as the draft leaves them, and one whose naming moved has its choice carried, when
 * the draft holds it as found, or kept to the names of the sources left, when a writer assigned it in that naming, and the original switched back on where the
 * write took away every source that was on. A choices map the write replaced names its own sources and stands as written.
 * @param data - The channels file data, mutated in place.
 * @param found - What the write found.
 * @param touched - The channels the write touched.
 * @param restore - Whether the write puts back a record, which switches no original back on.
 */
function settleTouchedChoices(data: ChannelsFileData, found: FoundChannels, touched: ReadonlySet<string>, restore: boolean): void {

  if(data.channelSources !== found.map) {

    return;
  }

  let variants: ReadonlyMap<string, readonly string[]> | undefined;

  for(const canonicalKey of touched) {

    const foundChoice = ownEntry(found.choices, canonicalKey);

    if(!foundChoice || !isHeldChannel(canonicalKey, data.channels)) {

      continue;
    }

    const was = found.sources(canonicalKey);

    variants ??= indexStoredVariants(data.channels);

    const now = composeStoredSources(data.channels, canonicalKey, variants);

    if(isSameNaming(was, now)) {

      continue;
    }

    const carry = readNameCarry(canonicalKey, was, now);
    const left = new Set(now.map((source) => source.key));
    const keepLeft = (sourceKey: string): string | undefined => (left.has(sourceKey) ? sourceKey : undefined);

    // A choice the draft holds as found is in the naming the write found, so its names carry, and one a writer assigned is in the naming the write leaves, so it
    // keeps the names of the sources left.
    mapStoredChoice(data, canonicalKey, (choice) => mapChoiceSources(choice, (readCarriedChoice(data, found, canonicalKey) === undefined) ? keepLeft : carry));

    if(!restore) {

      restoreOriginalSource(data, canonicalKey, { carry, found: was, foundChoice, now });
    }
  }
}

/* Refuses a write whose function edited in place a stored entry or a stored choice it left standing, before the store's own passes read the draft, so the
 * refusal throws before the store writes and the file, its backup and the caches stand as they were. Each entry and each choice the draft still holds as the
 * object the write found is compared with its copy in the store's snapshot, taken before the function ran, and the first that differs throws, naming its key.
 * The maps themselves, the envelope and the tag registry are edited in place by design and are not compared.
 */
function refuseEditsInPlace(found: FoundChannels, snapshot: ChannelsFileData, data: ChannelsFileData): void {

  // Each map's stored values as the write found them, as the draft holds them and as the snapshot copied them, under the name a refusal gives its values.
  const maps: readonly (readonly [ string, Readonly<Record<string, object>>, Readonly<Record<string, object>>, Readonly<Record<string, object>> ])[] = [
    [ "entry", found.channels, data.channels, snapshot.channels ], [ "choice", found.choices, data.channelSources, snapshot.channelSources ] ];

  for(const [ kind, asFound, draft, before ] of maps) {

    for(const key of Object.keys(asFound)) {

      const value = ownEntry(asFound, key);

      if((value !== undefined) && (ownEntry(draft, key) === value) && !isDeepStrictEqual(value, ownEntry(before, key))) {

        throw new Error("The channels write changed the stored " + kind + " of " + key + " in place. A write replaces a stored entry or choice and never edits " +
          "one in place.");
      }
    }
  }
}

// The channels write's observer, injected by the composition root (app.ts) through setChannelsWriteObserver(), as the configuration write's is, so this module
// stays free of what its consumers do with a write. Null until wired.
let channelsWriteObserver: Nullable<() => void> = null;

/**
 * Registers the observer invoked once a write of channels.json has landed: every write behind mutateChannels, mutateChannelsRecorded and restoreChannelsWrite
 * calls it once, after the caches that mirror the file and the service groups hold what the write left, so a consumer reads the channels through their
 * accessors. A write that rejects calls it never. The contract is fire-and-forget: a synchronous throw is contained and logged, so it cannot fail the write.
 * @param observer - Function to call after each write.
 */
export function setChannelsWriteObserver(observer: () => void): void {

  channelsWriteObserver = observer;
}

// The write behind mutateChannels, mutateChannelsRecorded and restoreChannelsWrite.
async function writeChannels(fn: (data: ChannelsFileData) => void, { recorder, restore = false }: ChannelsWriteOptions = {}): Promise<void> {

  // Captured from inside the callback so the post-write cache hydration sees the same normalized data the framework wrote to disk. Captured before the await
  // returns, but the assignments below only run if the store mutation (including atomic file write) completed without error.
  let writtenData: ChannelsFileData | undefined;

  await channelsStore.mutate((data: ChannelsFileData, snapshot) => {

    // The store takes its snapshot only for a validator it is configured with, so a store with none hands null, and the write throws rather than skip its check.
    if(snapshot === null) {

      throw new Error("The channel store's check of a write reads the snapshot the store takes for its validator, and the store handed the write none.");
    }

    const recorded = recorder?.(snapshot);
    const found = readFoundChannels(data);

    fn(data);
    refuseEditsInPlace(found, snapshot, data);

    // What the function touched is read before the normalizer, which assigns every stored entry afresh.
    const touched = readTouchedChannels(found.channels, data.channels);

    // Normalize channel deltas before the beforeWrite hook serializes the data. This ensures the in-memory cache and the on-disk representation are
    // identical. The normalizer mutates data in place (channels and channelSources both - the canonical-binding overlap heal touches both), matching the
    // migration `apply` convention so all in-place writes share one shape. Each channel the heal moves is touched, and a choice it finds as the write found it is
    // carried into the naming the heal gives before the heal names the sibling first.
    normalizeChannelDeltas(data, (canonicalKey) => {

      touched.add(canonicalKey);

      if(readCarriedChoice(data, found, canonicalKey)) {

        mapStoredChoice(data, canonicalKey, (choice) => mapChoiceSources(choice, readNameCarry(canonicalKey, found.sources(canonicalKey),
          readStoredSources(data.channels, canonicalKey))));
      }
    });

    settleTouchedChoices(data, found, touched, restore);

    // A channel a write removed takes its choices with it, so a channel recreated under the key starts with none, and a choice holding nothing is no choice.
    for(const [ key, choice ] of Object.entries(data.channelSources)) {

      if(!isHeldChannel(key, data.channels) || !pruneChoice(choice, choiceNames(choice))) {

        Reflect.deleteProperty(data.channelSources, key);
      }
    }

    recorded?.(data);
    writtenData = data;
  });

  // Side effects after successful write. The store framework guarantees writtenData reflects exactly what was persisted.
  if(writtenData) {

    loadedUserChannels = { ...writtenData.channels };
    loadedTagRegistry = writtenData.tagRegistry;
    setChannelSources(writtenData.channelSources);
  }

  buildServiceGroups(getMergedChannelMap());

  userChannelsParseError = false;
  userChannelsParseErrorMessage = undefined;

  tellObserver("channels write", channelsWriteObserver);
}

/* An Undo puts back what one write changed, from a record of that write the store answers. The record is read after the normalizer and the prune, so it holds
 * what the file holds: a choice the prune took with a removed channel is in it, and a field the normalizer dropped as equal to the catalog's is not. It names
 * each entry of channels and of channelSources whose stored value moved, by the fields that moved with the value each held and the fields the write added, and
 * each name the write added to or removed from a list of the tag registry. The record holds no copy of what stood unchanged, so putting it back changes only
 * what the undone write changed, over whatever a later write left.
 */

/**
 * What one write changed of one stored entry, a channel's or a choice's: whether the write removed it whole, the value each field held that the write moved, a
 * null among them, and the fields the write added.
 */
export interface EntryChange {

  readonly added: readonly string[];
  readonly fields: Readonly<Record<string, unknown>>;
  readonly removed: boolean;
}

/**
 * What one write changed of a list of names, a list of the tag registry or the disabled predefined list: the names it added and the names it removed.
 */
export interface ListChange {

  readonly added: readonly string[];
  readonly removed: readonly string[];
}

/**
 * The record of what one write of the channels file changed: each key of channels and of channelSources whose stored value moved, and each list of the tag
 * registry. A catalog key's removed entry is recorded as the fields it held, since that key always stands. A field is compared by value and an array by its
 * members.
 */
export interface ChannelsWriteRecord {

  readonly channelSources: Readonly<Record<string, EntryChange>>;
  readonly channels: Readonly<Record<string, EntryChange>>;
  readonly tagRegistry: Readonly<Record<keyof TagRegistry, ListChange>>;
}

/**
 * What a restore put back. Each entry of the record, a channel's, a choice's or a registry name, either went back or was passed over.
 */
export interface ChannelsRestore {

  // The keys whose choice went back.
  readonly choices: readonly string[];

  // The keys of the channels entries that went back, whole or by their fields.
  readonly entries: readonly string[];

  // The name of each field that went back to a channels entry, every field of an entry that went back whole among them.
  readonly fields: readonly string[];

  // How many of the record's entries were passed over.
  readonly passedOver: number;

  // Whether a registry name went back.
  readonly registry: boolean;

  // How many of the record's entries went back.
  readonly restored: number;

  // Whether an entry of channels went back whole.
  readonly whole: boolean;
}

// The record of a write that changed nothing.
const UNCHANGED_RECORD: ChannelsWriteRecord = { channelSources: {}, channels: {}, tagRegistry: { deletedTags: { added: [], removed: [] },
  tags: { added: [], removed: [] } } };

// A stored entry read field by field, as a record compares and puts back a channel's entry and a choice alike.
type StoredFields = Readonly<Record<string, unknown>>;

/**
 * Reports whether a write's record names no change, so its answer carries no record.
 * @param record - The record.
 * @returns True when the write changed nothing.
 */
export function isUnchangedRecord(record: ChannelsWriteRecord): boolean {

  return isDeepStrictEqual(record, UNCHANGED_RECORD);
}

// Record each entry of a map whose stored value moved between the reading before a write and the one after it. An entry a catalog key holds is never removed
// whole, since the key stands.
function recordEntries(before: Readonly<Record<string, StoredFields>>, after: Readonly<Record<string, StoredFields>>, isCatalog: (key: string) => boolean):
Record<string, EntryChange> {

  const changes: [ string, EntryChange ][] = [];

  for(const key of new Set([ ...Object.keys(before), ...Object.keys(after) ])) {

    const was = ownEntry(before, key);
    const now = ownEntry(after, key);

    if(isDeepStrictEqual(was, now)) {

      continue;
    }

    changes.push([ key, { added: Object.keys(now ?? {}).filter((field) => !was || !Object.hasOwn(was, field)),
      fields: Object.fromEntries(Object.entries(was ?? {}).filter(([ field, value ]) => !isDeepStrictEqual(value, now?.[field]))),
      removed: (now === undefined) && !isCatalog(key) } ]);
  }

  return Object.fromEntries(changes);
}

// What a write changed of a list of names, read from the list as it stood before the write and as it stands after.
function listChange(was: readonly string[], now: readonly string[]): ListChange {

  return { added: now.filter((name) => !was.includes(name)), removed: was.filter((name) => !now.includes(name)) };
}

// Record what a write changed between the parts of the file as read and as written.
function recordChannelsWrite(before: Pick<ChannelsFileData, "channelSources" | "channels" | "tagRegistry">, after: ChannelsFileData): ChannelsWriteRecord {

  // A stored channel and a stored choice are read field by field, the one shape every entry of channels and of channelSources shares.
  const entries = (map: object): Readonly<Record<string, StoredFields>> => map as Readonly<Record<string, StoredFields>>;

  return {

    channelSources: recordEntries(entries(before.channelSources), entries(after.channelSources), () => false),
    channels: recordEntries(entries(before.channels), entries(after.channels), isPredefinedChannel),
    tagRegistry: { deletedTags: listChange(before.tagRegistry.deletedTags, after.tagRegistry.deletedTags),
      tags: listChange(before.tagRegistry.tags, after.tagRegistry.tags) }
  };
}

// Put back what a record names into the data a restore writes, by the rules restoreChannelsWrite states.
function putBackChannelsWrite(data: ChannelsFileData, record: ChannelsWriteRecord): ChannelsRestore {

  const choices: string[] = [];
  const entries: string[] = [];
  const fields = new Set<string>();
  let passedOver = 0;
  let registry = false;
  let restored = 0;
  let whole = false;

  /* A record naming an entry of channels puts sources back, so the sources of each channel whose choice it names are read as the restore finds them, before any
   * entry goes back, and the choice the channel holds is settled into the naming the entries put back leave before the record's fields merge over it. A record of
   * choices alone moves no source and settles nothing.
   */
  const foundSources = new Map<string, SourceEntry[]>();

  if(Object.keys(record.channels).length > 0) {

    const variantIndex = indexStoredVariants(data.channels);

    for(const key of Object.keys(record.channelSources)) {

      foundSources.set(key, composeStoredSources(data.channels, key, variantIndex));
    }
  }

  // Count an entry as gone back or passed over, answering whether it goes back.
  const tally = (back: boolean): boolean => {

    if(back) {

      restored++;
    } else {

      passedOver++;
    }

    return back;
  };

  const stands = (name: string): boolean => tagVocabulary(data.tagRegistry).some((tag) => tagsMatch(tag, name));

  // Registry names go back first, so a tags value below reads the vocabulary they leave. A name the write took off a list returns to it, and a name the write put
  // on one leaves it, which is how a deleted catalog tag returns, each unless a tag of that name stands.
  for(const list of [ "deletedTags", "tags" ] as const) {

    for(const [ name, returnsToList ] of [ ...record.tagRegistry[list].removed.map((name) => [ name, true ] as const),
      ...record.tagRegistry[list].added.map((name) => [ name, false ] as const) ]) {

      if(!tally(!stands(name))) {

        continue;
      }

      data.tagRegistry[list] = returnsToList ? [ ...data.tagRegistry[list], name ] : data.tagRegistry[list].filter((held) => held !== name);
      registry = true;
    }
  }

  // A name that returns to a list is added at its end, so each list is put back into the one order storage keeps.
  if(registry) {

    data.tagRegistry = sortedRegistry(data.tagRegistry);
  }

  const vocabulary = tagVocabulary(data.tagRegistry);

  // A value as it goes back: a tags value less each name the vocabulary no longer holds, and any other as the record holds it.
  const backValue = (field: string, value: unknown): unknown => ((field === "tags") && Array.isArray(value)) ?
    value.filter((tag: unknown) => (typeof tag === "string") && vocabulary.some((held) => tagsMatch(held, tag))) : value;

  // The fields an entry takes back over what it holds, each field the write added gone.
  const merged = (held: StoredFields | undefined, change: EntryChange): Record<string, unknown> => {

    const entry: Record<string, unknown> = { ...held, ...Object.fromEntries(Object.entries(change.fields).map(([ field, value ]) => [ field, backValue(field,
      value) ])) };

    for(const field of change.added) {

      Reflect.deleteProperty(entry, field);
    }

    return entry;
  };

  // The channels map, written entry by entry as the record names them.
  const channels = data.channels as Record<string, StoredFields>;
  const removedWhole = new Set(Object.entries(record.channels).filter(([ , change ]) => change.removed).map(([key]) => key));
  const returnedWhole = new Set<string>();

  // The channel a removed entry went with: the channel a removed variant names, when the write removed that channel's own entry too.
  const goneWith = (change: EntryChange): Nullable<string> => {

    const canonicalKey = change.fields["canonicalKey"];

    return (change.removed && (typeof canonicalKey === "string") && removedWhole.has(canonicalKey)) ? canonicalKey : null;
  };

  // A channel's own entry goes back before each variant that went with it, which returns only with that entry.
  const changes = Object.entries(record.channels).toSorted(([ , a ], [ , b ]) => Number(goneWith(a) !== null) - Number(goneWith(b) !== null));

  for(const [ key, change ] of changes) {

    if(change.removed) {

      const channel = goneWith(change);

      if(!tally(((channel === null) || returnedWhole.has(channel)) && !Object.hasOwn(channels, key))) {

        continue;
      }

      channels[key] = merged(undefined, change);
      returnedWhole.add(key);
      whole = true;
      entries.push(key);

      for(const field of Object.keys(change.fields)) {

        fields.add(field);
      }

      continue;
    }

    // A field returns only while its entry stands, and a catalog key's entry always stands.
    if(!tally(Object.hasOwn(channels, key) || isPredefinedChannel(key))) {

      continue;
    }

    const entry = merged(ownEntry(channels, key), change);

    if(Object.keys(entry).length === 0) {

      Reflect.deleteProperty(channels, key);
    } else {

      channels[key] = entry;
    }

    entries.push(key);

    for(const field of [ ...Object.keys(change.fields), ...change.added ]) {

      fields.add(field);
    }
  }

  // A choice removed with its channel returns only with that channel's entry. Any other returns while its channel is held, merged over the choice it holds, and the
  // prune drops a choice left holding nothing.
  for(const [ key, change ] of Object.entries(record.channelSources)) {

    if(!tally(removedWhole.has(key) ? returnedWhole.has(key) : isHeldChannel(key, data.channels))) {

      continue;
    }

    const found = foundSources.get(key);

    if(found) {

      settleChannelSources(data, key, found);
    }

    data.channelSources[key] = merged(ownEntry(data.channelSources as Record<string, StoredFields>, key), change);
    choices.push(key);
  }

  return { choices, entries, fields: Array.from(fields), passedOver, registry, restored, whole };
}

/**
 * Runs the startup channels-file cleanup pass. Combines the boot-time concerns below into one atomic write so they share a single disk transaction:
 *
 * - Stale service-selections cleanup: any selection whose variant key no longer exists (deleted predefined variant, removed user channel) is removed by
 *   buildServiceGroups in module state; this pass mirrors that cleanup to disk so the file matches the runtime view across restarts.
 * - Canonical-binding overlap heal: invoked indirectly by the post-callback normalizer (normalizeChannelDeltas) which runs against the freshly-read data
 *   inside mutateChannels. Any canonical override carrying binding whose URL extracts to a sibling variant's domain and reads its service is healed in place - binding
 *   stripped from the canonical, propagated to the matching variant entry, channelSources updated. The normalizer always runs post-callback; the heal happening
 *   automatically is required for the cleanup to take effect, not the explicit body of this function.
 *
 * Existence as a named function is the architectural point: a bare `mutateChannels(() => {})` would correctly trigger the normalizer but obscure the intent
 * at the call site. The name documents what the pass does so callers see "run startup cleanup" rather than "do nothing inside a mutation."
 * @param staleSelections - The keys whose choices buildServiceGroups pruned or dropped in the cache, each written as the cache holds it. Empty array is allowed
 * (heal-only path).
 * @throws FileStoreParseError if the channels file contains invalid JSON.
 */
export async function runStartupChannelsCleanup(staleSelections: readonly string[]): Promise<void> {

  await mutateChannels((data) => {

    const pruned = getChannelSources();

    for(const key of staleSelections) {

      const choice = ownEntry(pruned, key);

      if(choice) {

        data.channelSources[key] = choice;
      } else {

        Reflect.deleteProperty(data.channelSources, key);
      }
    }
  });
}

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

/* User channels are loaded at server startup and stored in module-level state. This avoids repeated file reads during request handling.
 */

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
function collectLegacyVariantStamps(channels: StoredChannelMap): string[] {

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
function collectDuplicateVariants(channels: StoredChannelMap): DuplicateVariant[] {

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

/**
 * Initializes user channels by loading them from the file. This should be called once at server startup. Also builds service groups and loads service selections.
 */
export async function initializeUserChannels(): Promise<void> {

  // Read the file. Schema migrations (canonicalKey stamping, foxcom -> foxone rename, etc.) run automatically inside the file store framework via the
  // declarative channelsMigrations registry; ensureMigrated (called by the release boot coordinator at startup) persists any upgrades to disk before this
  // function runs. The data returned here is always at CURRENT_CHANNELS_SCHEMA_VERSION.
  const result = await readChannels();

  // Populate module-level state from the loaded (and already-migrated) data.
  loadedUserChannels = result.channels;
  loadedTagRegistry = result.tagRegistry;
  userChannelsParseError = result.parseError;
  userChannelsParseErrorMessage = result.parseErrorMessage;

  // Load the source choices into the service-group cache so the service groups built below read them.
  setChannelSources(result.channelSources);

  /* Inference for setupCompleted: an install that already has services or channels configured should not see the first-run setup wizard. This is runtime
   * inference rather than a schema migration because it depends on observed state across the channels and config stores, so it lives here at the cross-store
   * boundary where each store it reads is loaded. The flag is a one-way fact - the wizard was completed, or the install already had services or channels when
   * this ran - so the inference records it through markSetupCompleted, and no process writer clears it.
   */
  const configuredServices = CONFIG.channels.serviceOrder;

  if(!CONFIG.channels.setupCompleted) {

    const hasServices = configuredServices.length > 0;
    const hasUserChannels = Object.keys(loadedUserChannels).length > 0;

    if(hasServices || hasUserChannels) {

      await markSetupCompleted();
    }
  }

  // Build the merged channels map and then build service groups.
  const mergedChannels = getMergedChannelMap();

  // buildServiceGroups reads the stored choices against the rebuilt variant structure and prunes any stale names from module state. If any were cleaned, persist the
  // same cleanup to disk so the file matches the runtime state and the cleanup survives restarts. mutateChannels operates on the freshly-read on-disk data; writing the
  // cleaned keys over data.channelSources is the data-side equivalent of the module-side cleanup buildServiceGroups already performed.
  const staleSelections = buildServiceGroups(mergedChannels);

  /* Canonical-binding overlap heal at startup. A canonical override whose binding URL extracts to a sibling variant's domain and reads its service breaks the rule that
   * canonical overrides carry only canonical-service binding - the intent "default this channel to the sibling's service" belongs in channelSources, with the binding
   * on the variant. The normalizer heals the shape on every write, and this conditional pass triggers that heal at boot so a file carrying the shape is cleaned
   * without a manual save. It shares one write with the stale-selections cleanup, so the startup conditions that apply land together.
   */
  const needsOverlapHeal = hasCanonicalBindingOverlap(loadedUserChannels);

  if((staleSelections.length > 0) || needsOverlapHeal) {

    await runStartupChannelsCleanup(staleSelections);
  }

  /* A file the config upgrade stamped holds the list in the order it was stored, and only here, with every store loaded and the groups built, is the name of every
   * service known, so this is where the list takes the default order. The write dispatches the list's handler, which applies it, so this boot applies the list once. A
   * refused write leaves the state on disk for the next boot to repeat, unless a list write lands first and takes it off.
   */
  if(CONFIG.channels.servicesUpgrade === "order") {

    await writeProcessFields((stored) => ({ "channels.serviceOrder": defaultServiceOrder(stored.channels?.serviceOrder ?? []), "channels.servicesUpgrade": "prompt" }));
  } else {

    // The service groups are built, so the known tags are too: the running list is the persisted list restricted to them, and the file keeps the list as saved.
    applyServiceOrder(CONFIG.channels.serviceOrder);
  }

  // Check for non-printable characters in loaded channel string values. These warnings are informational - loaded data is not modified.
  for(const [ channelKey, stored ] of Object.entries(loadedUserChannels)) {

    for(const [ field, value ] of Object.entries(stored)) {

      if((typeof value === "string") && containsNonPrintable(value)) {

        LOG.warn("User channel '%s' field '%s' contains non-printable characters. Re-save the channel to clean it.", channelKey, field);
      }
    }
  }

  const userCount = Object.keys(loadedUserChannels).length;
  const predefinedCount = Object.keys(PREDEFINED_CHANNELS).length;
  const totalCount = userCount + predefinedCount;

  if(userCount > 0) {

    LOG.info("Loaded %d channels (%d user, %d predefined).", totalCount, userCount, predefinedCount);
  } else {

    LOG.info("Loaded %d channels.", totalCount);
  }
}

// Variant overlay allowlist used by the resolver (overlayVariantBinding). The resolver runs against catalog data merged with user storage, and predefined
// variants legitimately carry DOM-hook binding fields (dismissSelector, scrollSelector, etc.) set by the catalog flattener. So the resolver's allowlist is the
// FULL binding partition, NOT the delta-eligible subset - this is correct domain asymmetry: the resolver accepts catalog-domain data, while storage filtering
// (filterToDeltaSurface) restricts to user-domain data. Identity fields encountered in a variant entry are silently dropped here - canonical's identity always
// wins by construction.
const VARIANT_OVERLAY_ALLOWED_FIELDS = new Set<string>(CHANNEL_BINDING_KEYS);

// The runtime delta surface: every field that may legitimately appear in a stored ChannelDelta override. Derived from the partition arrays in types/channels.ts
// so adding or removing a delta-eligible field in one place propagates everywhere. Typed as Set<string> for ergonomics at .has() call sites that take string-keyed
// values from Object.entries iteration; the contents are statically-known CustomizableField values via the spread below.
const DELTA_ALLOWED_FIELDS = new Set<string>([ ...DELTA_ELIGIBLE_IDENTITY_KEYS, ...DELTA_ELIGIBLE_BINDING_KEYS ]);

/**
 * Overlays a stored channel (full definition or delta) onto a base. Allowlisted delta fields in the stored entry override the base: a null value clears the
 * field from the resolved object, a defined value replaces it, and missing fields inherit from the base. Non-delta fields on the stored entry (e.g.,
 * canonicalKey) pass through so the resolved channel retains its relationship metadata. The returned object is a fresh reference with a defensive copy of any
 * array-valued fields, so callers can mutate it without corrupting the base.
 *
 * This is the canonical-override overlay: the base is the predefined canonical definition, and the stored entry is the user's delta over it. Variants resolve
 * through overlayVariantBinding instead, and both overlays share applyOverlayKernel so their delta semantics stay aligned.
 * @param base - The base channel to inherit from.
 * @param stored - The stored entry (delta) to overlay.
 * @returns A new ResolvedChannel with the base's fields and the stored entry's overrides applied.
 */
function overlayDelta(base: ResolvedChannel, stored: StoredChannel): ResolvedChannel {

  return applyOverlayKernel(base, stored, { allowedFields: DELTA_ALLOWED_FIELDS, passThroughOthers: true });
}

/**
 * Shared overlay kernel used by overlayDelta and overlayVariantBinding. Walks the stored entry's fields and applies them to a clone of base under these rules:
 * fields in allowedFields apply with delta semantics (null clears, undefined skips, value overrides); non-allowed fields either pass through (delta) or are
 * silently dropped (variant overlay) per passThroughOthers; canonicalKey is always allowed regardless of the gate so resolved variants retain their relationship
 * metadata. The kernel exists to keep the two overlays from drifting - both share one control-flow path rather than duplicating it in each call site.
 * @param base - The base channel to clone and overlay onto.
 * @param stored - The stored entry whose fields override the base.
 * @param options - allowedFields selects which fields apply with delta semantics; passThroughOthers controls whether non-allowed fields flow through or are
 *   dropped. canonicalKey is always passed through.
 * @returns A new ResolvedChannel with overlay applied.
 */
function applyOverlayKernel(base: ResolvedChannel, stored: StoredChannel,
  options: { allowedFields: ReadonlySet<string>; passThroughOthers: boolean }): ResolvedChannel {

  const resolved: ResolvedChannel = { ...base };

  for(const [ field, value ] of Object.entries(stored)) {

    if(options.allowedFields.has(field)) {

      if(value === null) {

        // Explicit null means "clear this field" - delete it from the resolved object.
        Reflect.deleteProperty(resolved, field);
      } else if(value !== undefined) {

        // Non-null, non-undefined - override the base value.
        (resolved as unknown as Record<string, unknown>)[field] = value;
      }

      continue;
    }

    // Non-allowed fields: pass through under delta semantics, or always pass canonicalKey as relationship metadata. Undefined values skipped per the
    // standard "undefined inherits" rule.
    if((options.passThroughOthers || (field === "canonicalKey")) && (value !== undefined)) {

      (resolved as unknown as Record<string, unknown>)[field] = value;
    }
  }

  // Defensive copy of reference-type fields to break shared references with the base. The overlay above may have replaced tags entirely (if the stored
  // entry included a tags array), but when no delta is present for tags, the spread leaves the base's array reference on the resolved object.
  resolved.tags &&= resolved.tags.slice();

  return resolved;
}

/**
 * Variant-binding-only overlay. Like overlayDelta but applies only fields in CHANNEL_BINDING_KEYS - identity fields on the variant entry are silently dropped
 * during resolution. This enforces the architectural principle that variants are pure tuning data: how to reach the channel via this service. Identity
 * (channelNumber, hdhrEnabled, tags, name, etc.) is a property of the channel as a whole and lives only on the canonical entry.
 *
 * Used by resolveVariant for both predefined-variant and stored-variant overlays. Legacy data, hand-edited files, or future migrations that put identity
 * fields on variant entries are inert at resolution time - canonical's identity always wins. canonicalKey passes through as relationship metadata so the
 * resolved variant can still be identified as a variant.
 *
 * Null/undefined semantics match overlayDelta: null clears the field; undefined inherits.
 * @param base - The base channel (typically canonical identity from pickIdentity).
 * @param stored - The variant entry (predefined or user-stored).
 * @returns A new ResolvedChannel with binding fields applied from the variant.
 */
function overlayVariantBinding(base: ResolvedChannel, stored: StoredChannel): ResolvedChannel {

  return applyOverlayKernel(base, stored, { allowedFields: VARIANT_OVERLAY_ALLOWED_FIELDS, passThroughOthers: false });
}

/**
 * Resolves a stored channel entry into a fully populated ResolvedChannel. Handles the non-variant cases:
 *
 * 1. Predefined override (key matches a predefined entry): the stored entry is a delta over the predefined canonical definition.
 * 2. Standalone user channel (no predefined equivalent): the stored entry is already a full channel; a defensive copy is returned so downstream mutations
 *    cannot leak into loadedUserChannels.
 *
 * Variants are resolved by getMergedChannelMap via the layered overlay (canonical identity -> predefined variant binding -> user delta). Callers that need a
 * resolved variant should read from channelsRef (via getResolvedChannel) rather than calling this function with a variant key.
 * @param key - The channel key (must not be a variant key).
 * @param stored - The stored channel data.
 * @returns A fully resolved channel with identity and binding both populated.
 */
export function resolveStoredChannel(key: string, stored: StoredChannel): ResolvedChannel {

  const predefined = ownEntry(PREDEFINED_CHANNELS, key);

  if(predefined) {

    return overlayDelta(predefined, stored);
  }

  // Standalone: defensive copy so callers can mutate the result without corrupting loadedUserChannels. A standalone is structurally a CanonicalChannel
  // (identity + binding, no canonicalKey) and therefore satisfies ResolvedChannel.
  const standalone = { ...stored } as ResolvedChannel;

  standalone.tags &&= standalone.tags.slice();

  return standalone;
}

/**
 * Returns the merged channel map (predefined + user) without filtering by enabled status or service variants. Used internally for building service groups.
 * Resolves deltas into fully populated channels.
 *
 * Built from buildResolvedCanonicals (Pass 1: canonicals and standalones) plus a variant pass (Pass 2: layered canonical identity -> predefined variant
 * binding -> user delta). The dangling-canonical path preserves whatever data exists so the user does not silently lose anything when a canonicalKey points
 * at a missing entry.
 * @returns The complete merged channel map.
 */
function getMergedChannelMap(): ResolvedChannelMap {

  const result = buildResolvedCanonicals(loadedUserChannels);
  const allKeys = new Set(Object.keys(PREDEFINED_CHANNELS)).union(new Set(Object.keys(loadedUserChannels)));

  for(const key of allKeys) {

    const stored = loadedUserChannels[key];
    const classification = classifyEntry(key, stored);

    if(classification.kind !== "variant") {

      continue;
    }

    const canonical = ownEntry(result, classification.canonicalKey);

    if(canonical) {

      result[key] = resolveVariant(canonical, classification.predefined, classification.stored);

      // Clear the dangling-warning dedup entry if one was recorded earlier: a previously-missing canonical is now present, so a future regression should
      // re-warn rather than staying silent because we already warned once.
      warnedDanglingVariants.delete(danglingToken(key, classification.canonicalKey));

      continue;
    }

    // Dangling canonical: the variant references a canonical that is not present. Warn once per (variant, canonical) pair, then preserve the variant as best
    // we can so the user does not silently lose data. When a stored entry exists, funnel through resolveStoredChannel - it already overlays onto the
    // predefined definition (if any) or returns a standalone copy. When only the predefined entry exists, use it directly.
    warnDanglingCanonical(key, classification.canonicalKey);

    if(classification.stored) {

      result[key] = resolveStoredChannel(key, classification.stored);
    } else if(classification.predefined) {

      result[key] = classification.predefined;
    }
  }

  return result;
}

/* A write names a channel's sources from its own data, the draft it holds or the stored map as it found it, rather than from the service groups the last write
 * built, so no naming leans on the cache being in step with the file. Each reading merges the channel by getMergedChannelMap's rule and composes it through
 * composeChannelSources, the composition the service groups are built with, so a write and the build read one channel alike.
 */

// The channel a stored key is a source of, as classifyEntry reads it: the entry's stored canonicalKey, else the catalog's, a standalone entry's being its own key.
function storedCanonicalOf(key: string, stored: StoredChannel | undefined): string {

  if(!stored && !isPredefinedChannel(key)) {

    return key;
  }

  const classification = classifyEntry(key, stored);

  return (classification.kind === "variant") ? classification.canonicalKey : key;
}

// Each channel's variants of the person's own in a stored map, by the channel's key: every stored entry naming another channel as its canonicalKey. One walk of
// the map serves a reading of any number of channels.
function indexStoredVariants(channels: StoredChannelMap): ReadonlyMap<string, readonly string[]> {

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
function composeStoredSources(channels: StoredChannelMap, key: string, variantIndex: ReadonlyMap<string, readonly string[]>): SourceEntry[] {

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
 * Where a customized field's override lives in storage. "canonical" means the override is on the canonical channel's stored entry (typically identity fields
 * like name, stationId, tags). "variant" means the override is on the active service variant's stored entry (typically binding fields like url,
 * channelSelector). The form's save handler uses this to route changes to the correct entry; the per-field reset uses it to compute the resetValue from the
 * matching predefined source.
 */
export type CustomizationStoredIn = "canonical" | "variant";

/**
 * Per-field customization metadata: where the override is stored and what the field would resolve to if the override were removed (the per-field "reset to
 * default" value).
 */
export interface ChannelCustomizationEntry {

  // The value the field would resolve to after removing the user's override. For canonical-stored fields, this is the predefined canonical's value (or
  // undefined when the predefined entry has no value for the field). For variant-stored fields, this is the predefined variant's value, falling back to the
  // predefined canonical's value when the variant doesn't carry the field (variant-inheritance fallback). Undefined means the field has no predefined value
  // and reset would clear the input.
  resetValue: unknown;

  // Whether the override lives on the canonical or variant stored entry.
  storedIn: CustomizationStoredIn;
}

/**
 * Result of getChannelCustomizations. Carries the per-field provenance map and names the source its binding fields read when that is a variant. The channel editor's
 * render relies on both pieces to display the right "modified from default" indicators.
 */
export interface ChannelCustomizations {

  // The variant whose entry the binding fields read: the source named, or by default the first source of the channel's effective order. Undefined when that source is the
  // canonical itself.
  activeVariantKey: string | undefined;

  // Field-name keyed customization map. Includes only fields that the user has explicitly stored: identity fields in the canonical's entry, and binding fields in the
  // entry of the source named, one source's change never marking another's.
  //
  // Map keys are typed as CustomizableField so consumers cannot look up arbitrary strings - typos and unsupported fields are caught at compile time. Pass 2
  // (variant-stored fields) applies the variant binding-only allowlist via getAllowedFieldsForShape so identity fields encountered on a variant entry never
  // surface as customizations.
  customizations: Map<CustomizableField, ChannelCustomizationEntry>;
}

/**
 * Computes the per-field reset value for a customized field. The reset value is what the field would resolve to in the user's effective view if the override
 * were removed - so it must apply the same effective-view rules consumers see (vocabulary-filtered tags, implicit-true hdhrEnabled). Field-specific dispatch
 * routes through the existing single-source helpers (getChannelEffectiveTags, getEffectiveHdhrEnabled) so the rules live in exactly one place.
 *
 * For canonical-stored fields, the reset value reads from the predefined canonical. For variant-stored fields, it reads from the predefined variant when the
 * variant carries the field, and from the predefined canonical otherwise. Resolution never carries canonical binding onto a variant, so for a binding field the
 * predefined variant lacks, the canonical's value is not what the field resolves to once the override is removed. Returns undefined when no predefined source
 * has the field - a reset would clear the input.
 * @param field - The customized field name.
 * @param storedIn - Where the override is stored (canonical or variant).
 * @param predefinedCanonical - The predefined canonical entry (raw catalog read).
 * @param predefinedVariant - The predefined variant entry, if applicable (raw catalog read).
 * @returns The effective reset value, or undefined.
 */
function computeResetValue(field: string, storedIn: CustomizationStoredIn, predefinedCanonical: Channel | undefined, predefinedVariant: Channel | undefined): unknown {

  // Pick the predefined source for this storage location. Variant-stored fields read the predefined variant when it carries the field and the predefined
  // canonical otherwise.
  let source: Channel | undefined;

  if(storedIn === "canonical") {

    source = predefinedCanonical;
  } else if(predefinedVariant && ((predefinedVariant as unknown as Record<string, unknown>)[field] !== undefined)) {

    source = predefinedVariant;
  } else {

    source = predefinedCanonical;
  }

  if(!source) {

    return undefined;
  }

  // Delegate to the effective-view helpers for fields with view semantics. Channel structurally satisfies ResolvedChannel here (CanonicalChannel and
  // VariantChannel both assign), so no cast is needed at the boundary.
  switch(field) {

    case "tags": {

      return getChannelEffectiveTags(source);
    }

    case "hdhrEnabled": {

      return getEffectiveHdhrEnabled(source);
    }

    default: {

      return (source as unknown as Record<string, unknown>)[field];
    }
  }
}

/**
 * Returns the customization provenance for the given canonical channel. The form layer uses this as the single source of truth for which fields are
 * customized (instead of comparing resolved values to predefined values, which produces false positives when a non-canonical service is active and the
 * resolved value legitimately differs from the canonical's predefined value).
 *
 * Resolution: identity fields read the user's canonical-stored entry and binding fields read the stored entry of the source named alone, so a source shows no dot or
 * reset for what the canonical or another source holds. Each field found is marked customized with its storedIn and the resetValue computeResetValue reads (which
 * handles variant-inheritance fallback).
 *
 * The variant pass restricts the walked field set via getAllowedFieldsForShape so identity fields encountered on a variant entry are silently dropped from the
 * customization map, matching the resolver's behavior. The "canonicalKey" field is similarly excluded from both passes - structural metadata, not user-customizable.
 * @param canonicalKey - The canonical channel key.
 * @param sourceKey - The source whose binding fields to read, by default the first source of the channel's effective order.
 * @returns The customization provenance map and the variant its binding fields read (when applicable).
 */
export function getChannelCustomizations(canonicalKey: string, sourceKey: string = getFirstSource(canonicalKey)): ChannelCustomizations {

  const customizations = new Map<CustomizableField, ChannelCustomizationEntry>();
  const predefinedCanonical = ownEntry(PREDEFINED_CHANNELS, canonicalKey);
  const activeVariantKey = (sourceKey === canonicalKey) ? undefined : sourceKey;

  // Walk a stored entry against its shape's allowed-field set, recording each customized field. The shape rule is computed via getAllowedFieldsForShape so
  // canonical-stored entries see the full delta surface and variant-stored entries see only the variant binding-only subset (identity-on-variants is dropped).
  const recordCustomizations = (storedKey: string, stored: StoredChannel, storedIn: CustomizationStoredIn, predefinedVariant: Channel | undefined): void => {

    const allowed = getAllowedFieldsForShape(storedKey, stored);

    for(const [ field, value ] of Object.entries(stored)) {

      // canonicalKey is structural metadata, not a customization. Other non-allowed fields (e.g., orphan identity on a variant) are silently ignored here -
      // the normalizer's filterToDeltaSurface will strip them on next save with a warning.
      if(!allowed.has(field) || (field === "canonicalKey")) {

        continue;
      }

      if(value === undefined) {

        continue;
      }

      // Cast acknowledges that field is one of the allowed customizable names per the allowlist check above.
      customizations.set(field as CustomizableField, {

        resetValue: computeResetValue(field, storedIn, predefinedCanonical, predefinedVariant),
        storedIn
      });
    }
  };

  // Pass 1: canonical-stored customizations. The canonical entry's allowed shape is the full delta surface (identity + binding delta-eligible), and its binding fields
  // speak for the canonical's own source alone, so a variant named reads only its identity half.
  const canonicalStored = ownEntry(loadedUserChannels, canonicalKey);

  if(canonicalStored) {

    recordCustomizations(canonicalKey, activeVariantKey ? pickIdentityFields(canonicalStored) : canonicalStored, "canonical", undefined);
  }

  // Pass 2: variant-stored customizations. The variant entry's allowed shape is binding-only.
  if(activeVariantKey) {

    const variantStored = ownEntry(loadedUserChannels, activeVariantKey);

    if(variantStored) {

      const predefinedVariant = ownEntry(PREDEFINED_CHANNELS, activeVariantKey);

      recordCustomizations(activeVariantKey, variantStored, "variant", predefinedVariant);
    }
  }

  return { activeVariantKey, customizations };
}

/**
 * Returns the raw stored channel data (without predefined channels). Entries may be full Channel definitions or ChannelDelta overrides.
 * @returns The stored channel map.
 */
export function getUserChannels(): StoredChannelMap {

  return { ...loadedUserChannels };
}

// Tag Registry.

// The channel-key rule: lowercase letters, numbers and hyphens only. It is one source string that validateChannelKey anchors into the RegExp it tests and the
// add-channel form's Channel Key field reads as its pattern attribute, its hyphen escaped as the tag-name rule's is, so the field compiles under the v flag and
// marks exactly the keys the server refuses for their characters.
export const CHANNEL_KEY_PATTERN = "[a-z0-9\\-]+";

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

// A registry with each of its lists in the one order storage keeps, read without changing the registry given.
function sortedRegistry(registry: Readonly<TagRegistry>): TagRegistry {

  return { deletedTags: sortTags(registry.deletedTags), tags: sortTags(registry.tags) };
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

// The tag vocabulary a registry names, which getActiveTagVocabulary reads from the registry as written and a restore from the one it is writing.
function tagVocabulary(registry: Readonly<TagRegistry>): string[] {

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
 * Returns the East canonical key for a Pacific channel. Pacific canonicals are auto-generated by generatePacificDefinitions with a "p" suffix (e.g., "disneyp"
 * from "disney"). When a Pacific canonical's logo or other brand-level metadata is unavailable, the East counterpart provides a fallback. Returns undefined
 * when the key is not a Pacific canonical (doesn't end with "p" or the base key isn't predefined).
 * @param key - The channel key to check.
 * @returns The East canonical key if this is a Pacific channel, undefined otherwise.
 */
export function getEastCanonicalKey(key: string): string | undefined {

  if(!key.endsWith("p")) {

    return undefined;
  }

  const eastKey = key.slice(0, -1);

  return isPredefinedChannel(eastKey) ? eastKey : undefined;
}

// Logo cache. Logo URLs are fetched from the Channels DVR API and cached by Gracenote station ID. The cache is populated in two tiers by showInfo.ts: first from
// the DVR's /devices endpoint (covers all channels in the M3U playlist), then via TMS station name search for any remaining channels. The cache refreshes every
// 24 hours and updates on individual channel add/edit operations.

// Logo cache keyed by Gracenote station ID. Populated by showInfo.ts via setChannelLogos() and setChannelLogo().
const logoCache = new Map<string, string>();

/**
 * Bulk-populates the logo cache from a stationId-to-URL map. Called by showInfo.ts after fetching logo data from the DVR. Existing entries are overwritten with
 * fresh data to pick up any logo URL changes (e.g., network rebrands).
 * @param logos - Map of Gracenote station ID to logo URL.
 */
export function setChannelLogos(logos: Map<string, string>): void {

  for(const [ stationId, url ] of logos) {

    logoCache.set(stationId, url);
  }
}

/**
 * Sets a single logo cache entry. Called by showInfo.ts after a TMS station name search for a single channel (tier 2 population or channel add/edit).
 * @param stationId - The Gracenote station ID.
 * @param url - The logo URL.
 */
export function setChannelLogo(stationId: string, url: string): void {

  logoCache.set(stationId, url);
}

/**
 * Clears the logo cache. Called on shutdown to release memory.
 */
export function clearChannelLogos(): void {

  logoCache.clear();
}

/**
 * Resolves a channel key to its effective Gracenote station ID. Pacific channels (e.g., "bravop") resolve to their east counterpart's station ID since
 * they share the same brand logo. User channel overrides that change the stationId are reflected. Returns undefined if the channel has no stationId.
 * @param channelKey - The channel key to resolve (e.g., "amc", "bravop").
 * @returns The Gracenote station ID, or undefined.
 */
export function getChannelStationId(channelKey: string): string | undefined {

  // Pacific channels are regional feeds of the same brand as their east counterparts, so we resolve to the east variant's station ID for logo purposes.
  const effectiveKey = getEastCanonicalKey(channelKey) ?? channelKey;

  // User channels take precedence - resolveStoredChannel merges deltas with the predefined base, so overrides that change the stationId are reflected here.
  const userEntry = ownEntry(loadedUserChannels, effectiveKey);

  if(userEntry) {

    return resolveStoredChannel(effectiveKey, userEntry).stationId;
  }

  // PREDEFINED_CHANNELS is a discriminated union; only canonicals carry stationId. The lookup here is by canonical-equivalent key (Pacific resolved to East),
  // so a hit is structurally a canonical. Narrow via the canonicalKey field that marks the kind: a defined canonicalKey marks a VariantChannel, which has no
  // stationId.
  const predefined = ownEntry(PREDEFINED_CHANNELS, effectiveKey);

  if(!predefined || (predefined.canonicalKey !== undefined)) {

    return undefined;
  }

  return predefined.stationId;
}

/**
 * Returns the logo URL for a channel from the cache. Pacific channels (e.g., "bravop") are resolved to their east counterpart automatically. The cache is
 * populated by showInfo.ts from the Channels DVR API - this function only reads from it.
 * @param channelKey - The channel key to look up (e.g., "amc", "bravop"). Pacific keys resolve to their east variant internally.
 * @returns The logo URL if cached, undefined otherwise.
 */
export function getChannelLogo(channelKey: string): string | undefined {

  const stationId = getChannelStationId(channelKey);

  if(!stationId) {

    return undefined;
  }

  return logoCache.get(stationId);
}

/**
 * Resolves the logo PrismCast's pages draw for a channel: the channel's own logo address when it sets one, the override its Logo URL field promises, and
 * otherwise the logo Channels DVR gives its station. The M3U playlist reads the channel's own address alone, since Channels DVR draws its guide's logo where the
 * playlist sends none.
 * @param channelKey - The channel key.
 * @returns The logo URL, or undefined when neither is known and a page shows the channel's name.
 */
export function resolveChannelLogo(channelKey: string): string | undefined {

  // An empty address is no address, so it leaves the station's logo in place.
  const own = getResolvedChannel(channelKey)?.logoUrl;

  return ((own !== undefined) && (own !== "")) ? own : getChannelLogo(channelKey);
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

/* Users can disable predefined channels to exclude them from the playlist and block streaming. Disabled channels appear grayed out in the UI with an option to
 * re-enable. This is useful for users who don't want certain predefined channels cluttering their channel list.
 */

/**
 * Checks if a predefined channel is disabled. The disabled state is determined solely by the disabledPredefined list in config - the user's explicit visibility
 * intent. Property overrides (HDHR toggle, name change, tag edits) stored as deltas in channels.json are independent and do not affect the enabled/disabled
 * state.
 * @param key - The channel key to check.
 * @returns True if the channel is predefined and disabled.
 */
export function isPredefinedChannelDisabled(key: string): boolean {

  if(!isPredefinedChannel(key)) {

    return false;
  }

  return CONFIG.channels.disabledPredefined.includes(key);
}

/**
 * Returns the list of disabled predefined channel keys.
 * @returns Array of disabled channel keys.
 */
export function getDisabledPredefinedChannels(): string[] {

  return [...CONFIG.channels.disabledPredefined];
}

/**
 * What a write of the disabledPredefined list answers: whether the file took it, and what it changed of the list, the keys it disabled as added and the keys it
 * enabled as removed, a key the list already held as the write asked being in neither.
 */
export interface DisabledListWrite extends ProcessWriteResult {

  readonly change: ListChange;
}

/**
 * Writes the disabledPredefined list through one process write: the stored list with the enabled keys removed and then the disabled keys added, sorted. The
 * list lands in CONFIG before this resolves, so a route's same-request patches read the new list, and in the file too unless the store refuses the write, which the
 * answer reports while the list stays in effect until the next restart. A call with no key to enable or disable writes nothing and dispatches nothing, because the
 * browse route calls this on every request and most have nothing to change; it answers persisted, because nothing was left unsaved. The stored list is read only when
 * it is an array, the shape rule mergeConfiguration keeps. disablePredefinedChannels, enablePredefinedChannels and restoreDisabledPredefined delegate here, so the
 * list's write lives in exactly one place.
 * @param keys - The predefined channel keys to change.
 * @param keys.disable - The keys to add to the disabled list.
 * @param keys.enable - The keys to remove from the disabled list.
 * @returns Whether the file took the write, and what it changed of the list.
 */
async function mutateDisabledPredefined(keys: { readonly disable: readonly string[]; readonly enable: readonly string[] }): Promise<DisabledListWrite> {

  const { disable, enable } = keys;
  let change: ListChange = { added: [], removed: [] };

  if((disable.length === 0) && (enable.length === 0)) {

    return { change, persisted: true };
  }

  const { persisted } = await writeProcessFields((stored) => {

    const list = stored.channels?.disabledPredefined;
    const held = [...new Set(Array.isArray(list) ? list : [])];
    const disabled = [...new Set(held).difference(new Set(enable)).union(new Set(disable))].toSorted();

    // The store runs this on the file it read, and again on the running list where it refuses the write, so the change kept is the last run's, the list committed.
    change = listChange(held, disabled);

    return { "channels.disabledPredefined": disabled };
  });

  return { change, persisted };
}

/**
 * Disables one or more predefined channels by adding their keys to the disabledPredefined list in user config. Safe to call again with the same keys.
 * @param keys - The predefined channel keys to disable. Duplicates within the input array and pre-existing disabled entries are handled without producing
 * duplicate list entries.
 * @returns Whether the file took the write, and the keys it added to the list; when the file did not take it, the channels are disabled until the next restart.
 */
export async function disablePredefinedChannels(keys: readonly string[]): Promise<DisabledListWrite> {

  return mutateDisabledPredefined({ disable: keys, enable: [] });
}

/**
 * Enables one or more predefined channels by removing their keys from the disabledPredefined list in user config. Safe to call again with the same keys.
 * @param keys - The predefined channel keys to enable. Entries that aren't in the disabled list are ignored.
 * @returns Whether the file took the write, and the keys it removed from the list; when the file did not take it, the channels are enabled until the next restart.
 */
export async function enablePredefinedChannels(keys: readonly string[]): Promise<DisabledListWrite> {

  return mutateDisabledPredefined({ disable: [], enable: keys });
}

/**
 * Takes back what one write of the disabledPredefined list changed, in one process write: each key it added leaves the list and each key it removed returns, over
 * whatever a later write left, so a channel disabled or enabled one by one before that write stays as it stood. A key already standing as it stood before that write
 * is left as it stands, and the answer's change names only the keys that moved.
 * @param change - What the write changed, as its record holds it.
 * @returns Whether the file took the write, and the keys it moved back.
 */
export async function restoreDisabledPredefined(change: ListChange): Promise<DisabledListWrite> {

  return mutateDisabledPredefined({ disable: change.removed, enable: change.added });
}

/**
 * Writes a partial update of the channel-table display preferences (sort field, sort direction, visible columns) through one process write. Only the fields
 * present in `prefs` are written, onto the file the store just read, so a field the request leaves out keeps the file's value; the supplied fields land in
 * CONFIG before this resolves, and in the file too unless the store refuses the write, which the answer reports while they stay in effect until the next
 * restart. A call that supplies no field writes nothing and dispatches nothing, as the predefined writer's call with no key does, and answers persisted.
 * @param prefs - Subset of display preferences to update.
 * @returns Whether the file took the write.
 */
export async function mutateChannelDisplayPrefs(prefs: {
  channelSortDirection?: SortDirection;
  channelSortField?: ChannelSortField;
  visibleColumns?: readonly string[];
}): Promise<ProcessWriteResult> {

  const supplied: Partial<Record<ProcessFieldPath, unknown>> = {};

  if(prefs.channelSortDirection !== undefined) {

    supplied["channels.channelSortDirection"] = prefs.channelSortDirection;
  }

  if(prefs.channelSortField !== undefined) {

    supplied["channels.channelSortField"] = prefs.channelSortField;
  }

  if(prefs.visibleColumns !== undefined) {

    supplied["channels.visibleColumns"] = [...prefs.visibleColumns];
  }

  if(Object.keys(supplied).length === 0) {

    return { persisted: true };
  }

  return writeProcessFields(() => supplied);
}

/**
 * Marks the first-run Service Setup wizard as completed through one process write of the flag, which lands in CONFIG before this resolves, and in the file too
 * unless the store refuses the write, which the answer reports while the flag holds until the next restart. The operation is a one-way transition: it moves
 * setupCompleted from false or absent to true, and no process writer moves it back.
 *
 * Persistence note: setupCompleted is a state field in PROCESS_FIELDS in userConfig.ts, so the true value written here survives filterDefaults and comes back
 * into the running configuration at the next boot. No process writer clears the flag, because the wizard it records cannot be un-completed.
 * @returns Whether the file took the write.
 */
export async function markSetupCompleted(): Promise<ProcessWriteResult> {

  return writeProcessFields(() => ({ "channels.setupCompleted": true }));
}

/**
 * Marks the Overview's Get started done through one process write of the flag, on the terms markSetupCompleted writes its own: the flag lands in CONFIG before
 * this resolves, and in the file too unless the store refuses the write, which the answer reports while the flag holds until the next restart. The operation is
 * a one-way transition, from false or absent to true, because the steps it records have all held once, and no process writer moves it back. getStartedCompleted
 * is a state field in PROCESS_FIELDS beside setupCompleted, so the value survives filterDefaults, comes back at the next boot and travels with a settings backup.
 * @returns Whether the file took the write.
 */
export async function markGetStartedCompleted(): Promise<ProcessWriteResult> {

  return writeProcessFields(() => ({ "channels.getStartedCompleted": true }));
}

/**
 * Closes the upgrade's prompt through one process write, when the user keeps their setup: the state reads done and the list stands, in CONFIG before this resolves and in
 * the file too unless the store refuses the write, which the answer reports while the state holds until the next restart, so a prompt whose close was refused opens once
 * more. A boot whose write the store refused left the ordering owed on disk, and the state moving past it would leave that list unsorted for good, so this write orders
 * it. The running list took that order at that boot, so nothing the page shows moves.
 * @returns Whether the file took the write.
 */
export async function closeServicesPrompt(): Promise<ProcessWriteResult> {

  return writeProcessFields((stored) => ({

    ...((stored.channels?.servicesUpgrade === "order") ? { "channels.serviceOrder": defaultServiceOrder(stored.channels.serviceOrder ?? []) } : {}),
    "channels.servicesUpgrade": "done"
  }));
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

/**
 * Checks if a channel is available for streaming. A channel is available if it exists in the merged channel map returned by getAllChannels(), which holds only
 * the visible channels: enabled, and available under the current service list.
 * @param key - The channel key to check.
 * @returns True if the channel can be streamed.
 */
export function isChannelAvailable(key: string): boolean {

  return Object.hasOwn(getAllChannels(), key);
}

/* These functions validate channel data before saving.
 */

// The channel-key rule CHANNEL_KEY_PATTERN states, anchored so a key matches it whole.
const CHANNEL_KEY_EXPRESSION = new RegExp("^" + CHANNEL_KEY_PATTERN + "$");

/**
 * Validates a channel key for format and uniqueness.
 * @param key - The channel key to validate.
 * @param isNew - True for a new channel, whose key is then checked against every entry the channel store holds: the channels a user added, the predefined
 * channels a user changed, and the selector entries a tune stores.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelKey(key: string, isNew: boolean): string | undefined {

  // Check for empty key.
  if(!key || (key.trim() === "")) {

    return "Channel key is required.";
  }

  // Check format: lowercase alphanumeric and hyphens only.
  if(!CHANNEL_KEY_EXPRESSION.test(key)) {

    return "Channel key must contain only lowercase letters, numbers, and hyphens.";
  }

  // Check length.
  if(key.length > 50) {

    return "Channel key must be 50 characters or less.";
  }

  // Check for duplicates when adding new channel.
  if(isNew && isUserChannel(key)) {

    return "A new channel's key must differ from the key of every channel you have added or changed.";
  }

  return undefined;
}

/**
 * Validates a channel number for range and uniqueness. Returns an error message if invalid, undefined if valid. Empty string means no channel number (valid).
 * This is the single source of truth for channel number validation, shared by the full edit handler and the inline-edit handler.
 * @param value - The channel number as a string (from form input or inline edit). Empty means "no number."
 * @param excludeKey - The channel key being edited, excluded from the duplicate check.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelNumber(value: string, excludeKey: string): string | undefined {

  if(!value) {

    return undefined;
  }

  const num = parseInt(value, 10);

  if(Number.isNaN(num) || (num < 1) || (num > 99999)) {

    return "Channel number must be between 1 and 99999.";
  }

  for(const entry of getChannelListing()) {

    if((entry.channel.channelNumber === num) && (entry.key !== excludeKey)) {

      return "Channel '" + entry.key + "' already uses this channel number.";
    }
  }

  return undefined;
}

// The sentence that refuses an empty URL where one is required.
export const URL_REQUIRED_MESSAGE = "URL is required.";

// The sentence the URL validators share for a URL the URL parser refuses.
export const MALFORMED_URL_MESSAGE = "URL must be a complete web address, such as https://example.com.";

/**
 * Validates a channel URL.
 * @param url - The URL to validate.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelUrl(url: string): string | undefined {

  // Check for empty URL.
  if(!url || (url.trim() === "")) {

    return URL_REQUIRED_MESSAGE;
  }

  // Check URL format.
  try {

    const parsed = new URL(url);

    // Only allow http and https protocols.
    if(!hasWebScheme(parsed.protocol)) {

      return "URL must use http or https protocol.";
    }
  } catch {

    return MALFORMED_URL_MESSAGE;
  }

  return undefined;
}

/**
 * Validates a channel name.
 * @param name - The name to validate.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelName(name: string): string | undefined {

  // Check for empty name.
  if(!name || (name.trim() === "")) {

    return "Channel name is required.";
  }

  // Check length.
  if(name.length > 100) {

    return "Channel name must be 100 characters or less.";
  }

  return undefined;
}

/**
 * Validates a profile name.
 * @param profile - The profile name to validate (can be empty for autodetect).
 * @param isKnownProfile - Predicate answering whether a profile name exists. Callers test each name against the single builtin lookup plus the user's own
 * profiles, so that a channel may reference a provider profile as well as a general or user-defined one.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelProfile(profile: string | undefined, isKnownProfile: (name: string) => boolean): string | undefined {

  // Empty profile means autodetect, which is valid.
  if(!profile || (profile.trim() === "")) {

    return undefined;
  }

  /* Check if profile exists. The message states the rule and names no profile. The set of acceptable names includes the provider profiles, which the web UI's
   * profile picker deliberately omits, so spelling that set out here would offer names the picker will never present. The picker is the discovery surface for a
   * valid profile name.
   */
  if(!isKnownProfile(profile)) {

    return "The profile must be a builtin or custom profile.";
  }

  return undefined;
}

/**
 * Result of validating imported channels.
 */
export interface ChannelsValidationResult {

  // The validated channels if valid. Import produces a full Channel definition for a channel and a binding beside its canonicalKey for a variant, never a delta.
  channels: ChannelMap;

  // Validation error messages.
  errors: string[];

  // True if validation passed.
  valid: boolean;
}

/**
 * Answers the sentence an import refuses a variant with, or undefined when a file may hold it. A variant takes its identity from its canonical, which the file or the
 * catalog must hold as a channel of its own, because a variant naming anything else would dangle. A catalog key holds only that channel's own entry, because a stored
 * canonicalKey wins over the catalog's and would move the catalog channel under another. The export reads the same answer and leaves out a variant this refuses.
 * @param key - The entry's key.
 * @param canonicalKey - The canonical the entry names.
 * @param file - The file's channels, by key.
 * @returns The refusal's sentence, or undefined when the entry stands.
 */
export function describeVariantRefusal(key: string, canonicalKey: string, file: Record<string, unknown>): string | undefined {

  const isCanonical = (entry: unknown): boolean => isPlainObject(entry) && (entry["canonicalKey"] === undefined);

  if((canonicalKey === key) || (!isCanonical(ownEntry(file, canonicalKey)) && !isCanonical(ownEntry(PREDEFINED_CHANNELS, canonicalKey)))) {

    return "A variant must name a channel this file or the catalog holds.";
  }

  const catalogEntry = ownEntry(PREDEFINED_CHANNELS, key);

  return (catalogEntry && (catalogEntry.canonicalKey !== canonicalKey)) ? "A catalog key can only hold that channel's own entry." : undefined;
}

/**
 * Validates an imported channels object for structure and content.
 * @param data - The raw imported data to validate.
 * @param isKnownProfile - Predicate answering whether a referenced profile name exists, passed through to the per-channel profile check.
 * @returns Validation result with errors if invalid.
 */
export function validateImportedChannels(data: unknown, isKnownProfile: (name: string) => boolean): ChannelsValidationResult {

  const errors: string[] = [];

  // Check that input is an object.
  if(!isPlainObject(data)) {

    return { channels: {}, errors: ["A channels file must be a JSON object."], valid: false };
  }

  const channels: ChannelMap = {};
  const entries = Object.entries(data);

  for(const [ key, value ] of entries) {

    // Validate key format. A key the store already holds is accepted whatever its form, so a channel saved before the key rule stays importable, and a store
    // that holds one re-imports its own export.
    const keyError = isUserChannel(key) ? undefined : validateChannelKey(key, false);

    if(keyError) {

      errors.push("Channel '" + key + "': " + keyError);

      continue;
    }

    // Check that value is an object.
    if(!isPlainObject(value)) {

      errors.push("Channel '" + key + "': A channel must be a JSON object.");

      continue;
    }

    const channelData = value;

    // A variant takes its identity from its canonical, so only a channel with no canonicalKey needs a name.
    const canonicalKey = (typeof channelData["canonicalKey"] === "string") ? sanitizeString(channelData["canonicalKey"]) : undefined;
    let cleanName = "";

    if(canonicalKey === undefined) {

      // Validate required name field. Sanitize after type check to strip non-printable characters from imported data.
      if((typeof channelData["name"] !== "string") || (channelData["name"].trim() === "")) {

        errors.push("Channel '" + key + "': name is required.");

        continue;
      }

      cleanName = sanitizeString(channelData["name"]);

      const nameError = validateChannelName(cleanName);

      if(nameError) {

        errors.push("Channel '" + key + "': " + nameError);

        continue;
      }
    } else {

      const refusal = describeVariantRefusal(key, canonicalKey, data);

      if(refusal) {

        errors.push("Channel '" + key + "': " + refusal);

        continue;
      }
    }

    // Validate required url field. Sanitize after type check.
    if((typeof channelData["url"] !== "string") || (channelData["url"].trim() === "")) {

      errors.push("Channel '" + key + "': url is required.");

      continue;
    }

    const cleanUrl = sanitizeString(channelData["url"]);

    const urlError = validateChannelUrl(cleanUrl);

    if(urlError) {

      errors.push("Channel '" + key + "': " + urlError);

      continue;
    }

    // Validate optional profile field. Sanitize after type check.
    const profile = (typeof channelData["profile"] === "string") ? sanitizeString(channelData["profile"]) : undefined;
    const profileError = validateChannelProfile(profile, isKnownProfile);

    if(profileError) {

      errors.push("Channel '" + key + "': " + profileError);

      continue;
    }

    // A variant stores what a service tunes and nothing of the identity a resolved export carries beside it, as a variant the browse modal writes does.
    if(canonicalKey !== undefined) {

      channels[key] = { canonicalKey, url: cleanUrl, ...(profile ? { profile } : {}),
        ...((typeof channelData["channelSelector"] === "string") ? { channelSelector: sanitizeString(channelData["channelSelector"]) } : {}) };

      continue;
    }

    // Build validated channel with sanitized values.
    const channel: UserChannel = {

      name: cleanName,
      url: cleanUrl
    };

    if(profile) {

      channel.profile = profile;
    }

    // Include optional fields if present. Sanitize string values to strip non-printable characters.
    if(typeof channelData["stationId"] === "string") {

      channel.stationId = sanitizeString(channelData["stationId"]);
    }

    if(typeof channelData["channelSelector"] === "string") {

      channel.channelSelector = sanitizeString(channelData["channelSelector"]);
    }

    // Validate optional channelNumber field (range and type).
    if(channelData["channelNumber"] !== undefined) {

      const num = Number(channelData["channelNumber"]);

      if(!Number.isInteger(num) || (num < 1) || (num > 99999)) {

        errors.push("Channel '" + key + "': channelNumber must be an integer between 1 and 99999.");

        continue;
      }

      channel.channelNumber = num;
    }

    // Validate optional tvgShift field (must be a finite number). Negative values are valid (e.g., a West Coast feed viewed from the East).
    if(channelData["tvgShift"] !== undefined) {

      const shift = Number(channelData["tvgShift"]);

      if(!Number.isFinite(shift)) {

        errors.push("Channel '" + key + "': tvgShift must be a finite number.");

        continue;
      }

      channel.tvgShift = shift;
    }

    channels[key] = channel;
  }

  // Validate channelNumber uniqueness across all imported channels. We check after building the full map so that all duplicates are reported. channelNumber
  // is identity (canonical-only by architectural principle), so a variant carries none, and the StoredChannelMap is typed as the union, so we narrow with an
  // in-check before reading.
  const numberToKey = new Map<number, string>();

  for(const [ key, channel ] of Object.entries(channels)) {

    if(!("channelNumber" in channel) || (channel.channelNumber === undefined)) {

      continue;
    }

    const existing = numberToKey.get(channel.channelNumber);

    if(existing) {

      errors.push("Channel '" + key + "': Channel '" + existing + "' already uses this channelNumber.");
    } else {

      numberToKey.set(channel.channelNumber, key);
    }
  }

  return { channels, errors, valid: errors.length === 0 };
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

/* Test-only export barrel. The helpers below are intentionally file-private for production code - the resolver, normalizer, and migration classifier are
 * internal building blocks, and exposing them as public API would invite misuse from routes and streaming code that should be going through the higher-level
 * functions above. Unit tests need direct access to exercise each building block in isolation, so they reach in through this named export. Production code
 * must not import from this barrel; its shape is not stable and its presence in the module carries no API guarantee.
 */
export const __internalForTests = {

  applyOverlayKernel,
  buildResolvedCanonicals,
  channelsMigrations,
  classifyEntry,
  collectDuplicateVariants,
  collectLegacyVariantStamps,
  detectIdentityFieldLoss,
  filterToDeltaSurface,
  getAllowedFieldsForShape,
  getMergedChannelMap,
  normalizeChannelDeltas,
  normalizeEntryAgainstBase,
  overlayDelta,
  overlayVariantBinding,
  parseChannelsFile,
  prepareChannelsForWrite,
  resolveVariant,
  stripNulls,
  validateChannelsIntegrity,
  warnDanglingCanonical
};
