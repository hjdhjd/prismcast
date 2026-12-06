/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelsFile.ts: The channels file's shape, its parse, serialize and integrity check, and its file store.
 */

import { CURRENT_CHANNELS_SCHEMA_VERSION, channelsMigrations } from "./migrations.ts";
import type { Channel, ChannelSourceChoice, StoredChannelMap } from "../../../types/index.ts";
import { LOG, isPlainObject, ownEntry } from "../../../utils/index.ts";
import { CHANNEL_IDENTITY_KEYS } from "../../../types/index.ts";
import { PREDEFINED_CHANNELS } from "../catalog.ts";
import type { TagRegistry } from "../userChannels.shared.ts";
import type { ValidationIssue } from "../../persistence.ts";
import { createFileStore } from "../../persistence.ts";
import { getChannelsFilePath } from "../../paths.ts";
import { isDeepStrictEqual } from "node:util";
import { mapChoiceSources } from "../../services/services.ts";
import { sortTags } from "../tags.ts";

/* The channels file is separate from the config file to keep channel definitions independent of server settings.
 */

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

/* Transactional store for channels.json. The store uses a compound type that carries channel data alongside metadata (channelSources, tagRegistry). The parse
 * function extracts the channel data and its metadata fields from the JSON file. The mutateChannels() wrapper normalizes predefined channel deltas before the
 * write and adapts the compound type so callers work directly with StoredChannelMap. The beforeWrite hook (prepareChannelsForWrite) derives every field of the
 * on-disk shape from the mutation's data envelope itself, never from module state.
 */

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
 * Parses raw channels.json content into the compound data type. Extracts channel entries, source choices, a file's service selections from before schema 5, tag
 * registry, and framework metadata (schemaVersion, migrationsApplied) from the top-level JSON object. Also performs structural normalization for legacy field/key naming
 * so consumer code only sees the current shape; the schemaVersion progression governs when the cleanup is persisted to disk via the migration framework.
 * @param raw - The raw JSON string from the file.
 * @returns The parsed compound data.
 */
export function parseChannelsFile(raw: string): ChannelsFileData {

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

/**
 * Prepares channels data for writing to disk. This is a pure function of the passed envelope: channels, schemaVersion, migrationsApplied, channelSources,
 * and tagRegistry are all sourced from `data`, never from module-state caches. The framework guarantees `data` is the source of truth at write time, so reading
 * module state here would be a side channel that breaks correctness when the boot persist runs before module state is populated. Delta normalization is handled
 * by mutateChannels() before the data reaches this hook.
 * @param data - The compound channels data with already-normalized channels.
 * @returns The serializable output with channels and current metadata.
 */
export function prepareChannelsForWrite(data: ChannelsFileData): unknown {

  // Pure function of data. The framework guarantees data is the source of truth at write time - channelSources and tagRegistry come from data, never from module state.
  // Module-state caches in services.ts and loadedChannels.ts are downstream of this writer (hydrated post-mutate from the same data), so reading them here would be a
  // side channel that breaks correctness when the boot persist runs before module state is populated.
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
export function validateChannelsIntegrity(prev: ChannelsFileData, next: ChannelsFileData): ValidationIssue[] {

  return detectIdentityFieldLoss(prev.channels, next.channels).map((loss): ValidationIssue => ({

    category: "identity-field-loss",
    description: loss + " would be silently cleared without canonical fallback",
    severity: "warning"
  }));
}

// Transactional store instance for channels.json.
export const channelsStore = createFileStore<ChannelsFileData>({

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
export function detectIdentityFieldLoss(before: StoredChannelMap, after: StoredChannelMap): string[] {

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
