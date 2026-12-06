/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * writeRecords.ts: The records of what one write of the channels file changed, which an Undo puts back.
 */

import type { TagRegistry } from "../userChannels.shared.ts";
import { isDeepStrictEqual } from "node:util";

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
export const UNCHANGED_RECORD: ChannelsWriteRecord = { channelSources: {}, channels: {}, tagRegistry: { deletedTags: { added: [], removed: [] },
  tags: { added: [], removed: [] } } };

/**
 * Reports whether a write's record names no change, so its answer carries no record.
 * @param record - The record.
 * @returns True when the write changed nothing.
 */
export function isUnchangedRecord(record: ChannelsWriteRecord): boolean {

  return isDeepStrictEqual(record, UNCHANGED_RECORD);
}

// What a write changed of a list of names, read from the list as it stood before the write and as it stands after.
export function listChange(was: readonly string[], now: readonly string[]): ListChange {

  return { added: now.filter((name) => !was.includes(name)), removed: was.filter((name) => !now.includes(name)) };
}
