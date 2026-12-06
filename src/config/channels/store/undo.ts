/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * undo.ts: The recorded write of the channels file and the Undo that puts it back.
 */

import type { ChannelsRestore, ChannelsWriteRecord, EntryChange } from "./writeRecords.ts";
import { UNCHANGED_RECORD, listChange } from "./writeRecords.ts";
import { composeStoredSources, indexStoredVariants, settleChannelSources } from "./storedSources.ts";
import { isHeldChannel, isPredefinedChannel } from "../predefinedChannels.ts";
import { sortedRegistry, tagVocabulary, tagsMatch } from "../tags.ts";
import type { ChannelsFileData } from "./channelsFile.ts";
import type { Nullable } from "../../../types/index.ts";
import type { SourceEntry } from "../../services/services.ts";
import { isDeepStrictEqual } from "node:util";
import { ownEntry } from "../../../utils/index.ts";
import { writeChannels } from "./loadedChannels.ts";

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

// A stored entry read field by field, as a record compares and puts back a channel's entry and a choice alike.
type StoredFields = Readonly<Record<string, unknown>>;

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
