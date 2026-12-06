/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loadedChannels.ts: The loaded channels and tag registry, the boot load and the write transaction that assign them, and the merged channel map they build, with its
 * dangling-variant warning.
 */

import { CONFIG, writeProcessFields } from "../../settings/configuration.ts";
import type { ChannelSourceChoice, Nullable, ResolvedChannelMap, StoredChannelMap } from "../../../types/index.ts";
import { LOG, containsNonPrintable, ownEntry, tellObserver } from "../../../utils/index.ts";
import { PREDEFINED_SUFFIX, applyServiceOrder, buildServiceGroups, choiceNames, defaultServiceOrder, getChannelSources, holdsCustomSource, isSameNaming, mapChoiceSources,
  pruneChoice, readEligibleSources, readNameCarry, setChannelSources } from "../../services/services.ts";
import { buildResolvedCanonicals, classifyEntry, resolveStoredChannel, resolveVariant } from "../channelResolution.ts";
import { channelsStore, readChannels } from "./channelsFile.ts";
import { composeStoredSources, indexStoredVariants, mapStoredChoice, readStoredSources, storedCanonicalOf } from "./storedSources.ts";
import { hasCanonicalBindingOverlap, normalizeChannelDeltas } from "./normalize.ts";
import { isHeldChannel, isPredefinedChannel, isRemovableSource } from "../predefinedChannels.ts";
import type { ChannelsFileData } from "./channelsFile.ts";
import { PREDEFINED_CHANNELS } from "../catalog.ts";
import type { SourceEntry } from "../../services/services.ts";
import type { TagRegistry } from "../userChannels.shared.ts";
import { isDeepStrictEqual } from "node:util";
import { markSetupCompleted } from "../pageState.ts";

/* Changes made through the web UI take effect immediately for new stream requests.
 */

/* These functions handle reading and writing the channels file. All operations are async and handle errors gracefully.
 */

// Module-level storage for loaded user channels. This is populated at startup and used by getAllChannels(). Entries can be full Channel definitions or
// ChannelDelta overrides for predefined channels.
export let loadedUserChannels: StoredChannelMap = {};
let userChannelsParseError = false;
let userChannelsParseErrorMessage: string | undefined;

// Module-level tag registry state. Tracks user-created tags and user-deleted predefined tags. The runtime vocabulary is computed by getActiveTagVocabulary().
export let loadedTagRegistry: TagRegistry = { deletedTags: [], tags: [] };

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
export function warnDanglingCanonical(variantKey: string, canonicalKey: string): void {

  const token = danglingToken(variantKey, canonicalKey);

  if(warnedDanglingVariants.has(token)) {

    return;
  }

  warnedDanglingVariants.add(token);

  LOG.warn("Channel variant '%s' references missing canonical '%s'. Preserving the variant as-is; restore the canonical or remove the variant to clear this.",
    variantKey, canonicalKey);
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
export async function writeChannels(fn: (data: ChannelsFileData) => void, { recorder, restore = false }: ChannelsWriteOptions = {}): Promise<void> {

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
async function runStartupChannelsCleanup(staleSelections: readonly string[]): Promise<void> {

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

/* User channels are loaded at server startup and stored in module-level state. This avoids repeated file reads during request handling.
 */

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
