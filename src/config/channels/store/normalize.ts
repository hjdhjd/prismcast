/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * normalize.ts: The write-time normalizer of the channels file's entries and the heal of overlapping variant bindings.
 */

import type { Channel, ChannelDelta, ResolvedChannel, StoredChannel, StoredChannelMap } from "../../../types/index.ts";
import { DELTA_ALLOWED_FIELDS, buildResolvedCanonicals, classifyEntry, filterToDeltaSurface, overlayVariantBinding } from "../channelResolution.ts";
import { LOG, extractDomain, ownEntry } from "../../../utils/index.ts";
import { PREDEFINED_CHANNELS, getCatalogVariantKeys } from "../catalog.ts";
import { pickBindingFields, pickIdentity, pickIdentityFields } from "../channelIdentity.ts";
import { CHANNEL_BINDING_KEYS } from "../../../types/index.ts";
import type { ChannelsFileData } from "./channelsFile.ts";
import { isDeepStrictEqual } from "node:util";
import { isSameService } from "../../services/services.ts";
import { promoteSource } from "./storedSources.ts";
import { sortTags } from "../tags.ts";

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
export function normalizeEntryAgainstBase(stored: StoredChannel, base: Channel): StoredChannel | null {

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

/**
 * Strips null fields from a stored entry. Null is a delta-only convention meaning "clear this field on the base"; without a base to clear against, nulls
 * have no meaning and get dropped. Used by normalizeChannelDeltas for standalone user channels and for dangling-canonical variants that fall back to
 * standalone-style normalization.
 * @param stored - The raw stored entry.
 * @returns The entry with null-valued fields removed.
 */
export function stripNulls(stored: StoredChannel): StoredChannel {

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
export function hasCanonicalBindingOverlap(channels: StoredChannelMap): boolean {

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
export function normalizeChannelDeltas(data: ChannelsFileData, carry?: (canonicalKey: string) => void): void {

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
