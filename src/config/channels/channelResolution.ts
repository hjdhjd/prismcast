/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelResolution.ts: How a stored channel entry resolves against the catalog: the entry classification, the delta surface, the overlay kernel, and the variant and
 * canonical resolution.
 */

import { CHANNEL_BINDING_KEYS, DELTA_ELIGIBLE_BINDING_KEYS, DELTA_ELIGIBLE_IDENTITY_KEYS } from "../../types/index.ts";
import type { Channel, ResolvedChannel, ResolvedChannelMap, StoredChannel, StoredChannelMap } from "../../types/index.ts";
import { PREDEFINED_CHANNELS } from "./catalog.ts";
import { ownEntry } from "../../utils/index.ts";
import { pickIdentity } from "./channelIdentity.ts";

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
export function classifyEntry(key: string, stored: StoredChannel | undefined): EntryClassification {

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
export function getAllowedFieldsForShape(key: string, stored: StoredChannel): ReadonlySet<string> {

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
export function filterToDeltaSurface(key: string, stored: StoredChannel): { filtered: StoredChannel; stripped: readonly string[] } {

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
export function resolveVariant(canonical: ResolvedChannel, predefined: Channel | undefined, stored: StoredChannel | undefined): ResolvedChannel {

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
export function buildResolvedCanonicals(stored: StoredChannelMap): ResolvedChannelMap {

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

// Variant overlay allowlist used by the resolver (overlayVariantBinding). The resolver runs against catalog data merged with user storage, and predefined
// variants legitimately carry DOM-hook binding fields (dismissSelector, scrollSelector, etc.) set by the catalog flattener. So the resolver's allowlist is the
// FULL binding partition, NOT the delta-eligible subset - this is correct domain asymmetry: the resolver accepts catalog-domain data, while storage filtering
// (filterToDeltaSurface) restricts to user-domain data. Identity fields encountered in a variant entry are silently dropped here - canonical's identity always
// wins by construction.
const VARIANT_OVERLAY_ALLOWED_FIELDS = new Set<string>(CHANNEL_BINDING_KEYS);

// The runtime delta surface: every field that may legitimately appear in a stored ChannelDelta override. Derived from the partition arrays in types/channels.ts
// so adding or removing a delta-eligible field in one place propagates everywhere. Typed as Set<string> for ergonomics at .has() call sites that take string-keyed
// values from Object.entries iteration; the contents are statically-known CustomizableField values via the spread below.
export const DELTA_ALLOWED_FIELDS = new Set<string>([ ...DELTA_ELIGIBLE_IDENTITY_KEYS, ...DELTA_ELIGIBLE_BINDING_KEYS ]);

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
export function overlayDelta(base: ResolvedChannel, stored: StoredChannel): ResolvedChannel {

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
export function applyOverlayKernel(base: ResolvedChannel, stored: StoredChannel,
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
export function overlayVariantBinding(base: ResolvedChannel, stored: StoredChannel): ResolvedChannel {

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
