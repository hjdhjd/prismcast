/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelCustomizations.ts: Where each customized field of a channel is stored and what it would reset to.
 */

import type { Channel, CustomizableField, StoredChannel } from "../../types/index.ts";
import { PREDEFINED_CHANNELS } from "./catalog.ts";
import { getAllowedFieldsForShape } from "./channelResolution.ts";
import { getChannelEffectiveTags } from "./tagRegistry.ts";
import { getEffectiveHdhrEnabled } from "./userChannels.ts";
import { getFirstSource } from "../services/services.ts";
import { loadedUserChannels } from "./store/loadedChannels.ts";
import { ownEntry } from "../../utils/index.ts";
import { pickIdentityFields } from "./channelIdentity.ts";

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
