/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelForm.ts: Domain logic for channel form submissions (add, edit, inline edit, revert).
 *
 * The channel save/edit flow answers questions that are logically independent of HTTP concerns:
 *
 * - Do the submitted values match an existing channel definition? (This detects no-op saves and which sources a save changed.)
 * - How does the submission differ from the predefined base? (Delta computation for storing user overrides.)
 *
 * These decisions are kept here - in a dedicated module that the route handlers delegate to - so the handlers read as thin adapters while the comparison logic stays
 * testable, typed, and discoverable. This file imports from userChannels.ts, tags.ts and tagRegistry.ts but none of them imports it, so adding new comparisons here never
 * creates a circular dependency.
 */

import type { ChannelDelta, ResolvedChannel } from "../../types/index.ts";
import { getChannelEffectiveTags } from "./tagRegistry.ts";
import { getEffectiveHdhrEnabled } from "./userChannels.ts";
import { isDeepStrictEqual } from "node:util";
import { sortTags } from "./tags.ts";

/**
 * Order-independent equality of two tag arrays. Ordering is delegated to sortTags, the one tag order the English collation gives, so that policy lives in exactly
 * one place; the resulting arrays are then compared for exact, case-sensitive content equality, so ["abc"] and ["ABC"] are not equal here. This function is about
 * equality, not ordering, and stays out of the "how do we sort tags" decision.
 * @param a - The first tag array.
 * @param b - The second tag array.
 * @returns True when the arrays contain the same tags, compared order-independently with case-sensitive value equality.
 */
export function tagsEqual(a: readonly string[], b: readonly string[]): boolean {

  if(a.length !== b.length) {

    return false;
  }

  return isDeepStrictEqual(sortTags(a), sortTags(b));
}

/**
 * Normalized form values submitted for a channel save. String fields use "" for empty (matching HTML form inputs). channelNumber uses undefined for empty.
 * hdhrEnabled defaults to true when absent from the form (a checkbox is only submitted when checked, but our form includes a hidden input for the unchecked state).
 * forceCapture takes the inverse convention: its default is false, so the form carries no hidden input and an absent field simply means unchecked. Forcing
 * capture is the exception rather than the norm, which is what keeps the stored shape sparse - an untouched channel stores nothing for it.
 */
export interface ChannelFormValues {

  readonly channelNumber: number | undefined;
  readonly channelSelector: string;
  readonly forceCapture: boolean;
  readonly guideTitle: string;
  readonly hdhrEnabled: boolean;
  readonly logoUrl: string;
  readonly name: string;
  readonly profile: string;
  readonly stationId: string;
  readonly url: string;
}

// The form values that say how one source reaches a channel, which a save holds per source.
export type ChannelBindingValues = Pick<ChannelFormValues, "channelSelector" | "profile" | "url">;

/* Scalar field list shared by channelMatches and computePredefinedDelta. Keeping these in one const ensures both functions iterate the same field set, so adding
 * a string-valued scalar field to ChannelFormValues needs only a line here. A boolean or numeric field also needs its normalization case in channelScalar, and a
 * write rule in computePredefinedDelta if it does not use the null-clearing idiom. The `satisfies` constraint validates every entry is a real key on both
 * ResolvedChannel (for reads via channelScalar) and ChannelDelta (for writes in computePredefinedDelta), so renaming or removing a field surfaces here at compile
 * time rather than silently orphaning the iteration.
 */
const FORM_SCALAR_FIELDS = [

  "channelNumber", "channelSelector", "forceCapture", "guideTitle", "hdhrEnabled", "logoUrl", "name", "profile", "stationId", "url"
] as const satisfies readonly (keyof ResolvedChannel & keyof ChannelDelta)[];

type FormScalarField = (typeof FORM_SCALAR_FIELDS)[number];

// The binding half of the scalar fields, each held to the channel's own binding by bindingMatches.
const FORM_BINDING_FIELDS = [ "channelSelector", "profile", "url" ] as const satisfies readonly (FormScalarField & keyof ChannelBindingValues)[];

/**
 * Reads the comparable value for a scalar form field from a channel record. String fields default to "" when absent (matching the form's empty representation).
 * hdhrEnabled is derived as (value !== false), matching the form's default-true semantics. forceCapture is derived as (value === true), matching its opposite
 * default-false semantics. channelNumber stays number | undefined, matching the form's empty representation. This normalization lets us compare form values
 * against channel records with strict equality.
 * @param channel - The channel to read from.
 * @param field - The scalar field name.
 * @returns The comparable value as a boolean, number, string, or undefined.
 */
function channelScalar(channel: ResolvedChannel, field: FormScalarField): boolean | number | string | undefined {

  switch(field) {

    case "channelNumber": {

      return channel.channelNumber;
    }

    case "forceCapture": {

      // Absent means the channel uses native extraction where it is eligible, so anything other than an explicit true reads as unchecked.
      return channel.forceCapture === true;
    }

    case "hdhrEnabled": {

      return getEffectiveHdhrEnabled(channel);
    }

    default: {

      // At this point the field is narrowed to a string-valued Channel key. Default to "" so the comparison matches the form's empty representation.
      return channel[field] ?? "";
    }
  }
}

/**
 * Checks whether submitted form values (scalars plus tags) match a channel's current definition. Uses channelScalar for field normalization and
 * getChannelEffectiveTags for tag comparison so only vocabulary-filtered tags participate - matching the edit form's pre-populated view. tagsEqual sorts both
 * sides defensively, so callers do not need to pre-sort.
 * @param channel - The channel to compare against.
 * @param formValues - The normalized form values.
 * @param tags - The tag array submitted with the form.
 * @returns True when every scalar field and the tag set match the channel's effective state.
 */
export function channelMatches(channel: ResolvedChannel, formValues: ChannelFormValues, tags: readonly string[]): boolean {

  for(const field of FORM_SCALAR_FIELDS) {

    if(formValues[field] !== channelScalar(channel, field)) {

      return false;
    }
  }

  // Tags comparison uses vocabulary-filtered effective tags so the comparison isn't thrown off by tags that exist on the channel but are hidden from the active
  // vocabulary (e.g., deleted predefined tags still stored on a predefined channel definition). Order-independent via tagsEqual.
  return tagsEqual(tags, getChannelEffectiveTags(channel));
}

/**
 * Checks whether a source's submitted binding matches what the source resolves to, identity aside, which is what tells a save the sources it changed.
 * @param channel - The source's resolved channel.
 * @param binding - The binding submitted for it.
 * @returns True when each binding field matches.
 */
export function bindingMatches(channel: ResolvedChannel, binding: ChannelBindingValues): boolean {

  return FORM_BINDING_FIELDS.every((field) => binding[field] === channelScalar(channel, field));
}

/**
 * Computes a ChannelDelta representing the difference between submitted form values and the predefined base. Fields that differ from the base are stored in the
 * delta; fields that are cleared (empty string or undefined) are stored as null so the normalizer preserves the explicit clear (absent field means inherit;
 * null means override to "no value"). Tags are compared separately against the base's effective tags and stored as null when cleared. forceCapture is the one
 * exception to the clearing rule: it stores only its enabled state, and leaving it out of the delta is what turns it off.
 * @param predefinedBase - The canonical predefined channel to diff against.
 * @param formValues - The normalized form values.
 * @param tags - The tag array submitted with the form. Internal comparison via tagsEqual sorts defensively; caller does not need to pre-sort.
 * @returns The computed delta.
 */
export function computePredefinedDelta(predefinedBase: ResolvedChannel, formValues: ChannelFormValues, tags: readonly string[]): ChannelDelta {

  const delta: ChannelDelta = {};

  // Typed delta assignment helper. The delta interface has Nullable<T> on every field; this cast bridges the FORM_SCALAR_FIELDS string iteration to the strongly
  // typed delta shape.
  const deltaWrite = delta as Record<string, boolean | number | string | null | undefined>;

  for(const field of FORM_SCALAR_FIELDS) {

    if(formValues[field] === channelScalar(predefinedBase, field)) {

      continue;
    }

    /* forceCapture stores only the enabled state and never a clearing null. No catalog entry declares the field, so the comparison base always reads false and
     * the only way to reach this write is a checked box. Turning it off is expressed by leaving the field out of the delta: every save path through here
     * replaces the stored entry wholesale, so omission is what clears it. The null-clearing idiom the other fields use matters in PATCH's merge-into-existing
     * path, which this field deliberately does not join.
     */
    if(field === "forceCapture") {

      deltaWrite[field] = true;

      continue;
    }

    const formVal = formValues[field];

    // Empty string or undefined means "clear this field" - store null so the normalizer preserves the explicit clear through the delta model.
    deltaWrite[field] = ((formVal === "") || (formVal === undefined)) ? null : formVal;
  }

  // Tags delta: compare against the base's effective (vocabulary-filtered) tags. Using effective tags prevents editing an unrelated field from baking a
  // vocabulary deletion into the stored delta. sortTags on the stored value mirrors PATCH and transformChannelTags, keeping the storage order that the channels
  // normalizer's JSON.stringify equality relies on.
  if(!tagsEqual(tags, getChannelEffectiveTags(predefinedBase))) {

    delta.tags = (tags.length > 0) ? sortTags(tags) : null;
  }

  return delta;
}
