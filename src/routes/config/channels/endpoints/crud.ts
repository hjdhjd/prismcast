/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * crud.ts: RESTful CRUD endpoints for individual channel records.
 *
 * Each handler is a thin adapter: a write parses the typed body, delegates decisions to the channelForm domain helpers, writes through mutateChannels and
 * responds with an envelope patch, and the read renders the channel's edit form and answers it in the envelope.
 *
 * Endpoints:
 *   POST   /config/channels                  - Create a new user channel.
 *   GET    /config/channels/:key/edit-form   - The channel's edit form, built when the user opens Edit.
 *   PUT    /config/channels/:key             - Full replace/edit. Decides between revert, variant revert, or delta override based on submitted values.
 *   DELETE /config/channels/:key             - Delete a user channel.
 *   POST   /config/channels/:key/revert      - Revert a predefined channel override to defaults.
 *   PATCH  /config/channels/:key             - Partial update (inline cell edits: channelNumber, stationId, hdhrEnabled, tags).
 */
import type { ChannelDelta, ResolvedChannel, StoredChannel } from "../../../../types/index.ts";
import type { Express, Request, Response } from "express";
import { LOG, ownEntry, sanitizeString } from "../../../../utils/index.ts";
import { M3U_FIELDS, playlistHintForChange, playlistHintForDelta, playlistHintForStored } from "../http/playlistHint.ts";
import { NotFoundRefusalError, readRequestBody, readTextField, sendFormErrors, sendNotFoundError, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { admitCustomSource, applyChannelDelta, clearChannelOverrides, dropRevertedSources, getPredefinedChannel, inferTargetVariant, intersectBindingDeltas,
  isHeldChannel, isPredefinedChannel, isUserChannel, mutateChannels, normalizeTags, parseTagInput, promoteSource, removeUserChannel, replaceVariantBinding,
  validateChannelKey, validateChannelName, validateChannelNumber, validateChannelProfile, validateChannelUrl } from "../../../../config/userChannels.ts";
import { channelMatches, computePredefinedDelta, findMatchingVariant } from "../../../../config/channelForm.ts";
import { getFirstSource, getResolvedChannel } from "../../../../config/services.ts";
import { pickBindingFields, pickIdentityFields } from "../../../../config/channelIdentity.ts";
import type { ChannelFormValues } from "../../../../config/channelForm.ts";
import { PREDEFINED_CHANNELS } from "../../../../channels/index.ts";
import type { UserChannel } from "../../../../config/userChannels.ts";
import { buildServiceFilterWarning } from "../http/serviceWarning.ts";
import { generateChannelEditRow } from "../table.ts";
import { getProfiles } from "../../../../config/profiles.ts";
import { isKnownProfile } from "../../../../config/userProfiles.ts";
import { route } from "../http/handler.ts";
import { updateChannelLogo } from "../../../../streaming/showInfo.ts";

/* Single source of truth for fields that PATCH /config/channels/:key accepts. The tuple is the one place an inline-editable field is declared; the InlineEditBody
 * shape and the INLINE_EDIT_LABELS record each derive from it. Adding a new inline-editable field is a single-line change to the tuple plus a label entry and the
 * field's case in readInlineEdit, which the compiler requires because that switch answers every field. The `satisfies` constraint validates every entry is a
 * real ChannelDelta key (PATCH writes through the delta model), so renaming or removing a field surfaces here at compile time rather than silently orphaning
 * the allowlist.
 */
const INLINE_EDIT_FIELDS = [ "channelNumber", "hdhrEnabled", "stationId", "tags" ] as const satisfies readonly (keyof ChannelDelta)[];

type InlineEditField = (typeof INLINE_EDIT_FIELDS)[number];

/* Inline-edit body shape accepted by PATCH /config/channels/:key. Derived from INLINE_EDIT_FIELDS so adding a field to the tuple automatically extends the
 * accepted body without a separate manual update. Each field is optional and reads as unknown, because the body is the client's JSON: the handler requires
 * exactly one to be present per request and checks its type before storing it as the field's ChannelDelta type.
 */
type InlineEditBody = Partial<Record<InlineEditField, unknown>>;

// The value each inline-editable field stores: its ChannelDelta type, a value to set or null to clear the field.
type InlineEditValues = { readonly [F in InlineEditField]: Exclude<ChannelDelta[F], undefined> };

/* One valid inline edit: its field and the one-field delta the write stores, with a member per inline-editable field, so the delta always holds its field. The
 * field is carried beside the delta because the compiler relates a key to its value only within one member, which is how storedValueOf reads the stored value.
 */
type InlineEdit<F extends InlineEditField = InlineEditField> = { [K in F]: { readonly field: K; readonly update: Readonly<Record<K, InlineEditValues[K]>> } }[F];

// The sentence a channel write answers when neither the predefined catalog nor the channel store holds the key as its own entry.
export const UNHELD_CHANNEL_MESSAGE = "Only a channel in the channel list can be changed.";

// Human-readable labels for inline-edit fields, used in the success message and log line. Record<InlineEditField, ...> enforces completeness at compile time.
const INLINE_EDIT_LABELS: Record<InlineEditField, string> = {

  channelNumber: "Channel number",
  hdhrEnabled: "HDHR lineup",
  stationId: "Station ID",
  tags: "Tags"
};

/* The optional fields of the channel form that POST and PUT on /config/channels read, the checkboxes and the tag list among them. The page posts every field as text,
 * so an optional field present as anything else is a malformed request the routes refuse before the parse, which would read it as absent and so leave it off a
 * new channel or clear its stored value on an edit. The `satisfies` constraint holds every entry to a real form field or the tag list, so renaming a field
 * surfaces here at compile time.
 */
const CHANNEL_FORM_OPTIONAL_FIELDS = [

  "channelNumber", "channelSelector", "forceCapture", "guideTitle", "hdhrEnabled", "logoUrl", "profile", "stationId", "tags"
] as const satisfies readonly (keyof ChannelFormValues | "tags")[];

/**
 * Answers 400 for a channel form body carrying an optional field that is present - neither undefined nor null - and not text. POST and PUT call it after the
 * key's own check and before the parse, so a key, name or URL that is not text still answers its own required sentence.
 * @param body - The request body.
 * @param res - The response the refusal is answered on.
 * @returns True when the refusal has been answered.
 */
function refuseNonTextOptionalField(body: Readonly<Record<string, unknown>>, res: Response): boolean {

  const isNonText = (value: unknown): boolean => (value !== undefined) && (value !== null) && (typeof value !== "string");

  if(!CHANNEL_FORM_OPTIONAL_FIELDS.some((field) => isNonText(body[field]))) {

    return false;
  }

  sendValidationError(res, "Each channel field must be text.");

  return true;
}

/**
 * Parses and sanitizes submitted form fields into the normalized ChannelFormValues shape plus the tag array. Each text field is read through readTextField, so a
 * required field that is not a string reads as empty and answers its required sentence; the routes refuse an optional field that is not text before the parse,
 * so each optional field here is text or absent.
 * @param body - The raw request body as a string-keyed record.
 * @returns The normalized form values and tag array ready for validation and comparison.
 */
function parseFormBody(body: Readonly<Record<string, unknown>>): { formValues: ChannelFormValues; tags: string[] } {

  const channelNumberStr = sanitizeString(readTextField(body["channelNumber"]));

  const formValues: ChannelFormValues = {

    channelNumber: channelNumberStr ? parseInt(channelNumberStr, 10) : undefined,
    channelSelector: sanitizeString(readTextField(body["channelSelector"])),

    // The force-capture checkbox carries value="true" and has no hidden-input partner, so an unchecked box posts nothing at all. Testing for the exact "true"
    // the markup emits keeps the parse and the markup a single contract - a value-less checkbox would post "on" and silently read as unchecked here.
    forceCapture: body["forceCapture"] === "true",
    guideTitle: sanitizeString(readTextField(body["guideTitle"])),
    hdhrEnabled: body["hdhrEnabled"] !== "false",
    logoUrl: sanitizeString(readTextField(body["logoUrl"])),
    name: sanitizeString(readTextField(body["name"])),
    profile: sanitizeString(readTextField(body["profile"])),
    stationId: sanitizeString(readTextField(body["stationId"])),
    url: sanitizeString(readTextField(body["url"]))
  };

  const tags = parseTagInput(readTextField(body["tags"]));

  return { formValues, tags };
}

/**
 * Reads PATCH's one inline-edit field into the one-field delta the write stores, or the sentence that refuses it. The inline editors send each field in its own
 * type - a whole number, a boolean, text, a list of text - and null to clear it, so a value of any other type is a malformed request, refused before the write.
 * A cleared field is stored as null, the delta model's clear.
 * @param field - The inline-edit field the request carries.
 * @param value - The field's value as the request carries it, which the presence check has read as defined.
 * @param key - The channel key being edited, which the channel number's duplicate check excludes.
 * @returns The field with the one-field delta to store, or the refusal sentence.
 */
function readInlineEdit(field: InlineEditField, value: unknown, key: string): { readonly error: string } | InlineEdit {

  switch(field) {

    case "channelNumber": {

      if(value === null) {

        return { field, update: { channelNumber: null } };
      }

      if((typeof value !== "number") || !Number.isInteger(value)) {

        return { error: "Channel number must be a whole number." };
      }

      // The shared validator takes the number as the form's text and range- and duplicate-checks it.
      const numberError = validateChannelNumber(String(value), key);

      return numberError ? { error: numberError } : { field, update: { channelNumber: value } };
    }

    case "hdhrEnabled": {

      if((value !== null) && (typeof value !== "boolean")) {

        return { error: "HDHomeRun inclusion (true/false) is required." };
      }

      // Included is the default, so false is stored as the explicit exclusion and true or null clears the override.
      return { field, update: { hdhrEnabled: (value === false) ? false : null } };
    }

    case "stationId": {

      if((value !== null) && (typeof value !== "string")) {

        return { error: "Station ID must be text." };
      }

      const stationId = (value === null) ? "" : sanitizeString(value);

      return { field, update: { stationId: stationId || null } };
    }

    case "tags": {

      if((value !== null) && !(Array.isArray(value) && value.every((tag): tag is string => (typeof tag === "string")))) {

        return { error: "Tags must be a list of text." };
      }

      // The tags take the channel form's normalization, which sorts them, so the normalizer's isDeepStrictEqual comparison, which collapses redundant deltas,
      // sees a canonical order regardless of the order the client submitted the list in.
      const tags = (value === null) ? [] : normalizeTags(value);

      return { field, update: { tags: (tags.length > 0) ? tags : null } };
    }
  }
}

/**
 * Reads the value an inline edit's delta stores under its field. The edit's field and delta come from one member of InlineEdit, so the value is the field's type
 * and is never absent.
 * @param edit - The inline edit.
 * @returns The value the write stores: the field's value to set, or null for a clear.
 */
function storedValueOf<F extends InlineEditField>(edit: InlineEdit<F>): InlineEditValues[F] {

  return edit.update[edit.field];
}

/**
 * Validates submitted form values and returns a map of field errors. An empty map means validation passed.
 * @param formValues - The normalized form values.
 * @param key - The channel key being created or edited.
 * @param isCreate - True for create (validate key), false for edit (key already exists).
 * @returns Map of field name to error message. Empty when valid.
 */
function validateFormValues(formValues: ChannelFormValues, key: string, isCreate: boolean): Record<string, string> {

  const errors: Record<string, string> = {};

  // Channel number: re-derive the string representation since validateChannelNumber expects a string (it parses and range-checks internally).
  const channelNumberStr = (formValues.channelNumber !== undefined) ? String(formValues.channelNumber) : "";
  const channelNumberError = validateChannelNumber(channelNumberStr, key);

  if(channelNumberError) {

    errors["channelNumber"] = channelNumberError;
  }

  if(isCreate) {

    const keyError = validateChannelKey(key, true);

    if(keyError) {

      errors["key"] = keyError;
    }
  }

  const nameError = validateChannelName(formValues.name);

  if(nameError) {

    errors["name"] = nameError;
  }

  const urlError = validateChannelUrl(formValues.url);

  if(urlError) {

    errors["url"] = urlError;
  }

  const profileError = validateChannelProfile(formValues.profile, isKnownProfile);

  if(profileError) {

    errors["profile"] = profileError;
  }

  return errors;
}

/**
 * Builds a UserChannel record from validated form values and a tag array. Omits optional fields that are empty/absent so the stored record is minimal.
 * @param formValues - The normalized form values.
 * @param tags - The sorted tag array.
 * @returns The assembled UserChannel ready to store.
 */
function buildUserChannelFromForm(formValues: ChannelFormValues, tags: readonly string[]): UserChannel {

  const channel: UserChannel = {

    name: formValues.name,
    url: formValues.url
  };

  if(formValues.guideTitle) {

    channel.guideTitle = formValues.guideTitle;
  }

  if(formValues.logoUrl) {

    channel.logoUrl = formValues.logoUrl;
  }

  if(formValues.profile) {

    channel.profile = formValues.profile;
  }

  if(formValues.stationId) {

    channel.stationId = formValues.stationId;
  }

  if(formValues.channelSelector) {

    channel.channelSelector = formValues.channelSelector;
  }

  if(formValues.channelNumber !== undefined) {

    channel.channelNumber = formValues.channelNumber;
  }

  if(tags.length > 0) {

    channel.tags = [...tags];
  }

  // Absent hdhrEnabled means included by default. Only persist when explicitly disabled.
  if(!formValues.hdhrEnabled) {

    channel.hdhrEnabled = false;
  }

  // Absent forceCapture means native extraction where eligible - the inverse polarity of hdhrEnabled above. Only persist when explicitly enabled. This builder
  // backs both the create and the standalone-channel replace, and both write the record wholesale, so omitting the field is what clears a prior override.
  if(formValues.forceCapture) {

    channel.forceCapture = true;
  }

  return channel;
}

/**
 * Handles PUT /config/channels/:key for a channel that has a predefined base. Routes the submitted form values to the correct stored entry per field category:
 * identity fields go to the canonical entry; binding fields go to the active variant entry (when another source leads the channel's effective order) or the canonical
 * entry (when the canonical leads it). All writes happen in a single atomic mutate so per-field routing is indistinguishable from a single transaction.
 *
 * The form's "no changes" detection compares submitted values against the resolved display channel (which may be a variant), so saving without modifications is
 * a true no-op even when a variant is active. The "values match predefined" path is an implicit revert: with a variant active, both stored entries (canonical
 * override and variant override) are deleted; without a variant, only the canonical entry is deleted. The "values match a sibling variant" path names that variant
 * first, clears the canonical override and drops the names the revert made stale.
 * @param key - The canonical channel key being edited.
 * @param predefinedBase - The canonical predefined channel for this key.
 * @param formValues - The normalized form values.
 * @param tags - The sorted tag array.
 * @param res - The Express response.
 */
async function handlePredefinedEdit(key: string, predefinedBase: ResolvedChannel, formValues: ChannelFormValues, tags: readonly string[], res: Response): Promise<void> {

  // First check: does the submission match what the form showed? The edit form is pre-populated with the resolved display channel (which may be a variant), so
  // saving without modification should be a no-op - preserve all existing overrides on both entries.
  const resolvedKey = getFirstSource(key);
  const displayChannel = getResolvedChannel(resolvedKey) ?? predefinedBase;

  if(channelMatches(displayChannel, formValues, tags)) {

    sendSuccess(res, { data: { key }, message: "No changes to save." });

    return;
  }

  // Determine the active variant. Undefined when the canonical service is active (no override needed); otherwise the variant key the canonical resolves to.
  const activeVariantKey = (resolvedKey === key) ? undefined : resolvedKey;

  // Compute the canonical-relative delta. This determines the no-op-vs-canonical case (revert path) and supplies identity-field values for the canonical
  // entry. With a variant active, binding-field values in this delta are computed against canonical's binding (e.g., Cox URL) - those values are not what we
  // want to store; the variant-relative delta below has the correct binding-field comparisons.
  const { delta: canonicalRelativeDelta, hasChanges: canonicalHasChanges } = computePredefinedDelta(predefinedBase, formValues, tags);

  if(!canonicalHasChanges) {

    // Submitted values match the canonical predefined exactly. With a variant active, this means the user has cleared all customizations from both entries
    // (identity and binding both equal canonical) - delete both entries. Without a variant, only the canonical entry exists to delete. Both cases route through
    // the shared clearChannelOverrides helper.
    const hasCanonicalEntry = isUserChannel(key);
    const hasVariantEntry = activeVariantKey ? isUserChannel(activeVariantKey) : false;

    if(hasCanonicalEntry || hasVariantEntry) {

      let clearedEntry: StoredChannel | undefined;

      await mutateChannels((data) => {

        clearedEntry = clearChannelOverrides(data.channels, key);
        dropRevertedSources(data, key, activeVariantKey);
      });

      LOG.info("Channel '%s' reverted to predefined defaults (edit matched predefined values).", key);

      sendSuccess(res, { affectedKeys: [key], data: { key }, message: "Channel '" + key + "' reverted to defaults." + playlistHintForStored(clearedEntry) });

      return;
    }

    sendSuccess(res, { data: { key }, message: "No changes to save." });

    return;
  }

  /* Sibling variant match: the submitted values match a different variant's predefined definition exactly. That is an implicit revert to that variant - name it first
   * and clear every stored override that could still shadow it, so the resolved channel equals exactly what the user just saved: the canonical override, the matched
   * variant's own override, and (when it differs) the previously-active variant's override. The names those removals made stale go with them, as on any revert, so the
   * file holds no name the rebuild would only prune again on every later write.
   *
   * The check runs unconditionally because findMatchingVariant self-guards - it returns undefined when the key has no service group - and because full-value
   * matching is strictly the better answer than the URL-domain inference further below: it compares every submitted field against the variant's pure predefined
   * data, so it picks the right sibling even when several siblings share a domain, which domain inference cannot tell apart.
   */
  const matchedVariantKey = findMatchingVariant(key, formValues, tags);

  if(matchedVariantKey) {

    let variantRevertHint = "";

    await mutateChannels((data) => {

      variantRevertHint = playlistHintForStored(ownEntry(data.channels, key));

      Reflect.deleteProperty(data.channels, key);

      // The matched variant presents its pure predefined data after the revert, so any override stored on it would resurface values the user just cleared.
      Reflect.deleteProperty(data.channels, matchedVariantKey);

      // Clear any stored override on the previously-active variant since the user is switching away from it.
      if(activeVariantKey && (activeVariantKey !== matchedVariantKey)) {

        Reflect.deleteProperty(data.channels, activeVariantKey);
      }

      dropRevertedSources(data, key, activeVariantKey);
      promoteSource(data, key, matchedVariantKey);
    });

    LOG.info("Channel '%s' reverted to variant '%s' (edit matched variant values).", key, matchedVariantKey);

    sendSuccess(res, { affectedKeys: [key], data: { key }, message: "Channel '" + key + "' reverted to defaults." + variantRevertHint });

    return;
  }

  // Real edit. Resolve the target service variant for binding-field routing: an explicitly-selected variant takes precedence; otherwise infer from the
  // submitted URL and profile via inferTargetVariant (the SSOT helper used by both the producer here and the storage normalizer). When a target resolves, route
  // per-field - identity to canonical, binding to target variant - so the canonical never carries wholesale duplication of a sibling's binding. When no
  // sibling matches, the URL is genuinely custom and the full delta lands on the canonical (the existing Custom-URL path).
  await mutateChannels((data) => {

    const targetVariantKey = activeVariantKey ?? inferTargetVariant(key, formValues.url, data.channels, formValues.profile);
    const targetPredefinedVariant = targetVariantKey ? ownEntry(PREDEFINED_CHANNELS, targetVariantKey) : undefined;

    if(targetVariantKey && targetPredefinedVariant) {

      const { delta: variantRelativeDelta } = computePredefinedDelta(targetPredefinedVariant, formValues, tags);

      const canonicalEntryDelta = pickIdentityFields(canonicalRelativeDelta);

      /* Variant-binding delta semantics depend on how the target variant was resolved:
       *   - Explicit (activeVariantKey set): the form was pre-populated with the variant's data, so any binding-field value the user submits is authoritative
       *     (including explicit clears). Take all binding fields from variantRelativeDelta directly via pickBindingFields.
       *   - URL-inferred (no activeVariantKey): the form was pre-populated with the canonical's data (which has different binding values from the inferred
       *     variant). Binding fields the user did NOT explicitly change relative to the canonical must NOT be propagated to the variant - otherwise an unset
       *     form field becomes an unintended "clear" against the variant's predefined defaults, silently destroying tuning data. intersectBindingDeltas
       *     restricts to binding fields that the user actually changed (present in canonicalRelativeDelta) using the variant-relative values.
       */
      const variantEntryDelta = (targetVariantKey === activeVariantKey) ?
        pickBindingFields(variantRelativeDelta) :
        intersectBindingDeltas(variantRelativeDelta, canonicalRelativeDelta);

      // Canonical entry: replace with identity-only delta. Empty delta -> remove the entry.
      if(Object.keys(canonicalEntryDelta).length > 0) {

        data.channels[key] = canonicalEntryDelta;
      } else {

        Reflect.deleteProperty(data.channels, key);
      }

      // Variant entry: replaceVariantBinding (authoritative-replace semantic) wipes any prior binding fields on the variant entry and applies the new delta -
      // the user's submission is authoritative for the variant's binding state. Non-binding fields (notably canonicalKey) on the existing entry are preserved.
      // Returns null when the result would be empty, signalling deletion.
      const next = replaceVariantBinding(ownEntry(data.channels, targetVariantKey), variantEntryDelta);

      if(next) {

        data.channels[targetVariantKey] = next;
      } else {

        Reflect.deleteProperty(data.channels, targetVariantKey);
      }

      // Record the redirect when the target was inferred from URL. When it was the active variant, it already leads the channel's order.
      if(targetVariantKey !== activeVariantKey) {

        promoteSource(data, key, targetVariantKey);
      }
    } else {

      // Truly custom URL - no sibling matches. Full delta lands on the canonical, and the custom source leads so the dropdown reflects "Custom".
      data.channels[key] = canonicalRelativeDelta;

      admitCustomSource(data, key);
    }
  });

  LOG.info("User channel '%s' updated.", key);

  if(formValues.stationId) {

    updateChannelLogo(formValues.name || key, formValues.stationId);
  }

  sendSuccess(res, {

    affectedKeys: [key],
    data: { key },
    message: "Channel '" + key + "' updated successfully." + playlistHintForDelta(canonicalRelativeDelta)
  });
}

/**
 * Registers the RESTful CRUD endpoints on the Express application.
 * @param app - The Express application.
 */
export function registerCrudRoutes(app: Express): void {

  // POST /config/channels - Create a new user channel.
  app.post("/config/channels", route("save channel", async (req: Request, res: Response) => {

    const body = readRequestBody<Record<string, unknown>>(req, res);

    if(!body) {

      return;
    }

    const key = readTextField(body["key"]);

    if(!key) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    if(refuseNonTextOptionalField(body, res)) {

      return;
    }

    const { formValues, tags } = parseFormBody(body);
    const errors = validateFormValues(formValues, key, true);

    if(Object.keys(errors).length > 0) {

      sendFormErrors(res, errors);

      return;
    }

    const channel = buildUserChannelFromForm(formValues, tags);

    await mutateChannels((data) => {

      data.channels[key] = channel;
    });

    if(formValues.stationId) {

      updateChannelLogo(formValues.name || key, formValues.stationId);
    }

    LOG.info("User channel '%s' added.", key);

    sendSuccess(res, {

      affectedKeys: [key],
      data: { isNew: true, key },
      message: "Channel '" + key + "' added successfully.",
      playlistHint: true,
      serviceWarning: buildServiceFilterWarning(channel)
    });
  }));

  // GET /config/channels/:key/edit-form - The channel's edit form, which the channel table places when the user opens Edit. The page carries no form, so the
  // server builds this one on request from the channel, its tags and the profiles as they stand, and the answer's editRow is the form row the table places.
  app.get("/config/channels/:key/edit-form", route("load channel edit form", (req: Request, res: Response): void => {

    const key = (req.params as { key?: string }).key?.trim();

    if(!key) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    // The form is the channel as it stands at this request, so the answer is never stored: a cache answering a later open, or the reload of an open form after
    // an update, would place a form older than its row.
    res.setHeader("Cache-Control", "no-store");

    const editRow = generateChannelEditRow(key, getProfiles());

    if(!editRow) {

      sendNotFoundError(res, "Only a channel in the channel list has an edit form.");

      return;
    }

    sendSuccess(res, { data: { editRow } });
  }));

  // PUT /config/channels/:key - Edit an existing channel. Dispatches to the predefined-edit path (with delta/variant revert decisions) or the user-channel path
  // (direct replacement) based on whether a predefined base exists.
  app.put("/config/channels/:key", route("save channel", async (req: Request, res: Response) => {

    const body = readRequestBody<Record<string, unknown>>(req, res);

    if(!body) {

      return;
    }

    const key = (req.params as { key?: string }).key?.trim();

    if(!key) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    if(refuseNonTextOptionalField(body, res)) {

      return;
    }

    const { formValues, tags } = parseFormBody(body);
    const errors = validateFormValues(formValues, key, false);

    if(Object.keys(errors).length > 0) {

      sendFormErrors(res, errors);

      return;
    }

    const predefinedBase = getPredefinedChannel(key);

    if(predefinedBase) {

      await handlePredefinedEdit(key, predefinedBase, formValues, tags, res);

      return;
    }

    // User-only channel: build the full record and replace. Snapshot the old record inside the mutation so we can compute the playlist hint from the actual diff.
    const channel = buildUserChannelFromForm(formValues, tags);
    let playlistHint = "";

    await mutateChannels((data) => {

      /* An edit changes a channel PrismCast holds and creates none, so once the form is valid the key reaches this write, which refuses it before any read when
       * neither the catalog nor the map it writes holds the key as its own entry. The map is the file as the writes queued before this one left it, so a channel
       * a concurrent delete removed is refused too: the store writes nothing and the edit answers 404.
       */
      if(!isHeldChannel(key, data.channels)) {

        throw new NotFoundRefusalError(UNHELD_CHANNEL_MESSAGE);
      }

      // User-only path: the entry is structurally a CanonicalChannel (no predefined exists for this key), which assigns to ResolvedChannel for the
      // playlistHintForChange comparison below.
      const oldChannel = ownEntry(data.channels, key) as ResolvedChannel | undefined;

      data.channels[key] = channel;
      playlistHint = playlistHintForChange(oldChannel, channel);
    });

    if(formValues.stationId) {

      updateChannelLogo(formValues.name || key, formValues.stationId);
    }

    LOG.info("User channel '%s' updated.", key);

    sendSuccess(res, {

      affectedKeys: [key],
      data: { key },
      message: "Channel '" + key + "' updated successfully." + playlistHint
    });
  }));

  // DELETE /config/channels/:key - Delete a user channel. If a predefined version exists with the same key, the patch replaces the row with the predefined original.
  app.delete("/config/channels/:key", route("delete channel", async (req: Request, res: Response) => {

    const key = (req.params as { key?: string }).key?.trim();

    if(!key) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    if(!isUserChannel(key)) {

      sendValidationError(res, "Only a channel you added or changed can be deleted.");

      return;
    }

    await mutateChannels((data) => {

      // A channel the user added takes every entry naming it. A predefined channel's override or a variant's own entry removes that one key, because the channel stands.
      const stored = ownEntry(data.channels, key);

      if(isPredefinedChannel(key) || (stored && ("canonicalKey" in stored))) {

        Reflect.deleteProperty(data.channels, key);
      } else {

        removeUserChannel(data.channels, key);
      }
    });

    LOG.info("User channel '%s' deleted.", key);

    sendSuccess(res, {

      affectedKeys: [key],
      data: { key },
      message: "Channel '" + key + "' deleted successfully.",
      playlistHint: true
    });
  }));

  // POST /config/channels/:key/revert - Remove the override of a predefined channel, restoring it to defaults. Mirrors the PUT handler's per-field routing model
  // in reverse: revert clears both the canonical-stored override (identity fields) and the active-variant-stored override (binding fields), since either one
  // alone would leave the channel in a partially-customized state. The active variant is the channel's first source, so whichever entry the form showed is the one
  // that needs clearing.
  app.post("/config/channels/:key/revert", route("revert channel", async (req: Request, res: Response) => {

    const key = (req.params as { key?: string }).key?.trim();

    if(!key) {

      sendValidationError(res, "Channel key is required for revert.");

      return;
    }

    if(!isPredefinedChannel(key)) {

      sendValidationError(res, "Only a predefined channel can be reverted to its defaults.");

      return;
    }

    // Determine the active variant. Undefined when the canonical service is active (no variant override possible); otherwise the variant key that leads the channel's
    // effective order.
    const resolvedKey = getFirstSource(key);
    const activeVariantKey = (resolvedKey === key) ? undefined : resolvedKey;

    const hasCanonicalEntry = isUserChannel(key);
    const hasVariantEntry = activeVariantKey ? isUserChannel(activeVariantKey) : false;

    if(!hasCanonicalEntry && !hasVariantEntry) {

      sendValidationError(res, "Only a predefined channel you changed can be reverted to its defaults.");

      return;
    }

    let clearedEntry: StoredChannel | undefined;

    await mutateChannels((data) => {

      clearedEntry = clearChannelOverrides(data.channels, key);
      dropRevertedSources(data, key, activeVariantKey);
    });

    LOG.info("Channel '%s' reverted to predefined defaults.", key);

    sendSuccess(res, {

      affectedKeys: [key],
      data: { key },
      message: "Channel '" + key + "' reverted to defaults." + playlistHintForStored(clearedEntry)
    });
  }));

  // PATCH /config/channels/:key - Partial update from inline cell edits. Accepts exactly one of { channelNumber, hdhrEnabled, stationId, tags }, since the inline
  // editors update one cell at a time. Each field is typed: a typed value to set, null to clear.
  app.patch("/config/channels/:key", route("save channel", async (req: Request, res: Response) => {

    const body = readRequestBody<InlineEditBody>(req, res);

    if(!body) {

      return;
    }

    const key = (req.params as { key?: string }).key?.trim();

    if(!key) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    // Filter against the explicit allowlist so unknown keys in the request body are ignored rather than mistakenly admitted. Exactly one field must be present -
    // the client's inline editors update one cell at a time.
    const presentFields = INLINE_EDIT_FIELDS.filter((k) => body[k] !== undefined);

    if(presentFields.length === 0) {

      sendValidationError(res, "No field provided.");

      return;
    }

    if(presentFields.length > 1) {

      sendValidationError(res, "Only one field may be updated per request.");

      return;
    }

    // presentFields.length was validated above to be exactly 1. Narrow with an explicit check - TypeScript does not propagate the length check to the index
    // access, but the guard is free at runtime (an impossible branch) and keeps the rest of the handler type-safe without a non-null assertion.
    const [field] = presentFields;

    if(field === undefined) {

      return;
    }

    // The field's type check and its channel number validation answer before the write, so a malformed or invalid value never reaches the store.
    const edit = readInlineEdit(field, body[field], key);

    if("error" in edit) {

      sendValidationError(res, edit.error);

      return;
    }

    await mutateChannels((data) => {

      /* An inline edit changes a channel PrismCast holds, a predefined channel with no stored entry among them, and creates none, so once the field is valid the
       * key reaches this write, which refuses it before any read when neither the catalog nor the map it writes holds the key as its own entry. A key such as
       * __proto__ is refused before the entry is read or assigned, and the map is the file as the writes queued before this one left it, so a channel a
       * concurrent delete removed is refused too: the store writes nothing and the edit answers 404.
       */
      if(!isHeldChannel(key, data.channels)) {

        throw new NotFoundRefusalError(UNHELD_CHANNEL_MESSAGE);
      }

      // The field merges into the stored entry when the store holds one as its own, so the entry's other fields survive, and into an empty delta otherwise.
      data.channels[key] = applyChannelDelta(ownEntry(data.channels, key), edit.update);
    });

    const fieldLabel = INLINE_EDIT_LABELS[field];
    const storedValue = storedValueOf(edit);

    // The log line names the value the write stored. hdhrEnabled gets its own branch because its cleared value (null) displays the same as its explicit true
    // ("included"); every other field stores a clear as null.
    let displayValue: string;

    if(field === "hdhrEnabled") {

      displayValue = (storedValue === false) ? "excluded" : "included";
    } else if(storedValue === null) {

      displayValue = "(cleared)";
    } else {

      displayValue = String(storedValue);
    }

    LOG.info("Inline edit: %s for '%s' set to '%s'.", fieldLabel, key, displayValue);

    // Membership in the playlist field list decides the hint: hdhrEnabled is the one inline-editable field outside it, since HDHomeRun is a separate discovery
    // path. .some() rather than .includes() because the tuple's element union does not admit "hdhrEnabled", which .includes() would reject without a cast.
    const applyPlaylistHint = M3U_FIELDS.some((f) => f === field);

    sendSuccess(res, {

      affectedKeys: [key],
      data: { key },
      message: fieldLabel + " updated.",
      playlistHint: applyPlaylistHint
    });
  }));
}
