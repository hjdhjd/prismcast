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
import { LOG, sanitizeString } from "../../../../utils/index.ts";
import { M3U_FIELDS, playlistHintForChange, playlistHintForDelta, playlistHintForStored } from "../http/playlistHint.ts";
import { channelMatches, computePredefinedDelta, findMatchingVariant } from "../../../../config/channelForm.ts";
import { clearChannelOverrides, getPredefinedChannel, inferTargetVariant, intersectBindingDeltas, isPredefinedChannel, isUserChannel, mutateChannels,
  parseTagInput, replaceVariantBinding, sortTags, validateChannelKey, validateChannelName, validateChannelNumber, validateChannelProfile,
  validateChannelUrl } from "../../../../config/userChannels.ts";
import { getResolvedChannel, resolveServiceKey } from "../../../../config/services.ts";
import { pickBindingFields, pickIdentityFields } from "../../../../config/channelIdentity.ts";
import { readRequestBody, sendFormErrors, sendNotFoundError, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import type { ChannelFormValues } from "../../../../config/channelForm.ts";
import { PREDEFINED_CHANNELS } from "../../../../channels/index.ts";
import type { UserChannel } from "../../../../config/userChannels.ts";
import { buildServiceFilterWarning } from "../http/serviceWarning.ts";
import { generateChannelEditRow } from "../table.ts";
import { getBuiltinProfile } from "../../../../config/sites.ts";
import { getProfiles } from "../../../../config/profiles.ts";
import { getUserProfiles } from "../../../../config/userProfiles.ts";
import { route } from "../http/handler.ts";
import { updateChannelLogo } from "../../../../streaming/showInfo.ts";

/* Single source of truth for fields that PATCH /config/channels/:key accepts. The tuple is the one place an inline-editable field is declared; the InlineEditBody
 * shape and INLINE_EDIT_LABELS record both derive from it. Adding a new inline-editable field is a single-line change to the tuple plus a label entry. The
 * `satisfies` constraint validates every entry is a real ChannelDelta key (PATCH writes through the delta model), so renaming or removing a field surfaces here
 * at compile time rather than silently orphaning the allowlist.
 */
const INLINE_EDIT_FIELDS = [ "channelNumber", "hdhrEnabled", "stationId", "tags" ] as const satisfies readonly (keyof ChannelDelta)[];

type InlineEditField = (typeof INLINE_EDIT_FIELDS)[number];

/* Inline-edit body shape accepted by PATCH /config/channels/:key. Derived from INLINE_EDIT_FIELDS + ChannelDelta so adding a field to the tuple automatically
 * extends the accepted body without a separate manual update. Each field is optional; the handler requires exactly one to be present per request.
 */
type InlineEditBody = { [K in InlineEditField]?: ChannelDelta[K] };

// Human-readable labels for inline-edit fields, used in the success message and log line. Record<InlineEditField, ...> enforces completeness at compile time.
const INLINE_EDIT_LABELS: Record<InlineEditField, string> = {

  channelNumber: "Channel number",
  hdhrEnabled: "HDHR lineup",
  stationId: "Station ID",
  tags: "Tags"
};

/**
 * Parses and sanitizes submitted form fields into the normalized ChannelFormValues shape plus the tag array.
 * @param body - The raw request body as a string-keyed record.
 * @returns The normalized form values and tag array ready for validation and comparison.
 */
function parseFormBody(body: Record<string, string | undefined>): { formValues: ChannelFormValues; tags: string[] } {

  const channelNumberStr = sanitizeString(body["channelNumber"] ?? "");

  const formValues: ChannelFormValues = {

    channelNumber: channelNumberStr ? parseInt(channelNumberStr, 10) : undefined,
    channelSelector: sanitizeString(body["channelSelector"] ?? ""),

    // The force-capture checkbox carries value="true" and has no hidden-input partner, so an unchecked box posts nothing at all. Testing for the exact "true"
    // the markup emits keeps the parse and the markup a single contract - a value-less checkbox would post "on" and silently read as unchecked here.
    forceCapture: body["forceCapture"] === "true",
    guideTitle: sanitizeString(body["guideTitle"] ?? ""),
    hdhrEnabled: body["hdhrEnabled"] !== "false",
    logoUrl: sanitizeString(body["logoUrl"] ?? ""),
    name: sanitizeString(body["name"] ?? ""),
    profile: sanitizeString(body["profile"] ?? ""),
    stationId: sanitizeString(body["stationId"] ?? ""),
    url: sanitizeString(body["url"] ?? "")
  };

  const tags = parseTagInput(sanitizeString(body["tags"] ?? ""));

  return { formValues, tags };
}

/**
 * Answers whether a profile name exists, consulting the single builtin lookup and the user's own profiles. Profile existence questions go through that lookup
 * rather than the UI profile catalog, which omits the provider profiles a channel may legitimately reference.
 * @param name - The profile name to test.
 * @returns True when the name resolves to a builtin or a user-defined profile.
 */
function isKnownProfile(name: string): boolean {

  return Boolean(getBuiltinProfile(name)) || (name in getUserProfiles());
}

/**
 * Validates submitted form values and returns a map of field errors. An empty map means validation passed.
 * @param formValues - The normalized form values.
 * @param key - The channel key being created or edited.
 * @param isCreate - True for create (validate key), false for edit (key already exists).
 * @param isKnownProfile - Predicate answering whether the submitted profile name exists.
 * @returns Map of field name to error message. Empty when valid.
 */
function validateFormValues(formValues: ChannelFormValues, key: string, isCreate: boolean, isKnownProfile: (name: string) => boolean): Record<string, string> {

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
 * identity fields go to the canonical entry; binding fields go to the active variant entry (when a non-canonical service is resolved via explicit selection or
 * service-filter fallback) or the canonical entry (when canonical service is active). All writes happen in a single atomic mutate so per-field routing is
 * indistinguishable from a single transaction.
 *
 * The form's "no changes" detection compares submitted values against the resolved display channel (which may be a variant), so saving without modifications is
 * a true no-op even when a variant is active. The "values match predefined" path is an implicit revert: with a variant active, both stored entries (canonical
 * override and variant override) are deleted; without a variant, only the canonical entry is deleted. The "values match a sibling variant" path is unchanged -
 * it switches the service selection to that variant and clears the canonical override.
 * @param key - The canonical channel key being edited.
 * @param predefinedBase - The canonical predefined channel for this key.
 * @param formValues - The normalized form values.
 * @param tags - The sorted tag array.
 * @param res - The Express response.
 */
async function handlePredefinedEdit(key: string, predefinedBase: ResolvedChannel, formValues: ChannelFormValues, tags: readonly string[], res: Response): Promise<void> {

  // First check: does the submission match what the form showed? The edit form is pre-populated with the resolved display channel (which may be a variant), so
  // saving without modification should be a no-op - preserve all existing overrides on both entries.
  const resolvedKey = resolveServiceKey(key);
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
      });

      LOG.info("Channel '%s' reverted to predefined defaults (edit matched predefined values).", key);

      sendSuccess(res, { affectedKeys: [key], data: { key }, message: "Channel '" + key + "' reverted to defaults." + playlistHintForStored(clearedEntry) });

      return;
    }

    sendSuccess(res, { data: { key }, message: "No changes to save." });

    return;
  }

  /* Sibling variant match: the submitted values match a different variant's predefined definition exactly. That is an implicit revert to that variant - switch
   * the service selection to it and clear every stored override that could still shadow it, so the resolved channel equals exactly what the user just saved:
   * the canonical override, the matched variant's own override, and (when it differs) the previously-active variant's override.
   *
   * The check runs unconditionally because findMatchingVariant self-guards - it returns undefined when the key has no service group - and because full-value
   * matching is strictly the better answer than the URL-domain inference further below: it compares every submitted field against the variant's pure predefined
   * data, so it picks the right sibling even when several siblings share a domain, which domain inference cannot tell apart.
   */
  const matchedVariantKey = findMatchingVariant(key, formValues, tags);

  if(matchedVariantKey) {

    let variantRevertHint = "";

    await mutateChannels((data) => {

      variantRevertHint = playlistHintForStored(data.channels[key]);

      Reflect.deleteProperty(data.channels, key);

      // The matched variant presents its pure predefined data after the revert, so any override stored on it would resurface values the user just cleared.
      Reflect.deleteProperty(data.channels, matchedVariantKey);

      // Clear any stored override on the previously-active variant since the user is switching away from it.
      if(activeVariantKey && (activeVariantKey !== matchedVariantKey)) {

        Reflect.deleteProperty(data.channels, activeVariantKey);
      }

      data.serviceSelections[key] = matchedVariantKey;
    });

    LOG.info("Channel '%s' reverted to variant '%s' (edit matched variant values).", key, matchedVariantKey);

    sendSuccess(res, { affectedKeys: [key], data: { key }, message: "Channel '" + key + "' reverted to defaults." + variantRevertHint });

    return;
  }

  // Real edit. Resolve the target service variant for binding-field routing: an explicitly-selected variant takes precedence; otherwise infer from the
  // submitted URL's domain via inferTargetVariant (the SSOT helper used by both the producer here and the storage normalizer). When a target resolves, route
  // per-field - identity to canonical, binding to target variant - so the canonical never carries wholesale duplication of a sibling's binding. When no
  // sibling matches, the URL is genuinely custom and the full delta lands on the canonical (the existing Custom-URL path).
  await mutateChannels((data) => {

    const targetVariantKey = activeVariantKey ?? inferTargetVariant(key, formValues.url, data.channels);
    const targetPredefinedVariant = targetVariantKey ? PREDEFINED_CHANNELS[targetVariantKey] : undefined;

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
      const next = replaceVariantBinding(data.channels[targetVariantKey], variantEntryDelta);

      if(next) {

        data.channels[targetVariantKey] = next;
      } else {

        Reflect.deleteProperty(data.channels, targetVariantKey);
      }

      // Record the redirect when the target was inferred from URL. When it was the explicitly-active variant, serviceSelections already points at it.
      if(targetVariantKey !== activeVariantKey) {

        data.serviceSelections[key] = targetVariantKey;
      }
    } else {

      // Truly custom URL - no sibling matches. Full delta lands on the canonical and serviceSelections is cleared so the dropdown reflects "Custom".
      data.channels[key] = canonicalRelativeDelta;

      Reflect.deleteProperty(data.serviceSelections, key);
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

    const body = readRequestBody<Record<string, string | undefined>>(req, res);

    if(!body) {

      return;
    }

    const key = body["key"]?.trim();

    if(!key) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    const { formValues, tags } = parseFormBody(body);
    const errors = validateFormValues(formValues, key, true, isKnownProfile);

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
      serviceWarning: buildServiceFilterWarning(formValues.url)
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

      sendNotFoundError(res, "Only a channel in the channel list has an edit form, and the list holds no channel '" + key + "'.");

      return;
    }

    sendSuccess(res, { data: { editRow } });
  }));

  // PUT /config/channels/:key - Edit an existing channel. Dispatches to the predefined-edit path (with delta/variant revert decisions) or the user-channel path
  // (direct replacement) based on whether a predefined base exists.
  app.put("/config/channels/:key", route("save channel", async (req: Request, res: Response) => {

    const body = readRequestBody<Record<string, string | undefined>>(req, res);

    if(!body) {

      return;
    }

    const key = (req.params as { key?: string }).key?.trim();

    if(!key) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    const { formValues, tags } = parseFormBody(body);
    const errors = validateFormValues(formValues, key, false, isKnownProfile);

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

      // User-only path: the entry is structurally a CanonicalChannel (no predefined exists for this key), which assigns to ResolvedChannel for the
      // playlistHintForChange comparison below.
      const oldChannel = (key in data.channels) ? data.channels[key] as ResolvedChannel : undefined;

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

      sendValidationError(res, "Cannot delete '" + key + "': it is not a user-defined channel.");

      return;
    }

    await mutateChannels((data) => {

      Reflect.deleteProperty(data.channels, key);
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
  // alone would leave the channel in a partially-customized state. The active variant is determined by resolveServiceKey, so service-filter fallback and explicit
  // service selection both surface the variant entry that needs clearing.
  app.post("/config/channels/:key/revert", route("revert channel", async (req: Request, res: Response) => {

    const key = (req.params as { key?: string }).key?.trim();

    if(!key) {

      sendValidationError(res, "Channel key is required for revert.");

      return;
    }

    if(!isPredefinedChannel(key)) {

      sendValidationError(res, "Cannot revert '" + key + "': it is not a predefined channel.");

      return;
    }

    // Determine the active variant. Undefined when the canonical service is active (no variant override possible); otherwise the variant key the canonical
    // resolves to via explicit service selection or service-filter fallback.
    const resolvedKey = resolveServiceKey(key);
    const activeVariantKey = (resolvedKey === key) ? undefined : resolvedKey;

    const hasCanonicalEntry = isUserChannel(key);
    const hasVariantEntry = activeVariantKey ? isUserChannel(activeVariantKey) : false;

    if(!hasCanonicalEntry && !hasVariantEntry) {

      sendValidationError(res, "Cannot revert '" + key + "': no override exists.");

      return;
    }

    let clearedEntry: StoredChannel | undefined;

    await mutateChannels((data) => {

      clearedEntry = clearChannelOverrides(data.channels, key);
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

    const value = body[field];

    // channelNumber validation uses the shared validator, which takes a string and re-parses. Feed it the numeric value rendered as a string.
    if(field === "channelNumber") {

      const rendered = (value === null) ? "" : String(value);
      const numberError = validateChannelNumber(rendered, key);

      if(numberError) {

        sendValidationError(res, numberError);

        return;
      }
    }

    await mutateChannels((data) => {

      // The inline-edit endpoint writes override fields drawn from INLINE_EDIT_FIELDS that all align with ChannelDelta's nullable shape. Reuse the stored entry
      // when present so existing fields survive, otherwise start from an empty delta. mutateChannels() persists the resulting record either way.
      const stored: ChannelDelta = data.channels[key] ?? {};
      const delta = stored;

      // Each case below casts value to the ChannelDelta type of the field it assigns. The cast is safe because the switch branches on the same field
      // that determined body[field]'s actual runtime type, mirroring the presentFields narrowing that established field itself above.
      switch(field) {

        case "channelNumber": {

          delta.channelNumber = (value === null) ? null : (value as number);

          break;
        }

        case "hdhrEnabled": {

          // The existing behavior: store false when disabling, null to revert to the default (included). true is equivalent to "clear the override".
          delta.hdhrEnabled = (value === false) ? false : null;

          break;
        }

        case "stationId": {

          delta.stationId = ((value === null) || (value === "")) ? null : (value as string);

          break;
        }

        case "tags": {

          const nextTags = (value === null) ? [] : (value as string[]);

          // Sort before storing so the normalizer's isDeepStrictEqual comparison (used to collapse redundant deltas) sees a canonical order regardless of the
          // order the client submitted the array in.
          delta.tags = (nextTags.length > 0) ? sortTags(nextTags) : null;

          break;
        }
      }

      data.channels[key] = stored;
    });

    const fieldLabel = INLINE_EDIT_LABELS[field];

    // hdhrEnabled gets its own branch below because its cleared value (null) displays the same as its explicit true ("included"); it never falls into the
    // generic null/empty-string/empty-array "(cleared)" case that the other fields share.
    let displayValue: string;

    if(field === "hdhrEnabled") {

      displayValue = (value === false) ? "excluded" : "included";
    } else if((value === null) || (value === "") || (Array.isArray(value) && (value.length === 0))) {

      displayValue = "(cleared)";
    } else {

      displayValue = String(value);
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
