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
 *   PUT    /config/channels/:key             - Save a channel: its identity fields, each source's binding, its order, its switches, its anchors and its
 *                                               automatic-ranking choice in one write.
 *   DELETE /config/channels/:key             - Delete a user channel.
 *   POST   /config/channels/:key/revert      - Revert a predefined channel's changes, keeping every source the user added.
 *   PATCH  /config/channels/:key             - Partial update (inline cell edits: channelNumber, stationId, hdhrEnabled, tags).
 */

import { CUSTOM_SOURCE_TOKEN, NEW_CUSTOM_SOURCE, PREDEFINED_SUFFIX, getCanonicalKey, getChannelAvailability, getChannelSource, getResolvedChannel, hasPredefinedSuffix,
  holdsCustomSource, isSameChoice, isSameNaming, isServiceTagEnabled, listChannelSources, readAnchor, sourceEntry,
  wouldBeCustomSource } from "../../../../config/services/services.ts";
import type { ChannelBindingValues, ChannelFormValues } from "../../../../config/channels/channelForm.ts";
import type { ChannelDelta, ChannelSourceChoice, ResolvedChannel, StoredChannel } from "../../../../types/index.ts";
import type { ChannelEditForm, ChannelSave, InlineEditBody } from "./crud.shared.ts";
import type { Express, Request, Response } from "express";
import { LOG, isPlainObject, ownEntry, readTextField, sanitizeString } from "../../../../utils/index.ts";
import { M3U_FIELDS, playlistHintForChange, playlistHintForDelta, playlistHintForStored } from "../http/playlistHint.ts";
import { NotFoundRefusalError, readRequestBody, sendFormErrors, sendNotFoundError, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { applyChannelDelta, clearSourceOverrides, getUserChannels, hasChannelOverrides, isUserChannel,
  removeUserChannel } from "../../../../config/channels/userChannels.ts";
import { applySourceOrder, promoteSource, readSourceOrderWrite, readStoredSources, renamedAnchors, renamedSourceKeys,
  settleChannelSources } from "../../../../config/channels/store/storedSources.ts";
import { bindingMatches, channelMatches, computePredefinedDelta } from "../../../../config/channels/channelForm.ts";
import { getPredefinedChannel, isHeldChannel, isPredefinedChannel, isRemovableSource } from "../../../../config/channels/predefinedChannels.ts";
import { inferTargetVariant, intersectBindingDeltas, replaceVariantBinding } from "../../../../config/channels/store/normalize.ts";
import { normalizeTags, parseTagInput } from "../../../../config/channels/tags.ts";
import { pickBindingFields, pickIdentityFields } from "../../../../config/channels/channelIdentity.ts";
import { validateChannelKey, validateChannelName, validateChannelNumber, validateChannelProfile,
  validateChannelUrl } from "../../../../config/channels/channelValidation.ts";
import type { ChannelsFileData } from "../../../../config/channels/store/channelsFile.ts";
import { ConfigurationRejectedError } from "../../../../config/settings/configuration.ts";
import { PLAYLIST_HINT } from "../http/playlistHint.shared.ts";
import { PREDEFINED_CHANNELS } from "../../../../config/channels/catalog.ts";
import type { SourceEntry } from "../../../../config/services/services.ts";
import type { SourceOrderWrite } from "../../../../config/channels/store/storedSources.ts";
import type { UndoableAnswer } from "../../http/envelope.shared.ts";
import type { UntrustedBody } from "../../../../types/common.shared.ts";
import type { UserChannel } from "../../../../config/channels/userChannels.ts";
import { buildServiceOrderWarning } from "../http/serviceWarning.ts";
import { channelsPrevious } from "../../http/signedRecord.ts";
import { generateChannelEditor } from "../editor.ts";
import { getProfiles } from "../../../../config/profiles/profiles.ts";
import { isKnownProfile } from "../../../../config/profiles/userProfiles.ts";
import { mutateChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { mutateChannelsRecorded } from "../../../../config/channels/store/undo.ts";
import { route } from "../http/handler.ts";
import { sourceErrorKey } from "./crud.shared.ts";
import { updateChannelLogo } from "../../../../streaming/dvr/showInfo.ts";

/* Single source of truth for fields that PATCH /config/channels/:key accepts, the allowlist the route reads the body by. The INLINE_EDIT_LABELS record derives
 * from it, and adding a new inline-editable field is a single-line change to the tuple plus a label entry and the field's case in readInlineEdit, which the
 * compiler requires because that switch answers every field. The body the page posts is InlineEditBody in crud.shared.ts, which a shared file declares without
 * the server's ChannelDelta, so the tuple holds the page's shape to the delta model: the `satisfies` constraint validates every entry is a key of ChannelDelta
 * (PATCH writes through the delta model) and of InlineEditBody, so a field renamed or removed in one of them surfaces here at compile time rather than silently
 * orphaning the allowlist. The route reads the body as the untrusted view of InlineEditBody, each field unknown until readInlineEdit checks its type.
 */
const INLINE_EDIT_FIELDS = [ "channelNumber", "hdhrEnabled", "stationId", "tags" ] as const satisfies readonly (keyof ChannelDelta & keyof InlineEditBody)[];

type InlineEditField = (typeof INLINE_EDIT_FIELDS)[number];

// The value each inline-editable field stores: its ChannelDelta type, a value to set or null to clear the field.
type InlineEditValues = { readonly [F in InlineEditField]: Exclude<ChannelDelta[F], undefined> };

/* One valid inline edit: its field and the one-field delta the write stores, with a member per inline-editable field, so the delta always holds its field. The
 * field is carried beside the delta because the compiler relates a key to its value only within one member, which is how storedValueOf reads the stored value.
 */
type InlineEdit<F extends InlineEditField = InlineEditField> = { [K in F]: { readonly field: K; readonly update: Readonly<Record<K, InlineEditValues[K]>> } }[F];

// The sentence a channel write answers when neither the predefined catalog nor the channel store holds the key as its own entry.
export const UNHELD_CHANNEL_MESSAGE = "Only a channel in the channel list can be changed.";

// The sentence a write of a channel's sources answers for a name its channel does not list.
const UNLISTED_SOURCE_MESSAGE = "Each source must be one of the channel's sources.";

// The sentence a write of a channel's sources answers when what it names has changed since the page asking read it.
const SOURCES_CHANGED_MESSAGE = "This channel's sources changed. Open its editor again.";

// The sentence a write of a channel's sources answers for an automatic-ranking choice that is neither a boolean nor null.
export const RANKING_CHOICE_MESSAGE = "automaticRanking must be true, false or null.";

// A channel's automatic-ranking choice as a body carries it: true or false to set it, null to follow the Services tab, and absent to keep what is stored.
export const isRankingChoice = (value: unknown): value is boolean | null | undefined => (value === undefined) || (value === null) || (typeof value === "boolean");

// The sentence a write of a channel's sources answers for anchors that are not an object of true and false values.
export const ANCHORS_MESSAGE = "anchors must map each source to true or false.";

// A channel's own anchors as a body carries them: an object mapping each source to true to anchor it or false to release it.
export const isAnchorRecord = (value: unknown): value is Record<string, boolean> => isPlainObject(value) &&
  Object.values(value).every((anchored) => (typeof anchored === "boolean"));

// The sentence a channel write answers for a field the page always posts as text.
const NON_TEXT_FIELD_MESSAGE = "Each channel field must be text.";

// The fields a source's row carries, which a save refuses at the top of its body, because each source holds its own.
const SOURCE_ROW_FIELDS = [ "channelSelector", "profile", "url" ] as const satisfies readonly (keyof ChannelFormValues)[];

// A field present as anything but text, undefined and null reading as absent.
const isNonText = (value: unknown): boolean => (value !== undefined) && (value !== null) && (typeof value !== "string");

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

  if(!CHANNEL_FORM_OPTIONAL_FIELDS.some((field) => isNonText(body[field]))) {

    return false;
  }

  sendValidationError(res, NON_TEXT_FIELD_MESSAGE);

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
 * Validates the identity fields of submitted form values and returns a map of field errors. An empty map means validation passed.
 * @param formValues - The normalized form values.
 * @param key - The channel key being created or edited.
 * @returns Map of field name to error message. Empty when valid.
 */
function validateIdentityValues(formValues: ChannelFormValues, key: string): Record<string, string> {

  const errors: Record<string, string> = {};

  // Channel number: re-derive the string representation since validateChannelNumber expects a string (it parses and range-checks internally).
  const channelNumberStr = (formValues.channelNumber !== undefined) ? String(formValues.channelNumber) : "";
  const channelNumberError = validateChannelNumber(channelNumberStr, key);

  if(channelNumberError) {

    errors["channelNumber"] = channelNumberError;
  }

  const nameError = validateChannelName(formValues.name);

  if(nameError) {

    errors["name"] = nameError;
  }

  return errors;
}

/**
 * Validates a source's binding and returns a map of field errors. An empty map means validation passed.
 * @param binding - The source's binding, as the channel form or a row of a save carries it.
 * @returns Map of field name to error message. Empty when valid.
 */
function validateBindingValues({ profile, url }: Pick<ChannelBindingValues, "profile" | "url">): Record<string, string> {

  const errors: Record<string, string> = {};
  const urlError = validateChannelUrl(url);

  if(urlError) {

    errors["url"] = urlError;
  }

  const profileError = validateChannelProfile(profile, isKnownProfile);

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

// One source's row in a save's body: the source it names and how that source reaches the channel.
interface SourceRow extends ChannelBindingValues {

  readonly key: string;
}

// What a save's body asks of a channel's sources. A field it leaves out keeps what is stored, and a source with no row stands as it is.
interface SourcesWrite {

  // The channel's own anchors, each source whose anchor differs from its service's.
  readonly anchors?: Readonly<Record<string, boolean>>;

  // The channel's automatic-ranking choice, null to follow the Services tab, absent to keep what is stored.
  readonly automaticRanking?: boolean | null;

  // The sources to switch off.
  readonly off?: readonly string[];

  // The order asked for.
  readonly order?: readonly string[];

  // The sources the save removes, each one the user added.
  readonly remove: readonly string[];

  // Clears the stored order and switches before the rest applies.
  readonly reset: boolean;

  // The rows of the sources the save writes.
  readonly rows: readonly SourceRow[];
}

/**
 * Reads the sources half of a save's body, or the sentence refusing its shape. A row's text fields read as POST's do: a URL that is not text reads as empty and answers
 * its required sentence, and an optional field of another type is refused, because reading it as absent would clear the source's stored value.
 * @param body - The request body.
 * @returns The sources write, or the refusal sentence.
 */
function readSourcesWrite(body: Readonly<Record<string, unknown>>): { readonly error: string } | SourcesWrite {

  const { anchors, automaticRanking, off, order, remove, reset, sources } = body;

  for(const [ field, value ] of [ [ "off", off ], [ "order", order ], [ "remove", remove ], [ "sources", sources ] ] as const) {

    if((value !== undefined) && !Array.isArray(value)) {

      return { error: field + " must be an array." };
    }
  }

  if((reset !== undefined) && (typeof reset !== "boolean")) {

    return { error: "reset must be true or false." };
  }

  if(!isRankingChoice(automaticRanking)) {

    return { error: RANKING_CHOICE_MESSAGE };
  }

  if((anchors !== undefined) && !isAnchorRecord(anchors)) {

    return { error: ANCHORS_MESSAGE };
  }

  const rows: SourceRow[] = [];

  for(const row of (sources as unknown[] | undefined) ?? []) {

    if(!isPlainObject(row)) {

      return { error: UNLISTED_SOURCE_MESSAGE };
    }

    if(isNonText(row["channelSelector"]) || isNonText(row["profile"])) {

      return { error: NON_TEXT_FIELD_MESSAGE };
    }

    rows.push({

      channelSelector: sanitizeString(readTextField(row["channelSelector"])),
      key: readTextField(row["key"]),
      profile: sanitizeString(readTextField(row["profile"])),
      url: sanitizeString(readTextField(row["url"]))
    });
  }

  return { ...(anchors ? { anchors } : {}), ...((automaticRanking === undefined) ? {} : { automaticRanking }), ...(off ? { off: off as string[] } : {}),
    ...(order ? { order: order as string[] } : {}), remove: (remove as string[] | undefined) ?? [], reset: reset === true, rows };
}

/**
 * Reads the source names a write of a channel's anchors, order, switches or rows names against the channel's sources.
 * @param sources - The channel's entries.
 * @param names - The body's fields, each a list of source keys when present.
 * @returns The sentence refusing the names, or undefined when they stand.
 */
export function refuseSourceNames(sources: readonly SourceEntry[], { anchors, off, order, rows }: { readonly anchors?: readonly string[];
  readonly off?: readonly string[]; readonly order?: readonly string[]; readonly rows?: readonly string[]; }): string | undefined {

  const keys = new Set(sources.map((source) => source.key));

  for(const names of [ anchors, off, order, rows ]) {

    if(names && (new Set(names).size !== names.length)) {

      return "A source can be named only once.";
    }

    if(names?.some((name) => !keys.has(name))) {

      return UNLISTED_SOURCE_MESSAGE;
    }
  }

  // An order places sources a tune walks, and a source on a service the list has since left out has no place in it, so the page asking holds an old list.
  if(order?.some((name) => !sources.some((source) => (source.key === name) && isServiceTagEnabled(source.listTag)))) {

    return SOURCES_CHANGED_MESSAGE;
  }

  return undefined;
}

/**
 * Reads a save's removals against the channel's sources.
 * @param key - The canonical channel key.
 * @param remove - The source keys the save removes.
 * @param sources - The channel's entries.
 * @returns The sentence refusing the removals, or undefined when they stand.
 */
function refuseSourceRemovals(key: string, remove: readonly string[], sources: readonly SourceEntry[]): string | undefined {

  if(new Set(remove).size !== remove.length) {

    return "A source can be named only once.";
  }

  return remove.every((name) => sources.some((source) => (source.key === name) && isRemovableSource(key, source))) ? undefined :
    "Only a source you added can be removed.";
}

// Whether a channel's stored entry holds a binding of its own, which a custom source added over it would lose.
const holdsBinding = (entry: StoredChannel | undefined): boolean => Object.keys(pickBindingFields(entry ?? {})).length > 0;

/**
 * Classifies a custom source's typed URL, because only a binding the channel's group would read as custom can take the channel's own key. A URL on the channel's own
 * service or a sibling's reads as that source, so the row to edit is named. A canonical holding a binding override, or a save changing its row beside the add, would lose
 * that change to the custom source and find only the catalog's values behind it on a later removal, so its reset is named.
 * @param options - The add.
 * @param options.key - The canonical channel key.
 * @param options.listed - The channel's entries.
 * @param options.ownRow - The channel's own row in the save, when it posts one.
 * @param options.row - The custom source's row.
 * @returns The sentence refusing the add, or undefined when it stands.
 */
function refuseCustomAdd({ key, listed, ownRow, row }: { readonly key: string; readonly listed: readonly SourceEntry[]; readonly ownRow: SourceRow | undefined;
  readonly row: SourceRow; }): string | undefined {

  const stored = getUserChannels();
  const own = getResolvedChannel(key);

  if(holdsBinding(ownEntry(stored, key)) || (ownRow && own && !bindingMatches(own, ownRow))) {

    return "Reset this channel's changed URL, profile or selector in its Settings before adding a custom source.";
  }

  const sibling = inferTargetVariant(key, row.url, stored, row.profile);
  const entryKey = sibling ?? (wouldBeCustomSource(key, row) ? undefined : key);

  if(entryKey === undefined) {

    return undefined;
  }

  const label = listed.find((source) => source.key === entryKey)?.label ?? entryKey;

  return "This URL is on " + label + ", which this channel already has. Edit " + label + "'s URL in its Settings.";
}

/**
 * Validates a save's rows, keying each error by its source and field and opening its sentence with the source's name, because one form holds several URLs. A row of the
 * channel's predefined source shows the catalog's values and takes none, so a row that differs from them is refused.
 * @param rows - The rows, each naming one of the sources.
 * @param sources - The channel's entries.
 * @returns Map of source and field to error message. Empty when valid.
 */
function validateSourceRows(rows: readonly SourceRow[], sources: readonly SourceEntry[]): Record<string, string> {

  const errors: Record<string, string> = {};

  for(const row of rows) {

    const label = sources.find((source) => source.key === row.key)?.label ?? row.key;

    if(hasPredefinedSuffix(row.key)) {

      const predefined = getResolvedChannel(row.key);

      if(predefined && !bindingMatches(predefined, row)) {

        errors[sourceErrorKey({ field: "url", sourceKey: row.key })] = label + ": This is the channel's predefined source, so its values cannot change here.";
      }

      continue;
    }

    for(const [ field, error ] of Object.entries(validateBindingValues(row))) {

      errors[sourceErrorKey({ field, sourceKey: row.key })] = label + ": " + error;
    }
  }

  return errors;
}

/**
 * Writes a source's binding onto its stored entry, replacing whatever binding the entry held and keeping its other fields. An entry left holding nothing goes.
 * @param data - The channels file data, mutated in place.
 * @param sourceKey - The source's key.
 * @param binding - The binding to store.
 */
function writeSourceBinding(data: ChannelsFileData, sourceKey: string, binding: ChannelDelta): void {

  const next = replaceVariantBinding(ownEntry(data.channels, sourceKey), binding);

  if(next) {

    data.channels[sourceKey] = next;
  } else {

    Reflect.deleteProperty(data.channels, sourceKey);
  }
}

// A user-keyed source has no catalog entry for a delta to differ from, so it stores its whole binding, because replaceVariantBinding clears a URL a partial one omits.
const wholeBinding = ({ channelSelector, profile, url }: ChannelBindingValues): ChannelDelta => ({ ...(channelSelector ? { channelSelector } : {}),
  ...(profile ? { profile } : {}), url });

/**
 * Writes a catalog channel's own values. A URL on a sibling's service means that sibling, so the sibling stores the binding and leads the channel's order, and the
 * channel's entry keeps its identity alone. Written here the typed value wins and the normalizer finds nothing to heal, whose merge would let the sibling's stored values
 * stand over it. Only the fields the user changed against the channel's catalog values travel to a catalog sibling, because a field left as the form showed it would read
 * as a clear against the sibling's own values and silently destroy tuning data. A URL on no sibling's service stays on the channel's entry, and values matching the
 * catalog collapse to no entry at all.
 * @param data - The channels file data, mutated in place.
 * @param options - The write.
 * @param options.base - The channel's catalog entry.
 * @param options.key - The canonical channel key.
 * @param options.tags - The tags the save holds.
 * @param options.values - The channel's values as the save leaves them.
 * @returns The delta against the catalog, and the sibling the binding went to when it went to one.
 */
function writeCatalogChannel(data: ChannelsFileData, { base, key, tags, values }: { readonly base: ResolvedChannel; readonly key: string;
  readonly tags: readonly string[]; readonly values: ChannelFormValues; }): { readonly delta: ChannelDelta; readonly sibling: string | undefined } {

  const delta = computePredefinedDelta(base, values, tags);
  const sibling = inferTargetVariant(key, delta.url, data.channels, values.profile);

  if(sibling) {

    const catalogSibling = ownEntry(PREDEFINED_CHANNELS, sibling);

    writeSourceBinding(data, sibling, catalogSibling ? intersectBindingDeltas(computePredefinedDelta(catalogSibling, values, tags), delta) : wholeBinding(values));
    promoteSource(data, key, sibling);
  }

  const entry = sibling ? pickIdentityFields(delta) : delta;

  if(Object.keys(entry).length > 0) {

    data.channels[key] = entry;
  } else {

    Reflect.deleteProperty(data.channels, key);
  }

  return { delta, sibling };
}

/**
 * Reads the names a save's request asks in the naming the write leaves, through the settle's rename, because the request names the rows as the form showed them, in
 * the naming the write found. An address typed over a predefined channel's own row, with no custom source posted beside it, turns that row into the channel's
 * custom source, so the request's own-key names read as the address, while the store's carry gives the original what the row showed of it. What the form showed
 * on that row was set on the original, so it stays there: the row's off switch leaves the request when the original was off as found, and the row's anchor leaves
 * a sent anchor record when it equals the original's anchor as found, so the original keeps its switch and anchor and the address starts on, following its own
 * service's anchor. Where the request sends switches or anchors, the original's carried switch and anchor stand beside them, and a sent order places the
 * address at the row's place, the original following in rank.
 * @param data - The channels file data, as the settle left it.
 * @param options - The reading.
 * @param options.found - The channel's sources as the write found them.
 * @param options.foundChoice - The channel's choice as the write found it.
 * @param options.key - The canonical channel key.
 * @param options.rename - The settle's rename.
 * @param options.tookOwnRow - Whether the save's custom source took the channel's own row, with no custom source posted.
 * @param options.write - The sources half of the body.
 * @returns The request's anchors, switches and order in the naming the write leaves, each present when the request sends it.
 */
function readRequestNames(data: ChannelsFileData, { found, foundChoice, key, rename, tookOwnRow, write }: { readonly found: readonly SourceEntry[];
  readonly foundChoice: Readonly<ChannelSourceChoice> | undefined; readonly key: string; readonly rename: (sourceKey: string) => string | undefined;
  readonly tookOwnRow: boolean; readonly write: SourcesWrite; }): Pick<SourceOrderWrite, "anchors" | "off" | "order"> {

  const { anchors, off, order } = write;

  if(!tookOwnRow) {

    return { ...(anchors ? { anchors: renamedAnchors(anchors, rename) } : {}), ...(off ? { off: renamedSourceKeys(off, rename) } : {}),
      ...(order ? { order: renamedSourceKeys(order, rename) } : {}) };
  }

  const original = key + PREDEFINED_SUFFIX;
  const readName = (sourceKey: string): string | undefined => ((sourceKey === key) ? key : rename(sourceKey));
  const carried = ownEntry(data.channelSources, key);
  const carriedAnchor = carried?.anchors ? ownEntry(carried.anchors, original) : undefined;
  const offAsFound = foundChoice?.off?.includes(key) ?? false;
  const anchorAsFound = readAnchor(foundChoice?.anchors, key, found.find((source) => source.key === key)?.listTag ?? "");

  return {

    ...(anchors ? { anchors: { ...renamedAnchors(Object.fromEntries(Object.entries(anchors).filter(([ sourceKey, anchored ]) => (sourceKey !== key) ||
      (anchored !== anchorAsFound))), readName), ...((carriedAnchor === undefined) ? {} : { [original]: carriedAnchor }) } } : {}),
    ...(off ? { off: [ ...renamedSourceKeys(off.filter((sourceKey) => (sourceKey !== key) || !offAsFound), readName),
      ...((carried?.off?.includes(original) ?? false) ? [original] : []) ] } : {}),
    ...(order ? { order: renamedSourceKeys(order, readName) } : {})
  };
}

/**
 * Writes a save over a draft, the one write of a channel, its sources and its order: the channel's own values, each other changed row and each removal, then the order
 * and switches, which rank what those leave. The channel's sources are read from the draft as the write found it, and a save validated against other sources, which
 * a write queued ahead of it moved, is sent back to the form. Once the entries are written, the store settles the channel's choice into the naming of the sources the
 * write leaves, and the names the request asks read through the same rename, so one place translates a stored choice. The channel is read as held inside the write,
 * so a channel a concurrent delete removed is refused, and a user-keyed source one removed is refused too rather than coming back as a channel of its own.
 * @param data - The channels file data, mutated in place.
 * @param options - The save.
 * @param options.changedRows - The rows of the channel's other sources that differ from what those sources resolve to.
 * @param options.key - The canonical channel key.
 * @param options.listed - The channel's entries the request was validated against.
 * @param options.tags - The tags the save holds.
 * @param options.values - The channel's values as the save leaves them.
 * @param options.write - The sources half of the body.
 * @returns The playlist hint the channel's own fields call for.
 */
function writeChannelSave(data: ChannelsFileData, { changedRows, key, listed, tags, values, write }: { readonly changedRows: readonly SourceRow[]; readonly key: string;
  readonly listed: readonly SourceEntry[]; readonly tags: readonly string[]; readonly values: ChannelFormValues; readonly write: SourcesWrite; }): string {

  if(!isHeldChannel(key, data.channels)) {

    throw new NotFoundRefusalError(UNHELD_CHANNEL_MESSAGE);
  }

  const found = readStoredSources(data.channels, key);

  if(!isSameNaming(found, listed)) {

    throw new ConfigurationRejectedError(SOURCES_CHANGED_MESSAGE);
  }

  const foundChoice = ownEntry(data.channelSources, key);
  const base = getPredefinedChannel(key);
  const previous = ownEntry(data.channels, key);
  const addsCustom = write.rows.some((row) => row.key === CUSTOM_SOURCE_TOKEN);
  let hint: string;

  if(base) {

    const { delta, sibling } = writeCatalogChannel(data, { base, key, tags, values });

    // The route classified the add ahead of this write, and a concurrent write can have changed its answer, so a binding that has since landed on the channel or a
    // sibling that has since taken this URL's service sends the user back to the form rather than mapping names onto a source the write would not leave.
    if(addsCustom && (sibling || holdsBinding(previous))) {

      throw new ConfigurationRejectedError(SOURCES_CHANGED_MESSAGE);
    }

    hint = playlistHintForDelta(delta) || playlistHintForStored(previous);
  } else {

    // A channel the user added has no catalog values to differ from, so the save writes its whole record. The entry is structurally a CanonicalChannel, which assigns to
    // ResolvedChannel for the comparison.
    const channel = buildUserChannelFromForm(values, tags);

    data.channels[key] = channel;
    hint = playlistHintForChange(previous as ResolvedChannel | undefined, channel);
  }

  for(const row of changedRows) {

    const catalogEntry = ownEntry(PREDEFINED_CHANNELS, row.key);

    if(catalogEntry) {

      writeSourceBinding(data, row.key, pickBindingFields(computePredefinedDelta(catalogEntry, { ...values, ...row }, tags)));
    } else if(ownEntry(data.channels, row.key)) {

      writeSourceBinding(data, row.key, wholeBinding(row));
    } else {

      throw new ConfigurationRejectedError(SOURCES_CHANGED_MESSAGE);
    }
  }

  // A removal takes each source's entry, and the channel's own custom source goes with the binding the channel's values leave off it.
  for(const removed of write.remove) {

    if(removed !== key) {

      Reflect.deleteProperty(data.channels, removed);
    }
  }

  const { rename, sources } = settleChannelSources(data, key, found);

  if(write.anchors || write.off || write.order || write.reset || (write.automaticRanking !== undefined)) {

    const { automaticRanking, reset } = write;
    const tookOwnRow = !addsCustom && !holdsCustomSource(found, key) && holdsCustomSource(sources, key);

    applySourceOrder(data, key, { ...readRequestNames(data, { found, foundChoice, key, rename, tookOwnRow, write }),
      ...((automaticRanking === undefined) ? {} : { automaticRanking }), reset, sources });
  }

  return hint;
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
    const keyError = validateChannelKey(key, true);
    const errors = { ...validateIdentityValues(formValues, key), ...(keyError ? { key: keyError } : {}), ...validateBindingValues(formValues) };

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
      data: { isNew: true, key } satisfies ChannelSave,
      message: "Channel '" + key + "' added successfully.",
      playlistHint: true,
      serviceWarning: buildServiceOrderWarning(channel)
    });
  }));

  // GET /config/channels/:key/edit-form - The channel's edit form, which the channel editor shows when the user opens Edit. The page carries no form, so the
  // server builds this one on request from the channel, its tags and the profiles as they stand, and the answer's editor is what the shell shows.
  app.get("/config/channels/:key/edit-form", route("load channel edit form", (req: Request, res: Response): void => {

    const key = (req.params as { key?: string }).key?.trim();

    if(!key) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    // The form is the channel as it stands at this request, so the answer is never stored: a cache answering a later open, or the reload of an open form after
    // an update, would place a form older than its row.
    res.setHeader("Cache-Control", "no-store");

    const editor = generateChannelEditor(key, getProfiles());

    if(!editor) {

      sendNotFoundError(res, "Only a channel in the channel list has an edit form.");

      return;
    }

    sendSuccess(res, { data: { editor } satisfies ChannelEditForm });
  }));

  /* PUT /config/channels/:key - Save a channel: its identity fields at the top of the body, one row per source it writes under sources, and its order, switches and
   * automatic-ranking choice, in one write, so a save never lands half of itself. A source with no row stands as it is, and the channel's own binding with no row
   * stands as stored. A body writing nothing answers so with no write. The route takes any of a channel's keys, as its sources route does, because a save is of the
   * channel.
   */
  app.put("/config/channels/:key", route("save channel", async (req: Request, res: Response) => {

    const body = readRequestBody<Record<string, unknown>>(req, res);

    if(!body) {

      return;
    }

    const requestedKey = (req.params as { key?: string }).key?.trim();

    if(!requestedKey) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    if(SOURCE_ROW_FIELDS.some((field) => body[field] !== undefined)) {

      sendValidationError(res, "A channel's URL, profile and selector belong under sources.");

      return;
    }

    if(refuseNonTextOptionalField(body, res)) {

      return;
    }

    const write = readSourcesWrite(body);

    if("error" in write) {

      sendValidationError(res, write.error);

      return;
    }

    const key = getCanonicalKey(requestedKey);
    const listed = listChannelSources(key);
    const removalRefusal = refuseSourceRemovals(key, write.remove, listed);

    if(removalRefusal) {

      sendValidationError(res, removalRefusal);

      return;
    }

    // A channel takes one custom source, and a channel the user added has no original for one to sit beside. A custom source going in this save still counts, since the
    // page offers no add until it saves.
    const customRow = write.rows.find((row) => row.key === CUSTOM_SOURCE_TOKEN);

    if(customRow && (!isPredefinedChannel(key) || listed.some((source) => source.custom))) {

      sendValidationError(res, "A channel holds one custom source.");

      return;
    }

    // The save names the sources it leaves: what the channel lists without those it removes, and the custom source it adds.
    const leftSources = [ ...listed.filter((source) => !write.remove.includes(source.key)), ...(customRow ? [NEW_CUSTOM_SOURCE] : []) ];
    const names = { ...(write.off ? { off: write.off } : {}), ...(write.order ? { order: write.order } : {}) };
    const refusal = refuseSourceNames(leftSources, { ...names, ...(write.anchors ? { anchors: Object.keys(write.anchors) } : {}),
      rows: write.rows.map((row) => row.key) });

    if(refusal) {

      sendValidationError(res, refusal);

      return;
    }

    const { formValues, tags } = parseFormBody(body);
    const errors = { ...validateIdentityValues(formValues, key), ...validateSourceRows(write.rows, leftSources) };
    const ownRow = write.rows.find((row) => row.key === key);

    // The add is classified only once its URL reads as a URL, and its sentence answers the field the user typed.
    if(customRow && !errors[CUSTOM_SOURCE_TOKEN + ".url"]) {

      const addRefusal = refuseCustomAdd({ key, listed, ownRow, row: customRow });

      if(addRefusal) {

        errors[CUSTOM_SOURCE_TOKEN + ".url"] = addRefusal;
      }
    }

    if(Object.keys(errors).length > 0) {

      sendFormErrors(res, errors);

      return;
    }

    const resolved = getResolvedChannel(key);
    const catalog = write.remove.includes(key) ? getPredefinedChannel(key) : undefined;
    const binding = customRow ?? ownRow ?? catalog ?? resolved;
    const values: ChannelFormValues = { ...formValues, channelSelector: binding?.channelSelector ?? "", profile: binding?.profile ?? "", url: binding?.url ?? "" };

    // Nothing changed when the channel's values, every row, the order, the anchors and the automatic-ranking choice all read as they stand. An unknown row reads as
    // changed, and the write decides what it means.
    const changedRows = write.rows.filter((row) => {

      const source = getResolvedChannel(row.key);

      return (row.key !== key) && (row.key !== CUSTOM_SOURCE_TOKEN) && !(source && bindingMatches(source, row));
    });
    const choice = getChannelSource(key);
    const nextChoice = readSourceOrderWrite(choice, { ...names, ...(write.anchors ? { anchors: write.anchors } : {}),
      ...((write.automaticRanking === undefined) ? {} : { automaticRanking: write.automaticRanking }), reset: write.reset, sources: listed });
    const choiceStands = isSameChoice(nextChoice, choice);

    if(resolved && channelMatches(resolved, values, tags) && (changedRows.length === 0) && choiceStands && !customRow && (write.remove.length === 0)) {

      sendSuccess(res, { data: { key } satisfies ChannelSave, message: "No changes to save." });

      return;
    }

    // The rows this save points somewhere new, read before the write moves what each stands at: any row whose URL or profile changed, the channel's own among them, and
    // the custom source it adds, which stands at nothing yet. A source on a service the list leaves out is one no tune reaches, so the first of these that lands there
    // warns, read by the tag the list ranks it under, so a catalog channel's own site, which the list always holds, never does. A row keeping its URL and profile has
    // nothing new to say however it stands.
    const movedRows = write.rows.filter((row) => {

      const source = getResolvedChannel(row.key);

      return (row.url !== source?.url) || (row.profile !== (source.profile ?? ""));
    });
    const availabilityBefore = getChannelAvailability(key);
    let fieldHint = "";

    await mutateChannels((data) => {

      fieldHint = writeChannelSave(data, { changedRows, key, listed, tags, values, write });
    });

    if(values.stationId) {

      updateChannelLogo(values.name || key, values.stationId);
    }

    LOG.info("User channel '%s' updated.", key);

    // A channel that gains or loses its last eligible source joins or leaves the playlist Channels DVR holds, whichever fields the save changed.
    sendSuccess(res, {

      affectedKeys: [key],
      data: { key } satisfies ChannelSave,
      message: "Channel '" + key + "' updated successfully." + (fieldHint || ((getChannelAvailability(key) === availabilityBefore) ? "" : PLAYLIST_HINT)),
      serviceWarning: movedRows.filter((row) => !isServiceTagEnabled(sourceEntry(row.key, "", row, (row.key === key) && wouldBeCustomSource(key, row)).listTag))
        .map((row) => buildServiceOrderWarning(row)).find((warning) => warning !== undefined)
    });
  }));

  // DELETE /config/channels/:key - Delete a user channel. If a predefined version exists with the same key, the patch replaces the row with the predefined original.
  // The answer carries the record of what the delete removed, the prune's choice and variants among it, which the page posts back for an Undo.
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

    const record = await mutateChannelsRecorded((data) => {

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
      data: { key, ...channelsPrevious(record) } satisfies ChannelSave & UndoableAnswer,
      message: "Channel '" + key + "' deleted successfully.",
      playlistHint: true
    });
  }));

  // POST /config/channels/:key/revert - Revert a predefined channel to the catalog's values: its identity fields and each catalog source's stored binding. What the user
  // added stands, a custom source and each source of their own, and so do the order and the switches, so a channel holding only those has nothing to revert. The
  // answer carries the record of what the revert cleared, for an Undo.
  app.post("/config/channels/:key/revert", route("revert channel", async (req: Request, res: Response) => {

    const requestedKey = (req.params as { key?: string }).key?.trim();

    if(!requestedKey) {

      sendValidationError(res, "Channel key is required for revert.");

      return;
    }

    const key = getCanonicalKey(requestedKey);

    if(!isPredefinedChannel(key)) {

      sendValidationError(res, "Only a predefined channel can be reverted to its defaults.");

      return;
    }

    if(!hasChannelOverrides(key)) {

      sendValidationError(res, "Only a predefined channel you changed can be reverted to its defaults.");

      return;
    }

    let clearedEntry: StoredChannel | undefined;

    const record = await mutateChannelsRecorded((data) => {

      clearedEntry = clearSourceOverrides(data.channels, key);
    });

    LOG.info("Channel '%s' reverted to predefined defaults.", key);

    sendSuccess(res, {

      affectedKeys: [key],
      data: { key, ...channelsPrevious(record) } satisfies ChannelSave & UndoableAnswer,
      message: "Channel '" + key + "' reverted to defaults." + playlistHintForStored(clearedEntry)
    });
  }));

  // PATCH /config/channels/:key - Partial update from inline cell edits. Accepts exactly one of { channelNumber, hdhrEnabled, stationId, tags }, since the inline
  // editors update one cell at a time. Each field is typed: a typed value to set, null to clear.
  app.patch("/config/channels/:key", route("save channel", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<InlineEditBody>>(req, res);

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
      data: { key } satisfies ChannelSave,
      message: fieldLabel + " updated.",
      playlistHint: applyPlaylistHint
    });
  }));
}
