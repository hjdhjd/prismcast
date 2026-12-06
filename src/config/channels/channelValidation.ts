/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelValidation.ts: The validators of channel input and of an imported channels file.
 */

import { getChannelListing, isUserChannel } from "./userChannels.ts";
import { hasWebScheme, isPlainObject, ownEntry, sanitizeString } from "../../utils/index.ts";
import type { ChannelMap } from "../../types/index.ts";
import { PREDEFINED_CHANNELS } from "./catalog.ts";
import type { UserChannel } from "./userChannels.ts";

// The channel-key rule: lowercase letters, numbers and hyphens only. It is one source string that validateChannelKey anchors into the RegExp it tests and the
// add-channel form's Channel Key field reads as its pattern attribute, its hyphen escaped as the tag-name rule's is, so the field compiles under the v flag and
// marks exactly the keys the server refuses for their characters.
export const CHANNEL_KEY_PATTERN = "[a-z0-9\\-]+";

/* These functions validate channel data before saving.
 */

// The channel-key rule CHANNEL_KEY_PATTERN states, anchored so a key matches it whole.
const CHANNEL_KEY_EXPRESSION = new RegExp("^" + CHANNEL_KEY_PATTERN + "$");

/**
 * Validates a channel key for format and uniqueness.
 * @param key - The channel key to validate.
 * @param isNew - True for a new channel, whose key is then checked against every entry the channel store holds: the channels a user added, the predefined
 * channels a user changed, and the selector entries a tune stores.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelKey(key: string, isNew: boolean): string | undefined {

  // Check for empty key.
  if(!key || (key.trim() === "")) {

    return "Channel key is required.";
  }

  // Check format: lowercase alphanumeric and hyphens only.
  if(!CHANNEL_KEY_EXPRESSION.test(key)) {

    return "Channel key must contain only lowercase letters, numbers, and hyphens.";
  }

  // Check length.
  if(key.length > 50) {

    return "Channel key must be 50 characters or less.";
  }

  // Check for duplicates when adding new channel.
  if(isNew && isUserChannel(key)) {

    return "A new channel's key must differ from the key of every channel you have added or changed.";
  }

  return undefined;
}

/**
 * Validates a channel number for range and uniqueness. Returns an error message if invalid, undefined if valid. Empty string means no channel number (valid).
 * This is the single source of truth for channel number validation, shared by the full edit handler and the inline-edit handler.
 * @param value - The channel number as a string (from form input or inline edit). Empty means "no number."
 * @param excludeKey - The channel key being edited, excluded from the duplicate check.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelNumber(value: string, excludeKey: string): string | undefined {

  if(!value) {

    return undefined;
  }

  const num = parseInt(value, 10);

  if(Number.isNaN(num) || (num < 1) || (num > 99999)) {

    return "Channel number must be between 1 and 99999.";
  }

  for(const entry of getChannelListing()) {

    if((entry.channel.channelNumber === num) && (entry.key !== excludeKey)) {

      return "Channel '" + entry.key + "' already uses this channel number.";
    }
  }

  return undefined;
}

// The sentence that refuses an empty URL where one is required.
export const URL_REQUIRED_MESSAGE = "URL is required.";

// The sentence the URL validators share for a URL the URL parser refuses.
export const MALFORMED_URL_MESSAGE = "URL must be a complete web address, such as https://example.com.";

/**
 * Validates a channel URL.
 * @param url - The URL to validate.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelUrl(url: string): string | undefined {

  // Check for empty URL.
  if(!url || (url.trim() === "")) {

    return URL_REQUIRED_MESSAGE;
  }

  // Check URL format.
  try {

    const parsed = new URL(url);

    // Only allow http and https protocols.
    if(!hasWebScheme(parsed.protocol)) {

      return "URL must use http or https protocol.";
    }
  } catch {

    return MALFORMED_URL_MESSAGE;
  }

  return undefined;
}

/**
 * Validates a channel name.
 * @param name - The name to validate.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelName(name: string): string | undefined {

  // Check for empty name.
  if(!name || (name.trim() === "")) {

    return "Channel name is required.";
  }

  // Check length.
  if(name.length > 100) {

    return "Channel name must be 100 characters or less.";
  }

  return undefined;
}

/**
 * Validates a profile name.
 * @param profile - The profile name to validate (can be empty for autodetect).
 * @param isKnownProfile - Predicate answering whether a profile name exists. Callers test each name against the single builtin lookup plus the user's own
 * profiles, so that a channel may reference a provider profile as well as a general or user-defined one.
 * @returns Error message if invalid, undefined if valid.
 */
export function validateChannelProfile(profile: string | undefined, isKnownProfile: (name: string) => boolean): string | undefined {

  // Empty profile means autodetect, which is valid.
  if(!profile || (profile.trim() === "")) {

    return undefined;
  }

  /* Check if profile exists. The message states the rule and names no profile. The set of acceptable names includes the provider profiles, which the web UI's
   * profile picker deliberately omits, so spelling that set out here would offer names the picker will never present. The picker is the discovery surface for a
   * valid profile name.
   */
  if(!isKnownProfile(profile)) {

    return "The profile must be a builtin or custom profile.";
  }

  return undefined;
}

/**
 * Result of validating imported channels.
 */
export interface ChannelsValidationResult {

  // The validated channels if valid. Import produces a full Channel definition for a channel and a binding beside its canonicalKey for a variant, never a delta.
  channels: ChannelMap;

  // Validation error messages.
  errors: string[];

  // True if validation passed.
  valid: boolean;
}

/**
 * Answers the sentence an import refuses a variant with, or undefined when a file may hold it. A variant takes its identity from its canonical, which the file or the
 * catalog must hold as a channel of its own, because a variant naming anything else would dangle. A catalog key holds only that channel's own entry, because a stored
 * canonicalKey wins over the catalog's and would move the catalog channel under another. The export reads the same answer and leaves out a variant this refuses.
 * @param key - The entry's key.
 * @param canonicalKey - The canonical the entry names.
 * @param file - The file's channels, by key.
 * @returns The refusal's sentence, or undefined when the entry stands.
 */
export function describeVariantRefusal(key: string, canonicalKey: string, file: Record<string, unknown>): string | undefined {

  const isCanonical = (entry: unknown): boolean => isPlainObject(entry) && (entry["canonicalKey"] === undefined);

  if((canonicalKey === key) || (!isCanonical(ownEntry(file, canonicalKey)) && !isCanonical(ownEntry(PREDEFINED_CHANNELS, canonicalKey)))) {

    return "A variant must name a channel this file or the catalog holds.";
  }

  const catalogEntry = ownEntry(PREDEFINED_CHANNELS, key);

  return (catalogEntry && (catalogEntry.canonicalKey !== canonicalKey)) ? "A catalog key can only hold that channel's own entry." : undefined;
}

/**
 * Validates an imported channels object for structure and content.
 * @param data - The raw imported data to validate.
 * @param isKnownProfile - Predicate answering whether a referenced profile name exists, passed through to the per-channel profile check.
 * @returns Validation result with errors if invalid.
 */
export function validateImportedChannels(data: unknown, isKnownProfile: (name: string) => boolean): ChannelsValidationResult {

  const errors: string[] = [];

  // Check that input is an object.
  if(!isPlainObject(data)) {

    return { channels: {}, errors: ["A channels file must be a JSON object."], valid: false };
  }

  const channels: ChannelMap = {};
  const entries = Object.entries(data);

  for(const [ key, value ] of entries) {

    // Validate key format. A key the store already holds is accepted whatever its form, so a channel saved before the key rule stays importable, and a store
    // that holds one re-imports its own export.
    const keyError = isUserChannel(key) ? undefined : validateChannelKey(key, false);

    if(keyError) {

      errors.push("Channel '" + key + "': " + keyError);

      continue;
    }

    // Check that value is an object.
    if(!isPlainObject(value)) {

      errors.push("Channel '" + key + "': A channel must be a JSON object.");

      continue;
    }

    const channelData = value;

    // A variant takes its identity from its canonical, so only a channel with no canonicalKey needs a name.
    const canonicalKey = (typeof channelData["canonicalKey"] === "string") ? sanitizeString(channelData["canonicalKey"]) : undefined;
    let cleanName = "";

    if(canonicalKey === undefined) {

      // Validate required name field. Sanitize after type check to strip non-printable characters from imported data.
      if((typeof channelData["name"] !== "string") || (channelData["name"].trim() === "")) {

        errors.push("Channel '" + key + "': name is required.");

        continue;
      }

      cleanName = sanitizeString(channelData["name"]);

      const nameError = validateChannelName(cleanName);

      if(nameError) {

        errors.push("Channel '" + key + "': " + nameError);

        continue;
      }
    } else {

      const refusal = describeVariantRefusal(key, canonicalKey, data);

      if(refusal) {

        errors.push("Channel '" + key + "': " + refusal);

        continue;
      }
    }

    // Validate required url field. Sanitize after type check.
    if((typeof channelData["url"] !== "string") || (channelData["url"].trim() === "")) {

      errors.push("Channel '" + key + "': url is required.");

      continue;
    }

    const cleanUrl = sanitizeString(channelData["url"]);

    const urlError = validateChannelUrl(cleanUrl);

    if(urlError) {

      errors.push("Channel '" + key + "': " + urlError);

      continue;
    }

    // Validate optional profile field. Sanitize after type check.
    const profile = (typeof channelData["profile"] === "string") ? sanitizeString(channelData["profile"]) : undefined;
    const profileError = validateChannelProfile(profile, isKnownProfile);

    if(profileError) {

      errors.push("Channel '" + key + "': " + profileError);

      continue;
    }

    // A variant stores what a service tunes and nothing of the identity a resolved export carries beside it, as a variant the browse modal writes does.
    if(canonicalKey !== undefined) {

      channels[key] = { canonicalKey, url: cleanUrl, ...(profile ? { profile } : {}),
        ...((typeof channelData["channelSelector"] === "string") ? { channelSelector: sanitizeString(channelData["channelSelector"]) } : {}) };

      continue;
    }

    // Build validated channel with sanitized values.
    const channel: UserChannel = {

      name: cleanName,
      url: cleanUrl
    };

    if(profile) {

      channel.profile = profile;
    }

    // Include optional fields if present. Sanitize string values to strip non-printable characters.
    if(typeof channelData["stationId"] === "string") {

      channel.stationId = sanitizeString(channelData["stationId"]);
    }

    if(typeof channelData["channelSelector"] === "string") {

      channel.channelSelector = sanitizeString(channelData["channelSelector"]);
    }

    // Validate optional channelNumber field (range and type).
    if(channelData["channelNumber"] !== undefined) {

      const num = Number(channelData["channelNumber"]);

      if(!Number.isInteger(num) || (num < 1) || (num > 99999)) {

        errors.push("Channel '" + key + "': channelNumber must be an integer between 1 and 99999.");

        continue;
      }

      channel.channelNumber = num;
    }

    // Validate optional tvgShift field (must be a finite number). Negative values are valid (e.g., a West Coast feed viewed from the East).
    if(channelData["tvgShift"] !== undefined) {

      const shift = Number(channelData["tvgShift"]);

      if(!Number.isFinite(shift)) {

        errors.push("Channel '" + key + "': tvgShift must be a finite number.");

        continue;
      }

      channel.tvgShift = shift;
    }

    channels[key] = channel;
  }

  // Validate channelNumber uniqueness across all imported channels. We check after building the full map so that all duplicates are reported. channelNumber
  // is identity (canonical-only by architectural principle), so a variant carries none, and the StoredChannelMap is typed as the union, so we narrow with an
  // in-check before reading.
  const numberToKey = new Map<number, string>();

  for(const [ key, channel ] of Object.entries(channels)) {

    if(!("channelNumber" in channel) || (channel.channelNumber === undefined)) {

      continue;
    }

    const existing = numberToKey.get(channel.channelNumber);

    if(existing) {

      errors.push("Channel '" + key + "': Channel '" + existing + "' already uses this channelNumber.");
    } else {

      numberToKey.set(channel.channelNumber, key);
    }
  }

  return { channels, errors, valid: errors.length === 0 };
}
