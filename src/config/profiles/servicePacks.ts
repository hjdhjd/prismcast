/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * servicePacks.ts: Service pack import/export logic for PrismCast.
 */

import type { ChannelListingEntry, ChannelMap, DomainConfig, ProfilesValidationResult, ServicePack, SiteProfile } from "../../types/index.ts";
import { INTRODUCED_PROFILE_NAMES, currentProfileName, migrateStoredProfileName } from "./siteProfiles.ts";
import { dropRetiredProfileFlags, getUserDomains, getUserProfiles, mutateProfiles, normalizeLegacyProfileFlags, normalizeProfileCategories,
  validateImportedProfiles } from "./userProfiles.ts";
import { getChannelListing, isUserChannel } from "../channels/userChannels.ts";
import { isPlainObject, ownEntry, sanitizeString } from "../../utils/index.ts";
import { validateChannelKey, validateChannelUrl } from "../channels/channelValidation.ts";
import { getProfileForChannel } from "./profiles.ts";
import { mutateChannels } from "../channels/store/loadedChannels.ts";

/* Service packs bundle a profile, domain mapping(s), and optionally channels into a single JSON file for distribution. On import, the contents are validated
 * and split into profiles.json and channels.json. On export, a user profile and its associated domain mappings and channels are packaged for sharing.
 */

// Current service pack format version.
const CURRENT_VERSION = 1;

/**
 * Result of parsing a service pack.
 */
export interface ParseResult {

  // Validation errors if any.
  errors: string[];

  // The validated pack contents if parsing succeeded.
  pack?: ServicePack;
}

/**
 * The outcome of a service pack import, a union on success. The primary import (profiles and domains) decides which: a profile save that throws fails the
 * import, while the secondary channel import is tracked separately so that callers can report partial success accurately - profiles may save while channels
 * fail.
 */
export type ImportSummary = ImportFailure | ImportSuccess;

/**
 * A service pack import whose profile save threw. The channel import never runs.
 */
export interface ImportFailure {

  // The error the profile save threw, kept whole so the caller can answer by its class.
  readonly error: unknown;

  // The tag that marks a failed import.
  readonly success: false;
}

/**
 * A service pack import whose profiles and domains saved.
 */
export interface ImportSuccess {

  // Number of net-new channels added, computed before the channel write; zero when there are no channels in the pack or every channel key already existed
  // and was overwritten. If the write itself fails after this count is computed, it reflects the pre-failure count rather than zero (see warnings).
  readonly channelsAdded: number;

  // Number of net-new domain mappings added (overwrites of existing domain keys are not counted).
  readonly domainsAdded: number;

  // Number of net-new profiles added (overwrites of existing profile keys are not counted).
  readonly profilesAdded: number;

  // The tag that marks a saved import. Channel import warnings do not affect it.
  readonly success: true;

  // Non-fatal warnings from secondary operations (e.g., channel import failure). Empty when everything succeeds.
  readonly warnings: readonly string[];
}

/**
 * Brings the profile names a pack carries to the current builtin names, in place, before anything validates them. A custom profile the pack holds under a
 * current builtin name would be refused as a builtin's key, so it takes the name a store's schema step gives such a profile, <name>-custom, and the pack's
 * domain mappings and channels that name it follow it; a pack that already holds that name keeps the profile under its own, which validation then refuses.
 * Every profile's extends, domain mapping's profile and channel's profile then takes the current name of the builtin a former name names. The rename reads
 * each reference as the pack wrote it, because a former name maps onto the current builtin name a pack profile may hold, and a reference mapped first could
 * not be told from one naming that profile.
 * @param raw - The raw pack, its profiles already checked to be a JSON object.
 */
function translatePackProfileNames(raw: Record<string, unknown>): void {

  const profiles = raw["profiles"] as Record<string, unknown>;
  const renames = new Map<string, string>();

  for(const name of INTRODUCED_PROFILE_NAMES) {

    const renamed = migrateStoredProfileName(name);

    if(Object.hasOwn(profiles, name) && !Object.hasOwn(profiles, renamed)) {

      profiles[renamed] = profiles[name];
      Reflect.deleteProperty(profiles, name);
      renames.set(name, renamed);
    }
  }

  for(const profile of Object.values(profiles)) {

    if(isPlainObject(profile) && (typeof profile["extends"] === "string")) {

      profile["extends"] = currentProfileName(profile["extends"]);
    }
  }

  for(const references of [ raw["domains"], raw["channels"] ]) {

    if(!isPlainObject(references)) {

      continue;
    }

    for(const reference of Object.values(references)) {

      if(isPlainObject(reference) && (typeof reference["profile"] === "string")) {

        reference["profile"] = currentProfileName(renames.get(reference["profile"]) ?? reference["profile"]);
      }
    }
  }
}

/**
 * Parses and validates a raw service pack import. Checks the version field, validates profiles and domains via the userProfiles validation functions, validates
 * channel structure (each channel requires 'name' and 'url'), and sanitizes the pack name and channel string fields to strip non-printable characters.
 * @param data - The raw JSON data to parse.
 * @param options - Parse options. skipChannels leaves the pack's channels out of both the validation and the result, matching the option of the same name on
 *   importServicePack so one name means one thing across both stages of an import.
 * @returns Parse result with validated pack or errors.
 */
export function parseServicePack(data: unknown, options: { skipChannels?: boolean } = {}): ParseResult {

  const errors: string[] = [];

  if(!isPlainObject(data)) {

    return { errors: ["A service pack must be a JSON object."] };
  }

  const raw = data;

  // Validate required fields. Sanitize the pack name after the type check.
  if((typeof raw["name"] !== "string") || (raw["name"].trim() === "")) {

    errors.push("A service pack must have a name.");
  } else {

    raw["name"] = sanitizeString(raw["name"]);
  }

  if((typeof raw["version"] !== "number") || !Number.isInteger(raw["version"])) {

    errors.push("A service pack's version must be an integer.");
  } else if(raw["version"] > CURRENT_VERSION) {

    errors.push("A service pack's version must be at most " + String(CURRENT_VERSION) + ".");
  }

  if(!isPlainObject(raw["profiles"]) || (Object.keys(raw["profiles"]).length === 0)) {

    errors.push("A service pack must hold at least one profile.");
  }

  // If basic structure checks failed, return early.
  if(errors.length > 0) {

    return { errors };
  }

  // Normalize legacy profile field names, drop retired flags, and bring profile names and categories to the current builtin names and categories before
  // validation, so that an old service pack carrying a renamed field (e.g., noVideo -> staticCapture), a retired one, or a former builtin profile name passes
  // validation cleanly rather than being refused whole.
  const rawProfiles = raw["profiles"] as Record<string, SiteProfile>;

  normalizeLegacyProfileFlags(rawProfiles);
  dropRetiredProfileFlags(rawProfiles);
  translatePackProfileNames(raw);
  normalizeProfileCategories(rawProfiles);

  // Validate the profiles and domains using the shared validation pipeline.
  const validationResult: ProfilesValidationResult = validateImportedProfiles({

    domains: raw["domains"],
    profiles: rawProfiles
  });

  if(!validationResult.valid) {

    return { errors: validationResult.errors };
  }

  /* Validate channels if present using basic checks (full channel validation happens on import).
   *
   * A caller that asks to skip channels gets the whole block skipped, not merely the validation: channels nobody is importing are not judged, so a pack someone
   * wants only the profiles from is never held back by a channel they never asked for. The result carries no channels either, which keeps "parsed with channels
   * skipped" from producing a pack whose channels were never checked - a later import without the flag would otherwise take unvalidated data.
   */
  const channels: ChannelMap = {};

  if(!options.skipChannels && raw["channels"]) {

    if(!isPlainObject(raw["channels"])) {

      errors.push("A service pack's channels must be a JSON object.");
    } else {

      // Basic channel structure validation - detailed validation happens during importServicePack.
      for(const [ key, value ] of Object.entries(raw["channels"])) {

        if(isPlainObject(value)) {

          const ch = value;

          if((typeof ch["url"] === "string") && (typeof ch["name"] === "string")) {

            // Sanitize channel string fields to strip non-printable characters before storing. The URL's cleaned value is held in a local so the check below
            // judges exactly the text that gets stored.
            const sanitizedUrl = sanitizeString(ch["url"]);

            ch["name"] = sanitizeString(ch["name"]);
            ch["url"] = sanitizedUrl;

            /* Judge the sanitized value, matching the order every other channel ingress uses, so a padded or non-printable-bearing URL is cleaned before it is
             * measured against the rule. The rule itself is the shared channel-URL check rather than a copy of it.
             *
             * Note the failure granularity here, which differs from the sibling ingresses on purpose. errors is function-scoped and parseServicePack returns only the
             * errors once any are present, so a single bad channel URL rejects the whole pack - profiles, domains, and every valid channel included. importExport.ts and
             * channelValidation.ts skip a bad channel and keep going. This file already rejects the whole pack for a missing name or url, and a service pack is a curated
             * artifact imported as a unit, so all-or-nothing is the behavior that fits it.
             */
            const urlError = validateChannelUrl(sanitizedUrl);

            if(urlError) {

              errors.push("Channel '" + key + "': " + urlError);
            }

            /* A channel's key meets the channel key rule unless the store already holds it, so a pack stores no key another route would refuse to create, and a
             * held key saved before the rule re-imports. The check runs before the assignment below, because assigning a key such as __proto__ replaces the
             * map's prototype rather than adding a channel.
             */
            const keyError = validateChannelKey(key, false);

            if(keyError && !isUserChannel(key)) {

              errors.push("Channel '" + key + "': " + keyError);

              continue;
            }

            if(typeof ch["channelSelector"] === "string") {

              ch["channelSelector"] = sanitizeString(ch["channelSelector"]);
            }

            if(typeof ch["stationId"] === "string") {

              ch["stationId"] = sanitizeString(ch["stationId"]);
            }

            if(typeof ch["profile"] === "string") {

              ch["profile"] = sanitizeString(ch["profile"]);
            }

            channels[key] = value as unknown as ChannelMap[string];
          } else {

            errors.push("Channel '" + key + "': A channel needs a name and a URL.");
          }
        }
      }
    }
  }

  if(errors.length > 0) {

    return { errors };
  }

  const pack: ServicePack = {

    name: raw["name"] as string,
    profiles: validationResult.profiles,
    version: raw["version"] as number
  };

  if(Object.keys(validationResult.domains).length > 0) {

    pack.domains = validationResult.domains;
  }

  if(Object.keys(channels).length > 0) {

    pack.channels = channels;
  }

  return { errors: [], pack };
}

/**
 * Counts how many keys in the incoming record are net-new relative to the existing record - that is, keys present in incoming but absent from existing. Overwrites of
 * already-present keys are not counted. This is the pure kernel of the import summary's net-new accounting: importServicePack invokes it inside each store mutation
 * against the live pre-mutation state, which is the single source of truth for what already existed and avoids a separate read round-trip with its attendant
 * time-of-check-to-time-of-use window.
 * @param incoming - The record being merged in (e.g., the pack's profiles, domains, or channels).
 * @param existing - The record being merged into (e.g., the store's current profiles, domains, or channels).
 * @returns The number of keys in incoming that do not already exist in existing.
 */
export function countNewKeys(incoming: Record<string, unknown>, existing: Record<string, unknown>): number {

  // We test own-property membership with Object.hasOwn rather than the `in` operator. Service-pack keys are user-controllable strings parsed from JSON, so a key like
  // "constructor" or "toString" arriving in a pack would be falsely reported as pre-existing by `in` (which walks the prototype chain). Object.hasOwn counts only keys
  // that are genuine entries in the existing record, which is exactly the net-new semantic we want.
  return Object.keys(incoming).filter((key) => !Object.hasOwn(existing, key)).length;
}

/**
 * Imports a validated service pack by writing its contents to profiles.json and optionally channels.json. It answers what was added when the profiles save,
 * and the error the profile save threw when they do not.
 * @param pack - The validated service pack to import.
 * @param options - Import options. Set skipChannels to true to skip importing channels even if the pack contains them.
 * @returns The import's outcome: the counts and warnings when the profiles saved, or the error the profile save threw when they did not.
 */
export async function importServicePack(pack: ServicePack, options: { skipChannels?: boolean } = {}): Promise<ImportSummary> {

  // We report net-new counts, not the raw pack size, so that re-importing a pack that overwrites existing keys reports zero additions rather than over-counting. The
  // diff is computed inside each mutate callback against the live store state via countNewKeys, before Object.assign overwrites the matching keys.
  let profilesAdded = 0;
  let domainsAdded = 0;

  try {

    await mutateProfiles((data) => {

      profilesAdded = countNewKeys(pack.profiles, data.profiles);
      domainsAdded = countNewKeys(pack.domains ?? {}, data.domains);

      Object.assign(data.profiles, pack.profiles);
      Object.assign(data.domains, pack.domains ?? {});
    });
  } catch(error) {

    return { error, success: false };
  }

  // Import channels if present and not skipped. Channel import is secondary - failures here produce warnings but do not mark the overall import as failed since
  // profiles and domains were already saved successfully above.
  const warnings: string[] = [];

  let channelsAdded = 0;

  if(!options.skipChannels && pack.channels && (Object.keys(pack.channels).length > 0)) {

    const packChannels = pack.channels;

    try {

      await mutateChannels((data) => {

        channelsAdded = countNewKeys(packChannels, data.channels);

        Object.assign(data.channels, packChannels);
      });
    } catch(error) {

      warnings.push("Failed to save channels: " + ((error instanceof Error) ? error.message : String(error)));
    }
  }

  return {

    channelsAdded,
    domainsAdded,
    profilesAdded,
    success: true,
    warnings
  };
}

/**
 * Reads which profile a channel plays through for a service pack, the one statement of which channels a pack of a profile takes. A pack is a recipe for reaching
 * a site with the channels that go with it, so a channel the person created and left on Autodetect travels with the profile its first source resolves to through
 * the profile's domain mapping, read through the resolver a tune uses, and every other channel travels by the profile it names, a predefined channel among them.
 * A pack that leaves the domain mappings out carries nothing Autodetect could resolve through, so its channels travel by the profile they name alone.
 * @param entry - The channel's listing entry, whose channel is its first source.
 * @param includeDomains - Whether the pack carries the profile's domain mappings.
 * @returns The profile the channel travels with, or undefined when it names none and the resolver is not read.
 */
export function readPackProfile(entry: ChannelListingEntry, includeDomains = true): string | undefined {

  const named = entry.channel.profile;

  if((entry.source !== "user") || !includeDomains || (named && (named !== "auto"))) {

    return named;
  }

  return getProfileForChannel(entry.channel).profileName;
}

/**
 * Exports one or more user profiles and their associated domain mappings as a service pack JSON object. Optionally includes channels that travel with the
 * selected profiles, as readPackProfile reads them.
 * @param profileKeys - Array of user profile keys to export.
 * @param options - Export options controlling what to include.
 * @returns The service pack object, or null if none of the requested profiles exist.
 */
export function exportServicePack(
  profileKeys: string[],
  options: { includeChannels?: boolean; includeDomains?: boolean; name?: string } = {}
): ServicePack | null {

  const userProfiles = getUserProfiles();
  const matchedProfiles: Record<string, SiteProfile> = {};

  for(const key of profileKeys) {

    // The keys come from the request, so only an own entry of the copy is a profile the store holds.
    const profile = ownEntry(userProfiles, key);

    if(profile) {

      matchedProfiles[key] = profile;
    }
  }

  // Return null if none of the requested profiles exist.
  if(Object.keys(matchedProfiles).length === 0) {

    return null;
  }

  const keySet = new Set(Object.keys(matchedProfiles));

  const pack: ServicePack = {

    name: options.name ?? profileKeys.join(", "),
    profiles: matchedProfiles,
    version: CURRENT_VERSION
  };

  // Include domain mappings that reference any of the selected profiles.
  if(options.includeDomains !== false) {

    const userDomains = getUserDomains();
    const matchingDomains: Record<string, DomainConfig> = {};

    for(const [ domain, config ] of Object.entries(userDomains)) {

      if(config.profile && keySet.has(config.profile)) {

        matchingDomains[domain] = config;
      }
    }

    if(Object.keys(matchingDomains).length > 0) {

      pack.domains = matchingDomains;
    }
  }

  // Include channels that travel with any of the selected profiles. A channel left on Autodetect is written as it stands, with no profile name put onto it.
  if(options.includeChannels) {

    const listing = getChannelListing();
    const channels: ChannelMap = {};

    for(const entry of listing) {

      const profile = readPackProfile(entry, options.includeDomains !== false);

      if(profile && keySet.has(profile)) {

        // Strip forceCapture and hdhrEnabled from exported channels - both are local deployment preferences, not service configuration properties.
        const exportChannel = { ...entry.channel };

        Reflect.deleteProperty(exportChannel, "forceCapture");
        Reflect.deleteProperty(exportChannel, "hdhrEnabled");
        channels[entry.key] = exportChannel;
      }
    }

    if(Object.keys(channels).length > 0) {

      pack.channels = channels;
    }
  }

  return pack;
}
