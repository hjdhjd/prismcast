/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userProfiles.ts: User profile and domain mapping persistence for PrismCast.
 */

import type { DomainConfig, ProfilesValidationResult, SiteProfile, UserProfilesFile, UserProfilesLoadResult } from "../../types/index.ts";
import { INTRODUCED_PROFILE_NAMES, currentProfileName, getBuiltinProfile, isProviderProfile, migrateStoredProfileName } from "./siteProfiles.ts";
import { LOG, containsNonPrintable, hasWebScheme, isPlainObject, ownEntry, tellObserver } from "../../utils/index.ts";
import type { Migration, MigrationNote } from "../persistence.ts";
import { PROFILE_KEY_MAX_LENGTH, PROFILE_KEY_PATTERN } from "./userProfiles.shared.ts";
import { formatDisplayQuantity, formatDisplayValue } from "../settings/settingsLayout.ts";
import { ConfigurationRejectedError } from "../settings/configuration.ts";
import { DOMAIN_CONFIG } from "../../providers/registry.ts";
import { PAGE_WAIT_LIMIT_MS } from "../../types/index.ts";
import { createFileStore } from "../persistence.ts";
import { exceedsPageWaitLimit } from "../settings/corrections.ts";
import { getProfilesFilePath } from "../paths.ts";
import { getSettingByPath } from "../settings/settingsCatalog.ts";

/* PrismCast allows users to define custom site profiles and domain mappings in profiles.json inside the data directory. User profiles extend builtin profiles and
 * are merged at runtime, with user domain mappings taking precedence over builtin mappings for domain conflicts. This module handles persistence, validation, and
 * cache management for user-defined profiles and domains.
 *
 * The persisted profiles.json file always carries the framework's schema metadata ("schemaVersion", plus "migrationsApplied" once a migration has run) and
 * conditionally includes two top-level keys when they have entries:
 *   - "profiles": Custom site profile definitions (each must extend a builtin profile)
 *   - "domains": Domain-to-profile mappings (can reference builtin or user profiles)
 *
 * User profiles cannot extend other user profiles - only builtin profiles. This prevents cascading breakage when a referenced user profile is deleted.
 */

// Legacy profile flag names that have been renamed. Keys are the old names, values are the current names. Used by the profiles schema migration (profilesMigrations
// v2) and service pack import to silently normalize persisted and imported profiles at the boundary where external data enters the system.
const LEGACY_PROFILE_FLAGS: Record<string, string> = { noVideo: "staticCapture" };

// Retired profile flags: fields an older build wrote into a profile that no behavior reads and validateProfile refuses. dropRetiredProfileFlags removes them
// wherever such a profile enters the system.
const RETIRED_PROFILE_FLAGS = [ "fullscreenKey", "useRequestFullscreen" ] as const;

// Retired category keys: a category an older build let a profile declare that no bucket of the profile dropdown or the profile reference holds.
// normalizeProfileCategories gives each such profile a current category wherever it enters the system.
const RETIRED_PROFILE_CATEGORIES: ReadonlySet<string | undefined> = new Set([ "api", "keyboard" ]);

// Valid SiteProfile behavior flag names that users can set. Metadata fields (category, description, extends, summary) and channelSelection are validated
// separately and are not part of this flag set.
const VALID_PROFILE_FLAGS = new Set([
  "channelSelector", "clickSelector", "clickToPlay", "dismissSelector", "fullscreenSelector", "hideSelector", "lockVolumeProperties", "needsIframeHandling",
  "selectReadyVideo", "staticCapture", "waitForNetworkIdle"
]);

// Generic strategies available for user profiles. Service-specific strategies are builtin implementations and cannot be used by user profiles.
const GENERIC_STRATEGIES = new Set([ "none", "thumbnailRow", "tileClick" ]);

// Strategies that require a matchSelector to identify channel elements.
const STRATEGIES_REQUIRING_MATCH_SELECTOR = new Set([ "thumbnailRow", "tileClick" ]);

/**
 * Extracts a typed record from an unknown parsed value. Validates that the value is a plain object (not null, not an array) and that each entry is also a plain
 * object. Non-object entries are silently skipped. An entry named __proto__ is skipped with a warning, because assigning that name replaces the record's
 * prototype rather than adding an entry, so the record keeps Object.prototype and every other entry.
 * @param raw - The raw parsed value to extract from.
 * @param noun - The kind of entry the record holds, as the warning names it (e.g., "profile").
 * @returns A record of valid object entries.
 */
function extractObjectMap<T>(raw: unknown, noun: string): Record<string, T> {

  const result: Record<string, T> = {};

  if(isPlainObject(raw)) {

    for(const [ key, value ] of Object.entries(raw)) {

      if(isPlainObject(value)) {

        if(key === "__proto__") {

          LOG.warn("PrismCast skips the %s named __proto__ in the profiles file, because that name cannot be a %s key.", noun, noun);

          continue;
        }

        result[key] = value as T;
      }
    }
  }

  return result;
}

/**
 * Normalizes legacy field names in a set of profiles. Renames any fields listed in LEGACY_PROFILE_FLAGS to their current names in-place. When a profile already
 * contains the current field name, the current value is preserved and the legacy field is deleted without overwriting.
 * @param profiles - The profile records to normalize.
 * @returns True if any field was renamed or removed.
 */
export function normalizeLegacyProfileFlags(profiles: Record<string, SiteProfile>): boolean {

  let changed = false;

  for(const profile of Object.values(profiles)) {

    for(const [ oldName, newName ] of Object.entries(LEGACY_PROFILE_FLAGS)) {

      if(oldName in profile) {

        // Only copy the legacy value if the current field name is not already present. If both exist (e.g., hand-edited JSON), the current name takes precedence.
        if(!(newName in profile)) {

          (profile as Record<string, unknown>)[newName] = (profile as Record<string, unknown>)[oldName];
        }

        Reflect.deleteProperty(profile, oldName);
        changed = true;
      }
    }
  }

  return changed;
}

/**
 * Drops every retired flag from each profile in place, a no-op on repeat. Its callers are the boundaries where a profile an older build wrote enters the system,
 * each ahead of anything that validates it: the profiles schema migration (v3) over the stored file; the service pack import, which would otherwise refuse an
 * old pack whole; and the profile save route, where the wizard posts back every stored field it does not render, a retired flag an older build wrote back into
 * the file among them.
 * @param profiles - The profile records to clean.
 */
export function dropRetiredProfileFlags(profiles: Record<string, SiteProfile>): void {

  for(const profile of Object.values(profiles)) {

    for(const flag of RETIRED_PROFILE_FLAGS) {

      Reflect.deleteProperty(profile, flag);
    }
  }
}

/**
 * Gives each profile whose category is a retired key the category of the builtin its extends names when that is standard or embedded, and standard otherwise,
 * in place, so the profile lands in a bucket the profile dropdown and the profile reference render. Its callers are the boundaries where a profile an older
 * build wrote enters the system, each after the profile's extends takes the builtin's current name: the profiles schema migration (v4) over the stored file,
 * and the service pack import.
 * @param profiles - The profile records to normalize.
 */
export function normalizeProfileCategories(profiles: Record<string, SiteProfile>): void {

  for(const profile of Object.values(profiles)) {

    if(!RETIRED_PROFILE_CATEGORIES.has(profile.category)) {

      continue;
    }

    const category = (profile.extends === undefined) ? undefined : getBuiltinProfile(profile.extends)?.category;

    profile.category = ((category === "standard") || (category === "embedded")) ? category : "standard";
  }
}

// Module-level storage for loaded user profiles and domains. Populated at startup and updated on save.
let loadedUserProfiles: Record<string, SiteProfile> = {};
let loadedUserDomains: Record<string, DomainConfig> = {};
let userProfilesParseError = false;
let userProfilesParseErrorMessage: string | undefined;

// A domain's video timeout takes the place of the Video Timeout setting for that domain, so it reads in that setting's display units.
const DOMAIN_WAIT_UNITS = getSettingByPath("streaming.videoTimeout") ?? {};

/**
 * A domain whose video timeout the cache holds lowered: the domain, and the value its mapping holds in the file.
 */
interface LoweredDomainWait {

  readonly configured: number;
  readonly domain: string;
}

/**
 * Holds each domain's video timeout at or below PAGE_WAIT_LIMIT_MS, the longest wait the protocol limit lets run its course, answering the mappings the loaded
 * cache takes and the domains it lowered. A mapping over the limit is copied with the limit in its place, so the objects the store read or wrote are never
 * changed and the file keeps its value until that mapping is saved. Every assignment of the cache runs through here, the load's and each write's, so a write
 * that leaves a mapping untouched still holds it lowered, and the wizard, which posts back the mapping the cache holds, saves the lowered value.
 * @param domains - The domain mappings as the store holds them.
 * @returns The mappings the cache takes, and each domain whose video timeout was lowered.
 */
function capDomainWaits(domains: Record<string, DomainConfig>): { readonly domains: Record<string, DomainConfig>; readonly lowered: LoweredDomainWait[] } {

  const capped: Record<string, DomainConfig> = {};
  const lowered: LoweredDomainWait[] = [];

  for(const [ domain, config ] of Object.entries(domains)) {

    if(exceedsPageWaitLimit(config.videoTimeout)) {

      lowered.push({ configured: config.videoTimeout, domain });
      capped[domain] = { ...config, videoTimeout: PAGE_WAIT_LIMIT_MS };

      continue;
    }

    capped[domain] = config;
  }

  return { domains: capped, lowered };
}

/**
 * Returns whether the user profiles file had a parse error.
 * @returns True if the profiles file exists but contains invalid JSON.
 */
export function hasProfilesParseError(): boolean {

  return userProfilesParseError;
}

/**
 * Returns the parse error message if the profiles file had a parse error.
 * @returns The error message or undefined.
 */
export function getProfilesParseErrorMessage(): string | undefined {

  return userProfilesParseErrorMessage;
}

/**
 * Returns a copy of the loaded user profiles.
 * @returns Record of profile names to SiteProfile definitions.
 */
export function getUserProfiles(): Record<string, SiteProfile> {

  return { ...loadedUserProfiles };
}

/**
 * Reads the custom profile the store holds under a name. A name is user data, so only an own entry of the store is a profile: an inherited name such as toString
 * answers none. The read goes to the store itself, so a lookup costs no copy of it, and the profile is the stored object, shared as every reader of the store
 * shares it.
 * @param name - The profile name to look up.
 * @returns The stored custom profile, or undefined when the store holds none under the name.
 */
export function getUserProfile(name: string): SiteProfile | undefined {

  return ownEntry(loadedUserProfiles, name);
}

/**
 * Checks if the user profile store holds a profile under a name. A name is user data, so membership is an own entry of the store: an inherited name such as
 * toString names no custom profile. The answer reads the store itself, so asking costs no copy of it.
 * @param name - The profile name to check.
 * @returns True if the store holds a custom profile under the name.
 */
export function isUserProfile(name: string): boolean {

  return Object.hasOwn(loadedUserProfiles, name);
}

/**
 * Checks if a profile name names a profile PrismCast holds: a builtin from any source through the single builtin lookup, or a custom profile in the store. A caller
 * whose site accepts further names, such as a profile being saved or the profiles of an import batch, adds those terms to this answer.
 * @param name - The profile name to check.
 * @returns True if the name resolves to a builtin or a custom profile.
 */
export function isKnownProfile(name: string): boolean {

  return (getBuiltinProfile(name) !== undefined) || isUserProfile(name);
}

/**
 * Returns a copy of the loaded user domain mappings.
 * @returns Record of domain hostnames to DomainConfig entries.
 */
export function getUserDomains(): Record<string, DomainConfig> {

  return { ...loadedUserDomains };
}

/* Transactional store for profiles.json. The store uses a compound type that carries both profiles and domain mappings, plus schema metadata managed by the
 * file store framework. The parse function uses extractObjectMap() to validate sub-objects. The beforeWrite hook conditionally includes/excludes top-level
 * keys based on emptiness, and always emits the framework's schema metadata.
 */

/* Current schema version for profiles.json. Migrations are declared in profilesMigrations below; the framework runs them in order from the file's stored
 * version up to this constant, stamps the new version after each, and records the audit trail in migrationsApplied.
 *
 * Version history:
 *   1 - Original. Profile flag "noVideo" still present on user profiles.
 *   2 - Renames profile flag "noVideo" -> "staticCapture" via normalizeLegacyProfileFlags.
 *   3 - Retired fullscreen request and key flags dropped via dropRetiredProfileFlags.
 *   4 - Current builtin profile names. Each custom profile's extends and each domain's profile take the name migrateStoredProfileName gives them, a custom profile
 *       keyed by a current builtin name is renamed <name>-custom, and a retired category key takes a current one via normalizeProfileCategories.
 */
const CURRENT_PROFILES_SCHEMA_VERSION = 4;

/**
 * Compound data type for the profiles file store. Carries profile definitions, domain mappings, and the framework-managed schema metadata.
 */
interface ProfilesFileData {

  domains: Record<string, DomainConfig>;
  migrationsApplied: string[];
  profiles: Record<string, SiteProfile>;
  schemaVersion: number;
}

/**
 * Parses raw profiles.json content into the compound data type. Extracts profiles, domains, and framework metadata (schemaVersion, migrationsApplied).
 * @param raw - The raw JSON string from the file.
 * @returns The parsed compound data.
 */
function parseProfilesFile(raw: string): ProfilesFileData {

  const parsed = JSON.parse(raw) as Record<string, unknown>;

  // Files predating the schemaVersion field are treated as version 1. The migration runner upgrades them to the current version.
  let schemaVersion = 1;

  if((typeof parsed["schemaVersion"] === "number") && Number.isFinite(parsed["schemaVersion"]) && (parsed["schemaVersion"] >= 1)) {

    schemaVersion = Math.floor(parsed["schemaVersion"]);
  }

  const migrationsApplied: string[] = [];

  if(Array.isArray(parsed["migrationsApplied"])) {

    for(const entry of parsed["migrationsApplied"]) {

      if(typeof entry === "string") {

        migrationsApplied.push(entry);
      }
    }
  }

  return {

    domains: extractObjectMap<DomainConfig>(parsed["domains"], "domain mapping"),
    migrationsApplied,
    profiles: extractObjectMap<SiteProfile>(parsed["profiles"], "profile"),
    schemaVersion
  };
}

/**
 * Prepares profiles data for writing to disk. Always emits the framework's schema metadata; conditionally includes profile and domain top-level keys only
 * when they have entries.
 * @param data - The compound profiles data.
 * @returns The serializable output.
 */
function prepareProfilesForWrite(data: ProfilesFileData): unknown {

  const file: UserProfilesFile & { migrationsApplied?: string[]; schemaVersion: number } = { schemaVersion: data.schemaVersion };

  if(data.migrationsApplied.length > 0) {

    file.migrationsApplied = data.migrationsApplied;
  }

  if(Object.keys(data.domains).length > 0) {

    file.domains = data.domains;
  }

  if(Object.keys(data.profiles).length > 0) {

    file.profiles = data.profiles;
  }

  return file;
}

/* Declarative schema migrations. The file store framework runs these in order from the file's stored schemaVersion up to CURRENT_PROFILES_SCHEMA_VERSION,
 * stamping the new version and recording the description in migrationsApplied after each application. Apply functions mutate the data in place.
 */
const profilesMigrations: Record<number, Migration<ProfilesFileData>> = {

  2: {

    apply: (data: ProfilesFileData): void => {

      // Rename legacy noVideo flag to staticCapture across all stored profiles. The service pack import runs this rename and v3's retired-flag drop at its own
      // import boundary; this migration handles the persisted file.
      normalizeLegacyProfileFlags(data.profiles);
    },
    description: "Rename legacy noVideo profile flag to staticCapture"
  },

  3: {

    apply: (data: ProfilesFileData): void => {

      dropRetiredProfileFlags(data.profiles);
    },
    description: "Drop the retired fullscreen request and key profile flags"
  },

  4: {

    apply: (data: ProfilesFileData, notes: MigrationNote[] = []): void => {

      /* A custom profile keyed by a current builtin name would be shadowed by that builtin, so it takes the name every stored reference to it takes,
       * <name>-custom, which the channels and health steps give their references too without reading this file. When a custom profile already holds that name,
       * the profile keeps its key behind the builtin, and the references reach the profile already holding the name. In each case stream URLs keep naming the
       * builtin, which the rename's warning tells the user.
       */
      for(const name of INTRODUCED_PROFILE_NAMES) {

        const profile = ownEntry(data.profiles, name);

        if(!profile) {

          continue;
        }

        const renamed = migrateStoredProfileName(name);

        if(Object.hasOwn(data.profiles, renamed)) {

          notes.push({ level: "warn", message: "The custom profile '" + name + "' keeps its name behind the builtin profile '" + name + "', because a custom " +
            "profile named '" + renamed + "' already exists. Every channel and domain mapping naming '" + name + "' reaches '" + renamed + "'." });

          continue;
        }

        data.profiles[renamed] = profile;
        Reflect.deleteProperty(data.profiles, name);

        notes.push({ level: "warn", message: "The custom profile '" + name + "' is renamed '" + renamed + "', because a builtin profile carries its name. " +
          "Stream URLs naming '" + name + "' reach the builtin profile and should name '" + renamed + "'." });
      }

      for(const profile of Object.values(data.profiles)) {

        if(profile.extends !== undefined) {

          profile.extends = migrateStoredProfileName(profile.extends);
        }
      }

      for(const domain of Object.values(data.domains)) {

        if(domain.profile !== undefined) {

          domain.profile = migrateStoredProfileName(domain.profile);
        }
      }

      normalizeProfileCategories(data.profiles);
    },
    description: "Rename builtin profile references to the current builtin names"
  }
};

// Transactional store instance for profiles.json.
const profilesStore = createFileStore<ProfilesFileData>({

  beforeWrite: prepareProfilesForWrite,
  currentSchemaVersion: CURRENT_PROFILES_SCHEMA_VERSION,
  defaultValue: (): ProfilesFileData => ({

    domains: {},
    migrationsApplied: [],
    profiles: {},
    schemaVersion: CURRENT_PROFILES_SCHEMA_VERSION
  }),
  getSchemaVersion: (data: ProfilesFileData): number => data.schemaVersion,
  label: "profiles",
  migrations: profilesMigrations,
  parse: parseProfilesFile,
  path: getProfilesFilePath,
  recordMigration: (data: ProfilesFileData, description: string): void => { data.migrationsApplied.push(description); },
  setSchemaVersion: (data: ProfilesFileData, version: number): void => { data.schemaVersion = version; }
});

/**
 * Reads the current profiles from disk without acquiring the serialization lock. Returns the parsed profiles and domains with parse status. Use this for
 * read-only access and startup initialization. For modifications, use mutateProfiles() instead.
 * @returns The loaded profiles and domains with parse status.
 */
export async function readProfiles(): Promise<UserProfilesLoadResult> {

  const result = await profilesStore.read();

  return {

    domains: result.data.domains,
    parseError: result.parseError,
    parseErrorMessage: result.parseErrorMessage,
    profiles: result.data.profiles
  };
}

// The listeners a landed profile write calls. A higher layer registers here at module load, so this module imports nothing above it.
const profileWriteListeners = new Set<() => void>();

/**
 * Registers a listener called after each landed profile write, once the in-memory caches hold what it wrote. A throwing listener is contained and logged, because
 * the write has landed and its caller must not read a failure, and the listeners after it still run.
 * @param listener - The function to call after each landed write.
 * @returns A function to unsubscribe the listener.
 */
export function subscribeToProfileWrites(listener: () => void): () => void {

  profileWriteListeners.add(listener);

  return (): void => {

    profileWriteListeners.delete(listener);
  };
}

/**
 * Serialized read-modify-write operation on profiles.json. The mutation function receives the current profiles and domains as a compound object and can modify
 * them in place. The store handles atomicity, serialization, corruption guard, and backup. After a successful write, the in-memory cache is updated and the
 * profile write listeners are called.
 * @param fn - Mutation function. Receives current `{ profiles, domains }`. Modify in place (void return).
 * @throws FileStoreParseError if profiles.json contains invalid JSON.
 */
export async function mutateProfiles(fn: (data: ProfilesFileData) => void): Promise<void> {

  let finalData: ProfilesFileData | undefined;

  await profilesStore.mutate((data: ProfilesFileData) => {

    fn(data);
    finalData = data;
  });

  // Side effects after successful write.
  if(finalData) {

    loadedUserProfiles = { ...finalData.profiles };

    // A write lowers in silence: a save and a pack import refuse a wait over the limit, so a mapping a write finds over it is one the file held at the load,
    // which already warned about it.
    loadedUserDomains = capDomainWaits(finalData.domains).domains;
    userProfilesParseError = false;
    userProfilesParseErrorMessage = undefined;

    for(const listener of profileWriteListeners) {

      tellObserver("profile write", listener);
    }
  }
}

/**
 * A deleted custom profile as its delete read it inside the write: its key, the stored profile and each stored mapping the delete removed, which an Undo puts
 * back as they were.
 */
export interface DeletedProfile {

  readonly domains: Readonly<Record<string, DomainConfig>>;
  readonly key: string;
  readonly profile: SiteProfile;
}

/**
 * Deletes a user profile by key and removes any domain mappings that reference it.
 * @param key - The profile key to delete.
 * @returns The profile and the mappings the delete removed, read inside the write, or null when the store held no such profile, so the delete removed none.
 * @throws FileStoreParseError if the profiles file contains invalid JSON.
 * @throws If the file cannot be written.
 */
export async function deleteUserProfile(key: string): Promise<DeletedProfile | null> {

  let deleted: DeletedProfile | null = null;

  await mutateProfiles((data) => {

    const profile = ownEntry(data.profiles, key);
    const domains: Record<string, DomainConfig> = {};

    Reflect.deleteProperty(data.profiles, key);

    // Remove any domain mappings that reference this profile.
    for(const [ domain, config ] of Object.entries(data.domains)) {

      if(config.profile === key) {

        domains[domain] = config;
        Reflect.deleteProperty(data.domains, domain);
      }
    }

    deleted = profile ? { domains, key, profile } : null;
  });

  LOG.info("User profile '%s' deleted.", key);

  return deleted;
}

/**
 * Puts a deleted profile back as its delete read it, in one write, running no validator over what goes back: the profile, and each mapping whose domain is not
 * mapped again, a mapping whose domain is mapped since passed over.
 * @param deleted - The profile and mappings the delete removed.
 * @returns How many mappings went back and how many were passed over.
 * @throws ConfigurationRejectedError naming the profile when its key is a profile again, with nothing written.
 * @throws FileStoreParseError if the profiles file contains invalid JSON.
 */
export async function restoreUserProfile({ domains, key, profile }: DeletedProfile): Promise<{ readonly passedOver: number; readonly restored: number }> {

  let passedOver = 0;
  let restored = 0;

  await mutateProfiles((data) => {

    if(Object.hasOwn(data.profiles, key) || (getBuiltinProfile(key) !== undefined)) {

      throw new ConfigurationRejectedError("A profile named '" + key + "' exists again, so its delete cannot be undone.");
    }

    data.profiles[key] = profile;

    for(const [ domain, config ] of Object.entries(domains)) {

      if(Object.hasOwn(data.domains, domain)) {

        passedOver++;

        continue;
      }

      data.domains[domain] = config;
      restored++;
    }
  });

  LOG.info("User profile '%s' restored.", key);

  return { passedOver, restored };
}

/**
 * Initializes user profiles by loading them from the file. Called once at server startup before profile validation and channel loading. A domain whose video
 * timeout is over PAGE_WAIT_LIMIT_MS is held at that limit in the loaded mappings, with one warning for each such domain, while the file keeps its value until
 * that mapping is saved, so the load writes nothing.
 */
export async function initializeUserProfiles(): Promise<void> {

  // Read the file. Schema migrations (the noVideo -> staticCapture rename and the retired-flag drop) run automatically inside the file store framework via the
  // declarative profilesMigrations registry; ensureMigrated (called by the release boot coordinator at startup) persists any upgrades to disk before this function
  // runs.
  const result = await readProfiles();
  const capped = capDomainWaits(result.domains);

  loadedUserProfiles = result.profiles;
  loadedUserDomains = capped.domains;
  userProfilesParseError = result.parseError;
  userProfilesParseErrorMessage = result.parseErrorMessage;

  for(const { configured, domain } of capped.lowered) {

    const limit = formatDisplayValue(PAGE_WAIT_LIMIT_MS, DOMAIN_WAIT_UNITS);

    LOG.warn("The video timeout of %s seconds set for %s is above its %s second limit. PrismCast uses %s seconds.",
      formatDisplayValue(configured, DOMAIN_WAIT_UNITS, PAGE_WAIT_LIMIT_MS), domain, limit, limit);
  }

  // Check for non-printable characters in loaded profile and domain string values. These warnings are informational: they change no string, and a string
  // stays as the file holds it until it is saved again.
  for(const [ profileKey, profile ] of Object.entries(loadedUserProfiles)) {

    for(const [ field, value ] of Object.entries(profile)) {

      if((typeof value === "string") && containsNonPrintable(value)) {

        LOG.warn("User profile '%s' field '%s' contains non-printable characters. Re-save the profile to clean it.", profileKey, field);
      }
    }
  }

  for(const [ domain, config ] of Object.entries(loadedUserDomains)) {

    for(const [ field, value ] of Object.entries(config)) {

      if((typeof value === "string") && containsNonPrintable(value)) {

        LOG.warn("User domain '%s' field '%s' contains non-printable characters. Re-save the domain mapping to clean it.", domain, field);
      }
    }
  }

  const profileCount = Object.keys(loadedUserProfiles).length;
  const domainCount = Object.keys(loadedUserDomains).length;

  if((profileCount > 0) || (domainCount > 0)) {

    LOG.info("Loaded %d user profiles and %d domain mappings.", profileCount, domainCount);
  }
}

// Validation Functions.

/**
 * Validates a profile key for format, length, and uniqueness against builtin profiles. A key the store already holds meets only the check for a new profile.
 * @param key - The profile key to validate.
 * @param isNew - True if this is a new profile (checks for duplicates among user profiles).
 * @returns Error message if invalid, undefined if valid.
 */
export function validateProfileKey(key: string, isNew: boolean): string | undefined {

  if(!key || (key.trim() === "")) {

    return "Profile key is required.";
  }

  /* The rules below govern a new name, and a key the store already holds is grandfathered past each of them: its format, its length and its shadowing of a
   * builtin are conditions that already exist, and refusing the key here would leave that profile uneditable behind a message asking for a name the user cannot
   * change. A held key asked for as a new profile is the one refusal it meets. Deleting a grandfathered profile and later asking for the same name again is a
   * create, so that name meets every rule.
   */
  if(isUserProfile(key)) {

    return isNew ? "A new profile's key must differ from every custom profile's key." : undefined;
  }

  // Check format: must start with a letter, then letters, digits, and hyphens. Must not end with a hyphen. Profile keys follow camelCase convention but we also
  // allow hyphens for user profiles.
  if(!PROFILE_KEY_PATTERN.test(key)) {

    return "Profile key must start with a letter, contain only letters, numbers, and hyphens, and not end with a hyphen.";
  }

  if(key.length > PROFILE_KEY_MAX_LENGTH) {

    return "Profile key must be " + String(PROFILE_KEY_MAX_LENGTH) + " characters or less.";
  }

  /* Builtin profile keys are reserved, checked through getBuiltinProfile() so that every source counts - the general table, the provider table, and the profiles
   * that provider modules register at import time. A profile saved under a name that any of those sources already owns is permanently shadowed at resolution,
   * because resolution consults the builtin sources first.
   */
  if(getBuiltinProfile(key)) {

    return "A custom profile's key must differ from every builtin profile's key.";
  }

  // A builtin's former name is reserved too, read through the former-name map's own lookup, because every stream URL and import maps that name to the builtin
  // it became, so a custom profile under it would answer only the routes that edit it.
  if(currentProfileName(key) !== key) {

    return "A custom profile's key must differ from every builtin profile's name, current or former.";
  }

  return undefined;
}

/**
 * Validates a user-defined site profile. Checks that extends names a builtin profile, strategy is one of the generic strategies, matchSelector is present when
 * required, and all flag names are valid SiteProfile fields.
 * @param key - The profile key (for error messages).
 * @param profile - The profile definition to validate.
 * @returns Array of error messages (empty if valid).
 */
export function validateProfile(key: string, profile: SiteProfile): string[] {

  const errors: string[] = [];

  /* A custom profile must extend one of PrismCast's builtin profiles, and that one rule answers a missing extends, a target that names another custom profile
   * and a target that names nothing at all. Extending only a builtin keeps a custom profile from breaking when a custom profile it built on is deleted, and it
   * rules out the custom-to-custom hop every profile cycle takes. A profile with no extends at all reports the rule alone. A service's own profile is builtin
   * but tightly coupled to its streaming service's DOM structure, so it cannot be meaningfully extended and draws its own rule.
   */
  if(!profile.extends || !getBuiltinProfile(profile.extends)) {

    errors.push("Profile '" + key + "': A custom profile must extend one of PrismCast's builtin profiles.");

    if(!profile.extends) {

      return errors;
    }
  } else if(isProviderProfile(profile.extends)) {

    errors.push("Profile '" + key + "': A service's own profile works only through its predefined channels.");
  }

  // Validate channel selection configuration if present.
  if(profile.channelSelection) {

    const strategy = profile.channelSelection.strategy;

    if(!GENERIC_STRATEGIES.has(strategy)) {

      errors.push("Profile '" + key + "': A custom profile's channel selection strategy must be tileClick, thumbnailRow, or none.");
    }

    // matchSelector is required for tileClick and thumbnailRow strategies.
    if(STRATEGIES_REQUIRING_MATCH_SELECTOR.has(strategy) && !profile.channelSelection.matchSelector) {

      errors.push("Profile '" + key + "': matchSelector is required for the tileClick and thumbnailRow strategies.");
    }
  }

  // Validate that all remaining top-level fields are recognized SiteProfile behavior flags. Fields validated separately above (channelSelection) and metadata-only
  // fields (category, description, extends, summary) are excluded from this check.
  const handledFields = new Set([ "category", "channelSelection", "description", "extends", "summary" ]);

  for(const field of Object.keys(profile)) {

    if(!handledFields.has(field) && !VALID_PROFILE_FLAGS.has(field)) {

      errors.push("Profile '" + key + "', flag '" + field + "': A flag must be one of the site profile flags PrismCast supports.");
    }
  }

  return errors;
}

/**
 * Validates a domain mapping. Checks hostname format, builtin-domain collisions, dismissSelector and hideSelector, profile references, service/serviceTag strings,
 * loginUrl format, and maxContinuousPlayback and videoTimeout type and range.
 * @param domain - The domain hostname.
 * @param config - The domain configuration.
 * @param isKnownProfile - Predicate answering whether a referenced profile name exists. Callers test each name against the single builtin lookup plus whatever
 * user-side names apply at their site (the loaded store, an import batch, a profile being saved).
 * @returns Array of error messages (empty if valid).
 */
export function validateDomain(domain: string, config: DomainConfig, isKnownProfile: (name: string) => boolean): string[] {

  const errors: string[] = [];

  // Validate domain is a plausible hostname.
  if(!domain || (domain.trim() === "")) {

    errors.push("Domain is required.");

    return errors;
  }

  // Basic hostname format check: must have at least one dot and contain only valid characters.
  if(!/^[a-zA-Z0-9]([a-zA-Z0-9-]*[a-zA-Z0-9])?(\.[a-zA-Z0-9]([a-zA-Z0-9-]*[a-zA-Z0-9])?)*\.[a-zA-Z]{2,}$/.test(domain)) {

    errors.push("Domain '" + domain + "': The domain must be a hostname, such as example.com.");
  }

  /* Reject a domain that is exactly a builtin domain key. Such a mapping shadows the builtin entirely, so the builtin service disappears from the system and
   * every channel on that domain loses it; setting the profile field on the individual channels is the way to use a custom profile on a builtin domain.
   *
   * Only an exact match shadows anything. A full hostname under a builtin root - "watch.hulu.com" against the builtin "hulu.com" - is the precedence
   * getDomainConfig resolves first by design: a user full-hostname entry wins over a builtin full hostname, which wins over either side's concise domain, so
   * the subdomain mapping applies to the subdomain and the builtin keeps every other host under its root.
   */
  const collidesWithBuiltin = ownEntry(DOMAIN_CONFIG, domain);

  if(collidesWithBuiltin) {

    const mappedTo = collidesWithBuiltin.service ? (" to " + collidesWithBuiltin.service) : "";

    errors.push("Domain '" + domain + "': PrismCast already maps this domain" + mappedTo + ", so a custom profile reaches it through each channel's profile field.");
  }

  // dismissSelector must be a non-empty string if specified.
  if((config.dismissSelector !== undefined) && ((typeof config.dismissSelector !== "string") || (config.dismissSelector.trim() === ""))) {

    errors.push("Domain '" + domain + "': dismissSelector must be a non-empty string.");
  }

  // hideSelector must be a non-empty string if specified.
  if((config.hideSelector !== undefined) && ((typeof config.hideSelector !== "string") || (config.hideSelector.trim() === ""))) {

    errors.push("Domain '" + domain + "': hideSelector must be a non-empty string.");
  }

  // iconUrl must be an http or https address if specified, because the page draws it as an image source.
  if((config.iconUrl !== undefined) && ((typeof config.iconUrl !== "string") || !hasWebScheme(URL.parse(config.iconUrl)?.protocol ?? ""))) {

    errors.push("Domain '" + domain + "': iconUrl must be an http or https address.");
  }

  // profile must reference an existing profile if specified. Mapping a domain to a provider profile is coherent - the builtin DOMAIN_CONFIG entries do exactly
  // that - so the caller's predicate decides, and it asks the single builtin lookup rather than reading any one table.
  if(config.profile && !isKnownProfile(config.profile)) {

    errors.push("Domain '" + domain + "': The profile must be a builtin or custom profile.");
  }

  // service must be non-empty if specified.
  if((config.service !== undefined) && ((typeof config.service !== "string") || (config.service.trim() === ""))) {

    errors.push("Domain '" + domain + "': service must be a non-empty string.");
  }

  // serviceTag must be non-empty if specified.
  if((config.serviceTag !== undefined) && ((typeof config.serviceTag !== "string") || (config.serviceTag.trim() === ""))) {

    errors.push("Domain '" + domain + "': serviceTag must be a non-empty string.");
  }

  // loginUrl must be a valid http/https URL if specified.
  if(config.loginUrl !== undefined) {

    if((typeof config.loginUrl !== "string") || (config.loginUrl.trim() === "")) {

      errors.push("Domain '" + domain + "': loginUrl must be a non-empty string.");
    } else {

      try {

        const parsed = new URL(config.loginUrl);

        if(!hasWebScheme(parsed.protocol)) {

          errors.push("Domain '" + domain + "': loginUrl must use http or https protocol.");
        }
      } catch {

        errors.push("Domain '" + domain + "': loginUrl must be a valid URL.");
      }
    }
  }

  // maxContinuousPlayback must be a positive number if specified.
  if(config.maxContinuousPlayback !== undefined) {

    if((typeof config.maxContinuousPlayback !== "number") || !Number.isFinite(config.maxContinuousPlayback) ||
      (config.maxContinuousPlayback <= 0)) {

      errors.push("Domain '" + domain + "': maxContinuousPlayback must be a positive number.");
    }
  }

  // videoTimeout must be a positive integer if specified, and at most PAGE_WAIT_LIMIT_MS, the longest wait the protocol limit lets run its course.
  if(config.videoTimeout !== undefined) {

    if((typeof config.videoTimeout !== "number") || !Number.isFinite(config.videoTimeout) || !Number.isInteger(config.videoTimeout) ||
      (config.videoTimeout <= 0)) {

      errors.push("Domain '" + domain + "': videoTimeout must be a positive integer.");
    } else if(exceedsPageWaitLimit(config.videoTimeout)) {

      errors.push("Domain '" + domain + "': videoTimeout must be at most " + formatDisplayQuantity(PAGE_WAIT_LIMIT_MS, DOMAIN_WAIT_UNITS) + ".");
    }
  }

  return errors;
}

/**
 * Validates an entire import batch of profiles and domains. Returns the validated entries and any errors found. Used by service pack import (the sole caller
 * is servicePacks.ts's parseServicePack).
 * @param data - The raw data to validate (profiles and/or domains).
 * @returns Validation result with validated entries and errors.
 */
export function validateImportedProfiles(data: unknown): ProfilesValidationResult {

  const errors: string[] = [];
  const validProfiles: Record<string, SiteProfile> = {};
  const validDomains: Record<string, DomainConfig> = {};

  if(!isPlainObject(data)) {

    return { domains: {}, errors: ["A service pack's profiles and domains must be a JSON object."], profiles: {}, valid: false };
  }

  const parsed = data as UserProfilesFile;

  // Validate profiles.
  if(parsed.profiles) {

    if(!isPlainObject(parsed.profiles)) {

      errors.push("A service pack's profiles must be a JSON object.");
    } else {

      for(const [ key, profile ] of Object.entries(parsed.profiles)) {

        // Check key format.
        const keyError = validateProfileKey(key, false);

        if(keyError) {

          errors.push("Profile '" + key + "': " + keyError);

          continue;
        }

        // Validate profile content.
        const profileErrors = validateProfile(key, profile);

        if(profileErrors.length > 0) {

          errors.push(...profileErrors);

          continue;
        }

        validProfiles[key] = profile;
      }
    }
  }

  /* A domain mapping in this batch may reference any builtin profile, any profile the batch itself just validated, or any profile already in the store. Profile
   * existence questions go through the single builtin lookup rather than an enumerated table, so a mapping that points at a provider profile or at a profile a
   * provider module registered resolves as known instead of being rejected as a typo.
   */
  const isKnownToBatch = (name: string): boolean => isKnownProfile(name) || Object.hasOwn(validProfiles, name);

  // Validate domains.
  if(parsed.domains) {

    if(!isPlainObject(parsed.domains)) {

      errors.push("A service pack's domains must be a JSON object.");
    } else {

      for(const [ domain, config ] of Object.entries(parsed.domains)) {

        const domainErrors = validateDomain(domain, config, isKnownToBatch);

        if(domainErrors.length > 0) {

          errors.push(...domainErrors);

          continue;
        }

        validDomains[domain] = config;
      }
    }
  }

  return { domains: validDomains, errors, profiles: validProfiles, valid: errors.length === 0 };
}
