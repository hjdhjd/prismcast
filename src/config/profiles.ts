/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.ts: Site profile resolution and validation for PrismCast.
 */
import { DEFAULT_SITE_PROFILE, DOMAIN_CONFIG, PROVIDER_PROFILES, SITE_PROFILES, getBuiltinProfile, getRegisteredProviderModuleProfiles } from "./sites.ts";
import type { DomainConfig, ProfileCategory, ProfileResolutionResult, ResolvedSiteProfile, SiteProfile } from "../types/index.ts";
import { LOG, extractDomain } from "../utils/index.ts";
import { getUserDomains, getUserProfiles, validateDomain, validateProfile } from "./userProfiles.ts";
import { CHANNELS } from "../channels/index.ts";

/* Profile resolution is the process of determining which behavior flags to use for a given stream. The resolution process handles inheritance, merging parent and
 * child profile properties, and falling back to defaults for unspecified flags.
 *
 * Resolution order (highest to lowest priority):
 *
 * 1. Channel's explicit profile property (if specified).
 * 2. URL-based detection via DOMAIN_CONFIG.
 * 3. DEFAULT_SITE_PROFILE.
 *
 * Within a profile, inheritance works as follows:
 *
 * 1. Start with DEFAULT_SITE_PROFILE for base values.
 * 2. Apply parent profile properties (if extends is set).
 * 3. Apply current profile properties (overriding parent).
 *
 * This allows profiles like "keyboardDynamicMultiVideo" to inherit the network idle wait from "keyboardDynamic" and add their own multi-video selection on top,
 * building up the complete set of behavior flags through the inheritance chain.
 */

/**
 * Resolves a named profile from any builtin source or the user profile store, following its inheritance chain and merging with the default profile so that every
 * behavior flag has a value.
 *
 * The resolution process:
 *
 * 1. Follow extends hops outward from the named profile, collecting each profile that resolves into an ordered chain.
 * 2. Start with a copy of DEFAULT_SITE_PROFILE.
 * 3. Apply the collected chain from the root ancestor forward, so that a child's values override the values of what it extends.
 *
 * Resolution is total over any stored data: a name that resolves to nothing, whether it is unknown or is reached through a chain that closes back on itself,
 * contributes nothing, and the flags collected before that point still apply over the defaults. Rule violations in stored profiles are reported by
 * validateProfiles(), not here.
 *
 * Metadata properties (category, description, extends, summary) are stripped from every chain entry during resolution - they exist only for UI categorization,
 * documentation, inheritance specification, and UI display.
 *
 * @param profileName - The name of the profile to resolve.
 * @returns The merged site profile containing all behavior flags.
 */
export function resolveProfile(profileName: string | undefined): ResolvedSiteProfile {

  // No profile specified - return the default.
  if(!profileName) {

    return { ...DEFAULT_SITE_PROFILE };
  }

  const chain: SiteProfile[] = [];
  const visited = new Set<string>();
  let userProfiles: Record<string, SiteProfile> | undefined;
  let current: string | undefined = profileName;

  /* Walk the extends chain from the named profile toward its root ancestor. The visited set bounds the walk: a name already collected ends the collection, so a
   * stored profile whose chain points back into itself resolves to the flags gathered before the loop closed instead of exhausting the stack.
   *
   * Resolution stays silent about both a name that resolves to nothing and a chain that closes on itself - it degrades to whatever it collected over the
   * defaults, which is how an entirely unknown name resolves as well. Reporting a rule violation in stored data belongs to the validation layer, which runs at
   * every ingress (startup, profile editor save, service pack import); a message from here would restate a fixed condition at request frequency on the playlist,
   * channel table, and tune paths.
   */
  while(current && !visited.has(current)) {

    visited.add(current);

    // Check all profile sources: static builtin tables (general + provider) and registered provider module profiles via getBuiltinProfile(), then user-defined
    // profiles. The user map is a snapshot copy, so it is taken at most once per resolution and only once a name misses every builtin source - resolving the
    // builtin chains that the playlist, table, and tune paths ask for never copies it.
    const profile: SiteProfile | undefined = getBuiltinProfile(current) ?? ((userProfiles ??= getUserProfiles())[current]);

    if(!profile) {

      break;
    }

    chain.push(profile);
    current = profile.extends;
  }

  // Start with default values. This ensures all flags have a value even if not specified in any profile along the chain.
  let resolved: ResolvedSiteProfile = { ...DEFAULT_SITE_PROFILE };

  // Apply the chain from the root ancestor forward, which is what gives a child profile precedence over what it extends. Every entry sheds its metadata fields
  // on the way in: the category, description, extends, and summary properties are for UI categorization, documentation, inheritance specification, and UI
  // display only, and belong to no resolved profile at any depth.
  for(const profile of chain.toReversed()) {

    const { category: _category, description: _description, extends: _extends, summary: _summary, ...profileFlags } = profile;

    resolved = { ...resolved, ...profileFlags };
  }

  return resolved;
}

/**
 * Merges domain-level properties from a DomainConfig into a resolved site profile. Domain-level properties represent site-specific behaviors or policies that
 * apply to all channels on a domain regardless of which player profile they use. When a property is present in the domain config, it overrides the corresponding
 * value in the profile.
 * @param profile - The resolved site profile to merge into.
 * @param config - The domain configuration to merge from, or undefined if no domain match was found.
 * @returns A new profile with domain-level properties applied.
 */
function mergeDomainProperties(profile: ResolvedSiteProfile, config: DomainConfig | undefined): ResolvedSiteProfile {

  if(!config) {

    return profile;
  }

  return {

    ...profile,
    ...(config.dismissSelector !== undefined ? { dismissSelector: config.dismissSelector } : {}),
    ...(config.hideSelector !== undefined ? { hideSelector: config.hideSelector } : {}),
    ...(config.maxContinuousPlayback !== undefined ? { maxContinuousPlayback: config.maxContinuousPlayback } : {}),
    ...(config.videoTimeout !== undefined ? { videoTimeout: config.videoTimeout } : {})
  };
}

/**
 * Resolves a URL to its domain configuration entry by precedence: user full hostname, then builtin full hostname (for subdomain-specific overrides), then user
 * concise domain, then builtin concise domain (last two hostname parts). User mappings override builtins, and full-hostname entries like "tv.youtube.com" override
 * the base "youtube.com" entry.
 * @param url - The URL to resolve a domain configuration for.
 * @returns The matching DomainConfig entry, or undefined if no match is found.
 */
export function getDomainConfig(url: string): DomainConfig | undefined {

  // User domain mappings take precedence over builtin mappings. The lookup order is: user full hostname -> builtin full hostname -> user concise domain ->
  // builtin concise domain. This allows users to override specific subdomain mappings or base domain mappings independently.
  const userDomains = getUserDomains();

  try {

    const hostname = new URL(url).hostname;

    // Try user domains for the full hostname first.
    const userHostnameMatch = userDomains[hostname];

    if(userHostnameMatch) {

      return userHostnameMatch;
    }

    // Try the builtin full hostname for subdomain-specific overrides (e.g., "tv.youtube.com" before "youtube.com").
    const hostnameMatch = DOMAIN_CONFIG[hostname];

    if(hostnameMatch) {

      return hostnameMatch;
    }
  } catch {

    // Invalid URL - fall through to concise domain lookup.
  }

  const conciseDomain = extractDomain(url);

  // Try user domains for the concise domain.
  const userConciseMatch = userDomains[conciseDomain];

  if(userConciseMatch) {

    return userConciseMatch;
  }

  return DOMAIN_CONFIG[conciseDomain];
}

/**
 * Resolves the site profile for a given URL by looking it up in DOMAIN_CONFIG via getDomainConfig(), which tries the full hostname first for subdomain-specific
 * overrides before falling back to the concise domain. Falls back to the default profile if no matching domain is found or the matching domain has no profile
 * configured.
 * @param url - The URL to resolve a profile for.
 * @returns The site profile containing behavior flags.
 */
export function getProfileForUrl(url: string | undefined): ProfileResolutionResult {

  // No URL provided - return the default.
  if(!url) {

    return { profile: { ...DEFAULT_SITE_PROFILE }, profileName: "default" };
  }

  // Look up the domain configuration, trying the full hostname first for subdomain-specific overrides (e.g., "tv.youtube.com" before "youtube.com").
  const config = getDomainConfig(url);

  // Resolve the profile from the domain configuration, falling back to the default profile for unrecognized domains or domains without a profile entry.
  const profile = config?.profile ? resolveProfile(config.profile) : { ...DEFAULT_SITE_PROFILE };
  const profileName = config?.profile ?? "default";

  // Merge domain-level properties that live in DOMAIN_CONFIG rather than site profiles. These represent site-specific behaviors or policies that apply to all
  // channels on a domain regardless of which profile they use.
  return { profile: mergeDomainProperties(profile, config), profileName };
}

/**
 * Resolves the site profile for a channel. Channels can explicitly declare their profile by name, which takes precedence over URL-based detection. This is useful
 * when:
 * - A channel's URL domain doesn't match the expected behavior pattern
 * - The same domain serves multiple channel types needing different handling
 * - A channel needs a custom combination of flags not covered by existing profiles
 *
 * The special value "auto" triggers URL-based domain detection, equivalent to omitting the profile property. This allows channels to explicitly opt into domain
 * detection rather than relying on the implicit behavior of an absent property.
 *
 * Channel-specific properties like channelSelector are merged into the resolved profile, allowing channels to extend profiles with additional configuration.
 *
 * @param channel - The channel object with url and optional profile properties.
 * @returns The site profile containing behavior flags.
 */
export function getProfileForChannel(channel: {
  channelSelector?: string; dismissSelector?: string; profile?: string; scrollSelector?: string; scrollTarget?: string; scrollToBottom?: boolean; url?: string;
} | undefined): ProfileResolutionResult {

  // No channel provided - return the default.
  if(!channel) {

    return { profile: { ...DEFAULT_SITE_PROFILE }, profileName: "default" };
  }

  // Whether the channel named its own profile rather than leaving resolution to the URL. Only this case can produce an override: refining a URL-detected profile
  // is ordinary resolution, with no choice of the channel's to displace.
  const hasExplicitProfile = Boolean(channel.profile) && (channel.profile !== "auto");

  let profile: ResolvedSiteProfile;
  let profileName: string;
  let overriddenProfile: string | undefined;

  // If the channel specifies an explicit profile name, use it directly. This takes precedence over URL-based detection. The value "auto" is treated as unset,
  // falling through to URL-based detection below.
  if(channel.profile && (channel.profile !== "auto")) {

    profile = resolveProfile(channel.profile);
    profileName = channel.profile;
  } else if(channel.url) {

    // Fall back to URL-based profile detection.
    const result = getProfileForUrl(channel.url);

    profile = result.profile;
    profileName = result.profileName;
  } else {

    profile = { ...DEFAULT_SITE_PROFILE };
    profileName = "default";
  }

  // If the resolved profile requires channel selection (strategy other than "none") but the channel has no channelSelector, the hostname-specific domain entry
  // (e.g., watch.sling.com -> slingLive) is not appropriate for this direct-URL channel. Fall back to the concise domain entry (e.g., sling.com ->
  // embeddedVolumeLock) which provides generic player handling for direct URLs on the same service.
  if((profile.channelSelection.strategy !== "none") && !channel.channelSelector && channel.url) {

    const conciseConfig = DOMAIN_CONFIG[extractDomain(channel.url)];

    if(conciseConfig?.profile && (conciseConfig.profile !== profileName)) {

      // Report the displaced choice when the channel named the profile itself, capturing the name before the substitution overwrites it. Resolution only
      // reports - it does not warn - because this resolver also serves per-request render paths (the playlist and the channel table) that would repeat the
      // message on every fetch and every draw. The consumer that tunes decides whether the substitution is worth telling the operator about.
      if(hasExplicitProfile) {

        overriddenProfile = profileName;
      }

      profile = resolveProfile(conciseConfig.profile);
      profileName = conciseConfig.profile;
    }
  }

  // Merge domain-level properties that apply regardless of how the profile was resolved. These represent site-specific behaviors or policies that must always be
  // applied based on the channel's URL even when the player profile is explicitly overridden. For the URL-based path above, getProfileForUrl() already merges
  // these - the re-application here is a no-op on repeat. For the explicit-profile path, this fills the gap.
  if(channel.url) {

    profile = mergeDomainProperties(profile, getDomainConfig(channel.url));
  }

  // Merge channel-specific properties into the profile. Channel-level values override domain-level and profile-level values, allowing individual channels to
  // customize behavior without changing the shared profile or domain config.
  if(channel.channelSelector) {

    profile = { ...profile, channelSelector: channel.channelSelector };
  }

  if(channel.dismissSelector !== undefined) {

    profile = { ...profile, dismissSelector: channel.dismissSelector };
  }

  // Merge scroll-related channel selection overrides into the profile's channelSelection object.
  const scrollKeys = [ "scrollSelector", "scrollTarget", "scrollToBottom" ] as const;
  const scrollOverrides: Record<string, unknown> = {};

  for(const key of scrollKeys) {

    if(channel[key] !== undefined) {

      scrollOverrides[key] = channel[key];
    }
  }

  if(Object.keys(scrollOverrides).length > 0) {

    profile = { ...profile, channelSelection: { ...profile.channelSelection, ...scrollOverrides } };
  }

  // The override key is present only when it carries a name, so a consumer can test the field itself rather than telling an absent key apart from an undefined one.
  return overriddenProfile ? { overriddenProfile, profile, profileName } : { profile, profileName };
}

/* Before starting the server, we validate all profile configurations to catch errors early. Invalid configurations would cause runtime failures that are difficult
 * to diagnose:
 *
 * - Invalid profile references (typos in extends or profile properties).
 * - Circular inheritance chains (A extends B extends A).
 * - Domain mappings pointing to non-existent profiles.
 * - Channel definitions referencing non-existent profiles.
 *
 * By validating upfront at startup, we provide clear error messages and prevent the server from starting in a misconfigured state. This is especially important
 * because profile errors might not surface until a specific channel is streamed, which could be hours after startup.
 */

/**
 * Validates all profile configurations including inheritance chains, domain mappings, and channel references. Builtin configuration errors throw and abort startup;
 * user-defined profile and domain validation errors are surfaced as warnings so the server can still start and the user can fix them via the web UI. This function
 * runs at startup before the server begins accepting connections.
 *
 * Validation checks:
 *
 * 1. Circular inheritance detection - walks the extends chain for each profile to detect cycles.
 * 2. Invalid extends references - ensures all extends targets exist.
 * 3. Domain mapping validation - ensures all domain profile references exist.
 * 4. Channel profile validation - ensures all channel profile references exist.
 *
 * @throws If any builtin profile, domain-mapping, or channel-reference configuration is invalid. User-defined profile and domain errors are logged as warnings
 * rather than thrown.
 */
export function validateProfiles(): void {

  const errors: string[] = [];

  // Check for circular inheritance and invalid extends references across all profile sources. We walk the extends chain for each profile, tracking visited profiles
  // to detect cycles. The allBuiltinProfiles map provides a unified view for validation without merging the tables permanently.
  const allBuiltinProfiles = new Map<string, SiteProfile>(
    [ ...Object.entries(SITE_PROFILES), ...Object.entries(PROVIDER_PROFILES), ...getRegisteredProviderModuleProfiles() ]
  );

  for(const profileName of allBuiltinProfiles.keys()) {

    const visited = new Set<string>();
    let current: string | undefined = profileName;

    while(current) {

      // If we've seen this profile before, we have a circular reference.
      if(visited.has(current)) {

        errors.push("Circular inheritance detected in profile: " + profileName);

        break;
      }

      visited.add(current);

      const profile = allBuiltinProfiles.get(current);

      current = profile?.extends;

      // Check if the extends target exists. This catches typos and references to deleted profiles.
      if((current !== undefined) && !allBuiltinProfiles.has(current)) {

        errors.push("Profile " + profileName + " extends non-existent profile: " + current);

        break;
      }
    }
  }

  // Validate all domain-to-profile mappings reference existing profiles. This catches typos in DOMAIN_CONFIG profile entries.
  for(const [ domain, config ] of Object.entries(DOMAIN_CONFIG)) {

    if(config.profile) {

      if(!getBuiltinProfile(config.profile)) {

        errors.push("Domain " + domain + " references non-existent profile: " + config.profile);
      }
    }
  }

  // Validate all channel profile references point to existing profiles (builtin or user). This catches typos in channel definitions.
  const userProfiles = getUserProfiles();

  for(const [ channelName, channel ] of Object.entries(CHANNELS)) {

    const channelProfile = channel.profile;

    if((channelProfile !== undefined) && (channelProfile !== "auto") && !getBuiltinProfile(channelProfile) && !(channelProfile in userProfiles)) {

      errors.push("Channel " + channelName + " references non-existent profile: " + channelProfile);
    }
  }

  // If any builtin configuration errors were found, throw with all error messages for comprehensive feedback.
  if(errors.length > 0) {

    throw new Error("Profile validation failed:\n  " + errors.join("\n  "));
  }

  // Validate user-defined profiles and domain mappings. These are warnings, not fatal errors - broken user profiles should not prevent the server from starting.
  // The user can fix them via the web UI.
  const userWarnings: string[] = [];

  // A user domain mapping may reference any builtin profile or any profile in the user store. Profile existence questions go through the single builtin lookup
  // rather than an enumerated table, so a mapping onto a provider profile or a provider module's registered profile validates as known.
  const isKnownProfile = (name: string): boolean => Boolean(getBuiltinProfile(name)) || (name in userProfiles);

  for(const [ key, profile ] of Object.entries(userProfiles)) {

    const profileErrors = validateProfile(key, profile);

    userWarnings.push(...profileErrors);
  }

  const userDomains = getUserDomains();

  for(const [ domain, config ] of Object.entries(userDomains)) {

    const domainErrors = validateDomain(domain, config, isKnownProfile);

    userWarnings.push(...domainErrors);
  }

  if(userWarnings.length > 0) {

    for(const warning of userWarnings) {

      LOG.warn("User profile validation: %s.", warning);
    }
  }
}

/* Helper functions for listing available profiles in the UI.
 */

/**
 * Profile information for UI display, including name, description, category, and summary.
 */
export interface ProfileInfo {

  // UI category for grouping in dropdowns and reference documentation.
  category: ProfileCategory;

  // Human-readable description of the profile's purpose.
  description: string;

  // Profile name (the key in SITE_PROFILES or user profiles).
  name: string;

  // Where this profile comes from: "builtin" for SITE_PROFILES entries, "user" for user-defined profiles.
  source: "builtin" | "user";

  // Short summary for dropdown display (max ~40 chars).
  summary: string;
}

/**
 * Returns all profiles (builtin and user-defined) with their descriptions, categories, summaries, and source tags, sorted alphabetically by name. Used by the
 * channel configuration UI to populate the profile dropdown with tooltips and the profile reference section.
 * @returns Array of profile info objects.
 */
export function getProfiles(): ProfileInfo[] {

  const result: ProfileInfo[] = [];

  // Add builtin profiles. Iterate entries so each profile reference is fully-typed (keys from Object.keys would force a Record lookup per iteration).
  for(const [ name, profile ] of Object.entries(SITE_PROFILES).toSorted(([a], [b]) => a.localeCompare(b))) {

    result.push({

      category: profile.category ?? "special",
      description: profile.description ?? "",
      name,
      source: "builtin",
      summary: profile.summary ?? profile.description ?? ""
    });
  }

  // Add user-defined profiles. User profiles default to the "custom" category unless they explicitly specify a different category.
  const userProfiles = getUserProfiles();

  for(const [ name, profile ] of Object.entries(userProfiles).toSorted(([a], [b]) => a.localeCompare(b))) {

    result.push({

      category: profile.category ?? "custom",
      description: profile.description ?? "",
      name,
      source: "user",
      summary: profile.summary ?? profile.description ?? ""
    });
  }

  // Sort all profiles alphabetically by name.
  result.sort((a, b) => a.name.localeCompare(b.name));

  return result;
}

/**
 * Groups profiles by their declared category for UI display. Each profile declares its own category and this helper simply filters by that field. The record is
 * written out key by key rather than built from PROFILE_CATEGORIES, so a category added to the table without a bucket here is a compile error. Display order
 * belongs to the table, and every caller renders in it.
 * @param profiles - List of available profiles with category, descriptions, and summaries.
 * @returns Object with profiles grouped by category.
 */
export function categorizeProfiles(profiles: readonly ProfileInfo[]): Record<ProfileCategory, ProfileInfo[]> {

  return {

    api: profiles.filter((p) => (p.category === "api")),
    custom: profiles.filter((p) => (p.category === "custom")),
    keyboard: profiles.filter((p) => (p.category === "keyboard")),
    multiChannel: profiles.filter((p) => (p.category === "multiChannel")),
    special: profiles.filter((p) => (p.category === "special"))
  };
}
