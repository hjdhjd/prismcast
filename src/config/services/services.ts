/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.ts: Service group management for multi-service channels.
 */

import type { AskPage, BuiltinDomainConfig, Channel, ChannelSourceChoice, Config, Nullable, ProfilePicker, ResolvedChannel, ServiceGroup,
  SignInSubject } from "../../types/index.ts";
import { CHANNEL_WEBSITE_TAG, compareServiceNames, orderWalk } from "./services.shared.ts";
import { CONFIG, writeProcessFields } from "../settings/configuration.ts";
import type { ChangeRejection, ConfigChange } from "../settings/reactivity.ts";
import { DOMAIN_CONFIG, getSignIn, getSignInSubject, getSignInSubjectForDomain } from "../../providers/registry.ts";
import { LOG, domainOfHostname, extractDomain, ownEntry, tellObserver } from "../../utils/index.ts";
import { PREDEFINED_CHANNELS, hasSiteEntry } from "../channels/catalog.ts";
import { anySignInNeedsLogin, getSignInState } from "./health/signInHealth.ts";
import { getDomainConfig, resolveSiteIcon } from "../profiles/profiles.ts";
import { getUserDomains, subscribeToProfileWrites } from "../profiles/userProfiles.ts";
import { pickIdentity, tuningOf } from "../channels/channelIdentity.ts";
import { readDeclaredStreamLimit, readSourceFailure, readStreamLimit } from "./demotion.ts";
import { readSourceBand, readSourceDelivery } from "./health/sourceHealth.ts";
import type { ProcessWriteResult } from "../settings/configuration.ts";
import type { SourceBand } from "./health/health.shared.ts";
import type { SourceDelivery } from "./health/healthRecords.ts";
import type { SourceRead } from "./health/sourceHealth.ts";
import type { StreamLimitReading } from "./demotion.ts";
import { isDeepStrictEqual } from "node:util";
import { pixelArea } from "../../types/index.ts";
import { registerConfigChangeHandler } from "../settings/reactivity.ts";

/* Service groups allow multiple streaming services to offer the same content. For example, ESPN can be watched via ESPN.com (native) or Disney+.
 *
 * All variant relationships - predefined and user-defined - are expressed via the canonicalKey field on Channel. The flattener sets canonicalKey on predefined
 * variant entries, the browse modal sets it on user variant entries, and the schema-version migration stamps it on entries that lack it. buildServiceGroups
 * scans all channels once and groups by canonicalKey. One field, one mechanism, one code path.
 *
 * User overrides: When a user defines a channel with the same key as a predefined channel, the override's URL domain decides what the channel's sources show. A
 * same-domain property override (its URL on the predefined channel's domain or one of its variants') keeps the service's own label and gets no :predefined
 * entry, and a single-service channel overridden this way gets no service group at all. An override on a foreign domain is shown first, labeled "Custom
 * (domain)", and is the default; the original predefined version follows under a special key suffix (PREDEFINED_SUFFIX) that distinguishes it from the user's
 * version, so the user can switch between their custom definition and the original at any time.
 *
 * Each channel's source choices are stored in channels.json (in the data directory) under the `channelSources` key and persist across restarts.
 */

// Suffix appended to channel keys to reference the original predefined channel when a user has overridden it. For example, "espn:predefined" references the original
// predefined ESPN channel when the user has created a custom "espn" entry. hasPredefinedSuffix is the one test for the suffix and stripPredefinedSuffix the one
// strip, and the constant is exported for building a synthetic key.
export const PREDEFINED_SUFFIX = ":predefined";

/* The row a save carries for a custom source being added. Its key sits outside the channel-key pattern, so it can never name a channel, and it lasts only as far as the
 * write, which maps it to the channel's own key. It ranks as a custom source does, and its service is unknown until the write reads its URL, so it sits under the one tag
 * every list holds.
 */
export const CUSTOM_SOURCE_TOKEN = "+custom";
export const NEW_CUSTOM_SOURCE: SourceEntry = { custom: true, key: CUSTOM_SOURCE_TOKEN, label: "Your URL", listTag: CHANNEL_WEBSITE_TAG, tag: CHANNEL_WEBSITE_TAG };

/**
 * Reports whether a channel key carries the :predefined suffix, the synthetic key of the entry that points back to the original predefined channel in a user
 * override's service group.
 * @param key - The channel key.
 * @returns True when the key carries the :predefined suffix.
 */
export function hasPredefinedSuffix(key: string): boolean {

  return key.endsWith(PREDEFINED_SUFFIX);
}

/**
 * Strips the :predefined suffix from a channel key if present, returning the base key. Synthetic keys like "pbs:predefined" are created when a user overrides a
 * predefined channel - the original predefined entry gets this suffix to coexist with the user's custom version among the channel's sources. The base key finds the
 * service group a synthetic key belongs to, but the channel stored under the base key is the user's custom version, so a lookup that needs the original
 * predefined channel resolves the synthetic key through getResolvedChannel instead.
 * @param key - The channel key, possibly with :predefined suffix.
 * @returns The base key without the suffix.
 */
function stripPredefinedSuffix(key: string): string {

  return hasPredefinedSuffix(key) ? key.slice(0, -PREDEFINED_SUFFIX.length) : key;
}

// Module-level storage for service groups, keyed by canonical channel key.
const serviceGroups = new Map<string, ServiceGroup>();

// The source facts table: each source's facts, keyed by source key, for every entry a group lists and every other key of the resolved map, built and cleared with the
// groups.
const sourceFacts = new Map<string, SourceFacts>();

// Reference to the resolved channels map (post canonical+variant inheritance). All consumer reads go through here, so it stores ResolvedChannel values where
// every entry has both identity and binding populated.
let channelsRef: Record<string, ResolvedChannel> = {};

// Each channel's source choices, keyed by canonical channel key. A choice names its sources by key (e.g., "espn-disneyplus").
let channelSources = new Map<string, ChannelSourceChoice>();

// One of a channel's sources, as its service group lists it.
export type SourceEntry = ServiceGroup["variants"][number];

/**
 * What the channel list knows of one source: the entry its channel's list carries, and the address the source's channel tunes with that address's registrable
 * domain, hostname and sign-in subject.
 */
export interface SourceFacts {

  // The registrable domain of the channel's address, as extractDomain reads it, or "" for a key that resolves to no channel or a channel with no address.
  readonly domain: string;

  // The entry the channel's list carries for the source, its service tag, list tag and label: for a source a group lists, the very entry the group holds.
  readonly entry: SourceEntry;

  // The hostname of the channel's address, or "" for a key that resolves to no channel, a channel with no address or an address that does not parse.
  readonly hostname: string;

  // The sign-in subject the channel's address belongs to, as resolveSignInSubject resolves it, or null for a key that resolves to no channel or a channel with
  // no address.
  readonly subject: Nullable<SignInSubject>;

  // The address of the channel the key resolves to, as the channel holds it, or "" for a key that resolves to no channel or a channel with no address.
  readonly url: string;
}

// A source as a channel's own order shows it: in rank, its switch read.
export type SourceRow = SourceEntry & { readonly off: boolean };

// Why a channel can or cannot be tuned: it has an eligible source, every source the list holds is switched off, or the list holds none of its sources.
export type ChannelAvailability = "available" | "sourcesOff" | "unlisted";

// What the service list knows of each service, by tag.
export type ServiceMeta = ReadonlyMap<string, ReturnType<typeof getAllServiceTags>[number]>;

// Service Tag System.

// The running service list, the one copy every reader of it consults: the persisted list in CONFIG.channels.serviceOrder, restricted to the tags the loaded channels and
// user domains know. Empty is a list the user has not chosen (every service shown); non-empty means only these tags are active, and each one's position is its rank.
let serviceOrder: string[] = [];

/**
 * Derives the service tag for a channel from its URL domain, falling back to "direct" if no service tag is configured. Checks the channel's explicit profile
 * first (for user-defined profiles with custom serviceTag), then the URL domain via getDomainConfig().
 * @param channel - The channel's profile and URL.
 * @returns The service tag string.
 */
export function resolveServiceTag(channel: Pick<Channel, "profile" | "url">): string {

  // If the channel specifies a user-defined profile, use that profile's serviceTag rather than deriving from the URL. This ensures channels with explicit profile
  // assignments resolve to the profile's service tag even when their URL domain has a different builtin serviceTag.
  if(channel.profile) {

    const profileService = resolveUserProfileService(channel.profile);

    if(profileService?.serviceTag) {

      return profileService.serviceTag;
    }
  }

  const config = getDomainConfig(channel.url);

  return config?.serviceTag ?? CHANNEL_WEBSITE_TAG;
}

/**
 * Resolves the sign-in subject an address belongs to: the sign-in record whose state it reads, or the site it stands as when no record holds it. Only PrismCast's
 * builtin tables decide which record an address belongs to, so a user's own domain mapping or profile, and a channel's profile, never join a record's state or
 * split one, and a user's site keeps a subject of its own. The first builtin site row the URL matches, its hostname's or else its registrable domain's, decides
 * as a whole row: the record it declares, which a service's own site listing as a channel website can, else the record its service tag names as an id, else
 * the site of the URL's registrable domain. A row decides with every field it holds, so a hostname's row never borrows a field its registrable domain's row
 * sets, where readBuiltinDomainField falls through field by field. With no builtin row, the record whose domain is the URL's registrable domain answers, else
 * that site, so a provider's login host such as secure.verizon.com stays on its record. The input is a URL, read as every read of the builtin rows reads one,
 * so a bare host matches no row: an address that does not parse is read as written, as extractDomain answers it, the record whose domain is that text or else
 * its site. The address is parsed once, its registrable domain derived from the parsed hostname through domainOfHostname, because a sweep reading the sign-in
 * state of every source it lists resolves each source's address here. A record's subject is the one frozen value the registry keeps for it, read by the row's
 * id or by the domain in one lookup, so every address of a record answers the same value, and a site's subject is built for the address.
 * @param url - The address, a full URL such as "https://tv.youtube.com/live".
 * @returns The subject the address belongs to.
 */
export function resolveSignInSubject(url: string): SignInSubject {

  // An address that does not parse names no hostname, so it matches no row and its domain is the address as written.
  const hostname = URL.parse(url)?.hostname;
  const domain = (hostname === undefined) ? url : domainOfHostname(hostname);
  const row = (hostname === undefined) ? undefined : (ownEntry(DOMAIN_CONFIG, hostname) ?? ownEntry(DOMAIN_CONFIG, domain));
  const id = row?.signInId ?? row?.serviceTag;
  const subject = row ? ((id === undefined) ? undefined : getSignInSubject(id)) : getSignInSubjectForDomain(domain);

  return subject ?? { domain, kind: "site" };
}

/**
 * Resolves the sign-in subject of a source: the subject its facts hold, the one resolveSignInSubject answers for the URL of the channel the source's key resolves
 * to, read from getSourceFacts as the source's domain is, so a :predefined key reads the original predefined channel a selection of that key tunes.
 * @param key - The source's channel key.
 * @returns The source's subject, or null when the key resolves to no channel or the channel carries no URL.
 */
export function getSourceSignInSubject(key: string): Nullable<SignInSubject> {

  return getSourceFacts(key).subject;
}

/**
 * Reports whether a source is on a channel website, a site with no login or a TV Everywhere sign-in rather than a subscription service: one its service tag reads
 * as Channel Website, having no service of its own, or one on a builtin site row that declares channelWebsite, a network's own site that carries a service tag. A
 * channel website plays previews to a viewer who is not signed in, so a play on one proves no login.
 * @param channel - The source's profile and URL.
 * @returns True when the source is on a channel website.
 */
export function isChannelWebsite(channel: Pick<Channel, "profile" | "url">): boolean {

  return (resolveServiceTag(channel) === CHANNEL_WEBSITE_TAG) || (readBuiltinDomainField(channel.url, "channelWebsite") === true);
}

/**
 * Reports whether two bindings tune through one service, each read as resolveServiceTag reads it, so a profile mapped to its own service tells apart two URLs that
 * share a domain.
 * @param a - One binding's profile and URL.
 * @param b - The other binding's profile and URL.
 * @returns True when both read the same service tag.
 */
export function isSameService(a: Pick<Channel, "profile" | "url">, b: Pick<Channel, "profile" | "url">): boolean {

  return resolveServiceTag(a) === resolveServiceTag(b);
}

/**
 * Resolves a channel key to the channel a lookup by key reads: getResolvedChannel's answer, which for a :predefined key is the original predefined channel a
 * selection of that key tunes, else the predefined catalog's entry for a plain key the resolved map lacks, such as a lookup made before the first service-group
 * build.
 * @param key - The channel key, possibly with the :predefined suffix.
 * @returns The channel, or undefined when the key resolves to none.
 */
function resolveLookupChannel(key: string): ResolvedChannel | Channel | undefined {

  return getResolvedChannel(key) ?? ownEntry(PREDEFINED_CHANNELS, key);
}

/**
 * Gets the service tag for a channel key: the tag its facts' entry carries, read by the exact key. A key a service group lists reads the tag buildServiceGroups
 * computed for its own entry, which for a :predefined key is the original predefined service's, and any other key the tag resolveServiceTag reads for the
 * channel the key resolves to, so a :predefined key whose group carries no entry of its own reads the original predefined channel, and a key that resolves to no
 * channel reads "direct".
 * @param key - The channel key.
 * @returns The service tag string.
 */
export function getServiceTagForChannel(key: string): string {

  return getSourceFacts(key).entry.tag;
}

/**
 * Returns the registrable domain of a channel key's URL, the domain a source's health entry, its delivered sizes and its stream limit are read on. A source's
 * sign-in state belongs to the sign-in subject getSourceSignInSubject resolves, never to this domain, since one domain can hold both a sign-in record's pages
 * and a site no record holds, as youtube.com holds YouTube TV's record and the plain YouTube site. The domain is the one the source's facts hold, read from
 * getSourceFacts as the service tag is, so a :predefined key reads the original predefined channel a selection of that key tunes rather than the user's custom
 * version.
 * @param key - The channel key.
 * @returns The extracted domain from the channel's URL, or empty string if the channel or URL cannot be resolved.
 */
export function getSourceDomain(key: string): string {

  return getSourceFacts(key).domain;
}

/**
 * Resolves the domain and icon a source's service display draws from, reading the source's facts as every reader of a source's domain does. A service that
 * carries its own domain and icon keeps them, and a source whose service carries none, a channel's own website above all, takes the domain its facts hold and
 * the icon the site entry of its facts' address declares, so the page tries that icon before the ones the domain derives.
 * @param key - The source's channel key.
 * @param service - The domain and icon the service list carries for the source's service, absent when it lists none.
 * @returns The domain, empty when the channel or its URL cannot be resolved, and the icon URL, absent when neither the service nor the site declares one.
 */
export function resolveSourceIcon(key: string, service?: { readonly domain?: string; readonly iconUrl?: string }): { domain: string; iconUrl?: string } {

  const { domain, url } = getSourceFacts(key);

  return { domain: service?.domain ?? domain, iconUrl: service?.iconUrl ?? ((url === "") ? undefined : resolveSiteIcon(url)) };
}

/**
 * Returns the tags the service list ranks a channel's sources under, each source that is not switched off counting, the channel's original included. This is the client's
 * copy of what makes a channel available, so it reads the same tag the rank does.
 * @param canonicalKey - The canonical channel key.
 * @returns Array of service tag strings.
 */
export function getChannelServiceTags(canonicalKey: string): string[] {

  const off = new Set(channelSources.get(canonicalKey)?.off);

  return [...new Set(listChannelSources(canonicalKey).filter((source) => !off.has(source.key)).map((source) => source.listTag))];
}

/**
 * Finds every entry a channel holds on a service, in group order, its original included, which is what a Browse check or uncheck of that service covers.
 * @param canonicalKey - The canonical channel key.
 * @param serviceTag - The service tag.
 * @returns The entries' keys, empty when the channel holds none on the service.
 */
export function findServiceEntries(canonicalKey: string, serviceTag: string): string[] {

  return listChannelSources(canonicalKey).filter((source) => source.tag === serviceTag).map((source) => source.key);
}

/**
 * Finds a channel's entry on a service: the first of its group's entries with the service's tag, in group order, the canonical and then its variants sorted by key.
 * The answer is the group's order and never the key convention a Browse switch composes, so a user's variant that sorts ahead of the catalog's answers for the
 * service. The channel's original answers only when no other entry does, so a real entry beside it on the service wins and an add finds the original and copies nothing.
 * A channel with no group answers by the tag its facts hold, a key that resolves to no channel answers none, and a group with no entry on the tag answers none.
 * @param canonicalKey - The canonical channel key.
 * @param serviceTag - The service tag.
 * @returns The entry's key, or undefined when the channel holds no entry on the service.
 */
export function findServiceEntry(canonicalKey: string, serviceTag: string): string | undefined {

  const group = serviceGroups.get(canonicalKey);

  if(group) {

    const onService = findServiceEntries(canonicalKey, serviceTag);

    return onService.find((key) => !hasPredefinedSuffix(key)) ?? onService[0];
  }

  return ((resolveLookupChannel(canonicalKey) !== undefined) && (getServiceTagForChannel(canonicalKey) === serviceTag)) ? canonicalKey : undefined;
}

/**
 * Collects the unique service tags of every channel (the resolved channels plus the predefined ones) and of every user domain mapping, with display names. A
 * tag's display name comes from the builtin DOMAIN_CONFIG first, then from the user domain mappings, and "direct" is labeled Channel Website.
 * @returns Array of { displayName, domain, iconUrl, tag } objects sorted alphabetically by display name, with "direct" always first.
 */
export function getAllServiceTags(): { displayName: string; domain?: string; iconUrl?: string; tag: string }[] {

  const tags = new Set<string>();

  // Scan all channels (not just grouped ones) to find all service tags.
  const allKeys = new Set(Object.keys(channelsRef)).union(new Set(Object.keys(PREDEFINED_CHANNELS)));

  for(const key of allKeys) {

    // Skip variant keys - they are covered by their canonical's group.
    const group = serviceGroups.get(key);

    if(group && (group.canonicalKey !== key)) {

      continue;
    }

    // Every entry's own tag counts, the original included, so a list can name the service of any source a channel holds.
    for(const source of listChannelSources(key)) {

      tags.add(source.tag);
    }
  }

  // Scan user domain mappings for service tags that may not appear in any channel yet (e.g., newly created profiles with no channels assigned).
  const userDomains = getUserDomains();

  for(const config of Object.values(userDomains)) {

    if(config.serviceTag) {

      tags.add(config.serviceTag);
    }
  }

  // Build tag metadata maps from DOMAIN_CONFIG entries. Collects display name, domain, and icon URL for each service tag. First match wins for each tag.
  const tagMeta = new Map<string, { displayName: string; domain?: string; iconUrl?: string }>();

  tagMeta.set(CHANNEL_WEBSITE_TAG, { displayName: "Channel Website" });

  for(const [ domain, config ] of Object.entries(DOMAIN_CONFIG)) {

    if(config.serviceTag && config.service && !tagMeta.has(config.serviceTag)) {

      tagMeta.set(config.serviceTag, { displayName: config.service, domain, iconUrl: config.iconUrl });
    }
  }

  // Scan user domain mappings for metadata not covered by builtin DOMAIN_CONFIG.
  for(const [ domain, config ] of Object.entries(userDomains)) {

    if(config.serviceTag && config.service && !tagMeta.has(config.serviceTag)) {

      tagMeta.set(config.serviceTag, { displayName: config.service, domain, iconUrl: config.iconUrl });
    }
  }

  // Build result with metadata.
  const result: { displayName: string; domain?: string; iconUrl?: string; tag: string }[] = [];

  for(const tag of tags) {

    const meta = tagMeta.get(tag);

    result.push({ displayName: meta?.displayName ?? tag, domain: meta?.domain, iconUrl: meta?.iconUrl, tag });
  }

  // Sort by display name through the comparison the page places a row of Other Services by, so the two agree whatever locale each runs under, with "direct"
  // kept first.
  result.sort((a, b) => {

    if(a.tag === CHANNEL_WEBSITE_TAG) {

      return -1;
    }

    if(b.tag === CHANNEL_WEBSITE_TAG) {

      return 1;
    }

    return compareServiceNames(a.displayName, b.displayName);
  });

  return result;
}

/**
 * Gets what the service list knows of each service by tag, for a surface that names or draws services one at a time. Building it walks the catalog, so a surface
 * rendering many rows builds it once.
 * @returns Each service's display name, domain and icon URL, by tag.
 */
export function getServiceMeta(): ServiceMeta {

  return new Map(getAllServiceTags().map((info) => [ info.tag, info ]));
}

/**
 * Gets the running service list.
 * @returns Copy of the list, in rank order. Empty means the user has not chosen one (all shown).
 */
export function getServiceOrder(): string[] {

  return [...serviceOrder];
}

/**
 * Sets the running service list, the module cache every list reader consults, and writes nothing else. The cache is the running list and
 * CONFIG.channels.serviceOrder is the persisted list: applyServiceOrder derives the running list from the persisted one, at boot and in the handler a save or a process
 * write of the list dispatches.
 * @param tags - The service tags the list enables. Empty array means "no list" (all services shown).
 */
export function setServiceOrder(tags: readonly string[]): void {

  serviceOrder = [...tags];
}

/**
 * Makes a persisted service list the running list, restricted to the tags the loaded channels and user domains know, with one warning naming any tag it
 * ignores. This is the one statement of the rule that an unknown tag never reaches the running list: the boot applies it to the persisted list once the
 * service groups are built, and the handler applies it to the written list whenever a save changes the list or a process write writes it. The file keeps the
 * user's list rather than the restricted one, because a partial store load can shrink the known set, and persisting the restriction would then delete tags
 * that are legitimate once every store loads. A list whose every tag is unknown restricts to the empty list, which shows every service.
 * @param tags - The persisted service list.
 */
export function applyServiceOrder(tags: readonly string[]): void {

  // An empty list is no list, so there is nothing to restrict and no reason to collect the known tags.
  if(tags.length === 0) {

    setServiceOrder([]);

    return;
  }

  const knownTags = new Set(getAllServiceTags().map((tag) => tag.tag));
  const configured = [...new Set(tags)];
  const ignored = configured.filter((tag) => !knownTags.has(tag));

  if(ignored.length > 0) {

    LOG.warn("Ignoring unrecognized service tags in the settings: %s.", ignored.join(", "));
  }

  setServiceOrder(configured.filter((tag) => knownTags.has(tag)));
}

/**
 * Puts a list in the default order: every known tag it holds in the order getAllServiceTags answers, Channel Website first whether the list names it or not, and the tags
 * no store knows last, for applyServiceOrder to warn about. An empty list is one the user has not chosen, so it stays empty.
 * @param tags - The list to order.
 * @returns The list in the default order.
 */
export function defaultServiceOrder(tags: readonly string[]): string[] {

  if(tags.length === 0) {

    return [];
  }

  const held = new Set(tags);
  const known = getAllServiceTags().map((tag) => tag.tag);

  return [ ...known.filter((tag) => (tag === CHANNEL_WEBSITE_TAG) || held.has(tag)), ...[...held].filter((tag) => !known.includes(tag)) ];
}

/**
 * Writes a new enabled-services list through one process write, so CONFIG holds the list as given before this resolves, and the file does too unless the store
 * refuses the write, which the answer reports and leaves the list in effect until the next restart. The write dispatches the registered handler, which makes
 * the list the running list restricted to the tags known at that moment, as the boot and an import restrict it, so the route's same-request counts read the
 * new list; it dispatches the handler even when the list equals the persisted one, which re-derives a running list left narrower than the persisted one. Empty
 * array means "no list" (all services shown). A list that lands is the user's order, so it closes the upgrade's prompt and takes off any ordering still owed on disk,
 * which a later boot must not sort it for. An empty list is no order, so the prompt stands, and the ordering owed goes because that list has nothing to sort.
 * @param tags - The new enabled service tags.
 * @returns Whether the file took the write.
 */
export async function mutateServiceOrder(tags: readonly string[]): Promise<ProcessWriteResult> {

  const list = [...tags];

  return writeProcessFields((stored) => {

    const state = stored.channels?.servicesUpgrade;
    const upgrade = (list.length > 0) ? (((state === "order") || (state === "prompt")) ? "done" : undefined) : ((state === "order") ? "prompt" : undefined);

    return { "channels.serviceOrder": list, ...(upgrade ? { "channels.servicesUpgrade": upgrade } : {}) };
  });
}

/**
 * Writes the Services tab's automatic-ranking switch through one process write, so CONFIG holds it before this resolves and every channel that follows the switch
 * ranks by it at its next read of a walk, the file holding it too unless the store refuses the write, which the answer reports. A channel's own choice stands
 * whatever the switch reads.
 * @param enabled - Whether channels that follow the switch rank their sources automatically.
 * @returns Whether the file took the write.
 */
export async function mutateAutomaticRanking(enabled: boolean): Promise<ProcessWriteResult> {

  return writeProcessFields(() => ({ "channels.automaticRanking": enabled }));
}

// A per-service list as the stored configuration holds it, with one tag added at its end or dropped and every other tag left in its place. A process write reads the
// list from the stored configuration it is handed, so saves in quick succession each add or drop their own tag rather than one writing over the other, and a value
// the file holds that is no list reads as an empty one.
const withListedTag = (listed: string[] | undefined, tag: string, isListed: boolean): string[] => {

  const others = (Array.isArray(listed) ? listed : []).filter((listedTag) => listedTag !== tag);

  return isListed ? [ ...others, tag ] : others;
};

/**
 * Anchors or releases one service on the Services tab through one process write, so every channel's source on the service that holds no anchor of its own keeps or
 * leaves the place the channel's order gives it at its next read of a walk. The list is read from the stored configuration the write is handed, so saves in quick
 * succession each add or drop their own tag rather than one writing over the other, the file holding the list unless the store refuses the write, which the
 * answer reports.
 * @param tag - The service tag.
 * @param anchored - Whether the service is anchored.
 * @returns Whether the file took the write.
 */
export async function mutateServiceAnchor(tag: string, anchored: boolean): Promise<ProcessWriteResult> {

  return writeProcessFields((stored) => ({ "channels.anchoredServices": withListedTag(stored.channels?.anchoredServices, tag, anchored) }));
}

// The automatic login list's observer, injected by the composition root (app.ts) through setAutomaticLoginListObserver(), as the service list's is, so this module
// stays free of what its consumers do with a change. Null until wired.
let automaticLoginListObserver: Nullable<() => void> = null;

/**
 * Registers the observer invoked once a switch's write of the automatic login list has landed: mutateAutomaticLoginService calls it once per write, after CONFIG
 * holds the list whether or not the file took it, so a consumer reads the running list through isAutomaticLoginInEffect when it acts on the switch, or through
 * isAutomaticLoginSwitchOn when it shows the switch as saved. The contract is fire-and-forget: a synchronous throw is contained and logged, so it cannot fail
 * the write.
 * @param observer - Function to call after each write.
 */
export function setAutomaticLoginListObserver(observer: () => void): void {

  automaticLoginListObserver = observer;
}

/**
 * Turns one service's automatic login on or off through one process write, from its switch on the Services tab, so CONFIG holds the list before this resolves and
 * each reader reads it at its next call: through isAutomaticLoginInEffect the automatic login, the TV Everywhere login, the login alert and Chrome's saved-login
 * approval, and through isAutomaticLoginSwitchOn the Services panel. The list is read from the stored configuration the write is handed, so saves in quick
 * succession each add or drop their own tag, a tag turned on joining the list's end, and the file holds the list unless the store refuses the write, which the
 * answer reports. Once the write resolves, the list's observer hears it once.
 * @param tag - The service tag: direct for Channel Website, or a sign-in record's id.
 * @param enabled - Whether the service's automatic login is on.
 * @returns Whether the file took the write.
 */
export async function mutateAutomaticLoginService(tag: string, enabled: boolean): Promise<ProcessWriteResult> {

  const result = await writeProcessFields((stored) => ({ "channels.automaticLoginServices": withListedTag(stored.channels?.automaticLoginServices, tag, enabled) }));

  tellObserver("automatic login list", automaticLoginListObserver);

  return result;
}

/**
 * A change to the running service list, measured against the running list the write found. The sets compare the lists, and an empty list enables
 * every service, so a move to or from the empty list reports only the tags listed on either side; a consumer that needs a service's enabled state reads
 * isServiceTagEnabled.
 */
export interface ServiceOrderChange {

  // The tags the new running list lists and the previous one did not.
  readonly added: ReadonlySet<string>;

  // The tags the previous running list listed and the new one does not.
  readonly removed: ReadonlySet<string>;
}

// The service list's observer, injected by the composition root (app.ts) through setServiceOrderObserver(), as the login-end observer is injected, so this
// module stays free of what its consumers do with a change. Null until wired.
let serviceOrderObserver: Nullable<(change: ServiceOrderChange) => void> = null;

/**
 * Registers the observer invoked when the running service list changes. It fires from the handler a save or a process write of the list dispatches, once for
 * each write that changes the running list and never for a write that leaves it as it was. An ordinary boot sets the list directly through applyServiceOrder, and
 * the composition root wires this after the channels load, so an upgrade boot's write of the list reaches no observer.
 * It runs before the dispatch commits the list to CONFIG, so a consumer reads the running list, through isServiceTagEnabled or getServiceOrder, rather
 * than CONFIG.channels.serviceOrder. The contract is fire-and-forget: a synchronous throw is contained and logged, so it cannot refuse the write.
 * @param observer - Function to call with the change.
 */
export function setServiceOrderObserver(observer: (change: ServiceOrderChange) => void): void {

  serviceOrderObserver = observer;
}

/**
 * Realizes a change to the persisted service list, a save's or a process write's: the candidate's list becomes the running list through the same restriction
 * the boot applies, and the dispatch commits the list itself to CONFIG as it was written. When the running list changed, the service list's observer hears
 * what it gained and lost. Setting the cache cannot fail and a throwing observer is contained, so the handler refuses nothing.
 * @param _changes - The changes under the handler's prefix; the candidate carries the whole list, so the handler reads that instead.
 * @param next - The candidate running configuration.
 * @returns No rejections.
 */
async function applyServiceOrderChange(_changes: readonly ConfigChange[], next: Readonly<Config>): Promise<readonly ChangeRejection[]> {

  const previous = new Set(serviceOrder);

  applyServiceOrder(next.channels.serviceOrder);

  const current = new Set(serviceOrder);
  const change: ServiceOrderChange = { added: current.difference(previous), removed: previous.difference(current) };

  // A write that leaves the running list as it was, a repeat of the persisted list among them, changes nothing a consumer reads, so it notifies no one.
  if((change.added.size > 0) || (change.removed.size > 0)) {

    tellObserver("service list", serviceOrderObserver, change);
  }

  return [];
}

// Module-load side effect: register the handler once per process, as every config-change handler registers, so it is in place before the first save can reach
// the reconcile.
registerConfigChangeHandler("channels.serviceOrder", applyServiceOrderChange);

/**
 * Checks if a service tag is currently enabled. Returns true if the tag is enabled, if no list is active (empty set), or if the tag is "direct".
 * @param tag - The service tag to check.
 * @returns True if the service is available.
 */
export function isServiceTagEnabled(tag: string): boolean {

  // No list active - all services are enabled.
  if(serviceOrder.length === 0) {

    return true;
  }

  // "direct" is always enabled.
  if(tag === CHANNEL_WEBSITE_TAG) {

    return true;
  }

  return serviceOrder.includes(tag);
}

/**
 * Checks whether a service's automatic login switch is saved on, the stored setting alone, whatever the service list holds. The Services panel reads it, so it
 * draws each switch as saved and a service enabled again shows its switch as it was; every reader that acts on the switch reads isAutomaticLoginInEffect
 * instead. The switch is off for every service by default, and the saved switches are read from the running configuration at each call, so a change the
 * configuration takes reaches the next caller.
 * @param tag - The service tag to check.
 * @returns True when the service's switch is saved on.
 */
export function isAutomaticLoginSwitchOn(tag: string): boolean {

  return CONFIG.channels.automaticLoginServices.includes(tag);
}

/**
 * Checks whether automatic login is in effect for a service, the one rule of whether it acts for the service: its switch is on and the running service list
 * enables the service, so every service counts enabled while no list is saved and Channel Website's tag always does. A service off a saved list keeps its
 * saved switch, which acts again once the service is enabled. The automatic login, the TV Everywhere login, Chrome's saved-login approval and the login alert
 * read it.
 * @param tag - The service tag to check.
 * @returns True when automatic login acts for the service.
 */
export function isAutomaticLoginInEffect(tag: string): boolean {

  return isAutomaticLoginSwitchOn(tag) && isServiceTagEnabled(tag);
}

/**
 * Checks whether a service has an automatic login switch to offer, the one rule the Services tab's rows, the switch's route and the login alert's link read: Channel
 * Website, whose switch turns on the TV Everywhere login of every channel website, a sign-in record declaring an automatic login route, and a sign-in record
 * declaring the control that opens its TV provider picker. Every other service, a sign-in record declaring neither among them, has none.
 * @param tag - The service tag: direct for Channel Website, or a sign-in record's id.
 * @returns True when the service has a switch.
 */
export function offersAutomaticLogin(tag: string): boolean {

  if(tag === CHANNEL_WEBSITE_TAG) {

    return true;
  }

  const signIn = getSignIn(tag);

  return (signIn?.route !== undefined) || (signIn?.tvProviderLink !== undefined);
}

/**
 * Checks which form a service's automatic login switch takes, the one rule the switch's label, its accessible name, its note, the route's log line and the login
 * alert's link read: a switch that signs in through a TV provider, Channel Website's and that of a sign-in record declaring the control that opens its TV provider
 * picker, reads as an Automatic TV Everywhere login, and every other, a sign-in record's declaring an automatic login route, as an Automatic login.
 * @param tag - The service tag: direct for Channel Website, or a sign-in record's id.
 * @returns True when the service's switch signs in through a TV provider.
 */
export function linksThroughTvProvider(tag: string): boolean {

  return (tag === CHANNEL_WEBSITE_TAG) || (getSignIn(tag)?.tvProviderLink !== undefined);
}

/**
 * Checks whether a service is anchored on the Services tab. The running anchored list is read here and in isAnyServiceAnchored alone. No service is anchored by
 * default, and the list is read from the running configuration at each call, so an anchor saved on the Services tab reaches the next walk.
 * @param tag - The service tag the list ranks a source under.
 * @returns True when the service is anchored.
 */
export function isServiceAnchored(tag: string): boolean {

  return CONFIG.channels.anchoredServices.includes(tag);
}

/**
 * Checks whether any service is anchored on the Services tab, so a walk with no anchor stored for its channel or on the tab reads no source's anchor. The list is
 * read from the running configuration at each call, as isServiceAnchored reads it.
 * @returns True when the list holds a service.
 */
export function isAnyServiceAnchored(): boolean {

  return CONFIG.channels.anchoredServices.length > 0;
}

/**
 * Centralized availability check for the service list. A channel is available while it has a source a tune could try.
 * @param canonicalKey - The canonical channel key.
 * @returns True if the channel's effective order holds a source.
 */
export function isChannelAvailableByService(canonicalKey: string): boolean {

  return getEffectiveOrder(canonicalKey).length > 0;
}

/**
 * Checks if a channel's merged entry is a user override of a predefined channel. This uses object reference comparison: the merged map that
 * getMergedChannelMap() builds holds the PREDEFINED_CHANNELS entry itself for an unoverridden canonical, and overlayDelta() produces a new object for an
 * override, so a reference that differs means a user entry replaced the predefined one.
 * @param key - The channel key to check.
 * @param channel - The channel's merged entry.
 * @returns True if the channel is a user override of a predefined channel.
 */
function isUserOverride(key: string, channel: Channel): boolean {

  const predefined = ownEntry(PREDEFINED_CHANNELS, key);

  // A channel is an override if: (1) a predefined version exists, and (2) the merged entry is a different object.
  return Boolean(predefined) && (channel !== predefined);
}

/**
 * Reads the tag the service list ranks an entry under. A catalog channel's own website that isChannelWebsite reads as a channel website is Channel Website,
 * because it has no login or a TV Everywhere sign-in. A subscription service's site ranks as that service, and an entry on any other domain ranks by its own tag.
 * @param key - The entry's key.
 * @param channel - The entry's profile and URL.
 * @param tag - The entry's service tag, the one resolveServiceTag reads for the channel.
 * @returns The tag the list ranks it under.
 */
function listTagOf(key: string, channel: Pick<Channel, "profile" | "url">, tag: string): string {

  const baseKey = stripPredefinedSuffix(key);
  const onOwnDomain = hasSiteEntry(baseKey) && (extractDomain(channel.url) === extractDomain(PREDEFINED_CHANNELS[baseKey]?.url ?? ""));

  return (onOwnDomain && isChannelWebsite(channel)) ? CHANNEL_WEBSITE_TAG : tag;
}

/**
 * Builds a group's entry for a channel. A custom source's list tag is its real tag, so unticking the service its URL is on takes it off like any other source.
 * @param key - The entry's key.
 * @param label - The entry's display label.
 * @param channel - The entry's profile and URL.
 * @param custom - Whether the entry is the channel's custom source.
 * @returns The entry.
 */
export function sourceEntry(key: string, label: string, channel: Pick<Channel, "profile" | "url">, custom: boolean): SourceEntry {

  const tag = resolveServiceTag(channel);

  return { custom, key, label, listTag: custom ? tag : listTagOf(key, channel, tag), tag };
}

/**
 * Derives a source's facts from its key and the channel the key resolves to: its entry, the one the caller's group built for the key or else the one sourceEntry
 * builds under the label getChannelServiceLabel gives the channel, and that channel's address itself, with the domain through extractDomain, the hostname from
 * the parsed address and the subject through resolveSignInSubject of that address. A channel with no address holds an empty address and no domain, hostname or
 * subject, and an address that does not parse holds no hostname, while its domain and subject read as extractDomain and resolveSignInSubject read such an
 * address. A key that resolves to no channel holds the unlabeled Channel Website entry a list holds for it, unless its group built one, and none of an address's
 * facts. buildServiceGroups fills the table through here, and getSourceFacts derives a key the table lacks through here as well.
 * @param key - The source's key.
 * @param channel - The channel the key resolves to, or undefined for a key that resolves to none.
 * @param entry - The entry the key's group built, by default the channel's own entry under its service label.
 * @returns The source's facts.
 */
function deriveSourceFacts(key: string, channel: Pick<ResolvedChannel, "profile" | "service" | "url"> | undefined,
  entry: SourceEntry = channel ? sourceEntry(key, getChannelServiceLabel(channel), channel, false) :
    { custom: false, key, label: "", listTag: CHANNEL_WEBSITE_TAG, tag: CHANNEL_WEBSITE_TAG }): SourceFacts {

  const url = channel?.url;

  if(!url) {

    return { domain: "", entry, hostname: "", subject: null, url: "" };
  }

  return { domain: extractDomain(url), entry, hostname: URL.parse(url)?.hostname ?? "", subject: resolveSignInSubject(url), url };
}

/**
 * Files the facts of each source a group lists under its key, each holding the very entry the group lists, so the group and the table hold the one entry object.
 * The entry was built from the channel the group lists, and the address and its facts are read off the channel the key resolves to, as for a key no group lists,
 * because a group can list a :predefined key whose catalog entry is a variant, which the key resolves to no channel for.
 * @param sources - The entries the group lists.
 */
function fileSourceFacts(sources: readonly SourceEntry[]): void {

  for(const source of sources) {

    sourceFacts.set(source.key, deriveSourceFacts(source.key, resolveLookupChannel(source.key), source));
  }
}

/**
 * Gets what the channel list knows of a source, its address among it: the facts the last build of the service groups filed under its key, or, for a key the
 * table lacks, the facts derived for the channel the key resolves to, which nothing keeps, so a key a request names adds no state. The table holds every entry a
 * group lists and every other key of the resolved map, so the keys it lacks are those read before the first build, a :predefined key no group lists and a key
 * that resolves to no channel. A tune's attempt files its results under the facts it reads off the channel it took as its stream was set up rather than here,
 * because it tunes that channel's address whatever an edit since has written, while its record's icon, a display, reads the facts by key here as every display
 * does.
 * @param key - The source's key: a canonical key, a variant key or a :predefined key.
 * @returns The source's facts.
 */
export function getSourceFacts(key: string): SourceFacts {

  return sourceFacts.get(key) ?? deriveSourceFacts(key, resolveLookupChannel(key));
}

/**
 * Reports whether a user override sits on a service its channel already reaches: an entry shares its URL's domain and reads the same service. A profile a user mapped to
 * a service of its own sets the override apart from an entry on the same domain, so it is a custom source beside them whatever domain its URL is on.
 * @param override - The override's profile and URL.
 * @param entries - The channel's catalog entry and its variants.
 * @returns True when the override reads as one of those entries' service.
 */
function isOnEntryService(override: Pick<Channel, "profile" | "url">, entries: readonly Pick<Channel, "profile" | "url">[]): boolean {

  const domain = extractDomain(override.url);

  return entries.some((entry) => (extractDomain(entry.url) === domain) && isSameService(override, entry));
}

/**
 * Reports whether a binding written on a catalog channel's own entry would read as its custom source, the same test buildServiceGroups makes when it reads an override: a
 * binding on a service the channel's catalog entry or a variant already reaches reads as that service. A channel the catalog does not hold has no original for a custom
 * source to sit beside, so it answers false.
 * @param canonicalKey - The canonical channel key.
 * @param binding - The binding's profile and URL.
 * @returns True when the binding would make a custom source.
 */
export function wouldBeCustomSource(canonicalKey: string, binding: Pick<Channel, "profile" | "url">): boolean {

  const predefined = ownEntry(PREDEFINED_CHANNELS, canonicalKey);

  return Boolean(predefined) && !isOnEntryService(binding, [ ...(predefined ? [predefined] : []),
    ...Object.values(channelsRef).filter((channel) => channel.canonicalKey === canonicalKey) ]);
}

/**
 * Composes a channel's sources from its merged entry and its variants' merged entries, the one statement of what a channel's list holds, which every service-group
 * build and every write of the channels file read. It reads the catalog and the profile and domain lookups the labels and tags call, logs nothing and writes no
 * module state, so a write composes a channel from its own draft as the build composes it from the merged map.
 *
 * A user override of a predefined channel (same key, different object reference) splits by whether it sits on a service the catalog entry or a variant already
 * reaches. In Scenario A the user customized properties (station ID, tags, etc.) but the binding still reads such a service, so the own entry keeps that service's
 * label, with a visual override indicator in the table. In Scenario B the user set a genuinely non-standard binding: the own entry is the custom source, labeled
 * "Custom (domain)", and the original follows under the :predefined key, a path back to the original service without reverting the user's other customizations.
 * The variants follow by key, a user-keyed copy of an entry the channel holds left out, because two sources tuning exactly the same thing would only repeat a
 * failed tune. Every catalog variant's tuning is held before the walk, so a copy adds no source whichever key sorts first, and a catalog variant always adds its
 * entry.
 * @param canonicalKey - The channel's key.
 * @param canonical - The channel's merged entry, the catalog's own object when no stored entry stands, or undefined when the map lacks the channel.
 * @param variants - Each key naming the channel as its canonicalKey with its merged entry, before the fold the composition makes.
 * @returns The channel's sources in group order, or the unlabeled entry a list holds for a key that resolves to no channel.
 */
export function composeChannelSources(canonicalKey: string, canonical: ResolvedChannel | undefined, variants: readonly (readonly [string, ResolvedChannel])[]):
SourceEntry[] {

  if(!canonical) {

    return [{ custom: false, key: canonicalKey, label: "", listTag: CHANNEL_WEBSITE_TAG, tag: CHANNEL_WEBSITE_TAG }];
  }

  const sorted = variants.toSorted(([a], [b]) => ((a < b) ? -1 : ((a > b) ? 1 : 0)));
  const predefined = isUserOverride(canonicalKey, canonical) ? PREDEFINED_CHANNELS[canonicalKey] : undefined;
  const tunings = new Set([tuningOf(canonical)]);
  const sources: SourceEntry[] = [];

  if(predefined && !isOnEntryService(canonical, [ predefined, ...sorted.map(([ , variant ]) => variant) ])) {

    sources.push(sourceEntry(canonicalKey, "Custom (" + extractDomain(canonical.url) + ")", canonical, true),
      sourceEntry(canonicalKey + PREDEFINED_SUFFIX, predefined.service ?? getServiceDisplayName(predefined.url), predefined, false));
    tunings.add(tuningOf(predefined));
  } else {

    sources.push(sourceEntry(canonicalKey, getChannelServiceLabel(canonical), canonical, false));
  }

  for(const [ key, variant ] of sorted) {

    if(Object.hasOwn(PREDEFINED_CHANNELS, key)) {

      tunings.add(tuningOf(variant));
    }
  }

  for(const [ key, variant ] of sorted) {

    if(!Object.hasOwn(PREDEFINED_CHANNELS, key) && tunings.has(tuningOf(variant))) {

      continue;
    }

    tunings.add(tuningOf(variant));
    sources.push(sourceEntry(key, getChannelServiceLabel(variant), variant, false));
  }

  return sources;
}

/**
 * Builds service groups by scanning all channels and grouping by canonicalKey. The flattener sets canonicalKey on predefined variants, the browse modal sets it
 * on user variants, and the schema-version migration stamps it on entries that lack it. One field, one mechanism, one pass. Each group lists what
 * composeChannelSources composes for its channel. A channel with variants gets a group, and so does a user override of a single-service predefined channel whose
 * binding makes a custom source, which the user ranks against the original. A property override on the channel's own service gets none, a single source with the
 * table's modified-dot indicator, and its one source is its facts' entry, as for any channel with no group.
 *
 * The source facts table is built here with the groups: each entry a group lists is the entry of the facts filed under its key, and every other key of the map gets
 * facts of its own under its channel's service label, so every source the channel list holds reads its tag, list tag, label, address, domain, hostname and
 * subject from the table between one build and the next.
 *
 * After grouping, every stored source choice is read against the rebuilt variant structure: a name the channel's group no longer holds is pruned, and an entry whose
 * channel is gone or that holds nothing is dropped, so read-side resolvers stay pure. A write of the channels file keeps the names of each channel it moves in step with
 * the sources the write leaves (`src/config/channels/store/loadedChannels.ts § writeChannels`), so this prune takes only a name no such write moved: one a file held as
 * it was loaded, or one a profile write's change to an override's service left.
 * @param channels - The merged channel map (predefined + user channels).
 * @returns Canonical keys whose choices were pruned or dropped, which the boot persists. Empty array if every choice is current.
 */
export function buildServiceGroups(channels: Record<string, ResolvedChannel>): string[] {

  channelsRef = channels;
  serviceGroups.clear();
  sourceFacts.clear();

  // Pass 1: Collect each variant with its merged entry, grouped by its canonical key. Entries without canonicalKey are canonicals or standalone channels.
  const variantsByCanonical = new Map<string, [string, ResolvedChannel][]>();

  for(const [ key, channel ] of Object.entries(channels)) {

    if(!channel.canonicalKey) {

      continue;
    }

    const existing = variantsByCanonical.get(channel.canonicalKey);

    if(existing) {

      existing.push([ key, channel ]);
    } else {

      variantsByCanonical.set(channel.canonicalKey, [[ key, channel ]]);
    }
  }

  // Pass 2: Build groups from the collected variants.
  for(const [ canonicalKey, variantEntries ] of variantsByCanonical) {

    // canonicalKey is a stored field, so the lookup takes only an own entry of the map.
    const canonical = ownEntry(channels, canonicalKey);

    if(!canonical) {

      continue;
    }

    const variants = composeChannelSources(canonicalKey, canonical, variantEntries);
    const group: ServiceGroup = { canonicalKey, variants };

    fileSourceFacts(variants);

    // Map canonical and all variant keys to this group for easy lookup, a copy the composition folds among them, so its key still resolves to the group.
    serviceGroups.set(canonicalKey, group);

    for(const [variantKey] of variantEntries) {

      serviceGroups.set(variantKey, group);
    }

    LOG.debug("config:general", "Service group '%s': variants=%s.", canonicalKey, variants.map((v) => v.key).join(", "));
  }

  // Pass 3: Create groups for user overrides of single-service predefined channels. Only Scenario B (genuinely custom binding) gets a service group - the channel
  // holds two sources, the custom URL and the predefined service, for the user to rank. Scenario A (property override on the channel's own service) composes one
  // source and skips group creation entirely; the modified-dot indicator in the table renderer signals the override.
  for(const [ key, channel ] of Object.entries(channels)) {

    if(serviceGroups.has(key) || !isUserOverride(key, channel)) {

      continue;
    }

    const variants = composeChannelSources(key, channel, []);

    if(!variants.some((source) => source.custom)) {

      continue;
    }

    fileSourceFacts(variants);
    serviceGroups.set(key, { canonicalKey: key, variants });
    LOG.debug("config:general", "Service group '%s' (override): variants=%s.", key, variants.map((v) => v.key).join(", "));
  }

  // Every key of the map no group lists an entry under gets facts of its own, labeled as its channel's service: a channel with no group, a user-keyed copy a group
  // folds and a variant whose canonical the map lacks.
  for(const [ key, channel ] of Object.entries(channels)) {

    if(!sourceFacts.has(key)) {

      sourceFacts.set(key, deriveSourceFacts(key, channel));
    }
  }

  // Build the domain-to-predefined-channel reverse index. This enables the manual add form to show an inline hint when the entered URL matches a predefined
  // channel. Scans only canonical entries in PREDEFINED_CHANNELS: each service variant maps the same channel onto a different service's domain, so including
  // them would flood a shared-service domain (e.g., hulu.com) with many unrelated channels instead of the single, meaningful hint the index is meant to give.
  predefinedByDomain.clear();

  for(const [ key, channel ] of Object.entries(PREDEFINED_CHANNELS)) {

    if(channel.canonicalKey !== undefined) {

      continue;
    }

    const domain = extractDomain(channel.url);
    const group = serviceGroups.get(key);
    const entry = { canonicalKey: key, name: channel.name ?? key, serviceCount: group?.variants.length ?? 1 };
    const existing = predefinedByDomain.get(domain);

    if(existing) {

      existing.push(entry);
    } else {

      predefinedByDomain.set(domain, [entry]);
    }
  }

  // Read the stored choices against the rebuilt groups, in the cache. The boot persists the keys this cleans.
  const staleKeys: string[] = [];

  for(const [ canonicalKey, choice ] of channelSources) {

    // A choice whose channel is gone drops whatever it holds, because no channel is left for any of it to apply to.
    const pruned = ownEntry(channels, canonicalKey) ? pruneChoice(choice, new Set(listChannelSources(canonicalKey).map((source) => source.key))) : null;

    if(!pruned) {

      channelSources.delete(canonicalKey);
      staleKeys.push(canonicalKey);
    } else if(pruned !== choice) {

      channelSources.set(canonicalKey, pruned);
      staleKeys.push(canonicalKey);
    }
  }

  if(staleKeys.length > 0) {

    LOG.warn("Dropped the channel source choices that name sources their channels no longer hold: %s.", staleKeys.join(", "));
  }

  return staleKeys;
}

/**
 * Reads the source keys a choice names, each key mapChoiceSources reads. Each prune of a choice reads its names here, so a field that names sources is pruned
 * wherever a choice is.
 * @param choice - The stored choice.
 * @returns The source keys the choice names.
 */
export function choiceNames(choice: Readonly<ChannelSourceChoice>): Set<string> {

  const names = new Set<string>();

  mapChoiceSources(choice, (sourceKey) => {

    names.add(sourceKey);

    return sourceKey;
  });

  return names;
}

/**
 * Rebuilds a choice through a mapping of the source keys it names. This is the one statement of which fields of a choice name sources: the sources it puts
 * first, the ones it switches off and every source it holds an anchor for, so a prune, a write's carry of a channel's names to the sources the write leaves, a
 * file's read and a reset's snapshot each carry every such field by rebuilding through here. A key the mapping answers undefined for leaves the choice, a field
 * left empty leaves with it, and the automatic-ranking choice, which names no source, stands.
 * @param choice - The stored choice.
 * @param mapKey - The key a source key becomes, or undefined to take it out. Each key stands by default.
 * @returns The rebuilt choice, or null when it is left holding nothing.
 */
export function mapChoiceSources(choice: Readonly<ChannelSourceChoice>, mapKey: (sourceKey: string) => string | undefined = (sourceKey) => sourceKey):
Nullable<ChannelSourceChoice> {

  const mapKeys = (sourceKeys: readonly string[] = []): string[] => sourceKeys.flatMap((sourceKey) => mapKey(sourceKey) ?? []);
  const anchors = Object.entries(choice.anchors ?? {}).flatMap(([ sourceKey, anchored ]) => mapKeys([sourceKey]).map((mapped) => [ mapped, anchored ] as const));
  const first = mapKeys(choice.first);
  const off = mapKeys(choice.off);

  if(!anchors.length && !first.length && !off.length && (choice.automaticRanking === undefined)) {

    return null;
  }

  return {

    ...(anchors.length ? { anchors: Object.fromEntries(anchors) } : {}),
    ...((choice.automaticRanking === undefined) ? {} : { automaticRanking: choice.automaticRanking }),
    ...(first.length ? { first } : {}),
    ...(off.length ? { off } : {})
  };
}

/**
 * Reads the part of a choice a reset clears and an Undo restores: every field that names sources, each holding a name, as mapChoiceSources rebuilds them. The
 * automatic-ranking choice names no source, so it stays out of the part, and a reset leaves it standing.
 * @param choice - The stored choice.
 * @returns The fields of the choice that name sources.
 */
export function choiceSources(choice: Readonly<ChannelSourceChoice>): Omit<ChannelSourceChoice, "automaticRanking"> {

  const rebuilt: ChannelSourceChoice = mapChoiceSources(choice) ?? {};
  const { automaticRanking: _automaticRanking, ...sources } = rebuilt;

  return sources;
}

/**
 * Reports whether a stored choice and another hold the same thing: the same sources first in the same order, the same sources switched off, the same anchors and
 * the same automatic-ranking choice. Each side is read as mapChoiceSources rebuilds it, so a field left empty reads as an absent one and every field the rebuild
 * carries is compared, the switched-off sources as a set, since their order means nothing. A save's no-change check reads this, so it names no field of its own.
 * @param a - A stored choice, undefined for a channel with none.
 * @param b - The choice to compare it with.
 * @returns True when each stores what the other does.
 */
export function isSameChoice(a: Readonly<ChannelSourceChoice> | undefined, b: Readonly<ChannelSourceChoice> | undefined): boolean {

  const settle = (choice: Readonly<ChannelSourceChoice> = {}): ChannelSourceChoice => {

    const rebuilt: ChannelSourceChoice = mapChoiceSources(choice) ?? {};

    return { ...rebuilt, ...(rebuilt.off ? { off: Array.from(new Set(rebuilt.off)).toSorted() } : {}) };
  };

  return isDeepStrictEqual(settle(a), settle(b));
}

/**
 * Prunes a choice to the sources held. A list or an anchor record left empty goes, and a choice left holding nothing answers null.
 * @param choice - The choice to prune.
 * @param held - The source keys it may name.
 * @returns The choice unchanged when it names only held sources, its pruned copy otherwise, or null when nothing is left.
 */
export function pruneChoice(choice: ChannelSourceChoice, held: ReadonlySet<string>): Nullable<ChannelSourceChoice> {

  const pruned = mapChoiceSources(choice, (sourceKey) => (held.has(sourceKey) ? sourceKey : undefined));

  return ((pruned !== null) && choiceNames(choice).isSubsetOf(held)) ? choice : pruned;
}

/**
 * Reports whether a channel's sources hold its custom source, which always takes the channel's own key.
 * @param sources - The channel's sources.
 * @param canonicalKey - The canonical channel key.
 * @returns True when the channel's own key is its custom source.
 */
export function holdsCustomSource(sources: readonly SourceEntry[], canonicalKey: string): boolean {

  return sources.some((source) => source.custom && (source.key === canonicalKey));
}

/**
 * Reports whether one reading of a channel's sources names them as another does: the same keys, each read as custom or not alike. A switch name a choice holds
 * then means the same source in each reading, so a write leaving a channel's naming as it found it moves no name.
 * @param a - One reading of the sources.
 * @param b - The reading to compare it with.
 * @returns True when each reading names the sources the other does.
 */
export function isSameNaming(a: readonly SourceEntry[], b: readonly SourceEntry[]): boolean {

  const custom = new Map(a.map((source) => [ source.key, source.custom ]));

  return (custom.size === b.length) && b.every((source) => custom.get(source.key) === source.custom);
}

/**
 * Reads how the names a choice holds in the naming of a channel's sources as a write found them carry to the naming of the sources the write leaves. A name the
 * found sources lack goes, since no source a person switched stands behind it. The custom source always takes the channel's own key, so a custom source that ends
 * takes its names with it and gives the key to the original, whose `<key>:predefined` names take the key, and a custom source that begins gives the key's names to
 * the original under `<key>:predefined`. A name the sources left lack goes last.
 * @param canonicalKey - The canonical channel key.
 * @param found - The channel's sources as the write found them.
 * @param now - The channel's sources as the write leaves them.
 * @returns The name each found name becomes, or undefined for one that goes, the function a choice's rebuild through mapChoiceSources takes.
 */
export function readNameCarry(canonicalKey: string, found: readonly SourceEntry[], now: readonly SourceEntry[]): (sourceKey: string) => string | undefined {

  const foundKeys = new Set(found.map((source) => source.key));
  const nowKeys = new Set(now.map((source) => source.key));
  const original = canonicalKey + PREDEFINED_SUFFIX;
  const customFound = holdsCustomSource(found, canonicalKey);
  const customNow = holdsCustomSource(now, canonicalKey);

  // A found name in the naming the write leaves: once the custom source ends its names go and the original's take the key, once one begins the key's names take the
  // suffix, and every other name stands.
  const carry = (sourceKey: string): string | undefined => {

    if(customFound && !customNow) {

      return (sourceKey === canonicalKey) ? undefined : ((sourceKey === original) ? canonicalKey : sourceKey);
    }

    return (!customFound && customNow && (sourceKey === canonicalKey)) ? original : sourceKey;
  };

  return (sourceKey: string): string | undefined => {

    const carried = foundKeys.has(sourceKey) ? carry(sourceKey) : undefined;

    return ((carried !== undefined) && nowKeys.has(carried)) ? carried : undefined;
  };
}

// Module-load side effect: a profile or domain write moves the tags and labels the groups and the source facts table hold, so the rebuild reads the last merged map.
// Only an override whose service the write moves can change a group's keys. No write of the channels file moved that channel, so a name the change prunes leaves the
// cache at once and the file at the next boot, as every name no such write moved does.
subscribeToProfileWrites(() => {

  buildServiceGroups(channelsRef);
});

// Summary of a predefined channel for the domain-to-channel reverse index. Used by the inline hint in the manual add form and by the embedded client-side data.
interface PredefinedChannelSummary {

  canonicalKey: string;
  name: string;
  serviceCount: number;
}

// Reverse index mapping concise domains to predefined channel summaries. Built by buildServiceGroups() and queried by findPredefinedByDomain() and
// getPredefinedDomainMap().
const predefinedByDomain = new Map<string, PredefinedChannelSummary[]>();

/**
 * Returns predefined channels whose canonical URL domain matches the given URL's domain. Used by the manual add form to show an inline hint when the user
 * enters a URL that has predefined channels available. Returns an empty array when no predefined channels match.
 * @param url - The URL to match against predefined channel domains.
 * @returns Array of matching predefined channel summaries with canonical key, display name, and available service count.
 */
export function findPredefinedByDomain(url: string): PredefinedChannelSummary[] {

  try {

    const domain = extractDomain(url);

    return predefinedByDomain.get(domain) ?? [];
  } catch {

    return [];
  }
}

/**
 * Returns the full domain-to-predefined-channel index for client-side embedding. Used by the channels panel to embed predefined match data so the manual add
 * form can show inline hints without a server round-trip. The returned object is keyed by concise domain with arrays of channel summaries as values.
 * @returns Record mapping domains to predefined channel summaries.
 */
export function getPredefinedDomainMap(): Record<string, PredefinedChannelSummary[]> {

  return Object.fromEntries(predefinedByDomain);
}

/**
 * Reads one field of the builtin DOMAIN_CONFIG entry for a URL: the full hostname's entry first, for subdomain-specific entries like tv.youtube.com, then the concise
 * domain's (e.g., disneyplus.com) when the full hostname's entry is absent or does not set the field. User domain mappings are never read. An invalid URL reads as
 * absent.
 * @param url - The URL whose domain entry to read.
 * @param field - The field to read.
 * @returns The field's value, or undefined when neither entry sets it.
 */
function readBuiltinDomainField<K extends keyof BuiltinDomainConfig>(url: string, field: K): BuiltinDomainConfig[K] | undefined {

  try {

    return ownEntry(DOMAIN_CONFIG, new URL(url).hostname)?.[field] ?? ownEntry(DOMAIN_CONFIG, extractDomain(url))?.[field];
  } catch {

    return undefined;
  }
}

/**
 * Resolves a URL to a friendly service display name. Checks builtin DOMAIN_CONFIG first for a stable, well-known service name, then falls back to
 * getDomainConfig() which includes user domain mappings. This ordering prevents user domain overrides from corrupting display labels for predefined channel
 * variants - a user mapping a builtin domain to a custom profile should not rename every channel source on that domain.
 * @param url - The URL to resolve a service display name for.
 * @returns The service display name, or the concise domain if no service name is configured.
 */
export function getServiceDisplayName(url: string): string {

  // Prefer builtin DOMAIN_CONFIG service names for stable display.
  const builtin = readBuiltinDomainField(url, "service");

  if(builtin) {

    return builtin;
  }

  // For domains not in DOMAIN_CONFIG, fall back to getDomainConfig() which includes user domain mappings.
  const config = getDomainConfig(url);

  return config?.service ?? extractDomain(url);
}

/**
 * A site's declared profile selection screen, paired with the service name its log lines and warnings call the site by.
 */
export interface DeclaredProfilePicker {

  // The service's display name, as getServiceDisplayName answers it for the URL the screen was declared for.
  readonly label: string;

  // The screen the site declares.
  readonly picker: ProfilePicker;
}

/**
 * Answers the profile selection screen a URL's site declares, for the profile picker pass in browser/page/profilePicker.ts, or null for a site that declares none. Only
 * the builtin DOMAIN_CONFIG is read, because a screen names selectors on a site's own markup, which user domain mappings do not carry.
 * @param url - The URL whose site to read.
 * @returns The declared screen with the service's display name, or null.
 */
export function getProfilePicker(url: string): Nullable<DeclaredProfilePicker> {

  const picker = readBuiltinDomainField(url, "profilePicker");

  return picker ? { label: getServiceDisplayName(url), picker } : null;
}

/**
 * Answers the pages a URL's site declares as asking a person for something besides a login, for the blocked-page classifier in browser/signIn/blockedPage.ts, which reads
 * them beside the sign-in's wall. Only the builtin DOMAIN_CONFIG is read, because an ask page is a fact about a site's own pages, which user domain mappings do not
 * carry.
 * @param url - The URL whose site to read.
 * @returns The site's declared ask pages, empty for a site that declares none.
 */
export function getSiteAskPages(url: string): readonly AskPage[] {

  return readBuiltinDomainField(url, "askPages") ?? [];
}

/**
 * Resolves service identity (tag and display name) for a user-defined profile by scanning its domain mappings. Returns the first matching domain config's
 * serviceTag and service name. This is the single source of truth for "profile key -> service identity" resolution, used by both tag and label lookups to avoid
 * duplicating the domain scan logic.
 * @param profileKey - The user profile key to resolve.
 * @returns The service identity from the profile's domain mappings, or undefined if no matching domain mapping exists.
 */
function resolveUserProfileService(profileKey: string): { service?: string; serviceTag?: string } | undefined {

  const userDomains = getUserDomains();

  for(const config of Object.values(userDomains)) {

    if(config.profile === profileKey) {

      return { service: config.service, serviceTag: config.serviceTag };
    }
  }

  return undefined;
}

/**
 * Resolves the service display label for a channel. Checks in order: explicit `service` field on the channel, the channel's explicit profile resolved via
 * user domain mappings, then URL-based builtin display name. This ensures channels assigned to user-defined profiles show the profile's service name rather
 * than the builtin name for the URL domain.
 * @param channel - The channel's service field, profile and URL.
 * @returns The service display label.
 */
export function getChannelServiceLabel(channel: Pick<ResolvedChannel, "profile" | "service" | "url">): string {

  if(channel.service) {

    return channel.service;
  }

  // If the channel specifies a user-defined profile, use that profile's service name from domain mappings.
  if(channel.profile) {

    const profileService = resolveUserProfileService(channel.profile);

    if(profileService?.service) {

      return profileService.service;
    }
  }

  return getServiceDisplayName(channel.url);
}

/**
 * Gets the service group for a channel key. Works with both canonical and variant keys.
 * @param key - Any channel key in the group.
 * @returns The service group if the channel is part of a multi-service group, undefined otherwise.
 */
export function getServiceGroup(key: string): ServiceGroup | undefined {

  return serviceGroups.get(key);
}

/**
 * Checks if a channel key is a non-canonical service variant. Used to filter variants from channel listings.
 * @param key - The channel key to check.
 * @returns True if the key is a variant (not canonical) in a service group.
 */
export function isServiceVariant(key: string): boolean {

  const group = serviceGroups.get(key);

  return (group !== undefined) && (group.canonicalKey !== key);
}

/**
 * Gets the canonical key for any channel key. For variant keys, returns the canonical key. For non-grouped or canonical keys, returns the input unchanged.
 * Handles the PREDEFINED_SUFFIX used when a user has overridden a predefined channel.
 * @param key - Any channel key.
 * @returns The canonical key for the channel's service group, or the input key if not part of a group.
 */
export function getCanonicalKey(key: string): string {

  const baseKey = stripPredefinedSuffix(key);
  const group = serviceGroups.get(baseKey);

  return group?.canonicalKey ?? baseKey;
}

/**
 * Hydrates the in-memory choices cache from a serialized record. Called by mutateChannels' post-write hook (with the freshly-written disk state) and by
 * initializeUserChannels at startup. Never called by route code directly - a mutation goes through mutateChannels.
 * @param sources - Source choices keyed by canonical channel key.
 */
export function setChannelSources(sources: Record<string, ChannelSourceChoice>): void {

  channelSources = new Map(Object.entries(sources));
}

/**
 * Gets every channel's source choice from the in-memory cache. The cache is hydrated from the written data on every successful mutate, and each write keeps the
 * names of every channel it moves in step in the file, so buildServiceGroups prunes in the cache ahead of the file only a name no such write moved. Startup
 * persists that cleanup.
 * @returns Copy of the choices object.
 */
export function getChannelSources(): Record<string, ChannelSourceChoice> {

  return Object.fromEntries(channelSources);
}

/**
 * Gets a channel's stored source choice from the cache, the one read a table row takes, so a row copies no record.
 * @param canonicalKey - The canonical channel key.
 * @returns The cached choice itself, or undefined when the channel holds none.
 */
export function getChannelSource(canonicalKey: string): Readonly<ChannelSourceChoice> | undefined {

  return channelSources.get(canonicalKey);
}

/**
 * Reports whether a choice holds an order of the channel's own: a `first` or an `off` with a name in it, or an anchor that differs from its source's service's
 * anchor on the Services tab. Every reader of an own order takes this test, because a stored empty list, a lone automatic-ranking choice and an anchor equal to its
 * service's leave the channel following the list. A stored anchor reads against its service's at each call, so a channel whose anchors all come to equal their
 * services' follows the list again with no write.
 * @param choice - The stored choice, undefined for a channel with none.
 * @returns True when the choice names a source the list would place otherwise.
 */
export function hasOwnOrder(choice: Readonly<ChannelSourceChoice> | undefined): boolean {

  return ((choice?.first?.length ?? 0) > 0) || ((choice?.off?.length ?? 0) > 0) ||
    Object.entries(choice?.anchors ?? {}).some(([ sourceKey, anchored ]) => anchored !== isServiceAnchored(getSourceListTag(sourceKey)));
}

/**
 * Reads whether a source is anchored for a channel: the channel's own anchor where it holds one, and its service's anchor on the Services tab otherwise, a saved
 * custom source's among them. A custom source not yet saved has no service to follow and no entry to hold an anchor, so it reads released.
 * @param canonicalKey - The canonical channel key.
 * @param sourceKey - The source's key.
 * @returns True when the source keeps the place the channel's order gives it under automatic ranking.
 */
export function isSourceAnchored(canonicalKey: string, sourceKey: string): boolean {

  return (sourceKey !== CUSTOM_SOURCE_TOKEN) && readAnchor(channelSources.get(canonicalKey)?.anchors, sourceKey, getSourceListTag(sourceKey));
}

/**
 * Reads a source's anchor from its channel's anchors and the tag the list ranks it under, which its caller has read: the channel's own entry, read as an own entry
 * because a source key is user data, and its service's anchor otherwise.
 * @param anchors - The channel's anchors, as a choice holds them.
 * @param sourceKey - The source's key.
 * @param listTag - The tag the list ranks the source under.
 * @returns True when the source keeps the place the channel's order gives it under automatic ranking.
 */
export function readAnchor(anchors: Readonly<Record<string, boolean>> | undefined, sourceKey: string, listTag: string): boolean {

  return (anchors ? ownEntry(anchors, sourceKey) : undefined) ?? isServiceAnchored(listTag);
}

/**
 * Counts the channels holding an order of their own.
 * @returns The number of stored choices that name a source.
 */
export function countOwnOrders(): number {

  return Array.from(channelSources.values()).filter((choice) => hasOwnOrder(choice)).length;
}

/**
 * Lists a channel's sources, the one reading every caller takes, a surface naming them and this module's own readers alike: its group's entries in group order,
 * or the one entry a channel with no group is, its facts' entry, which carries its service label.
 * @param canonicalKey - The canonical channel key.
 * @returns The sources.
 */
export function listChannelSources(canonicalKey: string): readonly SourceEntry[] {

  return serviceGroups.get(canonicalKey)?.variants ?? [getSourceFacts(canonicalKey).entry];
}

/**
 * Gets the label a source is named by on every surface: the one its channel's list gives that key, so the Sources cell, the examples, the Streaming line and the sign-in
 * guidance name a source alike. A key that resolves to no channel lists an entry with no label, which reads as none.
 * @param sourceKey - The source's key: a canonical key, a variant key or a :predefined key.
 * @returns The source's label, or null when its channel lists no source under that key.
 */
export function getSourceLabel(sourceKey: string): Nullable<string> {

  return listChannelSources(getCanonicalKey(sourceKey)).find(({ key, label }) => (key === sourceKey) && (label !== ""))?.label ?? null;
}

// A source's place in the rank: a custom source ahead of everything, then the list's position, which a list leaving out Channel Website reads as first.
function sourceRank(source: SourceEntry): number {

  return source.custom ? -2 : serviceOrder.indexOf(source.listTag);
}

/**
 * Ranks the entries the list holds: the named ones lead in the order they are named, then a custom source, then the rest by the list's position in a stable sort. The
 * rank reads the list on each call and holds no state, so a boundary moves only what it reads. A list not chosen yet holds no tag, so every other source ties and the
 * group's own order stands, canonical first, which is how such an install tunes with no branch for it. A chosen list that leaves out Channel Website ranks it first,
 * since the list cannot unlist it. A write ranks the entries it is about to leave through this as well, so what it stores reads the same order back.
 * @param sources - The channel's entries in group order.
 * @param first - The keys the channel names first.
 * @returns The entries the list holds, ranked.
 */
export function rankListedSources(sources: readonly SourceEntry[], first: readonly string[] | undefined): SourceEntry[] {

  const listed = new Map(sources.filter((source) => isServiceTagEnabled(source.listTag)).map((source) => [ source.key, source ]));
  const named: SourceEntry[] = [];

  for(const key of new Set(first)) {

    const source = listed.get(key);

    if(source) {

      named.push(source);
      listed.delete(key);
    }
  }

  return [ ...named, ...Array.from(listed.values()).toSorted((a, b) => sourceRank(a) - sourceRank(b)) ];
}

// The sources the list holds for a channel, ranked, the ones switched off held in the place they would take.
function orderSources(canonicalKey: string, choice: Readonly<ChannelSourceChoice> | undefined = channelSources.get(canonicalKey)): SourceEntry[] {

  return rankListedSources(listChannelSources(canonicalKey), choice?.first);
}

/**
 * Reads which of a channel's sources are on, the one statement of eligible, what a tune may try: the sources the list holds, ranked by the choice's first, less
 * each one the choice switches off. A tune's walk reads it over the channel list's sources and the stored choice, and a write reads it over the sources it found
 * and leaves, each with the choice it found or leaves.
 * @param sources - The channel's sources in group order.
 * @param choice - The channel's choice, undefined for a channel with none.
 * @returns The sources that are on, in rank.
 */
export function readEligibleSources(sources: readonly SourceEntry[], choice: Readonly<ChannelSourceChoice> | undefined): SourceEntry[] {

  const off = new Set(choice?.off);

  return rankListedSources(sources, choice?.first).filter((source) => !off.has(source.key));
}

// The keys of a channel's eligible sources, in rank.
function rankSources(canonicalKey: string): readonly string[] {

  return readEligibleSources(listChannelSources(canonicalKey), channelSources.get(canonicalKey)).map((source) => source.key);
}

/**
 * Gets a channel's sources as its own order shows them: every source the list holds, ranked, each switched-off one in its place.
 * @param canonicalKey - The canonical channel key.
 * @returns The rows in order, each with its switch read.
 */
export function getSourceRows(canonicalKey: string): readonly SourceRow[] {

  const off = new Set(channelSources.get(canonicalKey)?.off);

  return orderSources(canonicalKey).map((source) => ({ ...source, off: off.has(source.key) }));
}

/**
 * Gets the rows a channel with no order of its own would show: what a reset of its order leaves, every source on.
 * @param canonicalKey - The canonical channel key.
 * @returns The rows in the list's order, every switch on.
 */
export function getDefaultSourceRows(canonicalKey: string): readonly SourceRow[] {

  return orderSources(canonicalKey, {}).map((source) => ({ ...source, off: false }));
}

/**
 * Gets the sources of a channel the list leaves out, in group order.
 * @param canonicalKey - The canonical channel key.
 * @returns The sources on services the list does not hold.
 */
export function getUnlistedSources(canonicalKey: string): readonly SourceEntry[] {

  return listChannelSources(canonicalKey).filter((source) => !isServiceTagEnabled(source.listTag));
}

/**
 * Why a tune tries a source after every other source: its service is at its stream limit, it failed for its own reason within RECENT_FAILURE_MS, or its domain
 * needs a login.
 */
export type DemotionReason = "atLimit" | "failedRecently" | "needsLogin";

/**
 * Reads whether a source is one no login is tracked for: a channel's custom source, or a channel the user added on Channel Website, each a URL the user typed. The
 * login panel reads such a source as untracked, and no login state of its sign-in subject demotes it, so the panel, the source's chip and the order agree.
 * @param sourceKey - The source's key.
 * @returns True when no login is tracked for the source.
 */
export function isUntrackedSource(sourceKey: string): boolean {

  const canonicalKey = getCanonicalKey(sourceKey);
  const source = listChannelSources(canonicalKey).find(({ key }) => (key === sourceKey));

  if(source?.custom) {

    return true;
  }

  return (sourceKey === canonicalKey) && !Object.hasOwn(PREDEFINED_CHANNELS, canonicalKey) && (source?.tag === CHANNEL_WEBSITE_TAG);
}

/**
 * Reads whether a tracked source's sign-in subject needs a login, the reason a tune tries the source last until the user logs in. Whether any subject needs a
 * login is read first, because almost none does and the tune walk and the table ask this of every source, so the common case resolves no subject. The source's
 * subject is read next, and the untracked test, which walks the channel's sources, last.
 * @param sourceKey - The source's key.
 * @returns True when the source's sign-in subject reads needs-login and a login is tracked for it.
 */
export function sourceNeedsLogin(sourceKey: string): boolean {

  if(!anySignInNeedsLogin()) {

    return false;
  }

  const subject = getSourceSignInSubject(sourceKey);

  return (subject !== null) && (getSignInState(subject)?.status === "needsLogin") && !isUntrackedSource(sourceKey);
}

/**
 * Reads a source's recent failure under the binding a tune of the source reads, so a failure the user's edit of the source answered reads as none.
 * @param sourceKey - The source's key.
 * @returns The phrase the failure reads, as in "did not find the channel", or null when the source has not failed recently.
 */
export function getRecentFailurePhrase(sourceKey: string): Nullable<string> {

  const channel = getResolvedChannel(sourceKey);

  return channel ? readSourceFailure(sourceKey, channel) : null;
}

/**
 * Reads whether a source's service is at its stream limit, and why, under the domain of the URL a tune of the source opens, which the registry counts a stream's
 * service by and the health bridge patches a row by.
 * @param sourceKey - The source's key.
 * @returns Why the service is at its limit, or null when it is not.
 */
export function getStreamLimitReading(sourceKey: string): Nullable<StreamLimitReading> {

  return readStreamLimit(getSourceDomain(sourceKey));
}

/**
 * Reads why a tune tries a source after every other source.
 * @param sourceKey - The source's key.
 * @returns Each reason that holds, empty when nothing holds the source back.
 */
export function getDemotionReasons(sourceKey: string): DemotionReason[] {

  const reasons: DemotionReason[] = [];

  if(getStreamLimitReading(sourceKey) !== null) {

    reasons.push("atLimit");
  }

  if(getRecentFailurePhrase(sourceKey) !== null) {

    reasons.push("failedRecently");
  }

  if(sourceNeedsLogin(sourceKey)) {

    reasons.push("needsLogin");
  }

  return reasons;
}

/**
 * The sources a tune of a key may try, beside the head of the rank they come from, in rank order.
 */
export interface TuneCut {

  // The head of the channel's rank, or the key itself when the channel has no eligible source.
  readonly first: string;

  // The source keys a tune of the key may try, in rank order, empty when the channel has no eligible source.
  readonly sources: readonly string[];
}

/**
 * Reads the sources a tune of this key may try and the head of the rank they come from, ranking once: the effective order, cut to its head while no list is saved,
 * because no list means no fallback, and cut to its head for a variant key, because a URL naming a source tunes that source alone while it is eligible and the head of
 * the rank alone while it is not. This is the one statement of the cut. The walk orders these same sources, so a reader asking only which sources a tune may try
 * reads them here and reads no source's reasons.
 * @param key - The canonical channel key or a variant key.
 * @returns The head of the rank and the sources.
 */
export function readTuneCut(key: string): TuneCut {

  const order = getEffectiveOrder(key);

  return { first: order[0] ?? key, sources: ((serviceOrder.length === 0) || isServiceVariant(key)) ? order.slice(0, 1) : order };
}

/**
 * What a tune of a key walks, beside the head of the rank it walks from, read from the one rank.
 */
export interface TuneWalk {

  // The head of the channel's rank, which its Sources sort reads and its login icon reads unless the channel's record names a source the walk holds, or the key
  // itself when the channel has no eligible source. Automatic ranking orders the walk alone, so the head stays the source the user ranked first.
  readonly first: string;

  // Whether automatic ranking ordered the walk: the channel ranks, by its own choice or the Services tab's switch, and its walk holds more than one source to
  // order, which a list saved and a canonical key allow, whatever its anchors leave for the ranking to move.
  readonly ranked: boolean;

  // The source keys a tune of the key walks, in order, every source that probably cannot play after the rest, empty when the channel has no eligible
  // source.
  readonly walk: readonly string[];
}

/**
 * Reads the automatic-ranking choice in force for a channel: its own choice when it holds one, and the Services tab's switch when it follows it. readTuneWalk
 * reads the choice beside its rule that the ranking orders only a walk of more than one source, so a channel whose choice reads on still walks a lone source
 * unranked.
 * @param canonicalKey - The canonical channel key.
 * @returns True when the choice in force turns automatic ranking on.
 */
export function isAutomaticRanking(canonicalKey: string): boolean {

  return channelSources.get(canonicalKey)?.automaticRanking ?? CONFIG.channels.automaticRanking;
}

/**
 * The key a comparison between sources was decided by, in the order automatic ranking reads them: the health band, a service that holds one stream at a time,
 * native relay, delivered resolution, frame rate, native bitrate, a channel website, and the user's order last.
 */
export type RankKey = "band" | "bitrate" | "frameRate" | "oneStream" | "order" | "relay" | "resolution" | "website";

/**
 * What automatic ranking reads of one source, each fact read once per walk under the source's binding and domain, beside the source as its caller gave it, so the
 * ranked inputs are the walk's own items in their ranked order.
 */
export interface RankInputs extends RankSource {

  // The source's health band.
  readonly band: SourceBand;

  // How the source's last establishment delivered, or null when it has never established under its binding and domain.
  readonly delivery: Nullable<SourceDelivery>;

  // Whether the source's service declares that an account plays one stream at a time.
  readonly oneStream: boolean;

  // The channel and the source's domain its facts were read under, null for a source that resolves to no channel, so a reader that says more of the source
  // reads it as the ranking did.
  readonly read: Nullable<SourceRead>;

  // Whether the source is a channel website, which holds no stream limit.
  readonly website: boolean;
}

// Each band's place, the healthiest first.
const BAND_RANK: Readonly<Record<SourceBand, number>> = { failing: 2, healthy: 0, shaky: 1 };

/* A source's place at the relay key: a source that has never established first, so it is tried and learns how it delivers, then a native relay, then a
 * capture. An established source's mode is always known, so the key holds no unknown value.
 */
const relayRank = (delivery: Nullable<SourceDelivery>): number => (!delivery ? 0 : ((delivery.mode === "native") ? 1 : 2));

/* Compares a source with another at a quality key, the higher value first. A source that has never established ranks ahead of a known value, so it is tried and learns
 * its facts, and a known value ranks ahead of an established source's unknown one, so every source falls in one of these places in order and the comparison
 * stays a total order rather than tying an unknown with everything.
 */
const compareQuality = (a: Nullable<SourceDelivery>, b: Nullable<SourceDelivery>, read: (delivery: SourceDelivery) => Nullable<number>): number => {

  const valueA = a ? read(a) : null;
  const valueB = b ? read(b) : null;
  const placeOf = (delivery: Nullable<SourceDelivery>, value: Nullable<number>): number => (!delivery ? 0 : ((value !== null) ? 1 : 2));
  const place = placeOf(a, valueA) - placeOf(b, valueB);

  return ((place === 0) && (valueA !== null) && (valueB !== null)) ? (valueB - valueA) : place;
};

// Each key automatic ranking compares by, in its order, with the comparison that reads it: a negative answer ranks the first source above the second.
const RANK_KEYS: readonly (readonly [ RankKey, (a: RankInputs, b: RankInputs) => number ])[] = [

  [ "band", (a, b): number => BAND_RANK[a.band] - BAND_RANK[b.band] ],
  [ "oneStream", (a, b): number => Number(a.oneStream) - Number(b.oneStream) ],
  [ "relay", (a, b): number => relayRank(a.delivery) - relayRank(b.delivery) ],
  [ "resolution", (a, b): number => compareQuality(a.delivery, b.delivery, ({ size }) => (size ? pixelArea(size) : null)) ],
  [ "frameRate", (a, b): number => compareQuality(a.delivery, b.delivery, ({ frameRate }) => frameRate) ],
  [ "bitrate", (a, b): number => compareQuality(a.delivery, b.delivery, ({ bandwidth }) => bandwidth) ],
  [ "website", (a, b): number => Number(b.website) - Number(a.website) ],
  [ "order", (a, b): number => a.index - b.index ]
];

/**
 * Resolves what a source's health is read under: its channel as a tune of it resolves it, whose binding the health store composes, and its domain. A
 * source that resolves to no channel has no binding to read under, so it answers none.
 * @param sourceKey - The source's key.
 * @returns The channel and the source's domain, or null for a source that resolves to no channel.
 */
export function resolveSourceRead(sourceKey: string): Nullable<SourceRead> {

  const channel = getResolvedChannel(sourceKey);

  return channel ? { channel, domain: getSourceDomain(sourceKey) } : null;
}

/**
 * A source as automatic ranking takes it from its caller: its key, its place in the user's order and the tag the list ranks it under, which the caller reads once
 * because it also reads the source's anchor by that tag.
 */
export interface RankSource {

  // The source's place in the user's order.
  readonly index: number;

  // The tag the list ranks the source under.
  readonly listTag: string;

  // The source's key.
  readonly sourceKey: string;
}

/**
 * Reads what automatic ranking reads of one source, each fact once, under the binding and the source's domain a tune of it reads: its band from the health
 * store, whether its service declares one stream through the demotion memory's registered reader, its delivery from the health store, and whether its list tag
 * names a channel website. A source that resolves to no channel has no binding to read under, so it reads healthy and never established.
 * @param source - The source.
 * @returns The source's inputs.
 */
function readRankInputs({ index, listTag, sourceKey }: RankSource): RankInputs {

  const read = resolveSourceRead(sourceKey);

  return {

    band: read ? readSourceBand(sourceKey, read).band : "healthy",
    delivery: read ? readSourceDelivery(sourceKey, read) : null,
    index,
    listTag,

    // A source that resolves to no channel still reads its declared limit, through the domain its lookup resolves.
    oneStream: readDeclaredStreamLimit(read?.domain ?? getSourceDomain(sourceKey)) === 1,
    read,
    sourceKey,
    website: listTag === CHANNEL_WEBSITE_TAG
  };
}

/**
 * Reads what automatic ranking reads of each source and answers their inputs in the order the ranking puts them, the one sort of the ranking: the walk orders
 * the sources no anchor holds through it, and the editor reads its rows' tiers and moves from it, so the two read one order.
 * @param sources - The sources to rank, each with its place in the user's order.
 * @returns Each source's inputs, ranked.
 */
export function readRankedInputs(sources: readonly RankSource[]): RankInputs[] {

  return sources.map((source) => readRankInputs(source)).toSorted((a, b) => compareRankedSources(a, b).order);
}

/**
 * Compares a source with another key by key in the order automatic ranking reads them, answering the key that decided beside the comparison's sign, so a reader that says
 * why one source ranks above another names the key the ranking read. The user's order is the last key, so no pair of sources ties.
 * @param a - The first source's inputs.
 * @param b - The second source's inputs.
 * @returns The deciding key and the comparison, negative when the first source ranks above the second.
 */
export function compareRankedSources(a: RankInputs, b: RankInputs): { readonly key: RankKey; readonly order: number } {

  for(const [ key, compare ] of RANK_KEYS) {

    const order = compare(a, b);

    if(order !== 0) {

      return { key, order };
    }
  }

  return { key: "order", order: 0 };
}

// Whether a source probably cannot play, so its walk tries it after the rest: it holds a reason that demotes it.
const isSourceDemoted = (sourceKey: string): boolean => getDemotionReasons(sourceKey).length > 0;

/* Orders a ranked cut of more than one source as the walk tries it, through the walk's one ordering rule: each anchored source in its place, the rest ranked into
 * the places left, and every source that probably cannot play after the rest. The walk's items are the cut's entries, each holding its source's list tag, read
 * once for its anchor and its inputs alike, and with no anchor stored for the channel or on the Services tab no anchor is read at all, so such a walk reads what
 * the ranking alone reads.
 */
function rankCut(canonicalKey: string, sources: readonly string[]): string[] {

  const anchors = channelSources.get(canonicalKey)?.anchors;
  const anchoring = (anchors !== undefined) || isAnyServiceAnchored();
  const entries = sources.map((sourceKey, index) => ({ index, listTag: getSourceListTag(sourceKey), sourceKey }));
  const anchored = new Set(anchoring ? entries.filter(({ listTag, sourceKey }) => readAnchor(anchors, sourceKey, listTag)).map(({ sourceKey }) => sourceKey) : []);
  const walk = orderWalk<RankSource>(entries, { isDemoted: ({ sourceKey }) => isSourceDemoted(sourceKey),
    ranking: { isAnchored: ({ sourceKey }) => anchored.has(sourceKey), rank: readRankedInputs } });

  return walk.map(({ sourceKey }) => sourceKey);
}

/**
 * Reads what a tune of this key walks and the head of the rank it walks from. With automatic ranking on for the channel, each anchored source among those
 * readTuneCut answers keeps its place in the user's order, and the rest fill the places left in the order the ranking puts them: by health band, then with a
 * service known to hold one stream at a time below the rest, then by native relay, delivered resolution, frame rate and native bitrate, then a channel website
 * ahead of a service, then the user's order, each source's inputs read once. Every source that probably cannot play then moves after the rest, an anchored one
 * among them, each part keeping its order, so such a source is still tried when nothing else plays and takes its place again once its reason clears. Only a cut
 * of more than one source is ordered, so a channel with no list saved and a variant key, whose cuts hold one source, read no input, and a cut that leaves one
 * source or none to rank stays in the user's order with no input read. The head stays the user's, because a reason is transient and the ranking orders the
 * walk alone, so the login icon unless the channel's record names a source the walk holds, the Sources sort, fallback off, a profile override and the playlist's
 * service filter read the source the user ranked. This is the one read of what a tune walks, and a surface that reads a channel's walk and the head of its rank
 * takes them here, so the head is the one the walk came from. Nothing on the path logs, because it runs for every row and every tune.
 * @param key - The canonical channel key or a variant key.
 * @returns The head of the rank, whether the walk was ranked, and the walk.
 */
export function readTuneWalk(key: string): TuneWalk {

  const { first, sources } = readTuneCut(key);

  // A walk of one source is the same whatever holds that source back or ranks it, so it reads no reason and no input.
  if(sources.length < 2) {

    return { first, ranked: false, walk: sources };
  }

  const ranked = isAutomaticRanking(key);

  return { first, ranked, walk: ranked ? rankCut(key, sources) : orderWalk(sources, { isDemoted: isSourceDemoted, ranking: null }) };
}

/**
 * Gets the sources a tune of this key walks, in order, for every surface that names what follows the first source and reads no record: the walk readTuneWalk answers.
 * @param key - The canonical channel key or a variant key.
 * @returns The source keys in order, empty when the channel has no eligible source.
 */
export function getTuneWalk(key: string): readonly string[] {

  return readTuneWalk(key).walk;
}

/**
 * Reads whether a channel has a source a tune could try, and when it has none, why. A channel with a source off and the rest on unchecked services reads as sources off,
 * because a source the list holds is there for the user to switch back on.
 * @param canonicalKey - The canonical channel key.
 * @returns The channel's availability.
 */
export function getChannelAvailability(canonicalKey: string): ChannelAvailability {

  if(isChannelAvailableByService(canonicalKey)) {

    return "available";
  }

  return listChannelSources(canonicalKey).some((source) => isServiceTagEnabled(source.listTag)) ? "sourcesOff" : "unlisted";
}

/**
 * Computes the shortest `first` that reproduces an order: the longest tail of the order already in the default rank (the rank, then group order) stays unnamed, so a
 * service checked later or a list reordered later still moves through it. The answer reads the running list, and the sources are the caller's, so a write ranks what it
 * leaves.
 * @param order - The whole order asked for, every key one of the sources.
 * @param sources - The channel's entries in group order.
 * @returns The keys to name first.
 */
export function shortestFirst(order: readonly string[], sources: readonly SourceEntry[]): string[] {

  const positions = new Map(sources.map((source, index) => [ source.key, { index, rank: sourceRank(source) } ]));
  const placed = order.map((key) => positions.get(key));
  let tail = order.length - 1;

  while(tail > 0) {

    const left = placed[tail - 1];
    const right = placed[tail];

    if(!left || !right || (left.rank > right.rank) || ((left.rank === right.rank) && (left.index > right.index))) {

      break;
    }

    tail--;
  }

  return order.slice(0, Math.max(tail, 0));
}

/**
 * Gets a channel's rank: every eligible source of the channel, in the order the list and the channel's own order give them, read before any source that probably
 * cannot play moves to the end of the walk, which readTuneWalk applies. A variant key answers itself first when it is eligible, so a URL naming a source tunes that
 * source.
 * @param key - The canonical channel key or a variant key.
 * @returns The source keys in order, empty when the channel has no eligible source.
 */
export function getEffectiveOrder(key: string): readonly string[] {

  const group = serviceGroups.get(key);

  if(group && (group.canonicalKey !== key)) {

    const order = rankSources(group.canonicalKey);

    return order.includes(key) ? [ key, ...order.filter((source) => source !== key) ] : order;
  }

  return rankSources(key);
}

/**
 * Gets the head of a channel's rank, the source the user ranked first, which the playlist's service filter reads: the source a tune tries first unless that source
 * probably cannot play.
 * @param key - The canonical channel key or a variant key.
 * @returns The head of the effective order, or the key itself when the channel has no eligible source.
 */
export function getFirstSource(key: string): string {

  return getEffectiveOrder(key)[0] ?? key;
}

/**
 * Gets the tag the service list ranks a source under.
 * @param sourceKey - The source's key, from an effective order.
 * @returns The source's list tag, or its service tag for a key its channel's group does not list.
 */
export function getSourceListTag(sourceKey: string): string {

  const baseKey = stripPredefinedSuffix(sourceKey);

  return listChannelSources(baseKey).find((source) => source.key === sourceKey)?.listTag ?? getServiceTagForChannel(sourceKey);
}

/**
 * Reports whether a channel holds an entry on a service other than the given one, eligible or not, which decides whether removing the service leaves a user channel
 * anything to tune.
 * @param canonicalKey - The canonical channel key.
 * @param serviceTag - The service tag being removed.
 * @returns True when the channel holds a source on another service.
 */
export function hasAlternativeService(canonicalKey: string, serviceTag: string): boolean {

  return listChannelSources(canonicalKey).some((source) => source.tag !== serviceTag);
}

/**
 * Gets a channel with inheritance applied. Variant inheritance is resolved at load time by getMergedChannelMap in loadedChannels.ts (through resolveVariant) - entries in
 * channelsRef are already fully merged with their canonical (variant values win when set, canonical fills in the rest). This function is a thin accessor that also
 * handles the synthetic :predefined suffix used when a user overrides a canonical and the channel's sources keep the original predefined variant beside it.
 * @param key - The channel key (canonical, variant, or :predefined suffix).
 * @returns The complete channel, or undefined if the channel doesn't exist.
 */
export function getResolvedChannel(key: string): ResolvedChannel | undefined {

  // Handle the :predefined suffix - return the original predefined channel when the user has overridden the canonical but selects the predefined service. The
  // suffix is only meaningful for canonical keys, so the lookup target is structurally a CanonicalChannel (which is a valid ResolvedChannel).
  if(hasPredefinedSuffix(key)) {

    const baseKey = stripPredefinedSuffix(key);
    const predefined = ownEntry(PREDEFINED_CHANNELS, baseKey);

    return (predefined && (predefined.canonicalKey === undefined)) ? predefined : undefined;
  }

  // A key reaches here from a stream URL or a request body, so only an own entry of the map is a channel: an inherited name such as constructor answers none.
  return ownEntry(channelsRef, key);
}

/**
 * Resolves a variant channel key against pure predefined data (ignoring user overrides). Predefined variant entries carry only service-specific fields and canonicalKey;
 * identity inherits from the canonical. This resolver layers the variant's service fields onto the canonical so a caller reads a fully-populated variant view.
 * @param key - The channel key (canonical or variant).
 * @returns The resolved predefined channel, or undefined when the key has no predefined definition.
 */
export function resolvePredefinedVariant(key: string): ResolvedChannel | undefined {

  const entry = ownEntry(PREDEFINED_CHANNELS, key);

  if(!entry) {

    return undefined;
  }

  // Canonical entries carry full identity already. Narrow on the canonicalKey field to confirm: undefined canonicalKey means CanonicalChannel.
  if(entry.canonicalKey === undefined) {

    return entry;
  }

  // Predefined variant: identity inherits from the canonical, binding comes from the variant. We start with canonical identity ONLY (via pickIdentity) so the
  // canonical service's binding does not leak into a different service's variant. The variant's own binding fields then populate via spread.
  const canonical = ownEntry(PREDEFINED_CHANNELS, entry.canonicalKey);

  if(!canonical || (canonical.canonicalKey !== undefined)) {

    return undefined;
  }

  return { ...pickIdentity(canonical), ...entry };
}
