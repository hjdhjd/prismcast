/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelSelection.ts: Channel selection coordinator for multi-channel streaming sites.
 */

import type { ChannelSelectionProfile, ChannelSelectorResult, ChannelStrategyEntry, DiscoveredChannel, Nullable, ProviderModule, ResolvedSiteProfile,
  SessionRenewalConfig, SignIn, StrategyNavigator } from "../../types/index.ts";
import { EvaluateAbortError, LOG, delay, evaluateWithAbort, extractDomain, formatError, isAbortError, isPageDeathError, withEvaluateBound } from "../../utils/index.ts";
import { SIGN_INS, getSignInForDomain } from "../../providers/registry.ts";
import { evictPersistedWatchUrl, getPersistedLineup, getPersistedWatchUrl } from "../../config/services/providerLineups.ts";
import { getServiceOrder, isAutomaticLoginInEffect, isServiceTagEnabled } from "../../config/services/services.ts";
import { resolveMatchSelector, untilRead, untilSelector, waitOnTunePage } from "./shared.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "../page/profilePicker.ts";
import { StreamLimitError } from "../page/streamLimit.ts";
import type { StreamRegistryEntry } from "../../streaming/registry.ts";
import { coxProvider } from "../../providers/cox/tuning.ts";
import { directvProvider } from "../../providers/directv/tuning.ts";
import { discoveryProvider } from "../../providers/discovery/tuning.ts";
import { fiosProvider } from "../../providers/fios/tuning.ts";
import { foxProvider } from "../../providers/foxone/tuning.ts";
import { getDomainConfig } from "../../config/profiles/profiles.ts";
import { getSignInState } from "../../config/services/health/signInHealth.ts";
import { hboProvider } from "../../providers/hbomax/tuning.ts";
import { huluProvider } from "../../providers/hulu/tuning.ts";
import { isChannelSelectionProfile } from "../../types/index.ts";
import { isPageWaitError } from "../page/pageWait.ts";
import { listStreamPages } from "../../streaming/registry.ts";
import { registerProviderModuleProfile } from "../../config/profiles/siteProfiles.ts";
import { slingProvider } from "../../providers/sling/tuning.ts";
import { spectrumProvider } from "../../providers/spectrum/tuning.ts";
import { systemClock } from "homebridge-plugin-utils";
import { thumbnailRowStrategy } from "./thumbnailRow.ts";
import { tileClickStrategy } from "./tileClick.ts";
import { xfinityProvider } from "../../providers/xfinity/tuning.ts";
import { yttvProvider } from "../../providers/yttv/tuning.ts";

/* Multi-channel streaming sites (like USA Network) present multiple channels on a single page, with a program guide for each channel. Users must select which
 * channel they want to watch by clicking on a show in the guide. This module coordinates the dispatch to per-provider strategy functions, each in the tuning.ts
 * of its provider's folder under providers/.
 *
 * Each provider tuning file exports a single ProviderModule object that bundles identity metadata (slug, label, guideUrl), the tuning strategy, a
 * discoverChannels implementation, and the sign-in record its folder's signIn.ts declares. The coordinator builds its strategy dispatch lookup from provider
 * modules at evaluation time. Generic strategies (thumbnailRow, tileClick) remain bare ChannelStrategyEntry objects - they are site-specific interaction
 * patterns, not provider-level registrations.
 *
 * Shared utilities (normalizeChannelName, resolveMatchSelector, logAvailableChannels) are exported by tuning/shared.ts so that tuning strategy files can
 * import them without creating a circular dependency with this coordinator. This module re-exports them so a caller outside the tuning code reads them from
 * the coordinator it imports for channel selection.
 */

/* Adding a new channel selection provider:
 *
 * 1. Create the provider's folder under providers/, named by its sign-in record's id, which is also its slug, holding a tuning.ts that implements the strategy
 *    function with the ChannelStrategyHandler signature.
 * 2. Export a single ProviderModule object from tuning.ts. Set the required fields:
 *    - slug, label, guideUrl: Identity metadata for API endpoints and logging.
 *    - strategyName: The ChannelSelectionStrategy union value that site profiles reference.
 *    - profile, profileName: The SiteProfile definition and its name (e.g., "huluLive"). Registered automatically by the coordinator at import time.
 *    - strategy: A ChannelStrategyEntry with at minimum an execute hook. Also set clearCache, resolveDirectUrl, and invalidateDirectUrl as needed.
 *    - discoverChannels: Reads the provider's guide for all available channels, returning a GuideLineup: the channels it read and whether they are the whole lineup.
 *    - signIn: The provider's sign-in record, imported from its folder's signIn.ts (step 6).
 * 3. Import the provider here and add it to the providerModules array.
 * 4. Add the strategy name to the ChannelSelectionStrategy union type in types/profiles.ts (re-exported via types/index.ts).
 * 5. Declare the provider's site rows in a sites.ts in its folder, mapping each of its domains to the profileName, and add them to the site table's composition
 *    in providers/registry.ts.
 * 6. Declare the provider's sign-in record in a signIn.ts in its folder: its id, which the health store keeps its state under, its name, its registrable domain and the
 *    page an automatic login starts on, with the wall, the route, the steps and the renewal its sign-in has. Add it to SIGN_INS in providers/registry.ts, in the order of
 *    the providerModules array.
 *
 * The coordinator handles all cross-cutting concerns (dispatch, cache clearing, direct URL resolution, matchSelector polling) through the ChannelStrategyEntry
 * interface. Strategy files import normalizeChannelName(), resolveMatchSelector(), and logAvailableChannels() from browser/tuning/shared.ts for shared
 * utilities.
 */

// Provider module registry. The primary registry for all provider-level operations. Each entry bundles identity metadata, tuning strategy, and channel discovery.
// Future capabilities become additional methods on ProviderModule - no new registries needed.
const providerModules: readonly ProviderModule[] = [
  coxProvider, directvProvider, discoveryProvider, fiosProvider, foxProvider, hboProvider, huluProvider, slingProvider, spectrumProvider, xfinityProvider, yttvProvider
];

// The provider modules by the id of the sign-in record each names, derived once from the registry, so a record's module is read in one lookup. Each module
// names its own folder's record, and the registry refuses at import an id two records declare, so no id names more than one module.
const providersBySignIn: ReadonlyMap<string, ProviderModule> = new Map(providerModules.map((provider) => [ provider.signIn.id, provider ]));

// Strategy dispatch registry. Derived from provider modules (keyed by strategyName) plus generic strategies that are not provider-level registrations.
const strategies: Record<string, ChannelStrategyEntry> = Object.fromEntries([
  ...providerModules.map((p) => [ p.strategyName, p.strategy ]),
  [ "thumbnailRow", thumbnailRowStrategy ],
  [ "tileClick", tileClickStrategy ]
]) as Record<string, ChannelStrategyEntry>;

// Register provider module profiles with the profile resolution system. This happens at module evaluation time so profiles are available before any startup
// code runs. Providers that define a profile and profileName have their profile registered via the setter in siteProfiles.ts, avoiding circular dependencies.
for(const provider of providerModules) {

  if(provider.profile && provider.profileName) {

    registerProviderModuleProfile(provider.profileName, provider.profile);
  }
}

/**
 * Returns a direct watch URL for the channel specified in the profile, if one can be resolved. Looks up the strategy entry's resolveDirectUrl hook and calls it
 * with the channelSelector and page; when the live cache has nothing to offer, falls back to the lineup persisted from an earlier session. Returns null if the
 * profile has no channelSelector, or if neither source knows the channel.
 *
 * The persisted fallback is what lets the first tune of a boot whose discovery walk came back empty still reach the channel: a URL that outlived the browser
 * session bypasses the guide entirely, which is exactly the surface a degraded session cannot render. It is a hint, never an authority - a URL that no longer
 * works fails the establishment and is evicted by invalidateDirectUrl below. Providers that tune in-page never export watch URLs and therefore never have store
 * entries, so this lookup is structurally inert for them rather than conditionally skipped.
 * @param profile - The resolved site profile.
 * @param page - The Puppeteer page object, passed through to the strategy's resolver for response interception setup or API calls.
 * @returns The direct watch URL or null.
 */
export async function resolveDirectUrl(profile: ResolvedSiteProfile, page: Page): Promise<Nullable<string>> {

  const { channelSelection, channelSelector } = profile;

  if(!channelSelector) {

    return null;
  }

  const resolved = await strategies[channelSelection.strategy]?.resolveDirectUrl?.(channelSelector, page) ?? null;

  if(resolved) {

    return resolved;
  }

  const provider = getProviderByStrategy(channelSelection.strategy);

  return provider ? getPersistedWatchUrl(provider.slug, channelSelector) : null;
}

/* The retention policy for cached watch URLs, named once so the conditions it unions stay one concept rather than an expression a later edit can drop an arm
 * from. A tune that died because the page, context, or frame went away, or because the stream itself was cancelled - an evaluate the stream aborted, or a wait
 * the stream's signal ended with its AbortError - produced no evidence about the URL it was navigating to, and neither did a tune a site's profile selection
 * screen or a service's stream limit screen stopped: each screen stands in front of every URL on the site, the good one included.
 */
const retainsCachedUrl = (cause: unknown): boolean => isPageDeathError(cause) || isAbortError(cause) || (cause instanceof EvaluateAbortError) ||
  (cause instanceof ProfilePickerError) || (cause instanceof StreamLimitError);

/**
 * Invalidates the direct watch URL for the channel specified in the profile, in both the strategy's live cache and the persisted lineup, when the failure that
 * prompted the call is evidence against that URL. No-op if the strategy has no invalidator or the profile has no channelSelector.
 *
 * The decision of what counts as evidence lives here rather than at the tune sites, so every caller gets one policy. A failure that reflects the death of the
 * page or the stream's own cancellation says nothing about whether the cached URL still resolves to the right channel, and evicting on it costs the next tune
 * dearly: every subsequent tune for that channel is forced through guide navigation, which during an incident is exactly the path most likely to be broken too.
 * A tune a site's profile selection screen or a service's stream limit screen stopped says nothing about the URL either, so the URL is kept,
 * createPageWithCapture rethrows that failure raw, and setupStream makes no guide retry, which would meet the same screen. A genuine tune failure - the video
 * never becomes ready, the channel is not on the page, navigation is refused - is evidence, and evicts.
 *
 * The verdict is returned so that one policy statement serves every consumer: a caller that only needs the eviction ignores it, and a caller whose next move
 * depends on whether the URL was blamed reads it here rather than re-deriving the retention predicate for itself.
 * @param profile - The resolved site profile.
 * @param cause - The failure that prompted the invalidation, classified here against the retention policy.
 * @returns True when the failure was evidence against the URL and both hints were evicted; false when the retention policy kept them, or when there was no
 *   channel selector to act on.
 */
export function invalidateDirectUrl(profile: ResolvedSiteProfile, cause: unknown): boolean {

  const { channelSelection, channelSelector } = profile;

  if(!channelSelector) {

    return false;
  }

  if(retainsCachedUrl(cause)) {

    LOG.debug("tuning:cache", "Retaining the cached direct URL for %s: %s.", channelSelector, formatError(cause));

    return false;
  }

  strategies[channelSelection.strategy]?.invalidateDirectUrl?.(channelSelector);

  // The same evidence that discredits the live cache entry discredits the persisted hint it may have come from, so both go together - otherwise the next boot
  // would resurrect the URL this tune just proved wrong.
  const provider = getProviderByStrategy(channelSelection.strategy);

  if(provider) {

    evictPersistedWatchUrl(provider.slug, channelSelector);
  }

  return true;
}

/**
 * Clears all channel selection caches. Called by browser/chrome/browserAdapter.ts wherever a browser session ends - the disconnect handler's readiness relinquish and the
 * restart routine's relaunch - since cached state (guide row positions, discovered page URLs, watch URLs) may be stale in a new browser session.
 */
export function clearChannelSelectionCaches(): void {

  for(const entry of Object.values(strategies)) {

    entry.clearCache?.();
  }
}

/**
 * Looks up a provider module by its URL slug. Returns undefined if no provider matches.
 * @param slug - The provider slug (e.g., "yttv", "hulu", "sling").
 * @returns The matching provider module or undefined.
 */
export function getProviderBySlug(slug: string): ProviderModule | undefined {

  return providerModules.find((p) => p.slug === slug);
}

/**
 * Looks up a provider module by its channel-selection strategy name. Used by code paths that have a resolved profile (and therefore the strategy name) but not
 * a slug. Returns undefined when no provider registers the given strategy or when the strategy is one of the generic non-provider strategies (thumbnailRow,
 * tileClick, etc.).
 * @param strategyName - The ChannelSelectionStrategy value (e.g., "foxGrid", "huluLive", "slingLive").
 * @returns The matching provider module or undefined.
 */
export function getProviderByStrategy(strategyName: string): ProviderModule | undefined {

  return providerModules.find((p) => p.strategyName === strategyName);
}

/**
 * Returns the strategy's own navigator for the given profile, when its provider declares one. The navigation and reload functions in playback.ts read this ahead of
 * every document load, so a provider that owns its route into its site is honored on every path without the callers knowing which provider it is.
 * @param profile - The resolved site profile.
 * @returns The navigator, or undefined when the strategy loads its pages by URL.
 */
export function getStrategyNavigator(profile: ResolvedSiteProfile): StrategyNavigator | undefined {

  return strategies[profile.channelSelection.strategy]?.navigate;
}

/**
 * Returns the strategy's own page preparation for the given profile, when its provider declares one. Every document load of a profile's page reads this first -
 * the tune's navigation and reload in playback.ts, the discovery walk in backgroundPage.ts, and the login tab through the preparer browser/window/loginTab.ts composes
 * for loginMode.ts - so a provider whose pages need an install before their scripts run is prepared on every path without the callers knowing which provider it is.
 * @param profile - The resolved site profile.
 * @returns The preparer, or undefined when the strategy's pages need nothing before they load.
 */
export function getStrategyPreparer(profile: ResolvedSiteProfile): ChannelStrategyEntry["prepare"] {

  return strategies[profile.channelSelection.strategy]?.prepare;
}

/**
 * Returns all registered provider module slugs, in registry order. The background guide reads walk the providers in this order.
 * @returns Array of provider slugs.
 */
export function getProviderSlugs(): string[] {

  return providerModules.map((p) => p.slug);
}

/**
 * Reports whether PrismCast counts a sign-in record's service as in use, and is the one statement of that rule. With a service list set, a list admits the
 * records whose ids it names. With none - nothing picked in Service Setup or on the Channels tab - a record is in use when it holds a recorded sign-in state: a
 * login a tune, a guide read or a session renewal confirmed within the health store's expiry window, or a flag that it needs login. A record with no recorded
 * state is left out, so an install with no list reads only the services it has evidence of.
 * @param signIn - The sign-in record to test.
 * @returns True when the record's service is in use.
 */
export function isSignInInUse(signIn: SignIn): boolean {

  if(getServiceOrder().length > 0) {

    return isServiceTagEnabled(signIn.id);
  }

  return getSignInState({ id: signIn.id, kind: "signIn" }) !== null;
}

/**
 * The read the rule of a stream on a registrable domain makes, of the stream registry's entries.
 */
interface DomainStreamReads {

  readonly getAllStreams: () => readonly StreamRegistryEntry[];
}

/**
 * Reports whether a stream holds a page on a registrable domain, the page it plays or one still tuning, and is the one statement of that rule. The match is
 * each page the stream holds, as the registry's page reader names them, whose registrable domain is the one asked about, so a pending stream counts before its
 * page exists and an attempt a failover or a head start is tuning on the domain counts beside the page the stream plays elsewhere. A sign-in record's gate
 * asks about the record's domain, and a page reading about the domain of the page it reads. The caller hands in its injected read, so a gate built on the
 * rule is read over the doubles its own dependencies carry.
 * @param domain - The registrable domain, as extractDomain() reads it.
 * @param reads - The caller's read of the stream registry.
 * @returns True when a stream holds a page on the domain.
 */
export function isDomainStreaming(domain: string, reads: DomainStreamReads): boolean {

  return reads.getAllStreams().some((entry) => listStreamPages(entry).some(({ url }) => extractDomain(url) === domain));
}

/**
 * Reports whether Chrome's one-time approval of saved-login requests is needed, and is the one statement of that rule: it is needed while automatic login is in
 * effect for any sign-in record whose route asks Chrome for its saved login. The rule reads whether automatic login is in effect, the switch and the service list,
 * and never a record's login state, so a health mark never moves it while a change to the service list can. Each browser launch seeds the profile from it, and
 * the restart tick compares it with what the running browser was launched with.
 * @returns True when automatic login is in effect for a sign-in record declaring the "askChrome" route.
 */
export function needsSavedLoginApproval(): boolean {

  return SIGN_INS.some((signIn) => (signIn.route === "askChrome") && isAutomaticLoginInEffect(signIn.id));
}

/**
 * Returns slug, label, domain, and optional icon URL for all registered provider modules. Used by the browse modal for provider picker cards with icons. The
 * domain is extracted from the guide URL. The icon URL is derived from the provider's DOMAIN_CONFIG entry - the single source of truth for provider icon URLs.
 * @returns Array of objects with domain, iconUrl, label, noDirectTuneOptimization, and slug properties.
 */
export function getProviderModuleInfo(): { domain: string; iconUrl?: string; label: string; noDirectTuneOptimization?: boolean; slug: string }[] {

  return providerModules.map((p) => {

    const domain = new URL(p.guideUrl).hostname;
    const domainConfig = getDomainConfig(p.guideUrl);

    return { domain, iconUrl: domainConfig?.iconUrl, label: p.label, noDirectTuneOptimization: p.noDirectTuneOptimization, slug: p.slug };
  });
}

/**
 * Returns a mapping of provider guide URL hostnames to provider slugs for all registered provider modules. Used by the channels panel to embed a client-side
 * lookup table so the browser can fetch provider channel discovery by slug when the user enters a matching URL.
 * @returns Record mapping hostnames to provider slugs.
 */
export function getProviderDomainMap(): Record<string, string> {

  const map: Record<string, string> = {};

  for(const provider of providerModules) {

    map[new URL(provider.guideUrl).hostname] = provider.slug;
  }

  return map;
}

/**
 * Returns a map of provider slugs to their guide URLs. Used client-side to suggest the correct full URL when a user enters a bare or www-variant hostname.
 * @returns Record mapping provider slug to guide URL.
 */
export function getProviderGuideUrls(): Record<string, string> {

  const map: Record<string, string> = {};

  for(const provider of providerModules) {

    map[provider.slug] = provider.guideUrl;
  }

  return map;
}

/**
 * Returns the registered provider module whose sign-in record declares the given registrable domain. This is the single source of truth for matching a
 * domain-level page observation (a login that resumes a session renewal, a stream limit screen or declared limit, the player page a tune reaches) to the
 * provider it applies to. A guide URL and a login URL on the same service extract to the same registrable domain, which is the domain of the service's record,
 * so callers pass extractDomain() of whichever URL they hold. The record is the one the registry's index of records by domain answers, which holds one record per
 * domain from import, and the provider is the module naming that record, so a domain's record is read from one index and matches one provider at most.
 * @param domain - The registrable domain to match (as produced by extractDomain(), e.g., "sling.com").
 * @returns The matching provider module, or undefined when no record declares the domain or no registered module names the record that does.
 */
export function getProviderForDomain(domain: string): ProviderModule | undefined {

  const signIn = getSignInForDomain(domain);

  return (signIn === undefined) ? undefined : getProviderForSignIn(signIn.id);
}

/**
 * Looks up the provider module that names a sign-in record, for the paths that hold a record's id, the key every per-record slot is held under. Returns undefined
 * when no module names the record.
 * @param id - The sign-in record's id (e.g., "hulu", "foxone").
 * @returns The provider module naming the record, or undefined.
 */
export function getProviderForSignIn(id: string): ProviderModule | undefined {

  return providersBySignIn.get(id);
}

/**
 * Reports whether a provider needs a login: the health store's state of its sign-in record is the flag that it needs login. This is the one rule every
 * provider-keyed read of that flag uses - the channel browser's answer, the discovery-outcome recorder, the deferred re-attempt and the session renewal - so
 * each reads the flag under the record's id.
 * @param provider - The provider module.
 * @returns True when the provider's sign-in record is flagged as needing login.
 */
export function providerNeedsLogin(provider: ProviderModule): boolean {

  return getSignInState({ id: provider.signIn.id, kind: "signIn" })?.status === "needsLogin";
}

/**
 * A registered provider module whose sign-in record declares a session renewal, narrowed so its renewal configuration reads without a check at every use.
 */
export type SessionRenewalProvider = ProviderModule & { readonly signIn: SignIn & { readonly renewal: SessionRenewalConfig } };

/**
 * Returns every registered provider module whose sign-in record declares a session renewal, in registry order. Session renewal reads it at each launch and each
 * sign-in, so a provider whose record declares the capability is renewed without session renewal knowing which provider it is.
 * @returns The declaring provider modules, empty when none declares it.
 */
export function getSessionRenewalProviders(): SessionRenewalProvider[] {

  return providerModules.filter((p): p is SessionRenewalProvider => p.signIn.renewal !== undefined);
}

/**
 * Projects a provider's persisted lineup onto the discovered-channel shape, for the paths that read a lineup this session has not walked for itself. The
 * persisted rows carry channel identity only, so the projection adds nothing beyond it.
 * @param slug - The provider slug to look up.
 * @returns The persisted lineup as discovered channels, or null when nothing is persisted for the slug.
 */
function persistedLineupAsDiscovered(slug: string): Nullable<DiscoveredChannel[]> {

  return getPersistedLineup(slug)?.map((channel) => ({ channelSelector: channel.channelSelector, name: channel.name })) ?? null;
}

/**
 * Returns known channels from all provider modules, grouped by guide URL hostname. Each entry includes the hostname and an array of label/value pairs suitable for
 * datalist population. Used by the channels panel to merge provider channels into the channel selector datalist alongside predefined channel suggestions.
 *
 * Two sources, in order: the live cache a discovery or precache walk filled during this browser session, and - when this session has no cache for a provider - the
 * lineup persisted from an earlier one. The two are not distinguishable to the caller except by session state, and deliberately so: the one consumer is a
 * suggestion list, where an entry the provider has since dropped costs a user one failed tune, and an empty list because this boot's precache came back empty
 * costs them the feature. Providers with neither source are omitted entirely.
 * @returns Array of objects with hostname and entries properties.
 */
export function getCachedProviderChannels(): { entries: { label: string; stationId?: string; value: string }[]; hostname: string }[] {

  const results: { entries: { label: string; stationId?: string; value: string }[]; hostname: string }[] = [];

  for(const provider of providerModules) {

    const cached = provider.getCachedChannels() ?? persistedLineupAsDiscovered(provider.slug);

    if(!cached) {

      continue;
    }

    const hostname = new URL(provider.guideUrl).hostname;
    const entries = cached.map((ch) => ({ label: ch.name, stationId: ch.stationId, value: ch.channelSelector }));

    results.push({ entries, hostname });
  }

  return results;
}

// Re-export the shared tuning utilities so a caller outside the tuning code reads them from the coordinator it imports for channel selection. Tuning modules read
// them from tuning/shared.ts to break the circular import between the coordinator (which imports tuning modules) and tuning modules (which need these utilities).
export { logAvailableChannels, normalizeChannelName, resolveMatchSelector } from "./shared.ts";

/**
 * Options that callers may supply to selectChannel(). All fields are optional; selectChannel() may be called with no options.
 */
export interface SelectChannelOptions {

  /**
   * The clock the pre-selection waits, the scroll poll's cadence and the channel element's wait read, handed on to the strategy the selection dispatches to,
   * which runs every wait, poll, pause and load of its own on it. Defaults to the system clock, so a caller that holds no clock passes nothing. The tune
   * orchestrator threads its own clock here, so a tune's provider waits run on the clock the tune does.
   */
  readonly clock?: Clock;

  /**
   * Callback invoked when the resolution layer converts a category selector to a concrete per-user channel identifier. The framework calls this with the resolved
   * call sign so the caller can persist the value to the user's channel store. After persistence, subsequent tunes start with the concrete selector and skip the
   * resolution path entirely.
   *
   * Construction of this callback happens in the streaming setup layer where the active channel key and service tag are in scope. selectChannel deliberately does
   * not know about the user channel store; it only invokes the callback the caller supplies. Errors thrown from the callback do not abort the tune - the resolved
   * selector still flows into the strategy and verifier for the current attempt; only persistence to disk is lost.
   *
   * Null/undefined means "do not persist." The resolution still happens and the resolved selector is used for this tune; it just isn't saved. Useful for ad-hoc
   * tunes (no associated channel record) and for testing.
   */
  readonly persistResolution?: (resolvedSelector: string) => Promise<void>;
}

/**
 * Selects a channel from a multi-channel player UI using the strategy specified in the profile. This is the main entry point for channel selection, called by
 * initializePlayback() after page navigation.
 *
 * The function handles, in order:
 * - No-op short-circuit for single-channel sites (strategy "none" or no channelSelector).
 * - Category resolution: when the active provider declares a categoryResolution config whose selectors include the profile's selector, categoryResolution.resolve()
 *   is invoked to convert the category to a concrete per-user identifier. The resolved value replaces profile.channelSelector for the rest of the call and is
 *   persisted via the options.persistResolution callback if supplied. On a resolution failure, strict providers (categories.requireResolution) abort the tune with
 *   the resolver-authored reason; permissive providers fall through with the original category selector and the strategy attempts a best-effort match while the
 *   verifier fails open.
 * - Pre-selection scroll phase to force lazy-loaded content into the DOM (when scrollToBottom or scrollSelector+scrollTarget is set).
 * - Polling for channel element readiness before strategy dispatch (when profile.channelSelection.matchSelector is set).
 * - Strategy dispatch based on profile.channelSelection.strategy.
 * @param page - The Puppeteer page object.
 * @param profile - The resolved site profile containing channelSelection config and channelSelector slug.
 * @param options - The clock the selection's waits run on and the resolution layer's persistence callback. See SelectChannelOptions.
 * @returns Result object with success status and optional failure reason.
 */
export async function selectChannel(page: Page, profile: ResolvedSiteProfile, options: SelectChannelOptions = {}): Promise<ChannelSelectorResult> {

  const { channelSelection } = profile;
  const { clock = systemClock } = options;

  // No channel selection needed if strategy is "none" or no channelSelector is specified.
  if((channelSelection.strategy === "none") || !isChannelSelectionProfile(profile)) {

    return { success: true };
  }

  // The narrowed profile is used for the rest of this function. Resolution may produce a refined profile with a concrete channelSelector replacing the original
  // category value; the strategy receives the refined version. Reassigning the parameter would lose the narrowing TypeScript inferred from isChannelSelectionProfile
  // above, so we keep a separate local instead.
  let activeProfile: ChannelSelectionProfile = profile;

  // Category resolution. When the profile's selector is a category value declared by the active provider, we delegate to the provider's category resolver to
  // convert the category to a concrete per-user identifier (e.g., "FOXD2C" -> "WXXD" in the user's market). The resolved value replaces the profile's selector
  // for the remainder of this function so the strategy and verifier act on a concrete identifier. Persistence is fire-and-forget on the caller's persistResolution
  // callback - failures there do not abort the tune; the resolved selector still flows through this attempt, only the disk write is lost. When resolution returns
  // a CategoryResolutionFailure, the framework's response is governed by categories.requireResolution: strict providers abort the tune with the resolver-authored
  // reason; permissive providers log the reason and let the strategy attempt a best-effort match while the verifier fails open for the wildcard case.
  //
  // The whole resolution feature is gated by a single optional sub-object on the provider, so one optional-chain access decides whether to engage the layer at
  // all. The type system guarantees that if `categories` is present, every field needed for resolution is also present.
  const provider = getProviderByStrategy(channelSelection.strategy);
  const categoryResolution = provider?.categoryResolution;

  if(categoryResolution?.selectors.includes(activeProfile.channelSelector)) {

    const resolution = await categoryResolution.resolve(activeProfile.channelSelector, page);

    if("callSign" in resolution) {

      LOG.debug("tuning:selector", "Resolved category selector \"%s\" to \"%s\" via %s.", activeProfile.channelSelector, resolution.callSign,
        provider?.label ?? "unknown");

      activeProfile = { ...activeProfile, channelSelector: resolution.callSign };

      if(options.persistResolution) {

        const resolved = resolution.callSign;

        options.persistResolution(resolved).catch((persistError: unknown) => {

          LOG.debug("tuning:selector", "Failed to persist resolved category selector to \"%s\": %s.", resolved, formatError(persistError));
        });
      }
    } else if(categoryResolution.requireResolution) {

      // Strict provider: a category selector that cannot be resolved is an unrecoverable error. The resolver authored the reason - it has the knowledge to write
      // a complete, domain-shaped sentence including any selector- or provider-specific remediation guidance - so the framework relays it verbatim into the
      // setup-failure path that marks channel health, terminates the pending stream, and surfaces the message to the user.
      return { reason: resolution.reason, success: false };
    } else {

      // Permissive provider: log the resolver-authored reason at debug level and fall through. The strategy will attempt a best-effort match against the original
      // category selector, and the verifier will fail open for the wildcard case if the captured manifest URL cannot be cross-checked against discovered category
      // members.
      LOG.debug("tuning:selector", "%s", resolution.reason);
    }
  }

  const entry = strategies[channelSelection.strategy];

  if(!entry) {

    LOG.warn("Unknown channel selection strategy: %s.", channelSelection.strategy);

    return { reason: "Unknown channel selection strategy.", success: false };
  }

  // Pre-selection scroll phase. Some sites (e.g., Disney+) lazy-load entire page sections - headings, tiles, and images only appear in the DOM after scrolling
  // them into the viewport. Two scroll modes are supported: scrollToBottom scrolls the page to the bottom to force all lazy content into the DOM, and
  // scrollSelector+scrollTarget progressively scrolls until a specific element with matching text content is found and scrolled into view. Both modes gate on a
  // readiness signal before scrolling - scrollToBottom waits for the page to become scrollable (scrollHeight > innerHeight), while scrollSelector waits for the
  // first matching DOM element - since SPAs typically fire the load event before React/framework rendering completes. Each wait of the phase, and the channel
  // element's wait after it, holds its window on the shared page wait, so it also ends at once with the stream or the page's close.
  if(channelSelection.scrollToBottom) {

    // Wait for the SPA to render enough content to make the page scrollable. SPAs fire the load event before the framework renders page sections, so scrollHeight
    // equals innerHeight immediately after navigation. We poll until scrollHeight exceeds innerHeight, indicating content has been rendered and there is somewhere
    // to scroll.
    try {

      await waitOnTunePage({ clock, describe: "the page to become scrollable", page,
        ready: async ({ signal }): Promise<unknown> => page.waitForFunction((): boolean => document.body.scrollHeight > window.innerHeight, { signal, timeout: 0 }),
        windowMs: CONFIG.streaming.videoTimeout });
    } catch {

      LOG.debug("tuning:tileClick", "Page did not become scrollable within %sms (scrollHeight: %s, innerHeight: %s). Proceeding anyway.",
        CONFIG.streaming.videoTimeout, await evaluateWithAbort(page, () => document.body.scrollHeight), await evaluateWithAbort(page, () => window.innerHeight));
    }

    // Press End to scroll to the bottom of the page, forcing lazy-loaded sections to render as they enter the viewport.
    await withEvaluateBound(() => page.keyboard.press("End"));

    LOG.debug("tuning:tileClick", "Pressed End to scroll to page bottom (scrollHeight: %s).",
      await evaluateWithAbort(page, () => document.body.scrollHeight));
  } else if(channelSelection.scrollSelector && channelSelection.scrollTarget) {

    // Targeted scroll: find a specific element matching scrollSelector whose text content equals scrollTarget, then scroll it into view. This is used when only a
    // particular section needs to be visible rather than the entire page. Progressively scrolls in viewport-sized increments, checking after each step whether the
    // target element has appeared - necessary because sites with IntersectionObserver-based lazy loading only add sections to the DOM as they enter the viewport.
    // The branch's two configured strings are bound here because the poll's read is a closure, where the compiler no longer holds the branch's narrowing.
    const scrollSelector = channelSelection.scrollSelector;
    const scrollTarget = channelSelection.scrollTarget;

    // Wait for at least one element matching the selector to appear so the SPA has started rendering content.
    try {

      await waitOnTunePage({ clock, describe: "an element matching " + scrollSelector, page, ready: untilSelector(page, scrollSelector),
        windowMs: CONFIG.streaming.videoTimeout });
    } catch {

      LOG.debug("tuning:tileClick", "No \"%s\" elements appeared within %sms. Page may not have rendered.", scrollSelector, CONFIG.streaming.videoTimeout);
    }

    /* The progressive scroll is the poll policy's shape - read a state on a cadence, stop early on a condition - so it is stated as one poll on the shared page
     * wait, under the video timeout. The wait starts after the readiness gate so it gets its own full time budget rather than sharing it with the element wait,
     * and its cadence is the 300 ms the scroll paced itself by. The viewport step lives inside the read, after a miss: a read that finds the target scrolls it
     * into view and does nothing else, while a read that misses scrolls one viewport so the next read sees whatever that step lazy-loaded. A wait that gives up
     * found nothing, and every other end of it, a read's own failure among them, leaves selection with that end.
     */
    const read = async (): Promise<boolean> => {

      const located = await evaluateWithAbort(page, (selector: string, target: string): boolean => {

        for(const el of Array.from(document.querySelectorAll(selector))) {

          if(el.textContent.trim() === target) {

            (el as HTMLElement).scrollIntoView({ behavior: "instant", block: "center" });

            return true;
          }
        }

        return false;
      }, [ scrollSelector, scrollTarget ], { clock });

      if(!located) {

        await evaluateWithAbort(page, () => { window.scrollBy(0, window.innerHeight); }, undefined, { clock });
      }

      return located;
    };

    let found = false;

    try {

      found = await waitOnTunePage({ clock, describe: "the scroll target " + scrollTarget, page,
        ready: untilRead({ cadenceMs: 300, clock, read, until: (located: boolean): boolean => located }), windowMs: CONFIG.streaming.videoTimeout });
    } catch(error) {

      if(!isPageWaitError(error)) {

        throw error;
      }
    }

    if(found) {

      LOG.debug("tuning:tileClick", "Scroll target \"%s\" via \"%s\": found and scrolled into view.", scrollTarget, scrollSelector);

      // Brief settle delay for lazy content near the target to finish rendering.
      await delay(500);
    } else {

      // Log what headings exist to help diagnose text mismatches.
      const headings = await evaluateWithAbort(page, (selector: string): string[] => {

        return Array.from(document.querySelectorAll(selector)).map((el) => el.textContent.trim());
      }, [scrollSelector]);

      LOG.debug("tuning:tileClick", "Scroll target \"%s\" via \"%s\": not found after %sms. Found headings: %s.",
        scrollTarget, scrollSelector, CONFIG.streaming.videoTimeout, JSON.stringify(headings));
    }
  }

  // Poll for the channel element to appear and become visible. Only run when matchSelector is explicitly configured - the default fallback in
  // resolveMatchSelector() is for strategy-internal use, and guide-based strategies that don't set matchSelector skip this wait entirely. For <img> elements, we
  // also verify load completion (img.complete + naturalWidth) to prevent race conditions where the element exists with the correct src but hasn't finished
  // rendering, which can cause layout instability and click failures.
  if(channelSelection.matchSelector) {

    const selector = resolveMatchSelector(activeProfile);

    LOG.debug("tuning:tileClick", "Polling for matchSelector: %s (timeout: %sms).", selector, CONFIG.playback.channelSelectorDelay);

    try {

      await waitOnTunePage({ clock, describe: "the channel element " + selector, page, ready: async ({ signal }): Promise<unknown> => page.waitForFunction(
        (sel: string): boolean => {

          const el = document.querySelector(sel);

          if(!el) {

            return false;
          }

          const rect = el.getBoundingClientRect();

          if(!((rect.width > 0) && (rect.height > 0))) {

            return false;
          }

          // For <img> elements, also verify the image has fully loaded.
          if(el instanceof HTMLImageElement) {

            return el.complete && (el.naturalWidth > 0);
          }

          return true;
        },
        { signal, timeout: 0 },
        selector
      ), windowMs: CONFIG.playback.channelSelectorDelay });

      LOG.debug("tuning:tileClick", "matchSelector poll succeeded: element found and visible.");
    } catch {

      // Timeout - the element hasn't appeared or loaded yet. Proceed anyway and let the strategy evaluate and report not-found naturally.
      LOG.debug("tuning:tileClick", "matchSelector poll timed out after %sms. Element not found or not visible.", CONFIG.playback.channelSelectorDelay);
    }
  }

  // Dispatch to the appropriate strategy via the registry. The strategy receives activeProfile so it sees the resolved category selector when applicable, and the
  // selection's clock, which its own waits run on.
  const result = await entry.execute(page, activeProfile, { clock });

  return result;
}
