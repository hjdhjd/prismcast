/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * selection.ts: Channel selection, provider module, and tuning type definitions for PrismCast.
 */
import type { ChannelSelectionStrategy, ResolvedSiteProfile, SiteProfile } from "./profiles.ts";
import type { Frame, Page } from "puppeteer-core";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "./shared.ts";
import type { PersistedLineupChannel } from "../config/providerLineups.ts";

/**
 * Narrowed profile type for strategy functions. When selectChannel() validates that channelSelector is non-null, it narrows the profile to this type so
 * strategy functions receive a guaranteed non-null channelSelector without needing non-null assertions.
 */
export interface ChannelSelectionProfile extends ResolvedSiteProfile {

  channelSelector: string;
}

/**
 * Type guard that proves channelSelector is a non-empty string, rejecting both null and empty string. Used by the coordinator before dispatching to strategy
 * functions.
 */
export function isChannelSelectionProfile(profile: ResolvedSiteProfile): profile is ChannelSelectionProfile {

  return (profile.channelSelector !== null) && (profile.channelSelector.length > 0);
}

/**
 * Result of attempting to select a channel from a multi-channel player UI.
 */
export interface ChannelSelectorResult {

  // The error a failed selection was built from, when the strategy caught one, present only when success is false. The reason states it in words for the log,
  // and the tune's failure carries this as its cause, so what the error is - a time limit of PrismCast's above all - is read from the error rather than rebuilt
  // from its text.
  cause?: unknown;

  // True when the tune succeeded via API interception rather than DOM interaction.
  directTune?: boolean;

  /* True when selection failed because the guide surface itself never rendered - the rail, grid, or SPA shell the strategy needed to read was simply not there.
   * This is the transient failure class a reload cures, and it is what the tune path's single retry keys on; a channel name that is genuinely absent from a guide
   * that did render is a different failure and carries no flag, because re-reading the same rendered guide would only fail again more slowly.
   *
   * Meaningless beside success: true; a reader consults it only in the failure branch.
   */
  guideUnavailable?: boolean;

  // Human-readable explanation of why selection failed, present only when success is false.
  reason?: string;

  // Whether the channel was successfully selected.
  success: boolean;
}

/**
 * The strategy function signature. All strategies take the Puppeteer page and a narrowed profile with guaranteed non-null channelSelector.
 */
export type ChannelStrategyHandler = (page: Page, profile: ChannelSelectionProfile) => Promise<ChannelSelectorResult>;

/**
 * What a caller with a budget of its own hands a document load, whichever route the page takes onto its URL: the plain document load, or a strategy's own
 * navigator, which hands it to the loads its route issues.
 */
export interface DocumentLoadBudget {

  // The longest the load waits, in milliseconds, whatever progress the page shows. A load handed none waits under the default document ceiling.
  readonly ceilingMs?: number;

  // The clock the load's waits and its settle's remainder run on. Defaults to the system clock; a tune hands its own, so the load runs on the clock the tune does.
  readonly clock?: Clock;
}

/**
 * A strategy's own route onto a URL, taking the place of the plain document load for every navigation and reload of a profile on that strategy. The caller's
 * budget goes to the loads the route issues, and the route runs inside it, a pass over a profile selection screen the route meets aside, whose polls hold
 * ceilings of their own: every wait the route makes after its loads holds no longer than what is left of the budget's ceiling, so a caller that bounds a
 * navigation or forecasts a reload by its ceiling bounds the route the same way. A budget with no ceiling leaves the route's waits their own windows.
 */
export type StrategyNavigator = (page: Page, url: string, budget: DocumentLoadBudget) => Promise<void>;

/**
 * The complete contract for a channel selection strategy. Each provider file exports a single object implementing this interface. The coordinator accesses all
 * provider behavior through these hooks - no strategy-specific imports or hardcoded strategy name checks outside the registry.
 */
export interface ChannelStrategyEntry {

  /**
   * Resets all module-level caches (row positions, discovered URLs, watch URLs). Called on browser restart when cached state may be stale.
   */
  clearCache?: () => void;

  /**
   * Selects the target channel in the provider's guide UI. Receives a Puppeteer page and a profile with a guaranteed non-null channelSelector. Must handle its
   * own retry logic (e.g., overlay dismiss) and return a result indicating success or failure with a diagnostic reason.
   */
  execute: ChannelStrategyHandler;

  /**
   * Removes a cached watch URL after it failed to produce a working stream. Called by the coordinator when a cached direct navigation fails.
   */
  invalidateDirectUrl?: (channelSelector: string) => void;

  /**
   * Puts the page on a URL for this strategy, in place of the plain document load. A provider that owns its route onto its site declares this, whether
   * because its guide is not always reachable by requesting its URL directly or because the address a channel names is not where its guide is; the
   * navigation and reload functions in browser/video.ts dispatch to it for every profile on this strategy, so the tune path, the re-establishment path, and
   * the recovery route all enter the same way. Undefined for every strategy whose pages load by URL.
   */
  navigate?: StrategyNavigator;

  /**
   * Installs what this strategy's pages need before their first document load, a new-document script above all, so a script the site runs on load meets the
   * install already in place. Every document load of a profile on this strategy runs it first: the tune's navigation and reload in browser/video.ts, the discovery
   * walk's load in browser/precaching.ts, and the login tab's load in browser/login.ts. A static capture's single load has no strategy and runs none. It is safe
   * to call more than once on one page, because the strategy guards its own installs. Undefined for every strategy whose pages need nothing before they load.
   */
  prepare?: (page: Page) => Promise<void>;

  /**
   * Returns a watch URL for direct navigation, bypassing guide page loading. Implementations may perform async work such as fetching current asset IDs from
   * provider APIs. The page parameter allows setting up response interception or accessing browser context when needed (e.g., cold cache setup).
   */
  resolveDirectUrl?: (channelSelector: string, page: Page) => Promise<Nullable<string>>;
}

/**
 * Standardized output shape for a channel discovered from a provider's guide. Produced by each provider's discoverChannels implementation and returned as
 * a JSON array from the GET /services/:slug/channels endpoint. Mirrors the shape of channel definitions in channels/index.ts so discovery output can be
 * used directly to populate new entries.
 */
export interface DiscoveredChannel {

  // Parent network name when the channel is a local affiliate, or the per-market call sign for a Fox category member. Populated by providers whose guide data
  // identifies an affiliate. Omitted when not applicable.
  affiliate?: string;

  // Category-selector membership. When the discovered channel belongs to a category that the provider declares in ProviderModule.categoryResolution.selectors, this field
  // names which category selector value the channel belongs to (one of the strings in that array) - e.g., "FOXD2C" for every Fox-owned local affiliate Fox.com
  // surfaces in the user's market. The membership names one of the strings in the provider's categoryResolution.selectors catalog, making the relationship explicit:
  // the catalog lives on the provider, the membership lives on each discovered channel. Consumed by the resolver (to find the user's specific instance of a
  // category) and the verifier (to confirm a captured URL's call sign belongs to the expected category set). Omitted for entries that are not category members.
  categorySelector?: string;

  // The value to use as channelSelector in channels/index.ts for tuning to this channel. Always present. For most channels this equals name. For Hulu affiliates
  // this is the network name. For YTTV affiliates this is the network name. For Fox FOXD2C entries this is the internal call sign.
  channelSelector: string;

  // Human-readable display name as the provider shows it in their guide grid.
  name: string;

  // Gracenote station ID extracted from the provider's guide data, when available. Used by Channels DVR for automatic guide data matching via the
  // tvc-guide-stationid M3U attribute. Populated by providers whose guide data exposes a Gracenote ID.
  stationId?: string;

  // Channel tier: "paid" for subscription channels, "free" for free ad-supported channels, or "addon" for channels requiring TV provider authentication. Present
  // on a channel whose provider's guide marks its tier, and omitted on every other channel.
  tier?: string;
}

/**
 * What one read of a provider's guide answers: the channels it found, and whether they are the whole lineup. The draft's completeness mark decides that, projected
 * here by the one walk lifecycle, so a read holding channels it cannot vouch for answers them with complete false rather than failing the caller that wants them.
 */
export interface GuideLineup {

  // The read's own channels, possibly none, whatever lineup is held.
  readonly channels: DiscoveredChannel[];

  // True only when the read found channels and its draft was marked complete: an empty read and a read its provider left unmarked answer false.
  readonly complete: boolean;
}

/**
 * What a provider's page can ask a person for besides a login, in its guide's or player's place or partway through its login, the one definition the ServiceAsk
 * type and the health store's load test derive from. A needs-sign-in mark carries the ask of the page that raised it, and a mark carrying none asks for a login.
 */
export const SERVICE_ASKS = [ "oneTimeCode", "zipCode" ] as const;

/**
 * What a provider's page asks a person for besides a login, one of SERVICE_ASKS.
 */
export type ServiceAsk = typeof SERVICE_ASKS[number];

/**
 * A provider page that asks a person for something besides a login, declared by its address because its markup is never read.
 */
export interface AskPage {

  // What the page asks for.
  readonly ask: ServiceAsk;

  // The page, written as its host and path with no scheme, such as "www.example.com/onboarding/zipcode". A landed URL matches it when its host and path are exactly
  // these, whatever its query, with one trailing slash on the landed path ignored.
  readonly page: string;
}

/**
 * Provider-declared identifiers for the provider's authentication wall, consumed by the blocked-page classifier when a discovery walk answers short of the whole
 * lineup and when a tune fails, the selectors by the guide read's login watch while a walk runs, and the selectors and the ask pages by the automatic login.
 * Ask pages match the landed URL's host and path exactly; host patterns match the landed URL's hostname (exact, or any subdomain of the pattern); selectors match an
 * element the page renders. Any match classifies the page as an auth wall ahead of the generic sign-in shape probe, an ask page's carrying what the page asks for.
 */
export interface AuthWallIndicators {

  // Pages that ask a person for something besides a login in the guide's or the player's place, or partway through the login, read from the landed URL alone,
  // ahead of the hosts and the selectors. A landed page among them classifies as the provider's wall carrying the page's ask, so the needs-sign-in mark it raises
  // says what the page asked for, and an automatic login reaching one stops there as needing a person.
  askPages?: readonly AskPage[];

  // Hostname patterns that identify the provider's authentication wall (e.g., "auth.example.com", or "example.com" to match any of its subdomains).
  hosts?: string[];

  // CSS selectors that identify the provider's authentication wall DOM. A selector counts only when an element it matches is rendered, so a marker a page
  // carries hidden, as a signed-in page may, never reads as a wall.
  selectors?: string[];
}

/**
 * A provider's own refusal to play a channel for a signed-in viewer, shown in the player's place once the tune switches to the channel, such as an overlay saying the
 * channel plays only on the account's home network. A failed tune whose page shows the wall answers the wall's reason, because signing in again would not help.
 */
export interface PlaybackWall {

  // Why the provider refuses the channel, worded to follow the provider's label in the tune's answer, "Tune failed: <label> <reason>.".
  readonly reason: string;

  // CSS selector for the element the provider shows in the player's place. It counts only when an element it matches is rendered, so the wall a page keeps hidden
  // until it refuses a channel never reads as shown.
  readonly selector: string;
}

/**
 * A provider's limit on the streams one account plays at once. A tune that meets the limit screen fails at once rather than waiting out its video wait, because
 * no wait or retry on that service plays until one of the account's streams ends.
 */
export interface StreamLimit {

  // The streams the service is known to play at once for one account.
  readonly known?: number;

  // A sentence the service's limit screen renders, read in the page's shown text.
  readonly screenText?: string;
}

/**
 * How Chrome supplies a provider's saved login to an automatic login. With "chromeFill", Chrome fills the provider's login page with the login it saved for
 * the site on its own. With "askChrome", PrismCast asks Chrome for the saved login through the page's credential request, which Chrome answers without a
 * prompt only once its one-time approval of saved-login requests is in the profile, so a provider declaring it needs that approval seeded.
 */
export type AutomaticLoginRoute = "askChrome" | "chromeFill";

/**
 * Unified provider contract that bundles identity metadata, tuning strategy, and channel discovery into a single registry entry. Each provider tuning file
 * exports one ProviderModule. The coordinator builds its strategy dispatch lookup from provider modules at evaluation time. Generic strategies (thumbnailRow,
 * tileClick) remain bare ChannelStrategyEntry objects - they are not providers.
 */
export interface ProviderModule {

  // Identifiers for this provider's authentication wall, checked by the blocked-page classifier ahead of its generic sign-in shape probe. A declared marker
  // selector is what the classifier reads as the provider's login page, and the guide read's login watch reads the declared marker selectors too, stopping the
  // walk once one stays rendered, so every provider whose logged-out page shows a login element declares one, whether or not the generic probe would also
  // recognize that page; a provider whose logged-out page shows no login page declares none.
  authWallIndicators?: AuthWallIndicators;

  // How Chrome supplies this provider's saved login to an automatic login. Its presence is the offer: a provider that declares a route can have its automatic
  // login turned on, and a provider that omits it is never logged in automatically. See AutomaticLoginRoute for what each route needs from Chrome.
  automaticLogin?: AutomaticLoginRoute;

  // Category resolution configuration. Present when this provider exposes selector values that represent a category of channels needing per-user resolution to a
  // concrete identifier (e.g., Fox's "FOXD2C", which resolves to a per-market call sign like "WXXD"). Omitted for providers whose selectors are always concrete
  // (Hulu, Sling, etc.). When present, the type system guarantees the entire feature is configured - selectors, resolver, and strict-resolution flag travel
  // together; declaring the list without a resolver is structurally impossible. See CategoryResolutionConfig for the per-field semantics.
  categoryResolution?: CategoryResolutionConfig;

  // When true, a read that found channels short of the whole lineup gets no second walk on its page and waits for the deferred re-attempt alone. Declared by a provider
  // whose guide limits its API by the minute, where one walk spends most of a window and a second walk straight after it is refused and spends the next. A read that
  // found nothing still gets its second walk.
  deferShortReadRetry?: boolean;

  /**
   * Discovers all available channels from the provider's guide, reading the guide on every call whatever the cache holds; a caller that wants the held lineup
   * reads getCachedChannels first. The route handler navigates to guideUrl before calling this function unless handlesOwnNavigation is set. A read that succeeds
   * replaces the provider's cached lineup, and a read that fails, finds nothing, or is stopped leaves it in place. Returns this read's own result: its standardized
   * DiscoveredChannel array, which is empty when the read found nothing even while a lineup is held, and whether those channels are the whole lineup, so an
   * incomplete read answers what it read.
   */
  discoverChannels: (page: Page) => Promise<GuideLineup>;

  /**
   * Returns the provider's own statement of which lineup facts outlive the browser session that discovered them, for the persisted lineup store. A provider whose
   * direct-tune address is a stable per-channel URL (or a stable identifier the URL is built from) exports it here alongside the channel identity; a provider that
   * tunes by interacting with its guide has no such address and omits the hook entirely, so the store never holds a watch URL that cannot be navigated to.
   * Returns null when the provider's cache is cold and there is nothing to state.
   */
  exportDurableLineup?: () => Nullable<PersistedLineupChannel[]>;

  /**
   * Returns the cached discovered channels when the provider holds a fully enumerated lineup from a previous tune or discovery call, or null when it holds none.
   * The held lineup stands until a later read replaces it or the browser session ends, so it answers while a discovery walk runs. When non-null, the route
   * handler can skip browser page creation entirely and return the cached result immediately, and a refresh whose read finds nothing, reads short of the whole
   * lineup or fails answers it instead, marked incomplete.
   */
  getCachedChannels: () => Nullable<DiscoveredChannel[]>;

  // The provider's live guide page URL. The route handler navigates here before calling discoverChannels (unless handlesOwnNavigation is set).
  guideUrl: string;

  // When true, the provider's discoverChannels function handles its own navigation instead of relying on the route to navigate to guideUrl first. Used by
  // providers that need to set up response interception before navigation (e.g., Hulu, Sling).
  handlesOwnNavigation?: boolean;

  // Human-readable display name (e.g., "YouTube TV", "Hulu").
  label: string;

  // The selector of the control a terms prompt on the provider's logged-out page offers for agreeing, for a prompt that can cover its sign-in. An automatic
  // login clicks it before its entry marker. Omitted for every provider whose sign-in no such prompt covers.
  loginAgreeSelector?: string;

  // The selector of the box the provider's login form offers for staying signed in, one a person signing in may tick (e.g., Xfinity's). An automatic login
  // ticks it before the submit when the read finds it unticked, and a box that does not take the tick leaves the submit to go on. Omitted for a provider whose
  // login form offers no such box.
  loginRememberSelector?: string;

  // When true, this provider does not benefit from cached direct-URL tuning optimization. Each tune requires a full page load of the provider's player SPA.
  // Used by the UI to exclude these providers from the "subsequent tunes skip guide navigation" description and to generate slow-initialization warnings.
  noDirectTuneOptimization?: boolean;

  // The provider's own refusals to play a channel, read in declared order by a failed tune's classification ahead of the blocked-page classifier, the first one
  // shown answering the tune. Omitted for every provider whose site shows none.
  playbackWalls?: readonly PlaybackWall[];

  // The path of the page this provider's channels play on. A channel's tune that reads a ready video on any other path has not reached its channel, so it fails. A
  // provider that omits it has its tunes left alone.
  playerPathPattern?: RegExp;

  // The site profile definition for this provider. Contains behavior flags, channel selection strategy configuration, and other provider-specific settings.
  // When defined, this profile is registered in the provider profile namespace and can be referenced by DOMAIN_CONFIG entries and channel definitions.
  profile?: SiteProfile;

  // The profile name used to register this provider's profile (e.g., "huluLive", "slingLive"). Must match the profile name referenced in DOMAIN_CONFIG entries
  // for this provider's domain. Required when profile is defined.
  profileName?: string;

  // Session renewal configuration. Present when the provider's sign-in lives in a short-lived token its site renews only from an open page of its own, so an idle
  // session lapses unless one of its pages is opened shortly before the stored expiry. Omitted for every provider whose session outlives an idle browser on its
  // own. When present, the renewal page, the timings and the expiry reader travel together. See SessionRenewalConfig for the per-field semantics.
  sessionRenewal?: SessionRenewalConfig;

  // Service identifier used for API endpoints and service list matching (e.g., "yttv", "hulu", "foxone"). Matches the serviceTag values in DOMAIN_CONFIG so that
  // slug-based lookups and service list comparisons use the same identifier space.
  slug: string;

  // The channel-selection strategy contract this provider implements; generic (non-provider) strategies register the same ChannelStrategyEntry shape directly.
  strategy: ChannelStrategyEntry;

  // Must equal the channelSelection.strategy value on this provider's registered profile. The coordinator's tune dispatcher uses this field to route tune calls
  // to the correct provider module - if this drifts from the profile, the dispatcher will not find the provider and channels will fall through to generic handling.
  strategyName: ChannelSelectionStrategy;

  // What the provider is known to allow in streams at once for one account, and the screen it shows a tune past that limit. Omitted for every provider whose
  // limit and screen are unknown.
  streamLimit?: StreamLimit;

  // Optional validator called after a successful precache to determine whether the results prove the provider is authenticated. When defined, precaching calls
  // this with the discovered channels and only marks the provider as authenticated if it returns true. When omitted, any non-empty precache result proves auth.
  // Used by providers like Sling that return a guide lineup even without authentication - free-tier channels appear regardless of login state, so a non-empty
  // result alone does not prove the user has a paid subscription.
  validatePrecache?: (channels: DiscoveredChannel[]) => boolean;

  // Optional validator called after a successful tune to determine whether the channel proves the provider is authenticated. When defined, the tune success
  // handler calls this with the channel selector and only marks provider auth if it returns true. Channel health is always recorded regardless. When omitted,
  // any successful tune proves auth. Used by Sling where free-tier (Freestream) channels succeed without a paid subscription.
  validateTune?: (channelSelector: string) => boolean;

  // Optional failsafe called after a manifest interception finalizes, from the shared adjudication stage (adjudicateChannelSelection) every establishment runs on
  // its interception, and only for master-kind selections. Inspects the captured master manifest URL to confirm it belongs to the channel identified by
  // channelSelector. Returns null when the URL is acceptable (either it matches the selector, or its shape is unrecognizable - we fail open in that case so a
  // CDN-side path change does not break tuning). Returns a human-readable failure reason when the URL clearly belongs to a different channel - which is the
  // signature of a click that did not switch the player. Implemented by providers whose manifest URLs identify the channel.
  verifyManifestForChannel?: (url: string, channelSelector: string) => Nullable<string>;
}

/**
 * Successful outcome of resolving a category selector. Carries the concrete per-user channel selector that the strategy will use for matching and the verifier
 * will use for URL comparison (e.g., "WXXD" for a user whose market's Fox affiliate it is, resolving the "FOXD2C" category). The value is always a concrete
 * identifier, never another category value - the resolver guarantees the resolution is terminal.
 */
export interface CategoryResolutionSuccess {

  // The resolved per-user channel selector.
  callSign: string;
}

/**
 * Failed outcome of resolving a category selector. Carries a provider-authored, user-facing explanation that the framework relays verbatim - to debug logs on
 * permissive paths, to user-facing errors on strict paths. The resolver writes a complete sentence including any selector- or provider-specific context the user
 * needs to understand the failure and remediate it; the framework adds nothing.
 */
export interface CategoryResolutionFailure {

  // Provider-authored, user-facing explanation of why the selector could not be resolved.
  reason: string;
}

/**
 * Outcome of resolving a category selector. Discriminated union of CategoryResolutionSuccess and CategoryResolutionFailure. Resolvers must always return one of
 * these shapes - there is no null. This forces every resolver to articulate its outcome explicitly, which guarantees diagnostic detail on every failure and
 * removes ambiguity between "could not resolve" and "did not attempt to resolve."
 *
 * Consumers tell the two variants apart by the `callSign` and `reason` field names, using TypeScript's `"callSign" in result` narrowing without needing a tagged
 * enum. A future evolution that needs additional outcomes (e.g., resolution to a list of candidates for user disambiguation) can add a new variant here as a new
 * named interface without touching the existing variants.
 */
export type CategoryResolution = CategoryResolutionSuccess | CategoryResolutionFailure;

/**
 * Cohesive configuration for a provider that exposes one or more category selectors - selector values that represent a category of channels needing per-user
 * resolution to a concrete identifier rather than naming a specific channel directly. Grouping the related fields into one sub-object makes the contract
 * atomic in the type system: a provider either has the entire configuration or has none of it. There is no way to declare a category list without a resolver, no
 * way to set a resolver without category values, and no way to set the strict-resolution flag without the rest of the machinery being present.
 *
 * Fox is the canonical example: its category selectors include "FOXD2C" (a title shared by every Fox-owned local affiliate Fox.com surfaces in the user's market),
 * and its resolver converts that to a concrete per-market call sign like "WXXD" or "WQQCDT". Providers with no category structure (e.g., Hulu, Sling, where every
 * selector names a specific channel) omit this configuration entirely.
 */
export interface CategoryResolutionConfig {

  // When true (strict), an unresolved category selector aborts the tune with the resolver-authored failure reason. When false or omitted (permissive, the
  // default), the strategy proceeds with the original category selector and the verifier fails open for that case - appropriate for providers like Fox where the
  // strategy can still find a reasonable container by best-effort match.
  requireResolution?: boolean;

  // Resolver that converts a category selector to a concrete per-user channel identifier. Receives the page so the resolver can read DOM state or run discovery
  // in-line when needed. Returns CategoryResolutionSuccess on success or CategoryResolutionFailure with a provider-authored, user-facing reason on failure - the
  // framework relays the reason verbatim. Resolvers must always return one of these shapes; throwing is reserved for internal contract violations (i.e., bugs)
  // and propagates through the standard unexpected-error path.
  resolve: (selector: string, page: Page) => Promise<CategoryResolution>;

  // The selector values that this provider treats as categories. Selectors in this list are routed through resolve() before strategy dispatch; selectors outside
  // it bypass the resolution layer entirely. Read by the resolution layer in selectChannel() to decide whether to invoke the resolver, and by provider
  // implementations as the single source of truth for which values are categories (so the verifier and other internal logic can consult the same list).
  selectors: readonly string[];
}

/**
 * Cohesive configuration for a provider whose site keeps its sign-in in a short-lived token and renews that token only while one of its own pages is open, inside
 * a window before the stored expiry. The session renewal scheduler opens the provider's renewal page shortly before that expiry, holds it until the stored expiry
 * moves forward, and closes it, so a session nobody is watching stays signed in. Grouping the fields into one sub-object makes the contract atomic: a renewal page
 * cannot be declared without the timings that place its open inside the site's window, or without the reader that tells a renewal from a lapse.
 */
export interface SessionRenewalConfig {

  // The longest the renewal page stays open after its load, in milliseconds. It covers the site's own renewal round trip after the page loads, and a page that
  // has not renewed by then is closed.
  readonly holdMs: number;

  // How long before the stored expiry the renewal page opens, in milliseconds. It sits inside the window in which the site renews its token from an open page, so
  // a page opened at that moment renews at once.
  readonly leadMs: number;

  // Reads the stored expiry off the renewal page, in epoch milliseconds: null when the page holds no session, which is the provider's own signed-out verdict, and a
  // throw when a session is held but its expiry cannot be read, so a format the reader does not know never reads as signed out. It crosses the page.evaluate
  // boundary by source serialization, so it is self-contained, referencing only the page's own globals.
  readonly readExpiry: () => Nullable<number>;

  // The page the renewal opens, on the origin that holds the session's storage.
  readonly url: string;
}

/**
 * Coordinates for a click target, used when clicking channel selector elements.
 */
export interface ClickTarget {

  // X coordinate relative to the viewport.
  x: number;

  // Y coordinate relative to the viewport.
  y: number;
}

/**
 * Result of tuning to a channel, containing the video context needed for monitoring.
 */
export interface TuneResult {

  // The frame or page containing the video element, used for subsequent monitoring and recovery.
  context: Frame | Page;

  // Propagated from ChannelSelectorResult - true when the tune succeeded via API interception rather than DOM interaction.
  directTune?: boolean;

  // True when the tune ended at the channel its selection reached without its video becoming playable, which only a tune whose playable video is optional
  // accepts. Absent on every tune whose video played.
  playableLapsed?: boolean;
}
