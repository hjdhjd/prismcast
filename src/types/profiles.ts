/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.ts: Site profile, channel selection config, and service pack type definitions for PrismCast.
 */

import type { AskPage } from "./signIn.ts";
import type { ChannelMap } from "./channels.ts";
import type { Nullable } from "./common.shared.ts";
import type { ServicePackFields } from "./profiles.shared.ts";

/* For multi-channel streaming sites (like USA Network), we need to interact with the site's channel selector UI to switch to the desired channel. The channel
 * selection system uses a strategy pattern to support different site implementations. Each strategy encapsulates the logic for finding and clicking the correct
 * channel element. The strategy type and configuration are defined here alongside site profiles because SiteProfile embeds ChannelSelectionConfig directly.
 */

/**
 * Available channel selection strategies. Each strategy implements a different approach to finding and selecting channels in a multi-channel player UI.
 *
 * - "directvGrid": Tune via webpack injection - captures __webpack_require__, extracts the Redux store from the React fiber tree, matches by channel name, and
 *   dispatches playConsumable. Falls back to logo aria-label click when the interceptor fails. Used by DirecTV Stream.
 * - "discoveryHub": Enter the live schedule hub, visit each schedule rail for its one live channel tile, and navigate to the matching channel's watch page.
 *   Caches every channel's watch URL from the schedule so later tunes navigate to it directly, and answers a channel the schedule lists as outside the
 *   account's plan with the plan's refusal. Used by Discovery Networks. Shares implementation with hboGrid via the wbdHub factory.
 * - "fiosGuide": Read the lineup from the guide's Redux store, close any dialog over the guide, wait for the channel's guide row to render and scroll it into view,
 *   wait for its current program cell, click it, then click Watch now on the program card. Used by Fios TV, whose pages it prepares before every load with an
 *   opt-out from the site's devtools detector, the notification and push API the site's messaging checks for, and a watcher that closes the site's own prompts.
 * - "foxGrid": Find channel by station code in a non-virtualized guide grid, click the channel logo button via DOM .click(). Used by Fox.com.
 * - "guideGrid": Find channel by data-testid in a virtualized guide grid via binary search, click the on-now program cell, then click the play button tile.
 *   Optionally clicks a tab to reveal the list first. Used by Hulu Live TV.
 * - "hboGrid": Enter the live channel hub, read the channel tile rail for a matching channel name, and navigate to its watch page. Caches every channel's
 *   watch URL from the rail so later tunes navigate to it directly. Used by HBO Max. Shares implementation with discoveryHub via the wbdHub factory.
 * - "none": No channel selection needed (single-channel sites). This is the default.
 * - "slingGrid": Find channel by data-testid in a virtualized A-Z guide grid, scroll via binary search on .guide-cell scrollTop, click the on-now program
 *   cell. Used by Sling TV.
 * - "spectrumGrid": Find channel by callsign or display name in a non-virtualized AngularJS guide grid, extract the Gracenote tmsid from channel logo URLs,
 *   and navigate directly to the watch URL. Caches all ~442 streamable channels on first tune. Used by Spectrum TV.
 * - "coxDirect": Wait for the Comcast Polymer SPA's channelMap to populate, find the target channel by callSign, and call `_watchChannelEventHandler` to switch
 *   channels in-page. A fire-and-forget poll dismisses the Watch Now modal if it appears. Used by Cox Contour TV. Shares implementation with xfinityDirect via
 *   the comcastPolymer factory.
 * - "thumbnailRow": Find channel element using the profile's matchSelector (defaults to image URL matching), click adjacent element on the same row. Used by
 *   USA Network.
 * - "tileClick": Find channel element using the profile's matchSelector (defaults to image URL matching), click tile, then optionally click play button if
 *   playSelector is configured. Used by Disney+.
 * - "xfinityDirect": Wait for the Comcast Polymer SPA's channelMap to populate, find the target channel by callSign, and call `_watchChannelEventHandler` to switch
 *   channels in-page. A fire-and-forget poll dismisses the Watch Now modal if it appears. Used by Xfinity Stream. Shares implementation with coxDirect via the
 *   comcastPolymer factory.
 * - "youtubeGrid": Read every guide row's channel name and live watch id from the guide sections' data, match the channel by name, and navigate directly to
 *   its watch URL. Used by YouTube TV.
 */
export type ChannelSelectionStrategy =
  "coxDirect" | "directvGrid" | "discoveryHub" | "fiosGuide" | "foxGrid" | "guideGrid" | "hboGrid" | "none" | "slingGrid" | "spectrumGrid" | "thumbnailRow" |
  "tileClick" | "xfinityDirect" | "youtubeGrid";

/**
 * Configuration for channel selection behavior within a site profile.
 */
export interface ChannelSelectionConfig {

  // CSS selector for a tab or button to click to reveal the channel list before selection. Some sites hide the channel list behind a tab (e.g., a "Channels" tab
  // in a guide grid). When set, this element is clicked before searching for channel images. Only used by the guideGrid strategy.
  listSelector?: string;

  // CSS selector template for finding the channel element on the page. The placeholder {channel} is replaced with the channel's channelSelector value at runtime
  // (e.g., "img[src*=\"{channel}\"]" becomes "img[src*=\"espn\"]"). Supports any valid CSS selector - match by image src, aria-label, data-testid, title, or any
  // other attribute. Used by the tileClick and thumbnailRow strategies. When absent, these strategies default to image URL matching (img[src*="..."]).
  matchSelector?: string;

  // CSS selector for a play button that must be clicked after selecting a channel entry. Some sites show a playback action overlay after channel selection instead
  // of immediately starting playback. When set, this element is waited for and clicked after the channel entry click. Used by the guideGrid and tileClick strategies.
  playSelector?: string;

  // CSS selector to narrow the DOM search when scrollTarget is set. Combined with scrollTarget, the scroll phase queries elements matching this selector and then
  // filters to the one whose textContent matches scrollTarget. Example: "h4" to search only heading elements. Can be overridden per channel.
  scrollSelector?: string;

  // Text content to match when scrolling a lazy-loaded section into view before channel selection. Some sites (e.g., Disney+) lazy-load channel shelves that only
  // render when scrolled into the viewport. When set, the scroll phase finds an element whose textContent matches this string, scrolls it into view, and waits
  // briefly for lazy content to render. Must be used together with scrollSelector. Can be overridden per channel.
  scrollTarget?: string;

  // Whether to scroll to the bottom of the page before channel selection. Some sites (e.g., Disney+) lazy-load entire page sections that only appear in the DOM
  // after scrolling. When true, the page is scrolled to the bottom to force all lazy content to render before the matchSelector poll begins. Can be overridden
  // per channel.
  scrollToBottom?: boolean;

  // The strategy to use for finding and clicking channel elements.
  strategy: ChannelSelectionStrategy;
}

/* Site profiles define behavior patterns for different streaming site implementations. Television network streaming sites vary widely in their player
 * implementations: some embed video in iframes, others place it directly in the page; some hold several videos at once; some auto-mute videos and fight attempts
 * to unmute them. The profile system captures these behavioral differences as configuration rather than code, making it easy to add support for new sites by
 * defining their characteristics.
 *
 * Profiles support inheritance via the "extends" field, allowing common patterns to be defined once and reused. For example, the "brightcove" profile in
 * config/profiles/siteProfiles.ts extends the "standard" base profile and only overrides the flags Brightcove players need on top of it.
 */

/**
 * One profile category as every surface renders it.
 */
export interface ProfileCategoryInfo {

  // The prose shown under the category's heading in the profile reference and in the custom-profile wizard.
  readonly description: string;

  // The identifier a profile declares in its own category field, and the key categorizeProfiles buckets by.
  readonly key: string;

  // Whether the category's profiles need a channel selector to tune. The dropdown appends a "(needs selector)" note to the label, and the profile reference
  // carries the channel-selector guide inside the category's block.
  readonly requiresSelector: boolean;

  // The category name every surface shows: the dropdown's optgroup label, the profile reference's heading, and the wizard's base-profile headings.
  readonly title: string;
}

/**
 * Every profile category, in the order the profile dropdown, the profile reference, and the custom-profile wizard all display them. Categories group profiles
 * by where PrismCast finds their sites' video, and by special characteristics:
 *
 * - "standard": players whose video plays in the page itself, including the click-to-play, network-wait and multi-video variants.
 * - "embedded": players embedded in an iframe, whose video PrismCast finds by searching the page's frames.
 * - "special": special-purpose profiles like static page capture.
 * - "multiChannel": profiles that need a channel selector for tile or thumbnail-based channel selection.
 * - "custom": user-defined profiles created via the profile builder wizard or imported from service packs.
 *
 * This array is the single definition from which the ProfileCategory type and every rendered category title and description derive, so adding a category is
 * one entry here and the compiler then asks for its bucket everywhere a category is enumerated.
 */
export const PROFILE_CATEGORIES = [
  {

    description: "For single-channel sites whose video plays in the page itself. PrismCast starts the video and styles it to fill the picture.", key: "standard",
    requiresSelector: false, title: "Standard"
  },
  {

    description: "For single-channel sites whose player is embedded in an iframe. PrismCast finds the video inside the frame and styles it to fill the picture.",
    key: "embedded", requiresSelector: false, title: "Embedded"
  },
  {

    description: "For non-standard use cases like static pages without video.", key: "special", requiresSelector: false, title: "Special"
  },
  {

    description: "For sites that host multiple live channels on a single page. These profiles require a channel selector to identify which channel to tune " +
      "to. Set the Channel Selector field in Advanced Options when using these profiles.", key: "multiChannel", requiresSelector: true,
    title: "Multi-Channel"
  },
  {

    description: "User-defined profiles created via the profile builder wizard or imported from service packs.", key: "custom", requiresSelector: false,
    title: "Custom"
  }
] as const satisfies readonly ProfileCategoryInfo[];

/**
 * UI category for profile grouping in dropdowns and reference documentation, derived from PROFILE_CATEGORIES.
 */
export type ProfileCategory = typeof PROFILE_CATEGORIES[number]["key"];

/**
 * Site profile definition with optional flags. All flags are optional because profiles can inherit from other profiles, and only the flags that differ from the
 * parent need to be specified. The DEFAULT_SITE_PROFILE provides baseline values for any flags not set through inheritance.
 */
export interface SiteProfile {

  // UI category for grouping this profile in dropdowns and reference documentation. This is metadata only - it's stripped during profile resolution.
  category?: ProfileCategory;

  // Configuration for channel selection behavior on multi-channel sites. When set, determines how to find and click the desired channel in the site's UI. The
  // strategy property specifies the algorithm used to locate the channel element.
  channelSelection?: ChannelSelectionConfig;

  // The channel slug to match when selecting a channel from a multi-channel player. This is the literal string to find in thumbnail image URLs or other channel
  // identifiers. The value typically comes from the channel definition rather than the profile itself.
  channelSelector?: Nullable<string>;

  // CSS selector for the element to click when clickToPlay is true. Some sites have a play button overlay rather than a clickable video element. When set, this
  // selector is clicked instead of the video element. When not set, the video element itself is clicked.
  clickSelector?: Nullable<string>;

  // Whether the video player requires a click to start playback. Brightcove-based players commonly require this. When true, the stream handler clicks the video
  // element (or clickSelector target) after page load and before waiting for the video to become ready. This simulates user interaction to satisfy autoplay policies.
  clickToPlay?: boolean;

  // CSS selector for an intermittent modal or overlay to dismiss after page load. Some sites (e.g., Paramount+) occasionally display a "Watch Live" or "Continue
  // Watching" prompt that blocks video playback. When set, a background poll checks for this element - an immediate check followed by periodic rechecks - and
  // clicks it if found. The poll runs once per navigated phase (channel discovery, precaching, static capture, tune setup, and the video wait), since
  // browser/page/consent.ts's PHASE_POLICY enables dismissSelector handling uniformly across every phase rather than only the video wait. The poll is fire-and-forget
  // and never blocks navigation.
  dismissSelector?: Nullable<string>;

  // Human-readable description of the profile for documentation purposes. This field is stripped during profile resolution and not included in the resolved
  // profile passed to stream handling code.
  description?: string;

  // Name of another profile to inherit from. The parent profile's flags are applied first, then this profile's flags override them. Inheritance chains can be
  // multiple levels deep. Circular inheritance is detected and prevented during profile resolution.
  extends?: string;

  // Short summary of the profile for dropdown display (max ~40 characters). Used in the UI to provide a brief description alongside the profile name. Falls back
  // to description if not provided.
  summary?: string;

  // CSS selector for a player control to click before the video is styled to fill the capture, for a player whose own layout would otherwise fight the styling
  // (e.g., a "MAXIMIZE" button that takes the player out of a mini-player layout). The video is lowered out of the top layer for the click so the control
  // receives it, and the element is verified to exist before clicking, so toggle buttons that disappear after activation are handled gracefully.
  fullscreenSelector?: Nullable<string>;

  // CSS selector for site-specific overlay elements to hide during capture. When set, a persistent stylesheet is injected into the page that applies
  // "display: none !important" to the matched elements. This is used for player controls, toolbars, or other overlays that remain visible during fullscreen and
  // would otherwise appear in the captured stream. The selector supports standard CSS selector lists (comma-separated for multiple targets).
  hideSelector?: Nullable<string>;

  // Whether to override the video element's volume properties to prevent auto-muting. Some sites (like France 24) aggressively mute videos and fight attempts to
  // unmute them by resetting volume on every state change. When true, we use Object.defineProperty to intercept volume property access and force the video to
  // remain unmuted. This is a heavyweight intervention used only when necessary.
  lockVolumeProperties?: boolean;

  // Whether the video element is embedded in an iframe. When true, the stream handler searches all frames in the page for the video element rather than only the
  // main document. An iframe initialization delay is applied before searching to allow the iframe content to load.
  needsIframeHandling?: boolean;

  // Whether to select the video element by readyState rather than DOM position. Some pages have multiple video elements (ads, previews, the main content). When
  // true, we choose a video with readyState >= 3 (HAVE_FUTURE_DATA) that has not ended rather than just taking the first video in the DOM, and keep to it until
  // it ends, leaves the page, or reads below ready with no source while another video reads ready. This typically selects the actively playing main content rather than
  // preloaded ad content.
  selectReadyVideo?: boolean;

  // Whether this is a static page captured as visual content rather than a video player. When true, the stream handler navigates to the page directly and skips
  // video element detection, playback initialization, and health monitoring. Used for weather displays, information dashboards, and similar non-player pages.
  staticCapture?: boolean;

  // Whether to wait for network idle during page navigation. When true, a load ends at the main frame's own DOMContentLoaded and then waits, bounded, for the
  // network to settle (at most SETTLE_CONCURRENCY requests in flight for SETTLE_IDLE_MS, navigation.ts's approximation of Chrome's network-almost-idle, the
  // requests counted from the page's creation and the quiet window from the settle's start), giving a player that initializes over the network time to finish;
  // a page whose network never settles is used as it stands once the bound lapses. When false, a load ends at the load event.
  waitForNetworkIdle?: boolean;
}

/**
 * Fully-resolved site profile with all flags having concrete values. After resolving inheritance chains and applying defaults, every flag has a definite boolean
 * or string value. This interface is used by stream handling code that needs to check profile flags without worrying about undefined values.
 */
export interface ResolvedSiteProfile {

  // Configuration for channel selection behavior, with strategy defaulting to "none".
  channelSelection: ChannelSelectionConfig;

  // The channel slug to match when selecting a channel, or null if not applicable.
  channelSelector: Nullable<string>;

  // CSS selector for the element to click when clickToPlay is true, or null to click the video element.
  clickSelector: Nullable<string>;

  // Whether to click the video element to initiate playback.
  clickToPlay: boolean;

  // CSS selector for an intermittent modal to dismiss after page load, or null if not applicable.
  dismissSelector: Nullable<string>;

  // CSS selector for a player control to click before the video is styled, or null if not applicable.
  fullscreenSelector: Nullable<string>;

  // CSS selector for overlay elements to hide during capture, or null if not applicable.
  hideSelector: Nullable<string>;

  // Whether to override volume properties to prevent auto-muting.
  lockVolumeProperties: boolean;

  // Maximum continuous playback duration in hours before the site enforces a stream cutoff, or null if the site allows indefinite playback. When set, the monitor
  // proactively reloads the page before this limit expires to maintain uninterrupted streaming. Only full page navigations reset the timer - source reloads do not.
  // This value is sourced from DOMAIN_CONFIG rather than site profiles because it represents a site policy, not a player behavior characteristic.
  maxContinuousPlayback: Nullable<number>;

  // Whether to search iframes for the video element.
  needsIframeHandling: boolean;

  // Whether to choose a video by readyState rather than DOM position, keeping to the chosen one.
  selectReadyVideo: boolean;

  // Whether this is a static page captured as visual content rather than a video player.
  staticCapture: boolean;

  // Per-domain video timeout in milliseconds, or null to use the global CONFIG.streaming.videoTimeout.
  videoTimeout: Nullable<number>;

  // Whether a load ends at the main frame's DOMContentLoaded followed by a bounded network settle, rather than at the load event.
  waitForNetworkIdle: boolean;
}

/**
 * Result of resolving a site profile. Includes both the resolved profile configuration and the name of the profile that was matched. The name indicates whether the
 * profile came from a channel hint, domain-based autodetection, or the default fallback.
 */
export interface ProfileResolutionResult {

  // The profile a channel asked for by name and did not get, present only when channel-selection fallback substituted a different one for it. Absent for ordinary
  // resolution, URL-detected substitutions included, because nothing the channel chose was displaced there. Consumers decide whether that is worth surfacing.
  readonly overriddenProfile?: string;

  // The fully-resolved site profile with all flags having concrete values.
  profile: ResolvedSiteProfile;

  // The name of the matched profile (e.g., "dynamic", "standard", "default").
  profileName: string;
}

/* Service packs allow users to define custom site profiles and domain mappings without modifying source code. These types support the profiles.json storage format,
 * the service pack distribution format for sharing configurations, and the validation pipeline for imports.
 */

/**
 * Domain-level configuration associating domain patterns with site profiles and service display names. Each entry can specify a site profile for behavior
 * configuration and/or a service display name for friendly UI labels. Used by both the builtin site rows under providers/ and user-defined mappings in profiles.json.
 */
export interface DomainConfig {

  // CSS selector for an intermittent modal or overlay to dismiss after page load. Some sites (e.g., Paramount+) occasionally display a "Watch Live" or "Continue
  // Watching" prompt that blocks video playback. When set, a background poll checks for this element - an immediate check followed by periodic rechecks - and
  // clicks it if found. The poll runs once per navigated phase (channel discovery, precaching, static capture, tune setup, and the video wait) via
  // browser/page/consent.ts's startOverlayHandling. Omit for sites without intermittent modals.
  dismissSelector?: string;

  // CSS selector for site-owned overlay elements to hide for every channel on the domain, whatever profile those channels resolve to. A persistent stylesheet
  // applies "display: none !important" to the matched elements, so an overlay that renders late in a session is hidden the moment it appears. Use this where the
  // overlay belongs to the site rather than the player and its close control is unreachable (a cross-origin iframe) or the site re-shows it after a dismissal.
  // Omit for sites with no such overlay.
  hideSelector?: string;

  // Optional URL to a service logo or icon. When specified, tried first before the domain-derived Apple touch icon and favicon fallbacks in the service list, the
  // Sources cell, and the browse modal. Use for services whose favicon or touch icon is missing, low quality, or doesn't represent the brand well.
  iconUrl?: string;

  // URL to navigate to for authentication. Some sites show different login options on their homepage vs their player page. When set, every login on the domain
  // opens this URL in place of the page it was started on: a person's login by channel in place of the channel's streaming URL, by service in place of its
  // sign-in record's start page and by URL in place of the posted URL, and an automatic login's attempt in place of its record's start page. A user mapping
  // that omits it leaves the builtin row's login page for its domain in place, and one that sets it opens its own. Omit for sites where each of those pages
  // is also the correct login page.
  loginUrl?: string;

  // Maximum continuous playback duration in hours before the site enforces a stream cutoff. When set, the playback monitor proactively reloads the page before this
  // limit expires to maintain uninterrupted streaming. Fractional values are supported (e.g., 1.5 for 90 minutes). Omit for sites that allow indefinite playback.
  maxContinuousPlayback?: number;

  // Site profile name for automatic profile detection. When a URL matches this domain, the specified profile is used to configure site-specific behavior
  // (iframe handling, video selection, etc.). Omit for domains that only need a display name.
  profile?: string;

  // Friendly service name shown in the Sources cell, the service list, and labels. When set, this name is used instead of the raw domain string (e.g.,
  // "Hulu" instead of "hulu.com"). Omit to fall back to the concise domain extracted from the URL.
  service?: string;

  // Service list tag for streaming services. Channels whose canonical URL matches a domain with this field are identified as belonging to this streaming
  // service on the service list. Domains that share a tag (e.g., "watch.sling.com" and a hypothetical "sling.com" variant) are treated as the same service.
  // Omit for network-owned sites (abc.com, nbc.com, espn.com, etc.) - they are implicitly tagged "direct".
  serviceTag?: string;

  // Maximum time in milliseconds to wait for the video element to reach a playable state. When set, overrides the global videoTimeout setting for all channels on
  // this domain. Useful for sites with preroll ads or slow player initialization that need more time than the default. Omit to use the global default.
  videoTimeout?: number;
}

/**
 * A site's own setting that stops its profile selection screen from asking again, which the profile picker pass turns on once by pressing the control and then
 * the confirmation the site opens for it.
 */
export interface ProfilePickerDontAsk {

  // CSS selector for the button that confirms the setting, in the dialog the site opens once the control is pressed.
  readonly confirm: string;

  // CSS selector for the control that turns the setting on.
  readonly control: string;

  // The control's label while the setting is off. The control is pressed only while it reads exactly this, because pressing it again turns the setting back off.
  readonly label: string;
}

/**
 * A profile selection screen laid over the page the site loaded, which leaves the page's own address unchanged.
 */
export interface ProfilePickerOverlay {

  readonly kind: "overlay";

  // CSS selector for the screen itself. The screen shows while an element matches it, and it clears once none does.
  readonly selector: string;

  // CSS selector whose first match is the screen's first profile.
  readonly tile: string;
}

/**
 * A profile selection screen the site routes to after its load, recognized by the path it routes to and cleared once the page's path leaves it.
 */
export interface ProfilePickerRoute {

  // The site's own setting that stops the screen from asking again. Omit for sites with no such setting.
  readonly dontAsk?: ProfilePickerDontAsk;

  readonly kind: "route";

  // Path prefixes the site routes to when the chosen profile is locked behind a PIN or a confirmation. A screen that clears onto one of these did not let the
  // profile through. Omit for sites whose profiles cannot be locked.
  readonly lock?: readonly string[];

  // The path prefix the site routes to for the screen.
  readonly path: string;

  // CSS selector whose first match is the screen's first profile.
  readonly tile: string;
}

/**
 * A site's "who's watching" profile selection screen, which the profile picker pass (browser/page/profilePicker.ts) answers with the account's first profile so a tune
 * or a guide read continues past it. A discriminated union on kind, because a site lays the screen over the page it loaded or routes to the screen after
 * its load, and the pass recognizes and clears each kind differently.
 */
export type ProfilePicker = ProfilePickerOverlay | ProfilePickerRoute;

/**
 * A builtin site row, declared in its provider's folder under providers/ or in the rows table beside the folders: everything a user mapping in profiles.json
 * declares, plus the facts about a site's own markup that only a release can keep current, which no user mapping carries.
 */
export interface BuiltinDomainConfig extends DomainConfig {

  // The site's own pages that ask a person for something besides a login, such as a page a TV provider link leads to, which the blocked-page classifier reads
  // beside the sign-in's wall for an address requested on this site. Omit for sites that declare none.
  readonly askPages?: readonly AskPage[];

  // Whether a catalog channel's own site on this tagged domain is a channel website, one with no login or a TV Everywhere sign-in, rather than a subscription service.
  readonly channelWebsite?: boolean;

  // The site's profile selection screen. Omit for sites that never ask which profile is watching.
  readonly profilePicker?: ProfilePicker;

  // The id of the sign-in record a source on this site belongs to, where the row's service tag names no record: a service's own site that lists as a channel
  // website and signs in with the service's one sign-in. The id names a record the registry holds, which it checks at import. Omit for a site whose tag names
  // its record, and for a site whose sources belong to no record.
  readonly signInId?: string;
}

/**
 * Storage format for profiles.json. Contains user-defined site profiles and domain mappings that extend or override the builtin configurations.
 */
export interface UserProfilesFile {

  // User-defined domain-to-profile mappings. Each key is a hostname (e.g., "watch.sling.com") and the value configures which profile and service name to use.
  domains?: Record<string, DomainConfig>;

  // User-defined site profiles. Each key is a profile name (e.g., "huluLive") and the value is a SiteProfile definition with an extends property referencing
  // a builtin profile.
  profiles?: Record<string, SiteProfile>;
}

/**
 * Result of loading user profiles from the profiles.json file.
 */
export interface UserProfilesLoadResult {

  // User-defined domain mappings (empty object if file doesn't exist or parse error).
  domains: Record<string, DomainConfig>;

  // True if the file exists but contains invalid JSON.
  parseError: boolean;

  // Error message if parseError is true.
  parseErrorMessage?: string;

  // User-defined site profiles (empty object if file doesn't exist or parse error).
  profiles: Record<string, SiteProfile>;
}

/**
 * Service pack distribution format. Bundles a profile, domain mapping(s), and optionally channels for a streaming service into a single JSON file. On import,
 * its contents are split and written to profiles.json and channels.json. Its field names are ServicePackFields', which the page's pack preview reads.
 */
export interface ServicePack extends ServicePackFields {

  // Channel definitions to add alongside the profile. Optional - users may want to configure their own channel list.
  channels?: ChannelMap;

  // Domain-to-profile mappings. Optional - users may want to import just a profile to reference from their own domain mappings.
  domains?: Record<string, DomainConfig>;

  // Human-readable service name for display during import.
  name: string;

  // One or more profile definitions. At least one is required.
  profiles: Record<string, SiteProfile>;

  // Format version for future compatibility.
  version: number;
}

/**
 * Validation result for profile and domain imports.
 */
export interface ProfilesValidationResult {

  // Validated domain mappings that passed all checks.
  domains: Record<string, DomainConfig>;

  // Validation error messages describing each issue found.
  errors: string[];

  // Validated profiles that passed all checks.
  profiles: Record<string, SiteProfile>;

  // True if validation passed with no errors.
  valid: boolean;
}
