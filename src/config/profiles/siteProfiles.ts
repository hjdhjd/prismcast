/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * siteProfiles.ts: Site profile definitions for PrismCast.
 */

import type { ResolvedSiteProfile, SiteProfile } from "../../types/index.ts";
import { ownEntry } from "../../utils/index.ts";

/* Streaming sites implement their video players in wildly different ways. Some use standard HTML5 video, others embed players in iframes, and many have unique
 * quirks like auto-muting or several videos on one page. Rather than scattering site-specific conditionals throughout the streaming code, we define "site
 * profiles" that describe each site's behavior in a declarative way.
 *
 * The profile system has four components:
 *
 * 1. SITE_PROFILES: General-purpose behavior configurations that users can select for custom channels. These describe common player implementation patterns and
 *    are shown in UI dropdowns and the service wizard. Profiles can inherit from other profiles using the "extends" property.
 *
 * 2. PROVIDER_PROFILES: Internal profiles tied to specific provider modules (Hulu, YouTube TV, Sling, etc.). These have channel selection strategies and
 *    selectors tightly coupled to a streaming service's DOM structure. They are never shown in user-facing profile lists - users targeting these services should
 *    use the predefined channels directly. Provider profiles can extend general profiles (e.g., standard) and profile resolution checks both tables.
 *
 * 3. DOMAIN_CONFIG: A mapping from domain patterns to site profiles and service display names, composed in providers/registry.ts from each provider's site rows
 *    and the rows table beside them. When streaming a URL, we check if it matches any known domain and use the corresponding profile. Service display names give
 *    friendly labels (e.g., "Hulu" instead of "hulu.com") for the UI source column and service dropdowns. This is the primary mechanism for automatically
 *    selecting the right behavior and generating friendly display names.
 *
 * 4. Channel-level profile hints: Individual channel definitions can specify an explicit profile name, overriding URL-based detection. This is useful when a
 *    channel's URL doesn't match the expected domain pattern, or when the same domain serves multiple channel types that need different handling.
 *
 * Profile resolution happens at stream startup and the resolved profile is passed through the entire streaming pipeline. The profile flags control:
 * - Which player control, if any, to click before the video is styled to fill the capture
 * - Whether to search for video elements in iframes
 * - Which video element to select when multiple exist
 * - Whether to wait for network activity to settle before playback
 * - Whether to lock volume properties to prevent auto-muting
 * - Whether the page is static content (no video element expected)
 *
 * Each profile is named for what PrismCast does for its sites' players, such as searching an embedded frame for the video, waiting for the network to settle,
 * or clicking to start playback. On every profile PrismCast fills the capture by styling the video to the viewport (applyVideoStyles in
 * browser/playback/video/fullscreen.ts), which works from a background tab and leaves whatever application the user has in front of them where it is. The recording's
 * dimensions come from the capture surface the stream declares, which the capture-surface resolver decides beneath the quality preset, not from the browser window, so
 * the styling costs the picture nothing there. A video in a frame is filled the same way: the styling runs on the video in its own document and then on each iframe
 * element on the way up, in that element's parent document, so the picture reaches the top page whatever box the site's own layout gave the iframe. A profile's
 * fullscreenSelector names a player control clicked before the styling, for a player whose own layout would otherwise fight it.
 *
 * When adding support for a new streaming site, first check if an existing profile matches its behavior. Only create a new profile if the site requires unique
 * handling not covered by existing profiles.
 */

/* Each profile defines a set of behavior flags that control how we interact with the video player. Profiles are organized in an inheritance hierarchy based on
 * behavior patterns rather than site ownership. This makes it easier to identify the right profile when adding new channels.
 *
 * Base profiles (no extends):
 * - standard: Sites whose video plays in the page with no extra handling
 * - staticPage: Non-video pages captured as static visual content
 *
 * General derived profiles (extends a base, user-selectable):
 * - dynamic: Network idle wait (extends standard)
 * - multiVideo: Ready-video selection among several videos (extends standard)
 * - clickToPlay: Click to start playback (extends standard)
 * - brightcove: Brightcove players + network idle wait (extends standard)
 * - embeddedPlayer: Iframe handling for players embedded in a frame (extends standard)
 * - multiChannelTiles: Multi-video + auto-play tile channel selection via matchSelector (extends standard)
 * - multiChannelThumbnails: Network idle + multi-video + thumbnail row channel selection via matchSelector (extends dynamic)
 * - embeddedDynamicMultiVideo: Embedded + network idle + multi-video selection (extends embeddedPlayer)
 * - embeddedVolumeLock: Embedded + volume property locking (extends embeddedPlayer)
 *
 * Provider profiles (internal, not user-selectable - in PROVIDER_PROFILES table or registered by provider modules):
 * - coxStream, directvStream, discoveryNetworks, disneyNow, disneyPlus, fiosTV, foxLive, hboMax, huluLive, slingLive, spectrum, xfinityStream, youtubeTV
 *
 * Each profile includes a description field documenting its purpose. This is metadata only - it's stripped during profile resolution and exists purely for
 * documentation.
 */
export const SITE_PROFILES: Record<string, SiteProfile> = {

  // Profile for sites using the Brightcove player platform. Brightcove players require waiting for network activity to settle before the video player is fully
  // initialized. The player dynamically loads its configuration and stream manifest, so waitForNetworkIdle ensures we don't try to interact with the player before
  // it's ready. Uses selectReadyVideo because pages may hold a preroll ad beside the main player: the ad reads ready first and is chosen, and once it ends its
  // src is gone and it reads readyState 0, so the selection gives way to the main player (measured on c-span.org 2026-11-01).
  brightcove: {

    category: "standard",
    description: "Brightcove player sites: PrismCast waits for network activity to settle, so the player is ready before playback starts.",
    extends: "standard",
    selectReadyVideo: true,
    summary: "Brightcove players (network wait)",
    waitForNetworkIdle: true
  },

  // Profile for sites that require clicking to start playback. Some players don't autoplay and need user interaction to begin. Set clickSelector in the profile
  // or channel definition to specify a play button element; otherwise clicks the video element directly.
  clickToPlay: {

    category: "standard",
    clickToPlay: true,
    description: "Sites requiring a click to start playback: PrismCast clicks the video to start it. Use clickSelector for play button overlays.",
    extends: "standard",
    summary: "Click-to-play"
  },

  // Profile for sites that need time for network activity to settle before the player is fully initialized. These sites dynamically load their player and
  // content. The waitForNetworkIdle flag ensures we don't try to interact with the player until all initial network requests have completed.
  dynamic: {

    category: "standard",
    description: "Sites that load their player dynamically: PrismCast waits for network activity to settle before starting playback.",
    extends: "standard",
    summary: "Dynamic sites (network wait)",
    waitForNetworkIdle: true
  },

  // Profile for iframe-embedded players that also have multiple video elements (ads, placeholders, main content) and need network activity to settle. The
  // selectReadyVideo flag ensures we find the video with actual content rather than an ad placeholder. Extends embeddedPlayer for its iframe handling.
  embeddedDynamicMultiVideo: {

    category: "embedded",
    description: "Iframe-embedded players with multiple video elements: PrismCast waits for network activity to settle and selects the video that is ready to play.",
    extends: "embeddedPlayer",
    selectReadyVideo: true,
    summary: "Embedded multi-video (network wait)",
    waitForNetworkIdle: true
  },

  /* Intermediate profile for sites that embed their player in an iframe, an architecture many modern players use to isolate ad content. The video element is not
   * in the main page's DOM, so PrismCast searches every frame to find it.
   *
   * The iframe element's own box on the top page is whatever the site sized it to - a centered player a fraction of the capture surface on many of these sites.
   * The styling fills the frame with the video and then styles each iframe element on the way up in its parent's document, which is what takes the picture past
   * that box and onto the full capture surface.
   */
  embeddedPlayer: {

    category: "embedded",
    description: "Intermediate base profile for iframe-embedded players: PrismCast finds the video inside the frame and fills the picture with it.",
    extends: "standard",
    needsIframeHandling: true,
    summary: "Embedded iframe players"
  },

  // Profile for iframe-embedded players that aggressively mute audio after page load - likely to comply with autoplay policies or for accessibility reasons. Some
  // sites set video.muted = true even after we unmute it. The lockVolumeProperties flag uses Object.defineProperty to override the muted and volume getters/setters,
  // preventing the site from re-muting the video.
  embeddedVolumeLock: {

    category: "embedded",
    description: "Iframe-embedded players that aggressively mute audio after page load: PrismCast locks the volume so the site cannot mute it again.",
    extends: "embeddedPlayer",
    lockVolumeProperties: true,
    summary: "Embedded players that auto-mute"
  },

  // Profile for multi-channel player pages that need both network idle wait and multi-video selection. These pages present multiple channels to choose from, and
  // the channelSelector property in the channel definition specifies which one to select. Extends dynamic to inherit network idle wait behavior. Uses
  // thumbnailRow strategy for channel selection (find channel element via matchSelector, click adjacent show entry).
  multiChannelThumbnails: {

    category: "multiChannel",
    channelSelection: { matchSelector: "img[src*=\"{channel}\" i]", strategy: "thumbnailRow" },
    description: "Multi-channel sites with thumbnail row layout. Channel Selector is interpolated into the matchSelector CSS template to find the channel element.",
    extends: "dynamic",
    selectReadyVideo: true,
    summary: "Multi-channel (thumbnail row, needs selector)"
  },

  // Profile for multi-channel live TV pages that present a shelf of live channel tiles where clicking a tile auto-plays the selected channel. Multi-video
  // selection finds the actively playing stream after channel selection. Does not use iframe handling or network idle wait because these sites serve video
  // directly in the main page and have persistent connections that prevent network idle. No playSelector - tile click is the final action.
  multiChannelTiles: {

    category: "multiChannel",
    channelSelection: { matchSelector: "img[src*=\"{channel}\" i]", strategy: "tileClick" },
    description: "Multi-channel sites with auto-play tile selection. Channel Selector is interpolated into the matchSelector CSS template to find the channel element.",
    extends: "standard",
    selectReadyVideo: true,
    summary: "Multi-channel (auto-play tiles, needs selector)"
  },

  // Profile for sites that load multiple video elements simultaneously - placeholder videos, ad videos, and the main content. We must find the video element that
  // has actually loaded playable data (readyState >= 3) rather than just taking the first video element.
  multiVideo: {

    category: "standard",
    description: "Sites with multiple video elements: PrismCast selects the video that is ready to play rather than the first one on the page.",
    extends: "standard",
    selectReadyVideo: true,
    summary: "Multi-video sites (ready video)"
  },

  // Base profile for sites whose video plays in the page and needs nothing beyond the styling every profile gets, which covers most standard video players.
  standard: {

    category: "standard",
    description: "Base profile for sites whose video plays in the page: PrismCast starts playback and styles the video to fill the picture, with no extra handling.",
    summary: "Standard players (no extra handling)"
  },

  // Profile for non-video pages captured as static visual content. Examples include weather displays (weatherscan.net), maps (windy.com), and diagnostic pages.
  // The staticCapture flag tells the streaming code to navigate directly and skip video element detection, playback initialization, and health monitoring.
  staticPage: {

    category: "special",
    description: "Base profile for non-video pages captured as static visual content.",
    staticCapture: true,
    summary: "Static pages (no video)"
  }
};

/* Each name a builtin profile carried before it took its current one, mapped to that current name. Stored data, imported service packs and channel files, and
 * saved stream URLs that carry a former name still reach the profile it names: each store's schema step rewrites its own names once, each import maps the
 * names it brings in, and a stream request maps its profile override as it reads it.
 */
export const FORMER_PROFILE_NAMES: Readonly<Record<string, string>> = {

  apiMultiVideo: "multiChannelTiles",
  clickToPlayApi: "clickToPlay",
  clickToPlayKeyboard: "clickToPlay",
  fullscreenApi: "standard",
  keyboardDynamic: "dynamic",
  keyboardDynamicMultiVideo: "multiChannelThumbnails",
  keyboardFullscreen: "standard",
  keyboardIframe: "embeddedPlayer",
  keyboardMultiVideo: "multiVideo"
};

/* The current builtin names that were free under the former names, so a custom profile could hold one. In data written under the former names such a name
 * could only name a custom profile, which is why migrateStoredProfileName answers it with that profile's name, <name>-custom.
 */
export const INTRODUCED_PROFILE_NAMES: ReadonlySet<string> = new Set([ "clickToPlay", "dynamic", "multiChannelThumbnails", "multiChannelTiles", "multiVideo",
  "standard" ]);

/**
 * Answers the current name of the builtin profile a former name names, and any other name as it is. A stream request's profile override, an imported service
 * pack and an imported channel file read their profile names through here. The map is read for its own entries alone, because the name is user data: an inherited
 * name such as constructor answers itself.
 * @param name - The profile name.
 * @returns The current builtin name for a former one, or the name itself.
 */
export function currentProfileName(name: string): string {

  return ownEntry(FORMER_PROFILE_NAMES, name) ?? name;
}

/**
 * Answers the name a profile reference in data written under the former builtin names takes under the current ones. A name in INTRODUCED_PROFILE_NAMES could
 * name only a custom profile in that data, so it answers that profile's name, <name>-custom, which profiles.json's schema step gives it. A former builtin name
 * answers its current name, and any other name answers itself. A store's schema step reads this on the data written before that step, and the pack import
 * reads it for the custom name of a pack profile held under an introduced name; in current data the same name names the builtin.
 * @param name - The stored profile name.
 * @returns The name the stored reference takes.
 */
export function migrateStoredProfileName(name: string): string {

  return INTRODUCED_PROFILE_NAMES.has(name) ? name + "-custom" : currentProfileName(name);
}

/* Provider profiles are internal profiles tied to specific provider modules. They have channel selection strategies, selectors, and flags tightly coupled to a
 * specific streaming service's DOM structure and are not user-selectable. They live in a separate table from SITE_PROFILES so that UI-facing code (profile
 * dropdowns, service wizard, profile validation) can show only general-purpose profiles without maintaining an exclusion list. The extends mechanism works across
 * both tables - a provider profile can extend a general profile (e.g., standard) and profile resolution checks both tables transparently.
 */
export const PROVIDER_PROFILES: Record<string, SiteProfile> = {

  // Profile for DisneyNOW (disneynow.com) which has a play button overlay that must be clicked to start playback and multiple video elements on the page.
  disneyNow: {

    category: "standard",
    clickSelector: ".overlay__button button",
    description: "DisneyNOW player with play button overlay and multiple video elements.",
    extends: "clickToPlay",
    selectReadyVideo: true,
    summary: "DisneyNOW player"
  },

  // Profile for Disney+ live channels. The live channel shelf displays tiles with network logos. Clicking a tile opens an entity modal with a "WATCH LIVE" button
  // (playSelector) that must be clicked to start the stream. The player uses Web Components with Shadow DOM for its controls, and its native <toggle-fullscreen>
  // button sits behind that Shadow DOM boundary where Puppeteer cannot click it, which is why the profile carries no fullscreenSelector. The controls toolbar is
  // hidden via hideSelector to prevent it from appearing in the captured stream. Uses selectReadyVideo because the page has multiple video elements (previews,
  // ads, main content).
  disneyPlus: {

    category: "multiChannel",
    channelSelection: {

      matchSelector: "img[src*=\"{channel}\" i]", playSelector: "[data-testid=\"live-modal-watch-live-action-button\"]",
      scrollToBottom: true, strategy: "tileClick"
    },
    description: "Disney+ live channels with tile selection and play button modal. Channel Selector is interpolated into matchSelector to find the element.",
    extends: "standard",
    hideSelector: ".controls__footer__wrapper",
    selectReadyVideo: true,
    summary: "Disney+ (tile + play button, needs selector)"
  }
};

// Provider module profiles registered at import time via registerProviderModuleProfile(). Provider modules define their profiles alongside their tuning code and
// register them here so the profile resolution system can find them without importing from browser/tuning/channelSelection.ts (which would create circular dependencies).
const providerModuleProfiles = new Map<string, SiteProfile>();

/**
 * Registers a provider module's profile. Called by the coordinator in channelSelection.ts at module evaluation time to make provider profiles available to the
 * profile resolution system. This avoids circular dependencies - siteProfiles.ts doesn't need to import from browser/ modules.
 * @param name - The profile name (e.g., "huluLive", "slingLive").
 * @param profile - The SiteProfile definition.
 */
export function registerProviderModuleProfile(name: string, profile: SiteProfile): void {

  if(Object.hasOwn(SITE_PROFILES, name) || Object.hasOwn(PROVIDER_PROFILES, name)) {

    throw new Error("Provider module profile '" + name + "' collides with an existing static profile. Use a unique profileName.");
  }

  providerModuleProfiles.set(name, profile);
}

/**
 * Looks up a builtin profile by name, checking the general SITE_PROFILES table, the static PROVIDER_PROFILES table, and dynamically registered provider module
 * profiles. This is the single lookup function for all builtin profile resolution - callers should use this instead of accessing any table directly. A profile
 * name is user data, so each table answers only its own entries: an inherited name such as toString names no builtin profile.
 * @param name - The profile name to look up.
 * @returns The matching SiteProfile, or undefined if not found in any source.
 */
export function getBuiltinProfile(name: string): SiteProfile | undefined {

  return ownEntry(SITE_PROFILES, name) ?? ownEntry(PROVIDER_PROFILES, name) ?? providerModuleProfiles.get(name);
}

/**
 * Returns true if the given profile name is a provider-specific profile (either in the static PROVIDER_PROFILES table or registered by a provider module). Used
 * by user profile validation to prevent users from extending provider-specific profiles that are tightly coupled to a streaming service's DOM structure.
 * @param name - The profile name to check.
 * @returns True if the profile is a provider profile.
 */
export function isProviderProfile(name: string): boolean {

  return Object.hasOwn(PROVIDER_PROFILES, name) || providerModuleProfiles.has(name);
}

/**
 * Returns all registered provider module profiles as an iterable of [name, profile] pairs. Used by the validation system to include dynamically registered
 * profiles in inheritance chain checks.
 * @returns Iterable of [name, SiteProfile] pairs.
 */
export function getRegisteredProviderModuleProfiles(): IterableIterator<[string, SiteProfile]> {

  return providerModuleProfiles.entries();
}

/* The default profile provides baseline behavior for sites not explicitly listed in the domain mapping or channel definitions. These settings work for most
 * standard HTML5 video players that follow common conventions. Each flag is explicitly set to its default value for documentation purposes and to ensure
 * predictable behavior - we don't rely on implicit defaults.
 *
 * Sites matching the default profile:
 * - Use standard HTML5 video without iframe embedding
 * - Have a single video element on the page
 * - Don't require clicking to start playback
 * - Don't auto-mute aggressively
 * - Don't require waiting for network activity
 * - Have video content (not static pages)
 *
 * Every profile's capture is filled by CSS styling, so the default clicks no player control: a profile names one only where its player's own layout would
 * otherwise fight the styling. The module walkthrough above states the rule in full.
 */

export const DEFAULT_SITE_PROFILE: ResolvedSiteProfile = {

  // No channel selection - single-channel sites don't need it.
  channelSelection: { strategy: "none" },

  // No channel selector - this is only used for multi-channel player pages.
  channelSelector: null,

  // No click selector - when clickToPlay is true, click the video element by default.
  clickSelector: null,

  // Don't click to play - most sites start automatically or via other mechanisms.
  clickToPlay: false,

  // No dismiss selector - most sites don't show intermittent modals.
  dismissSelector: null,

  // No player control to click - a player's own control is clicked before the styling only where a profile names one.
  fullscreenSelector: null,

  // No overlay hiding - most sites don't have persistent overlays during fullscreen.
  hideSelector: null,

  // Don't lock volume properties - most sites don't aggressively mute.
  lockVolumeProperties: false,

  // No continuous playback limit - most sites allow indefinite streaming.
  maxContinuousPlayback: null,

  // Don't search iframes - assume video is in main page DOM.
  needsIframeHandling: false,

  // Use first video element - assume only one video exists.
  selectReadyVideo: false,

  // Not a static page capture - wait for video element and monitor playback.
  staticCapture: false,

  // No per-domain video timeout override - use the global default.
  videoTimeout: null,

  // Don't wait for network idle - assume player is ready on page load.
  waitForNetworkIdle: false
};
