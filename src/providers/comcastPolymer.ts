/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * comcastPolymer.ts: Shared Comcast Polymer SPA factory for providers built on the TV-APP platform (Xfinity Stream, Cox Contour TV).
 */

import type { CDPSession, HTTPResponse, Page } from "puppeteer-core";
import type { ChannelSelectionProfile, ChannelSelectionStrategy, ChannelSelectorResult, DiscoveredChannel, GuideLineup, GuideRunOptions, Nullable,
  ProviderModule, SignIn } from "../types/index.ts";
import { LOG, evaluateWithAbort, formatError, withDisposingBound, withEvaluateBound } from "../utils/index.ts";
import { installOncePerPage, logAvailableChannels, normalizeChannelName, untilRead, untilSelector, waitOnGuide, walkIntoDraft } from "../browser/tuning/shared.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { PageWaitSlice } from "../browser/page/pageWait.ts";
import type { ProviderChannelCacheTarget } from "../browser/tuning/cache.ts";
import { createProviderChannelCache } from "../browser/tuning/cache.ts";
import { loadDocument } from "../browser/page/navigation.ts";
import { logAutoDismiss } from "../browser/page/consent.ts";
import { systemClock } from "homebridge-plugin-utils";

/* Comcast's Polymer SPA (`TV-APP`) manages channel playback via an internal `channelMap` object. The `channelMap.channels` property is populated from the channelmap
 * API during page load and contains the complete channel lineup. Calling `_watchChannelEventHandler(null, { channel })` on the `TV-APP` element switches channels
 * in-page in ~2-3 seconds - matching native browser performance. This avoids the ~15-second cost of full page navigation.
 *
 * The channelmap API at xtvapi.cloudtv.comcast.net returns the complete channel lineup in a single response during guide page load. We intercept this response to
 * populate a Node-side channel cache for name matching and channel discovery. At tune time, the strategy waits for the SPA's `channelMap.channels` to populate,
 * looks up the target channel by callSign, and invokes `_watchChannelEventHandler` via `page.evaluate()`.
 *
 * Some entertainment channels (e.g., Discovery) display a "Watch Now" modal button after the SPA switches channels. A fire-and-forget poll detects and clicks this
 * button concurrently with `waitForVideoReady`. News channels (e.g., CNN) auto-play without any modal.
 *
 * Multiple providers (Xfinity Stream, Cox Contour TV) share this Polymer SPA platform. The `createComcastPolymerProvider` factory creates isolated provider instances
 * with separate channel caches and channelmap response caches, parameterized by guide URL, branding, and strategy name.
 *
 * Tuning flow:
 * 1. resolveDirectUrl: sets up channelmap API response interception and opens the channelmap replay (once per page), a page-scoped CDP session that pauses only
 *    channelmap requests, returning null. On warm tunes the replay serves the cached channelmap response instantly, eliminating the 3-5s network round-trip, and
 *    every other request the guide makes loads untouched.
 * 2. The tune path (initial setup in streaming/setup/pageCapture.ts, or tuneToChannel in playback.ts on recovery) navigates to the guide URL, loading the Polymer SPA.
 * 3. The guide load's responses reach the interception: its document starts a new load, its home status says whether the service counts the connection as the
 *    account's home network, and its channelmap response files the lineup that status calls for. A status reading away from home files only TV Everywhere records,
 *    and every other answer, or none, files the home lineup.
 * 4. directStrategy: waits for `TV-APP.channelMap.channels` to populate and for the Node-side lineup to match this load's status, finds the target channel by
 *    callSign, and calls `_watchChannelEventHandler`.
 * 5. A fire-and-forget poll watches for a visible "Watch Now" modal button and clicks it if it appears.
 * 6. initializePlayback continues with waitForVideoReady, fullscreen, etc.
 */

// Narrow type for the Comcast TV-APP Polymer Web Component. The actual element has a much broader API, but we only access these properties. Used in page.evaluate()
// calls to provide type-safe access to the Polymer element's internal properties. The channels property is typed as nullable because the Polymer SPA sets it to null
// during initialization before the channelmap API response populates it...the runtime value passes through undefined -> null -> empty object -> populated object.
interface TvApp {

  channelMap?: { channels?: Record<string, { callSign?: string; isTve?: boolean } | null> | null };
  _watchChannelEventHandler: (event: null, data: { channel: unknown }) => void;
}

// URL pattern for the channelmap API response. Matched against response URLs to identify channelmap data. Shared across all Comcast Polymer providers - the same
// backend serves both Xfinity and Cox subscribers, returning subscriber-specific entitled channel lineups based on authentication.
const CHANNELMAP_API_PATTERN = "xtvapi.cloudtv.comcast.net/channelmap";

// URL pattern for the response that reports whether the service counts the connection as the account's home network. The guide asks for it on every load, and the
// same backend answers it for every provider on this platform.
const HOME_STATUS_API_PATTERN = "xtvapi.cloudtv.comcast.net/partner/drm";

// The home status that changes the lineup. Only this literal does...every other value, and no answer at all, keeps the home lineup.
const AWAY_FROM_HOME_STATUS = "out-of-home";

// Polling interval for cold-cache wait. 200ms balances responsiveness against CPU overhead.
const CACHE_POLL_INTERVAL = 200;

// Broadcast network verbose names from callSignVoiceOverHint, mapped to standard abbreviations. Used to identify local affiliates and set the display name and
// affiliate to the network abbreviation rather than the verbose name; the channelSelector always remains the raw callSign for guaranteed uniqueness.
const BROADCAST_HINTS: Record<string, string> = {

  "american broadcasting company": "ABC",
  "columbia broadcasting system": "CBS",
  "fox broadcasting company": "Fox",
  "national broadcasting company": "NBC",
  "public broadcasting service": "PBS"
};

// Audio-only channel brand prefixes to skip during channelmap processing. These channels produce static screens with music and are not useful for video capture.
// Matched against the lowercased branchOf/company/callSign field using prefix comparison to catch genre variants (e.g., "Music Choice Hip-Hop").
const AUDIO_ONLY_PREFIXES = [ "music choice", "stingray" ];

// Base technology suffixes for Comcast callSigns. Each base suffix may have a Pacific timezone variant with "p" appended (e.g., "hd" -> "hdp", "h" -> "hp").
// Single-character base suffixes also support a reverse convention where "p" is prepended (e.g., "h" -> "ph") - observed in STARZ Encore channels (STZEAPH).
// The reverse convention only applies to single-character suffixes; multi-character suffixes always use the forward convention (e.g., "hdp" not "phd").
// CALLSIGN_SUFFIXES is derived from this array with all Pacific variants and base suffixes sorted by length descending to ensure longest-match-first stripping
// (e.g., CNNHDP must strip "hdp" to CNN, not "hd" to CNNP). Intentionally excludes "d" as a base suffix - it appears as a meaningful part of callSigns (ESPND)
// rather than a pure technology suffix, causing cache key collisions with unrelated channels.
const BASE_SUFFIXES = [ "str", "hd", "h", "dt" ];

// Full suffix list for stripping, derived from BASE_SUFFIXES. Forward Pacific variants (base + "p") are generated for all base suffixes. Reverse Pacific
// variants ("p" + base) are generated only for single-character base suffixes where the convention is observed. Sorted by length descending to ensure
// longest-match-first ordering, with alphabetical tiebreaking within the same length.
const CALLSIGN_SUFFIXES =
  [...new Set([
    ...BASE_SUFFIXES.map((s) => s + "p"),
    ...BASE_SUFFIXES.filter((s) => s.length === 1).map((s) => "p" + s),
    ...BASE_SUFFIXES
  ])].sort((a, b) => (b.length - a.length) || a.localeCompare(b));

// Duration in milliseconds to poll for the Watch Now modal button, after which the modal is assumed not to be coming for this channel. Set well beyond the
// ~2-3 second in-page channel switch the modal follows, giving it room to render on slower channels without the fire-and-forget poll running indefinitely.
const WATCH_NOW_POLL_DURATION = 5000;

// Interval in milliseconds between Watch Now modal poll checks. Mirrors the overlay-handling poll cadence in browser/page/consent.ts (OVERLAY_POLL_INTERVAL).
const WATCH_NOW_POLL_INTERVAL = 500;

// Unified channel cache entry combining discovery metadata and tuning data.
interface ChannelEntry {

  // True for an entry filed while the service reports the connection as away from the account's home network, so a tune switches to the channel's TV Everywhere
  // record. Every entry of a lineup reads the same, which is how a read tells which kind of lineup a cache holds.
  awayRecord: boolean;

  // CallSign for SPA channel lookup (e.g., "CNNHD", "ESPND", "CNNHDP").
  callSign: string;

  // Channel number from the channelmap API. Used to resolve ties between multiple local broadcast affiliates sharing the same network (e.g., KAAAD ch 168 vs
  // KBBBD ch 167 for PBS) - lowest channel number wins.
  channelNumber: number;

  // Discovery output for the channels API.
  discovered: DiscoveredChannel;

  // True for Pacific timezone variant entries (callSign ends with a Pacific suffix like "hdp", "hp", or "ph"). Read by shouldClaimSharedKey past a key's kind:
  // a non-Pacific entry takes a key a Pacific entry holds, on the call-sign, stripped and branchOf keys alike, ensuring that display-name-based lookups (e.g.,
  // "A&E") resolve to the primary East feed rather than the Pacific variant.
  pacific: boolean;
}

// How one channelmap response claimed a cache key: the pass that wrote it and whether the key came from the channel's own call sign (the call sign or its
// stripped form) or from its branch name. A later claim on the key in the same response is decided by these.
interface KeyClaim {

  readonly kind: "branch" | "callSign";
  readonly pass: number;
}

// What filing one entry takes: the entry and the names its keys derive from, the map it is filed in, and the response's record of its claims with the pass
// the entry is filed in.
interface ChannelEntryFiling {

  // The broadcast network abbreviation (e.g., "NBC") for a local affiliate, absent for a non-broadcast channel.
  readonly affiliate?: string;

  // The branchOf/company/callSign value from the API.
  readonly branchOf: string;

  // The raw callSign string, already validated non-null by the caller.
  readonly callSign: string;

  // The response's record of how it claimed each key, which each claim reads and extends.
  readonly claims: Map<string, KeyClaim>;

  // The unified cache entry to store.
  readonly entry: ChannelEntry;

  // The pass the entry is filed in.
  readonly pass: number;

  // The map the entry is filed in: the live cache's on a tune, the walk's draft's on a discovery walk.
  readonly target: Map<string, ChannelEntry>;
}

// What deciding a claim on a cache key reads: the key's holder and how this response claimed it, against the entry claiming it and its claim.
interface SharedKeyClaim {

  // How this response claimed the key, or undefined when it has not.
  readonly existingClaim: KeyClaim | undefined;

  // The entry currently holding the key, or undefined if the key is unclaimed.
  readonly existingEntry: ChannelEntry | undefined;

  // The pass and the kind of the new claim.
  readonly newClaim: KeyClaim;

  // The entry attempting to claim the key.
  readonly newEntry: ChannelEntry;
}

/* Raw channel structure from the channelmap API response. Only the fields we consume are typed here. The API returns many more fields per channel - we omit them
 * rather than maintaining a complete schema for an external API that may evolve.
 */
interface ApiChannel {

  _links?: { self?: { href?: string }; tveVariant?: { href?: string } };
  "branchOf/company/callSign"?: string;
  callSign?: string;
  callSignVoiceOverHint?: string;
  entitled?: boolean;
  isHD?: boolean;
  isTve?: boolean;
  number?: number;
}

// Channelmap API response structure.
interface ChannelmapResponse {

  _embedded?: {

    channels?: ApiChannel[];
  };
}

// The one field of the home status response the lineup reads. The rest of the body is account data, which is never read, logged or kept.
interface HomeStatusResponse {

  tokenSummary?: { inHomeStatus?: string };
}

// What one guide load has read so far. A page's listener starts a new one at each document its main frame loads, so a status never outlives its load.
interface GuideLoad {

  // Whether this load's home status reads as away from home, or null until a status reads.
  away: Nullable<boolean>;

  // This load's lineup response, held only while its status is unread, so a status landing after it can file it again. That status drops it, so a page holds no body
  // once its status has read.
  lineup: Nullable<string>;
}

// The fields of CDP's Fetch.requestPaused event the channelmap replay reads, modeled structurally as the tab network observer models its events, so the handler
// is typed without leaning on Puppeteer's internal protocol types.
interface PausedRequest {

  readonly request: { readonly url: string };
  readonly requestId: string;
}

/**
 * Configuration for creating a Comcast Polymer SPA provider instance. Each field parameterizes a provider-specific value that differs between Xfinity Stream
 * and Cox Contour TV while sharing all underlying Polymer SPA logic.
 */
export interface ComcastPolymerProviderConfig {

  // Debug log category (e.g., "tuning:xfinity", "tuning:cox"). Must have a corresponding entry in DEBUG_CATEGORIES in debugFilter.ts.
  debugCategory: string;

  // Guide page URL where the channelmap API fires automatically on page load (e.g., "https://www.xfinity.com/stream/listings").
  guideUrl: string;

  // Channel preset suffix for logAvailableChannels (e.g., "-xfinity", "-cox").
  presetSuffix: string;

  // Profile description text shown in the provider setup UI.
  profileDescription: string;

  // Profile name for DOMAIN_CONFIG registration (e.g., "xfinityStream", "coxStream").
  profileName: string;

  // Profile summary text shown in profile selection.
  profileSummary: string;

  // The provider's sign-in record, passed through to the provider module. Each provider on this platform signs a visitor in through a page of its own, so each
  // names its own record. The record's name is the provider's human-readable label (e.g., "Xfinity Stream", "Cox Contour TV") and its id the provider's slug for
  // API endpoints and service list matching (e.g., "xfinity", "cox"), so a provider states its identity once.
  signIn: SignIn;

  // Channel selection strategy name for the site profile (e.g., "xfinityDirect", "coxDirect").
  strategyName: ChannelSelectionStrategy;
}

/**
 * Strips common Comcast callSign suffixes to produce a normalized lookup key. Strips the first matching suffix from the end of the callSign, but only when the
 * remaining string is at least 2 characters. The output is always lowercased: CNNHD->cnn, AESTR->ae, CNNHDP->cnn, BRAVOHP->bravo, STZEAPH->stzea, KEEEDTP->keee.
 * @param callSign - The raw callSign from the channelmap API.
 * @returns The lowercased callSign with its first matching suffix removed, or the lowercased callSign when no suffix matched or stripping would leave fewer than
 *   2 characters.
 */
function stripCallSignSuffix(callSign: string): string {

  const lower = callSign.toLowerCase();

  for(const suffix of CALLSIGN_SUFFIXES) {

    if(lower.endsWith(suffix) && ((lower.length - suffix.length) >= 2)) {

      return lower.slice(0, -suffix.length);
    }
  }

  return lower;
}

/**
 * Determines whether a callSign represents a Pacific timezone variant. A callSign is Pacific if it ends with "p" adjacent to a recognized base technology
 * suffix: forward (base + "p", e.g., "hdp", "hp") for all base suffixes, or reverse ("p" + base, e.g., "ph") for single-character base suffixes only. Both
 * conventions appear in the Comcast channelmap - AETVHDP and BRAVOHP use the forward convention, while STZEAPH uses the reverse convention. Derived from
 * BASE_SUFFIXES so adding a new technology suffix automatically enables Pacific detection.
 * @param callSign - The raw callSign from the channelmap API.
 * @returns True if the callSign ends with a recognized Pacific suffix (e.g., "hdp", "hp", "ph").
 */
function isPacificCallSign(callSign: string): boolean {

  const lower = callSign.toLowerCase();

  return BASE_SUFFIXES.some((base) => {

    const forward = base + "p";

    if(lower.endsWith(forward) && ((lower.length - forward.length) >= 2)) {

      return true;
    }

    // Reverse convention (e.g., "ph") only applies to single-character base suffixes. Multi-character reverse suffixes like "phd" would falsely match
    // callSigns whose base happens to end in "p" (e.g., a hypothetical ALPHD matching "p" + "hd").
    if(base.length === 1) {

      const reverse = "p" + base;

      return lower.endsWith(reverse) && ((lower.length - reverse.length) >= 2);
    }

    return false;
  });
}

/**
 * Options for untilFilled().
 */
interface FillWaitOptions {

  // The clock the read cadence runs on. Defaults to the system clock; a wait hands the clock its tune or its guide read was handed.
  readonly clock?: Clock;

  // Answers whether what the map holds is what the wait is for, read only once the map holds an entry. By default anything it holds is.
  readonly current?: () => boolean;
}

/**
 * Builds a guide wait's readiness for a Node-side cache the page's responses fill: it reads the cache on the cold-cache cadence until it holds an entry the wait
 * can use.
 * @param cache - The map the page's responses fill.
 * @param options - The clock the cadence runs on and what the map must hold. See FillWaitOptions.
 * @returns The readiness.
 */
function untilFilled(cache: ReadonlyMap<string, unknown>, { clock = systemClock, current = (): boolean => true }: FillWaitOptions = {}):
(slice: PageWaitSlice) => Promise<boolean> {

  return untilRead({ cadenceMs: CACHE_POLL_INTERVAL, clock, read: async (): Promise<boolean> => (cache.size > 0) && current(),
    until: (filled: boolean): boolean => filled });
}

/**
 * Answers which kind of lineup a map holds, from the mark every entry of a lineup carries. Reading it from the entries keeps a second flag from drifting, and a clear
 * resets it, since an empty map reads home.
 * @param lineup - The map a lineup is filed in.
 * @returns True when the map holds a lineup filed away from home, and false when it holds a home lineup or nothing.
 */
function holdsAwayLineup(lineup: ReadonlyMap<string, ChannelEntry>): boolean {

  return lineup.values().next().value?.awayRecord === true;
}

/**
 * Creates a complete ProviderModule for a Comcast Polymer SPA provider. Each invocation creates isolated per-provider state (channel cache with its own
 * completeness mark, channelmap response cache) so multiple providers sharing the same platform do not interfere with each other.
 * @param config - Provider-specific configuration values.
 * @returns A fully configured ProviderModule ready for registration in the coordinator.
 */
export function createComcastPolymerProvider(config: ComcastPolymerProviderConfig): ProviderModule {

  // Per-provider mutable state. Each provider instance gets its own channel cache and channelmap response cache, isolated via closure scope.

  // Unified channel cache. Maps lookup keys, lowercased call signs and normalized names, to combined discovery and tuning data. Multiple keys may reference the
  // same entry (callSign, stripped callSign, branchOf name). A tune's channelmap interception fills it directly, and a discovery walk reads into a draft that
  // replaces it whole once the walk's read succeeds. Cleared on browser disconnect via clearCache(). Only a complete channelmap API response marks the lineup
  // complete, so a partially-populated cache is never served as the whole lineup.
  const channelCache = createProviderChannelCache<ChannelEntry>((entry) => entry.discovered);

  // The replay cells: the channelmap API response the replay serves on warm tunes. Each successful channelmap response overwrites them, so they hold the latest
  // one. Only a paused request for the exact URL held here is fulfilled from them, with the headers held beside it, and every other paused request continues to
  // the network. The SPA makes multiple requests to URLs matching the channelmap pattern and only one is the actual channel lineup, so the replayed URL is the
  // lineup's only when the lineup is the last matching 200 response.
  let cachedBody: Nullable<string> = null;
  let cachedUrl: Nullable<string> = null;
  let cachedHeaders: Record<string, string> = {};

  // Tracks which pages have response interception listeners registered to avoid duplicate registrations.
  const pagesWithListeners = new WeakSet<Page>();

  // The guide load each page is on. Keyed by page, so it dies with the page.
  const guideLoads = new WeakMap<Page, GuideLoad>();

  /**
   * Determines whether an entry claims a cache key another entry may already hold. A key's kind decides only within one pass: there a key from a channel's own
   * call sign outranks one from a sibling's branch name, so a sibling network named after a channel (ESPN2 under "ESPN") never takes that channel's own key in
   * the same tier. Everywhere else - across passes, between claims of one kind, and on a key this response holds no claim on (one an earlier response filed,
   * or a local affiliate's network key) - a non-Pacific entry takes a key a Pacific entry holds, so a display-name lookup resolves to the East feed, and
   * otherwise the first write stands. An earlier pass's claim therefore yields only to an East feed taking a Pacific feed's key, whatever the kind of each claim.
   * @param claim - The key's holder and this response's claim on it, and the entry claiming it with its claim. See SharedKeyClaim.
   * @returns True if the new entry should claim the key.
   */
  function shouldClaimSharedKey({ existingClaim, existingEntry, newClaim, newEntry }: SharedKeyClaim): boolean {

    if(!existingEntry) {

      return true;
    }

    if((existingClaim?.pass === newClaim.pass) && (existingClaim.kind !== newClaim.kind)) {

      return newClaim.kind === "callSign";
    }

    return existingEntry.pacific && !newEntry.pacific;
  }

  /**
   * Caches a single channel entry with multi-key lookups. Creates a cache key for each of the following when applicable: lowercased callSign, stripped
   * callSign with common suffixes removed, normalized branchOf/company/callSign, and broadcast network abbreviation for local affiliates.
   *
   * The call-sign keys (the call sign and its stripped form) and the branch key each claim through shouldClaimSharedKey, which states the order, and each claim
   * is recorded with its pass and kind so a later claim on the key reads it. Broadcast network keys use unconditional write so local affiliates override
   * national feeds, and they clear any claim recorded on the key, since the key is the affiliate's rather than a call sign's or a branch's.
   * @param filing - The entry, the names its keys derive from, the map it is filed in, and the response's claims with the entry's pass. See ChannelEntryFiling.
   * @returns True if the entry was cached (at least one key written), false if all keys were already occupied.
   */
  function cacheChannelEntry({ affiliate, branchOf, callSign, claims, entry, pass, target }: ChannelEntryFiling): boolean {

    const callSignLower = callSign.toLowerCase();
    let keysWritten = 0;

    const claimKey = (key: string, kind: KeyClaim["kind"]): void => {

      const claim: KeyClaim = { kind, pass };

      if(shouldClaimSharedKey({ existingClaim: claims.get(key), existingEntry: target.get(key), newClaim: claim, newEntry: entry })) {

        target.set(key, entry);
        claims.set(key, claim);
        keysWritten++;
      }
    };

    // Primary key: lowercased callSign (e.g., "cnnhd").
    claimKey(callSignLower, "callSign");

    // Secondary key: stripped callSign with common suffixes removed (e.g., "cnn" from "cnnhd" or "cnnhdp").
    const strippedKey = stripCallSignSuffix(callSign);

    if(strippedKey !== callSignLower) {

      claimKey(strippedKey, "callSign");
    }

    // Tertiary key: normalized branchOf/company/callSign (e.g., "cnn", "animal planet").
    if(branchOf) {

      const branchKey = normalizeChannelName(branchOf);

      if((branchKey !== callSignLower) && (branchKey !== strippedKey)) {

        claimKey(branchKey, "branch");
      }
    }

    // Broadcast network key (e.g., "nbc", "abc"). Unconditional write ensures local affiliates override any previously-cached national entry for the same network.
    if(affiliate) {

      const networkKey = affiliate.toLowerCase();

      target.set(networkKey, entry);
      claims.delete(networkKey);
      keysWritten++;
    }

    return keysWritten > 0;
  }

  /**
   * Processes a channelmap API response and populates the unified channel cache using tiered entitlement filtering. The home lineup's tiers, from highest to lowest
   * priority: non-TVE HD entitled first (cable HD - optimal for a home-network server), then TVE entitled (fallback for channels without a cable HD entry), then
   * non-TVE SD entitled (safety net for SD-only channels). Away from home, cable is what cannot play, so the away lineup is the TVE entitled tier alone and a channel
   * with no such record is left out. All passes share a single seenCallSigns set for exact callSign deduplication, and one record of how each key was claimed. A
   * key's kind decides only within a pass, where a channel's own call sign outranks a sibling's branch name; across passes the East-feed preference and the first
   * write decide, so a lower-tier entry takes a key a higher tier claimed only as an East feed taking a Pacific feed's key (shouldClaimSharedKey states the order).
   *
   * A read for the other kind of lineup than the target holds replaces that lineup whole, and one holding no channel for this status leaves it as it is, so the
   * entries of a map are always of one kind. Reads of one kind merge. Away from home, a channel's own call sign also answers for the TV Everywhere record its
   * tveVariant link names when that record goes by another, so a selector saved from the home lineup still resolves.
   *
   * Local affiliates are detected via callSignVoiceOverHint matching against BROADCAST_HINTS and preferred over national feeds (e.g., local KCCCD over national
   * WFFFD1 for ABC). Local identification uses a pre-scan of non-TVE entries - stations present in the non-TVE lineup are local to the subscriber's market.
   * Sub-feeds (DATLN, TODAY) sharing the same voiceOverHint as the primary affiliate are deduplicated by the broadcast network key guard.
   *
   * Pacific timezone variants (callSigns ending with a Pacific suffix like "hdp", "hp", or "ph") are detected via isPacificCallSign and labeled with " (Pacific)"
   * in the display name, matching the convention from generatePacificDefinitions() in the predefined channel system. Non-Pacific entries take priority over Pacific
   * entries for every key an entry claims - its call sign, its stripped call sign and its branch name alike - via shouldClaimSharedKey, ensuring that
   * display-name-based lookups resolve to the East feed.
   * @param data - The parsed channelmap API response.
   * @param target - The cache the response fills and marks complete: the live cache on a tune, the walk's draft on a discovery walk.
   * @param away - Whether this guide load's home status reads as away from home.
   */
  function processChannelmapResponse(data: ChannelmapResponse, target: ProviderChannelCacheTarget<ChannelEntry>, away: boolean): void {

    const channels = data._embedded?.channels;

    if(!Array.isArray(channels)) {

      return;
    }

    LOG.debug(config.debugCategory, "Channelmap API: filing the %s lineup.", away ? "away" : "home");

    // Pre-scan for non-TVE local broadcast callSigns. These identify which entries are local affiliates vs national feeds. Non-TVE entries are always local to the
    // subscriber's market, so an entry whose callSign also appears in the non-TVE lineup is the local affiliate for that broadcast network.
    const localBroadcastCallSigns = new Set<string>();

    for(const channel of channels) {

      if(channel.isTve || !channel.callSign || !channel.callSignVoiceOverHint) {

        continue;
      }

      const hint = channel.callSignVoiceOverHint.toLowerCase();

      if(BROADCAST_HINTS[hint]) {

        localBroadcastCallSigns.add(channel.callSign.toLowerCase());
      }
    }

    // Track callSigns we have already processed to enforce first-write-wins deduplication across all passes.
    const seenCallSigns = new Set<string>();
    const claims = new Map<string, KeyClaim>();
    let count = 0;

    // Tiered filtering, one pass per tier in priority order. Each pass processes channels matching specific criteria. All passes share seenCallSigns for exact
    // callSign dedup and use the same entry creation and caching logic. Each claim records its pass's index, because a key's kind decides only between claims of
    // one pass; across passes the East-feed preference and the first write decide.
    const tveEntitled = { filter: (ch: ApiChannel): boolean => (ch.isTve === true) && (ch.entitled === true) };

    const passes: { filter: (ch: ApiChannel) => boolean }[] = away ? [tveEntitled] : [

      // Pass 1: Non-TVE HD entitled. Cable HD channels - the primary version for a home-network server, and the home lineup's first tier. Includes channels like PBS
      // (KAAAD) and CW (KDDDD) that have no TVE entries at all, plus HD cable variants of channels that also have TVE entries. The away lineup has no cable tier, because
      // a cable record is what a connection away from home cannot play, so its only pass is the TVE tier.
      { filter: (ch): boolean => !ch.isTve && (ch.isHD === true) && (ch.entitled === true) },

      // Pass 2: TVE entitled. TV Everywhere channels that work from any network. Serves as fallback for channels without a cable HD entry.
      tveEntitled,

      // Pass 3: Non-TVE SD entitled. Safety net for SD-only channels with no HD or TVE variant (e.g., PBS World, local digital subchannels).
      { filter: (ch): boolean => !ch.isTve && !ch.isHD && (ch.entitled === true) }
    ];

    // A read for the other kind of lineup than the target holds replaces it whole, and a read holding no channel for this status leaves it as it is.
    if((holdsAwayLineup(target.map) !== away) && channels.some((channel) => passes.some(({ filter }) => filter(channel)))) {

      target.map.clear();
    }

    for(const [ pass, { filter } ] of passes.entries()) {

      for(const channel of channels) {

        if(!channel.callSign || !filter(channel)) {

          continue;
        }

        const callSignLower = channel.callSign.toLowerCase();

        // Deduplicate by callSign - first occurrence wins (typically the lowest channel number).
        if(seenCallSigns.has(callSignLower)) {

          continue;
        }

        seenCallSigns.add(callSignLower);

        // Skip audio-only channels (Music Choice, Stingray) - they produce static screens with music and are not useful for video capture.
        const branchOf = channel["branchOf/company/callSign"] ?? "";
        const branchLower = branchOf.toLowerCase();

        if(AUDIO_ONLY_PREFIXES.some((prefix) => branchLower.startsWith(prefix))) {

          continue;
        }

        // Determine the display name. For broadcast affiliates identified by callSignVoiceOverHint, use the network abbreviation. For cable channels, use the
        // branchOf/company/callSign value (the network's display name). The channelSelector always uses the raw callSign for guaranteed uniqueness - branchOf
        // names like "Cinemax" or "BET" are shared across multiple distinct channels (MAXHD, MXPLD, MXACD, etc.).
        const voiceOverHint = (channel.callSignVoiceOverHint ?? "").toLowerCase();
        let displayName = (branchOf.length > 0) ? branchOf : (channel.callSignVoiceOverHint ?? channel.callSign);
        let affiliate: string | undefined;

        const broadcastNetwork = BROADCAST_HINTS[voiceOverHint];

        if(broadcastNetwork) {

          // Broadcast affiliate handling: prefer local affiliates over national feeds. The channelmap API may include both a national feed (e.g., WFFFD1 for
          // ABC) and the subscriber's local affiliate (e.g., KCCCD for ABC). We identify local affiliates by checking whether their callSign appears in the
          // non-TVE entries, which are always local to the subscriber's market.
          const networkKey = broadcastNetwork.toLowerCase();
          const isLocal = localBroadcastCallSigns.has(callSignLower);
          const existingEntry = target.map.get(networkKey);

          if(existingEntry) {

            // Network already cached. Override only when this entry is a better match: local replacing national, or lower channel number when both are local
            // (e.g., KBBBD ch 167 over KAAAD ch 168 for PBS).
            const existingIsLocal = localBroadcastCallSigns.has(existingEntry.callSign.toLowerCase());
            const newNumber = channel.number ?? Infinity;

            if(!isLocal || (existingIsLocal && (newNumber >= existingEntry.channelNumber))) {

              continue;
            }

            // Better affiliate found: remove the old entry's cache keys so it doesn't appear as a duplicate in channel discovery.
            const oldCallSign = existingEntry.callSign.toLowerCase();

            target.map.delete(oldCallSign);
            claims.delete(oldCallSign);

            const oldStripped = stripCallSignSuffix(existingEntry.callSign);

            if(oldStripped !== oldCallSign) {

              target.map.delete(oldStripped);
              claims.delete(oldStripped);
            }

            count--;
          }

          displayName = broadcastNetwork;
          affiliate = broadcastNetwork;
        }

        // Detect Pacific timezone variants by callSign suffix. Append " (Pacific)" to the display name to distinguish them in channel discovery, matching the
        // naming convention established by generatePacificDefinitions() in the predefined channel system.
        const pacific = isPacificCallSign(channel.callSign);

        if(pacific) {

          displayName += " (Pacific)";
        }

        const discovered: DiscoveredChannel = {

          ...(affiliate ? { affiliate } : {}),
          channelSelector: channel.callSign,
          name: displayName
        };

        const entry: ChannelEntry = {

          awayRecord: away,
          callSign: channel.callSign,
          channelNumber: channel.number ?? Infinity,
          discovered,
          pacific
        };

        if(cacheChannelEntry({ affiliate, branchOf, callSign: channel.callSign, claims, entry, pass, target: target.map })) {

          count++;
        }
      }
    }

    // A channel's own call sign keeps answering when its TV Everywhere record goes by another, unless that key already answers for a channel. An alias adds no row,
    // because the projection dedupes by entry.
    if(away) {

      const bySelf = new Map(channels.map((channel) => [ channel._links?.self?.href, channel ]));

      for(const { _links, callSign } of channels) {

        const variantHref = _links?.tveVariant?.href;
        const variantCallSign = variantHref ? bySelf.get(variantHref)?.callSign : undefined;
        const entry = variantCallSign ? target.map.get(variantCallSign.toLowerCase()) : undefined;

        if(callSign && entry && !target.map.has(callSign.toLowerCase())) {

          target.map.set(callSign.toLowerCase(), entry);
        }
      }
    }

    if(count > 0) {

      target.markComplete();

      LOG.debug(config.debugCategory, "Channelmap API: cached %s channels (%s cache keys).", count, target.map.size);
    }
  }

  /**
   * Builds the response listener a page's guide loads run through, which keeps what each of these responses says in the page's guide load:
   *
   * - The home status, which says whether the service counts the connection as the account's home network. Nothing but the status is logged or kept. A status that
   *   differs from the lineup held clears the replay cells. The status a load first reads also files any lineup the load holds and drops it, so a later answer files
   *   nothing and the next load files the right lineup.
   * - The main frame's document, which starts a new guide load, so no status outlives the document it arrived with. This is the load's boundary on every path to a
   *   document, a reload on a tune page included, since a reload resolves no direct URL. The SPA's own route changes load no document and keep the status.
   * - The channelmap API's, which fires automatically on guide page load and returns the complete channel lineup in a single response, which the listener files into
   *   the cache it is built for under the load's status. Every captured response also refreshes the replay cells, which are session state rather than lineup state,
   *   so a discovery walk's response serves the next warm tune as a tune's own does.
   * @param page - The page whose guide loads the listener reads.
   * @param target - The cache the lineup is filed in: the live cache for a tune's listener, the walk's draft for a discovery walk's.
   * @returns The listener.
   */
  function createGuideResponseListener(page: Page, target: ProviderChannelCacheTarget<ChannelEntry>): (response: HTTPResponse) => void {

    const currentLoad = (): GuideLoad => {

      const held = guideLoads.get(page);

      if(held) {

        return held;
      }

      const load: GuideLoad = { away: null, lineup: null };

      guideLoads.set(page, load);

      return load;
    };

    return (response: HTTPResponse): void => {

      const url = response.url();

      if(url.includes(HOME_STATUS_API_PATTERN)) {

        // The load is taken before the body is read, so a body that lands after the next document's response finds another load and never applies.
        const load = currentLoad();

        void response.text().then((text: string) => {

          const status = (JSON.parse(text) as HomeStatusResponse).tokenSummary?.inHomeStatus;

          if((status === undefined) || (guideLoads.get(page) !== load)) {

            return;
          }

          LOG.debug(config.debugCategory, "Home status: %s.", status);

          load.away = status === AWAY_FROM_HOME_STATUS;

          if(load.away !== holdsAwayLineup(channelCache.map)) {

            invalidateCachedResponse();
          }

          if(load.lineup && (load.away !== holdsAwayLineup(target.map))) {

            processChannelmapResponse(JSON.parse(load.lineup) as ChannelmapResponse, target, load.away);
          }

          load.lineup = null;
        }).catch(() => {

          // A body that does not read or parse says nothing about the connection, and a preflight's body cannot be read, so the load's status stands.
        });

        return;
      }

      if(!url.includes(CHANNELMAP_API_PATTERN)) {

        const request = response.request();

        if(request.isNavigationRequest() && (request.frame() === page.mainFrame())) {

          guideLoads.set(page, { away: null, lineup: null });
        }

        return;
      }

      if(response.status() !== 200) {

        return;
      }

      const load = currentLoad();

      void response.text().then((text: string) => {

        // Cache the exact URL, headers, and body for CDP request interception on warm tunes, replacing whatever an earlier matching response stored. The SPA makes
        // multiple requests to URLs matching the pattern, so the cached URL is the lineup's only when the lineup is the last matching 200 response. We strip
        // content-encoding and content-length because response.text() returns the decoded (decompressed) body - replaying encoding headers with decoded content
        // would cause double-decompression.
        cachedUrl = url;
        cachedBody = text;

        const headers = response.headers();

        delete headers["content-encoding"];
        delete headers["content-length"];

        cachedHeaders = headers;

        const data = JSON.parse(text) as ChannelmapResponse;

        // A load whose status is unread files the home lineup and holds the body, which only a status landing after it reads. The SPA's other requests on this path hold
        // no channel list, and none of them may displace it.
        if((load.away === null) && Array.isArray(data._embedded?.channels)) {

          load.lineup = text;
        }

        processChannelmapResponse(data, target, load.away ?? false);
      }).catch(() => {

        // Response parsing failed - cold cache fallback handles it.
      });
    };
  }

  /**
   * Sets up a tune's response interception on the page, filing the channelmap API response in the live cache. Uses a WeakSet to prevent duplicate listener
   * registration on the same page, since a recovery re-tune resolves a direct URL on the page again.
   * @param page - The Puppeteer page object.
   */
  function setupChannelmapInterception(page: Page): void {

    if(pagesWithListeners.has(page)) {

      return;
    }

    pagesWithListeners.add(page);

    page.on("response", createGuideResponseListener(page, channelCache));
  }

  /**
   * Looks up a channel in the unified cache using layered matching, from most to least exact:
   *
   * 1. Exact match: cache key equals the normalized input (matches callSigns, stripped callSigns, and branchOf names).
   * 2. Suffix-tolerant: input + "hd" or input + "d" matches a cache key (e.g., "cnn" -> "cnnhd", "espn" -> "espnd").
   * 3. Display name iteration: iterate all cache entries, check if discovered.name (normalized) equals input. Catches verbose display names not covered by cache keys.
   *
   * When a non-exact match succeeds, the result is cached under the input key for O(1) lookup on subsequent calls.
   * @param channelName - The channelSelector value (e.g., "CNN", "CNNHD", "Animal Planet").
   * @returns The matching cache entry or null if no match is found.
   */
  function findChannel(channelName: string): Nullable<ChannelEntry> {

    const lower = normalizeChannelName(channelName);

    // Tier 1: Exact match on any cache key (callSigns, stripped names, branchOf names).
    const exact = channelCache.map.get(lower);

    if(exact) {

      return exact;
    }

    // Tier 2: Suffix-tolerant. Try appending common technology suffixes.
    const hdMatch = channelCache.map.get(lower + "hd");

    if(hdMatch) {

      channelCache.map.set(lower, hdMatch);

      return hdMatch;
    }

    const dMatch = channelCache.map.get(lower + "d");

    if(dMatch) {

      channelCache.map.set(lower, dMatch);

      return dMatch;
    }

    // Tier 3: Display name iteration. Check if any entry's discovered.name matches the input. This catches verbose display names (e.g., "Cable News Network") that
    // may not have a matching cache key.
    const seen = new Set<ChannelEntry>();

    for(const entry of channelCache.map.values()) {

      if(seen.has(entry)) {

        continue;
      }

      seen.add(entry);

      if(normalizeChannelName(entry.discovered.name) === lower) {

        channelCache.map.set(lower, entry);

        return entry;
      }
    }

    return null;
  }

  /**
   * Answers one channelmap request the replay's session paused. A request for the exact URL the replay cells hold is fulfilled from them, and every other paused
   * request continues to the network, as does one whose fulfil the browser refuses, so the cold-cache path takes over. Every send swallows its own rejection,
   * because a page that closes while a request is paused takes its session with it, and a closed page has no request left to answer. Each send waits under the
   * evaluate bound, and a send that lapses is swallowed as a closed page's is, so a lapsed fulfil continues the request to the network.
   * @param session - The page-scoped CDP session the request paused on.
   * @param paused - The paused request.
   */
  async function answerPausedRequest(session: CDPSession, paused: PausedRequest): Promise<void> {

    /* The cells are read when the request pauses rather than when the replay opens. The replay opens once per page, so a copy taken then would lock in the first
     * tune's channelmap snapshot and invalidateCachedResponse() could never stop the session from replaying stale data. Reading the live cells means an
     * invalidated cache, which holds no body, falls through to the network, so it self-heals on the next navigation, and a warm cache is served until it is
     * invalidated.
     */
    const body = cachedBody;

    if(body && cachedUrl && (paused.request.url === cachedUrl)) {

      // Fetch.fulfillRequest takes the body as base64, so it goes out as its bytes in UTF-8, and the content-length is read from those bytes rather than from the
      // string, whose length counts characters. The served line waits for the fulfil to land, so it reports a replay the browser took.
      const bytes = Buffer.from(body, "utf8");
      const served = await withEvaluateBound(() => session.send("Fetch.fulfillRequest", {

        body: bytes.toString("base64"),
        requestId: paused.requestId,
        responseCode: 200,
        responseHeaders: [ ...Object.entries(cachedHeaders).map(([ name, value ]) => ({ name, value })), { name: "content-length", value: String(bytes.byteLength) } ]
      })).then(() => true, () => false);

      if(served) {

        LOG.debug(config.debugCategory, "Channelmap API: served from cache.");

        return;
      }
    }

    await withEvaluateBound(() => session.send("Fetch.continueRequest", { requestId: paused.requestId })).catch(() => {

      // Page closed or the send lapsed - ignore.
    });
  }

  /**
   * Sets up channelmap API response interception for the upcoming page navigation and opens the channelmap replay (once per page): a page-scoped CDP session whose
   * Fetch domain pauses only channelmap requests, each answered by answerPausedRequest, so every other request the guide makes loads at the browser's own speed.
   * Like DirecTV's resolveDirectUrl, this always returns null - all tuning happens in the strategy's execute function via `_watchChannelEventHandler`.
   * @param _channelSelector - The channel selector string (unused - channel lookup happens in the strategy).
   * @param page - The Puppeteer page for response interception setup and the replay's session.
   * @returns Always null - no direct URL navigation.
   */
  async function resolveDirectUrl(_channelSelector: string, page: Page): Promise<Nullable<string>> {

    // Set up response interception so the channelmap API response is captured during guide page navigation.
    setupChannelmapInterception(page);

    /* Open the replay that serves the cached channelmap response on warm tunes, eliminating the 3-5s network round-trip. The install is gated through
     * installOncePerPage so a recovery re-tune on the same page does not open a second session pausing the same requests - every tune resolves a direct URL first,
     * so resolveDirectUrl runs again on the same page when the monitor re-tunes it. The session lives as long as the page's target, which a tune page loaded by goto
     * keeps across its navigations, so the one install serves every tune on the page.
     *
     * The pause handler is registered before Fetch.enable, so no request can pause before something is listening to answer it. The pattern's leading and trailing
     * wildcards match a URL holding the constant anywhere, the rule the response listener applies, and the request stage pauses a request before it reaches the
     * network, where the replay can still answer it.
     */
    await installOncePerPage(page, "channelmap-request-intercept", async () => {

      // A session that attaches after its bound gave up pauses nothing, since Fetch.enable never reaches it, and is detached as it arrives.
      const session = await withDisposingBound(() => page.createCDPSession(), async (late) => late?.detach());

      session.on("Fetch.requestPaused", (paused: PausedRequest): void => { void answerPausedRequest(session, paused); });

      await withEvaluateBound(() => session.send("Fetch.enable", { patterns: [{ requestStage: "Request", urlPattern: "*" + CHANNELMAP_API_PATTERN + "*" }] }));
    });

    return null;
  }

  /**
   * Polls for a visible "Watch Now" modal button and clicks it if found. Some entertainment channels (e.g., Discovery) display this modal after
   * `_watchChannelEventHandler` switches channels. News channels (e.g., CNN) auto-play without any modal. Runs as a fire-and-forget background task alongside
   * `waitForVideoReady` - channels without modals resolve via `waitForVideoReady` alone, while channels with modals get unblocked by the click.
   *
   * The button requires JS-based detection because multiple `button.style-scope.tv-button` elements exist on the page with zero dimensions. We filter by text
   * content ("Watch Now") and non-zero bounding rect to find the visible one.
   * @param page - The Puppeteer page object.
   * @param options - The clock the pause between checks runs on. See GuideRunOptions.
   */
  async function watchNowModalPoll(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<void> {

    const checks = Math.ceil(WATCH_NOW_POLL_DURATION / WATCH_NOW_POLL_INTERVAL);

    for(let i = 0; i < checks; i++) {

      // Delay between checks, but not before the first one - the first check is immediate.
      if(i > 0) {

        // eslint-disable-next-line no-await-in-loop
        await clock.delay(WATCH_NOW_POLL_INTERVAL);
      }

      try {

        // eslint-disable-next-line no-await-in-loop
        const clicked = await evaluateWithAbort(page, (): boolean => {

          const buttons = Array.from(document.querySelectorAll("button.style-scope.tv-button"));

          for(const button of buttons) {

            const text = button.textContent.trim();
            const rect = button.getBoundingClientRect();

            if((text === "Watch Now") && (rect.width > 0)) {

              (button as HTMLElement).click();

              return true;
            }
          }

          return false;
        });

        if(clicked) {

          logAutoDismiss("modal", { label: "Watch Now" });

          return;
        }
      } catch {

        // Page closed, navigated away, stopped answering or its stream ended - exit silently.
        return;
      }
    }
  }

  /**
   * In-page SPA tuning strategy. Waits for the Polymer SPA's `TV-APP` element and its `channelMap.channels` to populate, then invokes
   * `_watchChannelEventHandler(null, { channel })` to switch channels in-page. This is the execute path for both warm and cold cache scenarios - the guide URL
   * navigation loads the SPA, and this strategy performs the channel switch within it.
   * @param page - The Puppeteer page object (on the guide page after SPA load).
   * @param profile - The resolved site profile with a non-null channelSelector.
   * @param options - The clock the strategy's waits and the Watch Now poll run on. See GuideRunOptions.
   * @returns Result object with success status and optional failure reason.
   */
  async function directStrategy(page: Page, profile: ChannelSelectionProfile, { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

    const channelName = profile.channelSelector;

    /* Wait for the TV-APP Polymer element to be present in the DOM. The chain's waits run through the shared guide wait, so on a tune each holds one video
     * timeout at most, its ceiling as well as its stall window, measured from its own start, and ends with the tune's stream. A give-up, and every other failure
     * a wait meets, takes the answer of the step it ended.
     */
    try {

      await waitOnGuide({ clock, describe: "the " + config.signIn.name + " guide's TV-APP element", page, ready: untilSelector(page, "tv-app") });
    } catch {

      return { guideUnavailable: true, reason: config.signIn.name + " guide page did not load within timeout.", success: false };
    }

    // Wait for the SPA's channelMap.channels to populate. The channelmap API fires during page load and the SPA stores the response in this property.
    try {

      await waitOnGuide({ clock, describe: "the " + config.signIn.name + " guide's channel map", page, ready: async ({ signal }): Promise<void> => {

        await page.waitForFunction((): boolean => {

          const tvApp = document.querySelector("tv-app") as unknown as TvApp | null;

          if(!tvApp) {

            return false;
          }

          const channels = tvApp.channelMap?.channels;

          return (channels !== null) && (channels !== undefined) && (typeof channels === "object") && (Object.keys(channels).length > 0);
        }, { signal, timeout: 0 });
      } });
    } catch {

      // If we served a cached response and the SPA couldn't process it, the cached data is likely stale or corrupt. Clear it so the next tune falls through to
      // a fresh network fetch.
      invalidateCachedResponse();

      return { reason: config.signIn.name + " channel lineup did not load within timeout.", success: false };
    }

    /* Wait for Node-side cache population: the channelmap API response is intercepted by setupChannelmapInterception (called by resolveDirectUrl before we got
     * here), and we need the Node-side cache for findChannel's three-tier matching. The readiness reads the cache on a cadence until it fills, and the page's
     * close ends the wait the moment the page is gone, since a closed page can never deliver that interception. A warm cache otherwise answers at once with the
     * lineup of the network before, so the readiness also holds while the cache's kind of lineup differs from this load's status. That holds only across a change of
     * status, and a lapse at the wait's ceiling goes on with what is held. The wait's outcome is deliberately unread, because the cache is the truth: the empty-cache
     * path below reports the lineup whichever way the wait ended.
     */
    try {

      await waitOnGuide({ clock, describe: "the " + config.signIn.name + " channel lineup", page,
        ready: untilFilled(channelCache.map, { clock, current: () => holdsAwayLineup(channelCache.map) === (guideLoads.get(page)?.away ?? false) }) });
    } catch {

      // The empty-cache check below reports the lineup.
    }

    if(channelCache.map.size === 0) {

      return { reason: config.signIn.name + " channel lineup API did not respond within timeout.", success: false };
    }

    // Look up the target channel in the Node-side cache.
    const entry = findChannel(channelName);

    if(!entry) {

      logAvailableChannels({

        availableChannels: channelCache.discovered().map((ch) => ch.name + " (" + ch.channelSelector + ")").sort(),
        channelName,
        guideUrl: config.guideUrl,
        presetSuffix: config.presetSuffix,
        providerName: config.signIn.name
      });

      if(holdsAwayLineup(channelCache.map)) {

        return { reason: "Channel " + channelName + " is not in the " + config.signIn.name + " lineup for a connection away from the account's home network.",
          success: false };
      }

      return { reason: "Channel " + channelName + " was not found in the " + config.signIn.name + " channel lineup.", success: false };
    }

    // Call _watchChannelEventHandler on the TV-APP element to switch channels in-page. The SPA's channelMap.channels is keyed by internal ID tags, not callSigns,
    // so we iterate the values to find the matching callSign.
    const targetCallSign = entry.callSign;

    try {

      const found = await evaluateWithAbort(page, (callSign: string, tveRecord: boolean): boolean => {

        const tvApp = document.querySelector("tv-app") as unknown as TvApp | null;

        if(!tvApp) {

          return false;
        }

        const channelMap = tvApp.channelMap?.channels;

        if(!channelMap) {

          return false;
        }

        // Find the channel object by matching callSign. The channelMap is keyed by internal ID tags, so we iterate values. The SPA holds several records under one
        // callSign, and the first can be one a connection away from home is refused, so an entry of the away lineup matches only the TV Everywhere record.
        for(const channel of Object.values(channelMap)) {

          if((channel?.callSign === callSign) && (!tveRecord || (channel.isTve === true))) {

            tvApp._watchChannelEventHandler(null, { channel });

            return true;
          }
        }

        return false;
      }, [ targetCallSign, entry.awayRecord ]);

      if(!found) {

        // The Node-side cache had this callSign but the SPA's channelMap doesn't - the cached response is stale. Clear it so the next tune fetches fresh data.
        invalidateCachedResponse();

        return { reason: "Channel " + targetCallSign + " is no longer available in the " + config.signIn.name + " channel lineup.", success: false };
      }
    } catch(error) {

      return { cause: error, reason: "Failed to switch " + config.signIn.name + " channel: " + formatError(error) + ".", success: false };
    }

    LOG.debug(config.debugCategory, "Invoked _watchChannelEventHandler for %s (callSign: %s).", channelName, targetCallSign);

    // Launch fire-and-forget Watch Now modal poll. Some entertainment channels show a modal after channel switch that must be clicked to start playback.
    void watchNowModalPoll(page, { clock });

    return { success: true };
  }

  /**
   * Discovers all channels by navigating to the guide page and intercepting the channelmap API response, reading the guide on every call. The walk reads into a
   * draft of the channel cache, which replaces the live lineup only when the read succeeds, so the held lineup serves every reader while the walk runs and stays
   * in place when the walk finds nothing. Sets handlesOwnNavigation so the route handler does not navigate before calling this function.
   * @param page - The Puppeteer page object (fresh page, not yet navigated).
   * @param options - The clock the walk's load and wait run on. See GuideRunOptions.
   * @returns The discovered channels, and whether they are the whole lineup.
   */
  async function discoverChannels(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<GuideLineup> {

    // The walk's listener is registered before navigation so it captures the channelmap API response during page load.
    return walkIntoDraft({

      cache: channelCache,
      listeners: (draft) => ({ response: createGuideResponseListener(page, draft) }),
      page,
      walk: async (draft): Promise<DiscoveredChannel[]> => {

        try {

          await loadDocument(page, config.guideUrl, { clock, readiness: "networkIdle" });
        } catch(error) {

          // The walk's caller closes the page to end the walk (a refresh, the walk's deadline or a stop), so a load the close cut short is recorded at debug
          // level, and a load that failed on a page still open warns.
          if(page.isClosed()) {

            LOG.debug(config.debugCategory, "The %s guide load stopped because its page closed.", config.signIn.name);
          } else {

            LOG.warn("Failed to load %s guide page: %s.", config.signIn.name, formatError(error));
          }

          // The channelmap response can land before the load fails, and its listener files the entries and the completeness mark together, so a draft holding
          // entries holds the whole read. The walk answers that read at once rather than waiting on a guide that did not load, and answers nothing otherwise.
          return (draft.map.size > 0) ? draft.discovered() : [];
        }

        /* Wait for the draft to fill through the shared guide wait: on a background read it holds while the guide makes progress - its document still loading
         * once its load returned, or its frames still requesting - and gives up once the guide shows none for the video timeout. Its ceiling is the walk's own
         * budget, so a guide that never stalls is ended by the walk's deadline, which closes the page first, through the page's close. The wait's outcome is
         * deliberately unread beyond the warning, because the draft is the truth: the empty-draft path below reports the lineup whichever way the wait ended.
         */
        let failure: unknown = null;

        try {

          await waitOnGuide({ clock, describe: "the " + config.signIn.name + " channel lineup", page, ready: untilFilled(draft.map, { clock }) });
        } catch(error) {

          failure = error;
        }

        if(draft.map.size === 0) {

          // The walk's caller closes the page to end the walk (a refresh, the walk's deadline or a stop), so a read the close cut short is recorded at debug
          // level, and an empty read on a page still open warns with the page wait's give-up.
          if(page.isClosed()) {

            LOG.debug(config.debugCategory, "The %s channel lineup read stopped because its page closed.", config.signIn.name);
          } else {

            LOG.warn("%s channel lineup did not return any channels: %s.", config.signIn.name, formatError(failure));
          }

          return [];
        }

        return draft.discovered();
      }
    });
  }

  /**
   * Clears the cached channelmap API response so the next tune fetches fresh data from the network. Called when the strategy detects that the cached response
   * produced a failure - either the SPA couldn't populate channelMap.channels, or a callSign present in the Node-side cache was missing from the SPA's channelMap.
   * The current tune still fails (the channelmap request already fired), but the next tune self-heals via the cold-cache path. Also called when a guide load's home
   * status differs from the lineup held, so that load's channelmap request goes to the network rather than replaying the response from the connection before.
   */
  function invalidateCachedResponse(): void {

    if(!cachedBody) {

      return;
    }

    cachedBody = null;
    cachedHeaders = {};
    cachedUrl = null;

    LOG.debug(config.debugCategory, "Channelmap API: invalidated cached response - next tune will fetch from network.");
  }

  /**
   * Clears the channel cache. Called by clearChannelSelectionCaches() in the coordinator when the browser restarts, since a fresh browser session may have
   * different channel availability.
   */
  function clearCache(): void {

    cachedBody = null;
    cachedHeaders = {};
    cachedUrl = null;
    channelCache.clear();
  }

  return {

    discoverChannels,
    getCachedChannels: channelCache.cached,
    guideUrl: config.guideUrl,
    handlesOwnNavigation: true,
    label: config.signIn.name,
    // This Polymer SPA has no cacheable direct watch URL - every tune is a full guide-page SPA load with in-page channel switching - so it opts out of the
    // direct-URL tuning optimization; the UI uses this to emit slow-initialization warnings and omit it from the "later tunes skip the guide" description.
    noDirectTuneOptimization: true,

    // The SPA's out-of-home overlay. When a channel switch reaches a channel the account may watch only on its home network and the SPA's in-home check refuses
    // the viewer's network, the SPA shows this element in the player's place and never launches the player. The element has no box until it shows, so a guide
    // that keeps it hidden never reads as a refusal. Every provider on this platform runs the same SPA, so the wall is declared here, and its reason names the
    // site's own code so a shared log line points at the overlay.
    playbackWalls: [{ reason: "plays this channel only on the account's home network (TVAPP-00101)", selector: "tv-overlay-ooh" }],

    // Profile for Comcast Polymer SPA live channels. The channelmap API at xtvapi.cloudtv.comcast.net returns the complete channel lineup. Tuning uses in-page SPA
    // channel switching: after the guide page loads the Polymer SPA, the strategy calls `_watchChannelEventHandler(null, { channel })` on the `TV-APP` element to
    // switch channels in ~2-3 seconds without page navigation. Extends standard: the video plays in the player page itself.
    profile: {

      category: "multiChannel",
      channelSelection: { strategy: config.strategyName },
      description: config.profileDescription,
      extends: "standard",
      summary: config.profileSummary
    },
    profileName: config.profileName,
    signIn: config.signIn,
    slug: config.signIn.id,
    strategy: {

      clearCache,
      execute: directStrategy,
      resolveDirectUrl
    },
    strategyName: config.strategyName
  };
}
