/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.ts: YouTube TV EPG grid channel selection strategy.
 */

import { BROADCAST_NETWORKS, attemptGuideRecovery, createEmptyDiscoveryGuard, logAvailableChannels, normalizeChannelName, settleGuideRead, untilSelector,
  waitOnGuide, walkIntoDraft } from "../../browser/tuning/shared.ts";
import type { ChannelSelectionProfile, ChannelSelectorResult, DiscoveredChannel, GuideLineup, GuideRunOptions, Nullable,
  ProviderModule } from "../../types/index.ts";
import { LOG, evaluateWithAbort, formatError } from "../../utils/index.ts";
import { createProviderChannelCache, dedupeCacheEntries } from "../../browser/tuning/cache.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { GuideSettle } from "../../browser/tuning/shared.ts";
import type { Page } from "puppeteer-core";
import type { PersistedLineupChannel } from "../../config/services/providerLineups.ts";
import type { ProviderChannelCacheTarget } from "../../browser/tuning/cache.ts";
import { loadDocument } from "../../browser/page/navigation.ts";
import { yttvSignIn as signIn } from "./signIn.ts";
import { systemClock } from "homebridge-plugin-utils";

// Base URL for YouTube TV watch page navigation.
const YOUTUBE_TV_BASE_URL = "https://tv.youtube.com";

/**
 * One lineup row as the in-page reader returns it: the channel's name as the guide labels its station, and the relative watch path of the channel's live stream.
 */
export interface YttvLineupRow {

  readonly name: string;
  readonly watchPath: string;
}

// One item of a guide section's contents, in the fields the reader takes from it: the station icon's accessibility label, which names the row's channel, and the
// row's own watch endpoint, which names the channel's live stream. Every step is optional and every value read is unknown, because the reader takes the page's
// data as it finds it and narrows each value it uses.
interface YttvSectionItem {

  epgRowRenderer?: {

    navigationEndpoint?: { watchEndpoint?: { videoId?: unknown } };
    station?: { epgStationRenderer?: { icon?: { accessibility?: { accessibilityData?: { label?: unknown } } } } };
  };
}

// Internal cache entry combining discovery metadata and tuning data. The discovered field provides the API-facing DiscoveredChannel (name, channelSelector,
// affiliate), and the watchUrl provides the direct navigation target for tuning. Both are populated from the same discoverGuideChannels() result, ensuring a single
// source of truth for "what channels exist" and "how to tune to them."
interface YttvChannelEntry {

  discovered: DiscoveredChannel;
  watchUrl: string;
}

// Unified channel cache for YouTube TV. Maps normalized guide names (e.g., "cnn", "espn") to their combined discovery and tuning data. Populated during
// the first tune (when the strategy reads every row of the guide's lineup from its section data) or the first discovery call. Both tuning (via findWatchUrl) and
// discovery (via getCachedChannels / discoverYttvChannels) read from this single cache. Cleared on browser disconnect via clearYttvCache().
const yttvCache = createProviderChannelCache<YttvChannelEntry>((entry) => entry.discovered);

// Recovery guard for the degraded guide state where the grid container renders but channel entries are not populated, which stale browser session state -
// service workers and cached SPA code after a Chrome update - produces. The guard counts the empty loads and signals when clearing YTTV site data (service
// workers and cache storage) via CDP is warranted. Reset on any successful discovery (> 0 channels found) and on browser restart (via clearYttvCache).
const emptyDiscoveryGuard = createEmptyDiscoveryGuard("YouTube TV");

// Known alternate channel names for affiliates that vary by market. CW appears under a local station's own name in some markets. PBS affiliates appear under
// local call letters (e.g., KQED, WETA) or branded names (e.g., "Cascade PBS", "NJ PBS") rather than "PBS", so we list the major market call letters and branded
// names to cover most users. Each alternate is tried after the primary name fails both exact and prefix+digit matching. Users in smaller markets override via
// custom channel entries with their local call letters as the channelSelector.
const CHANNEL_ALTERNATES: Record<string, string[]> = {

  "cw": ["WGN"],
  "pbs": [
    "Cascade PBS", "GBH", "KAET", "KBTC", "KCET", "KCTS", "KERA", "KLCS", "KOCE", "KPBS", "KQED", "KRMA", "KUHT", "KVIE", "Lakeshore PBS", "MPT", "NJ PBS",
    "THIRTEEN", "TPT", "WETA", "WGBH", "WHYY", "WLIW", "WNED", "WNET", "WNIT", "WPBA", "WPBT", "WTTW", "WTVS", "WXEL"
  ]
};

/**
 * Looks up a watch URL in the unified cache using three-tier matching logic. The tiers are tried in order for each name in the candidate list (primary
 * channelSelector first, then any CHANNEL_ALTERNATES):
 *
 * 1. Exact match: cache key equals the normalized name (e.g., "cnn" matches "cnn").
 * 2. Prefix+digit: cache key starts with the name followed by a space and a digit. Catches local affiliates displayed as "{Network} {Number}" while excluding
 *    unrelated channels that share the prefix (e.g., "nbc sports").
 * 3. Parenthetical suffix: cache key starts with the name followed by " (". Catches timezone/region variants like "magnolia network (pacific)".
 *
 * When a non-exact match succeeds, the result is also cached under the primary channelSelector key for O(1) lookup on subsequent calls. This function backs the
 * resolveDirectUrl hook via the async resolveYttvDirectUrl wrapper - after the first tune populates the cache via channel discovery, every subsequent YTTV tune
 * resolves here without loading the guide page.
 * @param channelName - The channelSelector value (e.g., "CNN", "NBC", "CW").
 * @returns The full watch URL or null if no match is found.
 */
function findWatchUrl(channelName: string): Nullable<string> {

  const lower = normalizeChannelName(channelName);

  // Build the candidate list: primary name first, then any known alternates for markets where the affiliate uses a different name.
  const alternates = CHANNEL_ALTERNATES[lower];

  const namesToTry = alternates ? [ lower, ...alternates.map((a) => a.toLowerCase()) ] : [lower];

  for(const name of namesToTry) {

    // Tier 1: Exact match.
    const exact = yttvCache.map.get(name);

    if(exact) {

      // Cache under the primary channelSelector key if we matched via an alternate name, so subsequent lookups are O(1).
      if(name !== lower) {

        yttvCache.map.set(lower, exact);
      }

      return exact.watchUrl;
    }

    // Tier 2: Prefix+digit match for local affiliates. Iterate all cache entries to find one whose key starts with "{name} " followed by a digit, matching the
    // "{Network} {Number}" pattern while excluding unrelated channels that share the prefix (e.g., "nbc sports"). The 48 and 57 bounds are the ASCII code points
    // for '0' and '9', so the charCodeAt comparison tests that the character after the space is a digit.
    for(const [ key, entry ] of yttvCache.map) {

      if(key.startsWith(name + " ") && (key.length > name.length + 1) && (key.charCodeAt(name.length + 1) >= 48) && (key.charCodeAt(name.length + 1) <= 57)) {

        yttvCache.map.set(lower, entry);

        return entry.watchUrl;
      }
    }

    // Tier 3: Parenthetical suffix match for timezone/region variants. Find a cache entry whose key starts with "{name} (" to catch channels like
    // "magnolia network (pacific)" or "the filipino channel (pacific)".
    for(const [ key, entry ] of yttvCache.map) {

      if(key.startsWith(name + " (")) {

        yttvCache.map.set(lower, entry);

        return entry.watchUrl;
      }
    }
  }

  return null;
}

/**
 * Clears all YouTube TV caches: the unified channel cache and the empty discovery counter. Called by clearChannelSelectionCaches() in the coordinator when the
 * browser restarts, since a fresh browser session resolves the degraded guide state that the counter tracks.
 */
function clearYttvCache(): void {

  emptyDiscoveryGuard.reset();
  yttvCache.clear();
}

/**
 * Returns YouTube TV's durable lineup for the persisted lineup store: each cached channel's identity paired with its watch URL. The URL is built from the guide's
 * own watch path and carries no session state, so it survives a restart and lets a boot whose guide read failed still tune directly. The three-tier matching above
 * files one entry object under several alias keys, so the entries are reduced to one occurrence per object before projection.
 * @returns The durable lineup rows, or null when the cache is cold.
 */
function exportYttvLineup(): Nullable<PersistedLineupChannel[]> {

  if(yttvCache.map.size === 0) {

    return null;
  }

  return dedupeCacheEntries(yttvCache.map.values()).map((entry) => ({

    channelSelector: entry.discovered.channelSelector,
    name: entry.discovered.name,
    watchUrl: entry.watchUrl
  }));
}

/**
 * In-page lineup reader. The guide mounts only the rows on screen, but each ytu-epg-section element's data holds every row of its section, so the lineup is read
 * from that data rather than from the drawn tiles. A row names its channel through its station icon's accessibility label and the channel's live stream through
 * its own watch endpoint. A recording in progress leaves that endpoint in place while it turns the channel's tile into a live link and its current airing into a
 * join-live dialog, and an airing's own video id names the program rather than the channel, so the reader takes the row's endpoint alone. A row missing its label or
 * its endpoint is skipped. Which of several rows a name resolves to is the channel cache's to decide, so the reader hands over every row.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only the page's document global. Exported so
 * unit tests can run it against a synthetic document.
 * @returns The lineup rows in guide order, or an empty array when no section on the page holds a row carrying a label and an endpoint.
 */
export function readYttvLineup(): YttvLineupRow[] {

  const rows: YttvLineupRow[] = [];

  // A label or an id counts only as a non-empty string, whatever the page's data holds in its place.
  const isText = (value: unknown): value is string => (typeof value === "string") && (value !== "");

  for(const section of Array.from(document.querySelectorAll("ytu-epg-section"))) {

    const contents = (section as Element & { data?: Nullable<{ contents?: unknown }> }).data?.contents;

    if(!Array.isArray(contents)) {

      continue;
    }

    for(const item of contents as Nullable<YttvSectionItem>[]) {

      const renderer = item?.epgRowRenderer;
      const name = renderer?.station?.epgStationRenderer?.icon?.accessibility?.accessibilityData?.label;
      const videoId = renderer?.navigationEndpoint?.watchEndpoint?.videoId;

      if(!isText(name) || !isText(videoId)) {

        continue;
      }

      rows.push({ name, watchPath: "watch/" + videoId });
    }
  }

  return rows;
}

/**
 * Reads the guide's lineup in a single evaluate round-trip through the in-page reader. An empty answer comes only from a read that finds no rows, which is what a
 * guide in a degraded state gives, and an aborted or timed-out evaluate throws rather than answering empty.
 * @param page - The Puppeteer page object positioned on the YouTube TV live guide.
 * @returns The lineup rows: each channel's name and the watch path of its live stream.
 */
async function discoverGuideChannels(page: Page): Promise<YttvLineupRow[]> {

  return await evaluateWithAbort(page, readYttvLineup);
}

/**
 * Reads the guide's lineup until its row count has held for the settle's quiet window, because a row on screen proves its own section's data and no other's.
 * @param page - The Puppeteer page object positioned on the YouTube TV live guide.
 * @param options - The clock the settling read runs on. See GuideRunOptions.
 * @returns The last read's rows and whether the count held.
 */
async function settleGuideChannels(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<GuideSettle<YttvLineupRow>> {

  return settleGuideRead({ clock, describe: "the YouTube TV guide's lineup to fill in", page,
    read: async (): Promise<YttvLineupRow[]> => discoverGuideChannels(page) });
}

// Pattern for detecting local affiliate channels displayed as a network name followed by its channel number. The prefix is validated against the shared
// BROADCAST_NETWORKS before tagging as an affiliate, which keeps the prefix+digit detection to actual broadcast networks and away from "ESPN 2" or "Fox Sports 1".
const YTTV_AFFILIATE_PATTERN = /^(.+?) \d/;

/**
 * Fills a draft of the unified channel cache from raw guide channel data. For each channel, builds a DiscoveredChannel with affiliate detection and pairs it with
 * the full watch URL. Detects affiliates via the following mechanisms: a prefix+digit pattern constrained to known broadcast networks (a network name followed by
 * its channel number, tagged as that network's affiliate), and CHANNEL_ALTERNATES entries for affiliates that use different names entirely (e.g., "KQED" ->
 * affiliate of "PBS"). Shared by youtubeGridStrategy (tuning-time population) and discoverYttvChannels (discovery endpoint).
 *
 * The caller commits the draft, which replaces the lineup whole when its read settled. A read whose count held is the guide's whole lineup from its section data, so
 * the cache mirrors that read rather than accumulating the union of every lineup a browser session has seen: a channel the provider has dropped is absent from the next
 * read, and so from the cache once that read commits. The tiered alias keys go with the lineup they were filed in and are re-derived by the next lookup that
 * needs one. Of the rows whose names normalize alike the first in guide order keeps the key, so a later row never takes a channel's watch URL.
 * @param rawChannels - Array of channel names and watch paths from discoverGuideChannels().
 * @param target - The draft the guide read fills, and marks complete when the read settled.
 * @param settled - Whether the read's count held.
 */
function populateYttvChannelCache(rawChannels: YttvLineupRow[], target: ProviderChannelCacheTarget<YttvChannelEntry>, settled: boolean): void {

  // Build a reverse lookup from alternate names to their parent network for affiliate detection.
  const alternateToNetwork = new Map<string, string>();

  for(const [ network, alts ] of Object.entries(CHANNEL_ALTERNATES)) {

    for(const alt of alts) {

      alternateToNetwork.set(alt.toLowerCase(), network.toUpperCase());
    }
  }

  for(const ch of rawChannels) {

    const entry: DiscoveredChannel = { channelSelector: ch.name, name: ch.name };
    const key = normalizeChannelName(ch.name);

    // Detect affiliates via prefix+digit pattern, but only for known broadcast networks. This prevents false positives like "ESPN 2" or "Fox Sports 1"
    // from being tagged as affiliates.
    const prefixMatch = YTTV_AFFILIATE_PATTERN.exec(ch.name)?.[1];

    if(prefixMatch && BROADCAST_NETWORKS.has(prefixMatch.toLowerCase())) {

      entry.affiliate = prefixMatch.toUpperCase();
      entry.channelSelector = entry.affiliate;
    } else {

      // Detect affiliates via CHANNEL_ALTERNATES (e.g., "KQED" -> affiliate of "PBS"). Only checked when prefix+digit didn't match, since the two mechanisms
      // target different affiliate naming patterns.
      const altNetwork = alternateToNetwork.get(key);

      if(altNetwork) {

        entry.affiliate = altNetwork;
        entry.channelSelector = altNetwork;
      }
    }

    if(!target.map.has(key)) {

      target.map.set(key, { discovered: entry, watchUrl: YOUTUBE_TV_BASE_URL + "/" + ch.watchPath });
    }
  }

  // A read whose count held covers every row the guide's sections hold, so what sits in the draft at this point is the complete lineup and warm reads can be served
  // from it once it commits. One the wait gave up on claims nothing.
  if(settled) {

    target.markComplete();
  }
}

/**
 * YouTube TV grid strategy: reads every channel in the guide at tv.youtube.com/live in a single pass, populating the unified channel cache so that subsequent
 * tunes to any YTTV channel resolve via findWatchUrl() without loading the guide page. The guide mounts only the rows on screen, so the lineup is read from the
 * guide sections' data, which holds every row's channel name and live watch id whether the row is mounted or not.
 *
 * The selection process:
 * 1. Wait for ytu-epg-row elements to confirm the guide grid has loaded.
 * 2. Read the lineup: every row's station label and live watch path from the guide sections' data.
 * 3. If no channels are discovered (degraded guide state), attempt recovery by clearing cached site data via CDP and reloading.
 * 4. Populate the unified channel cache with all discovered channels (discovery metadata + watch URLs).
 * 5. Look up the target channel using tiered matching (exact, prefix+digit, parenthetical, alternates) against the cache.
 * 6. Load the matched watch URL through the shared document load, under the navigation timeout.
 * @param page - The Puppeteer page object.
 * @param profile - The resolved site profile with a non-null channelSelector (channel name, e.g., "CNN", "ESPN", "NBC").
 * @param options - The clock the strategy's waits, its recovery and the watch page's load run on. See GuideRunOptions.
 * @returns Result object with success status and optional failure reason.
 */
async function youtubeGridStrategy(page: Page, profile: ChannelSelectionProfile, { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

  const channelName = profile.channelSelector;

  // Wait for the EPG grid to render. The read below holds until the sections' data has stopped changing, since a row proves its own section's data and no other's.
  try {

    await waitOnGuide({ clock, describe: "the YouTube TV guide's first row", page, ready: untilSelector(page, "ytu-epg-row") });
  } catch {

    return { guideUnavailable: true, reason: "YouTube TV guide grid did not load.", success: false };
  }

  // Read every channel from the guide sections' data. The read fills a draft taken as it begins, and its commit replaces the lineup the cache holds.
  const draft = yttvCache.refresh();

  let { rows: allChannels, settled } = await settleGuideChannels(page, { clock });

  // If the guide loaded but no channels were discovered, the guide is in a degraded state - the grid container rendered but channel entries were not populated.
  // This can happen when stale browser session state (service workers, cached SPA code) becomes inconsistent after a Chrome update. Track consecutive occurrences
  // and attempt recovery by clearing cached site data once the threshold is reached.
  if(allChannels.length === 0) {

    if(emptyDiscoveryGuard.recordEmpty()) {

      allChannels = await attemptGuideRecovery(page, {

        clock,
        discover: async (recovered: Page): Promise<YttvLineupRow[]> => {

          const recovery = await settleGuideChannels(recovered, { clock });

          settled = recovery.settled;

          return recovery.rows;
        },
        origin: YOUTUBE_TV_BASE_URL,
        providerName: "YouTube TV",
        reloadUrl: YOUTUBE_TV_BASE_URL + "/live",
        storageTypes: "cache_storage,service_workers",
        waitSelector: "ytu-epg-row"
      });
    }
  }

  // If we still have no channels after the initial discovery and any recovery attempt, there is nothing to search or cache. This error message is deliberately
  // distinct from the name-mismatch "not found" message below so users can immediately tell the guide itself is broken rather than suspecting a wrong channel name.
  if(allChannels.length === 0) {

    return { reason: "YouTube TV guide is empty - no channels were discovered.", success: false };
  }

  // Successful discovery - reset the consecutive empty counter and repopulate the unified channel cache. Always repopulate rather than skipping when the cache has
  // entries, because an entry the invalidate hook dropped needs restoring with a fresh watch URL from the guide.
  emptyDiscoveryGuard.reset();
  populateYttvChannelCache(allChannels, draft, settled);
  draft.commit();

  LOG.debug("tuning:yttv", "Discovered %s YouTube TV channels.", allChannels.length);

  // Look up the target channel using tiered matching against the populated cache.
  const watchUrl = findWatchUrl(channelName);

  if(!watchUrl) {

    // Channel not found. Log available channels as a diagnostic to help users identify their market's channel names and create user-defined channels with the
    // correct channelSelector value. Build additional known names from CHANNEL_ALTERNATES values so they are also filtered out of the diagnostic list.
    const additionalKnownNames: string[] = [];

    for(const alts of Object.values(CHANNEL_ALTERNATES)) {

      for(const alt of alts) {

        additionalKnownNames.push(alt);
      }
    }

    logAvailableChannels({

      additionalKnownNames,
      availableChannels: allChannels.map((ch) => ch.name).sort(),
      channelName,
      guideUrl: "https://tv.youtube.com/live",
      presetSuffix: "-yttv",
      providerName: "YouTube TV"
    });

    return { reason: "Channel \"" + channelName + "\" not found in YouTube TV guide.", success: false };
  }

  LOG.debug("tuning:yttv", "Navigating to YouTube TV watch URL for %s.", channelName);

  try {

    await loadDocument(page, watchUrl, { ceilingMs: CONFIG.streaming.navigationTimeout, clock, readiness: "load" });
  } catch(error) {

    return { cause: error, reason: "Failed to navigate to YouTube TV watch page: " + formatError(error) + ".", success: false };
  }

  return { success: true };
}

/**
 * Async wrapper around findWatchUrl for the ChannelStrategyEntry.resolveDirectUrl contract. The page parameter is unused because YTTV watch URLs are resolved
 * purely from the in-memory cache populated during the initial guide page discovery.
 * @param channelSelector - The channel selector string (e.g., "CNN", "ESPN", "NBC").
 * @param _page - Unused. Present to satisfy the async resolveDirectUrl signature.
 * @returns The cached watch URL or null.
 */
async function resolveYttvDirectUrl(channelSelector: string, _page: Page): Promise<Nullable<string>> {

  return findWatchUrl(channelSelector);
}

/**
 * Discovers all channels from the YouTube TV guide, reading the guide on every call: waits for the first grid row, then reads every channel from the guide
 * sections' data until the count has held for the settle's quiet window, into a draft of the cache, which the walk commits only while its page is still open. A walk
 * its caller stopped leaves the lineup the cache holds in place, and so does an empty read.
 * @param page - The Puppeteer page object.
 * @param options - The clock the walk's wait and its settling read run on. See GuideRunOptions.
 * @returns The discovered channels with affiliate tagging, and whether they are the whole lineup.
 */
async function discoverYttvChannels(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<GuideLineup> {

  return walkIntoDraft({

    cache: yttvCache,
    listeners: () => ({}),
    page,
    walk: async (draft): Promise<DiscoveredChannel[]> => {

      // Wait for at least one EPG row, because the page arrives at its load event, which says nothing about the grid. The wait holds while the guide makes progress, up
      // to the walk's budget.
      try {

        await waitOnGuide({ clock, describe: "the YouTube TV guide's first row", page, ready: untilSelector(page, "ytu-epg-row") });
      } catch {

        return [];
      }

      const { rows: allChannels, settled } = await settleGuideChannels(page, { clock });

      // An empty read is never written over the held lineup. Empty results can indicate no subscription or transient failures.
      if(allChannels.length === 0) {

        return [];
      }

      // A non-empty read ends any streak of empty guide loads, the same reset the tune strategy makes on its own successful read, whether or not the walk's page
      // is still open for its commit.
      emptyDiscoveryGuard.reset();
      populateYttvChannelCache(allChannels, draft, settled);

      return draft.discovered();
    }
  });
}

export const yttvProvider: ProviderModule = {

  discoverChannels: discoverYttvChannels,
  exportDurableLineup: exportYttvLineup,
  getCachedChannels: yttvCache.cached,
  guideUrl: "https://tv.youtube.com/live",
  label: signIn.name,

  // Profile for YouTube TV (tv.youtube.com/live). The guide mounts only the rows on screen, but its sections' data holds every row with the channel's name and
  // the id of its live stream. The youtubeGrid strategy reads every channel from that data in a single evaluate round-trip into the unified cache, then resolves
  // the target channel's watch URL from that cache and navigates directly, with no scrolling, clicking, or timing workarounds needed. Uses selectReadyVideo
  // because the watch page carries video elements for the guide's live previews beside the one active stream, which is the video with readyState >= 3 that the
  // ready selector takes. Extends standard: the active video plays in the watch page itself.
  profile: {

    category: "multiChannel",
    channelSelection: { strategy: "youtubeGrid" },
    description: "YouTube TV with EPG grid channel selection. Set Channel Selector to the channel name as shown in the guide (e.g., CNN, ESPN, NBC).",
    extends: "standard",
    selectReadyVideo: true,
    summary: "YouTube TV (guide grid, needs selector)"
  },
  profileName: "youtubeTV",
  signIn,
  slug: signIn.id,
  strategy: {

    clearCache: clearYttvCache,
    execute: youtubeGridStrategy,

    // Only the failing selector's own key is dropped. The guide-name entries stay put, and the next strategy run reloads the guide and rebuilds them all with
    // fresh watch URLs.
    invalidateDirectUrl: yttvCache.invalidate,
    resolveDirectUrl: resolveYttvDirectUrl
  },
  strategyName: "youtubeGrid"
};
