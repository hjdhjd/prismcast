/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.ts: HBO Max channel selection strategy. Lands on the /channels hub and reads the "Everything You Love From HBO" rail for live linear channel watch URLs.
 */

import type { ChannelSelectionProfile, ChannelSelectorResult, DiscoveredChannel, DocumentLoadBudget, GuideLineup, GuideRunOptions, Nullable,
  ProviderModule } from "../../types/index.ts";
import { LOG, evaluateWithAbort, formatError } from "../../utils/index.ts";
import { ProfilePickerError, waitPastProfilePicker } from "../../browser/page/profilePicker.ts";
import { createProviderChannelCache, dedupeCacheEntries } from "../../browser/tuning/cache.ts";
import { logAvailableChannels, normalizeChannelName, settleGuideRead, untilSelector, waitOnGuide, walkIntoDraft } from "../../browser/tuning/shared.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { DocumentLoadOptions } from "../../browser/page/navigation.ts";
import type { Page } from "puppeteer-core";
import type { PersistedLineupChannel } from "../../config/services/providerLineups.ts";
import type { ProviderChannelCacheTarget } from "../../browser/tuning/cache.ts";
import { loadDocument } from "../../browser/page/navigation.ts";
import { hboSignIn as signIn } from "./signIn.ts";
import { systemClock } from "homebridge-plugin-utils";

// Base URL for HBO Max watch page navigation. Used to build full watch URLs by concatenating with the relative /channel/watch/<uuid>/<uuid> path read from the
// rail. Kept as a separate constant from HBO_CHANNELS_URL so the two roles (path-concatenation base vs. landing-URL constant) stay distinct.
const HBO_MAX_BASE_URL = "https://play.hbomax.com";

// The /channels hub URL where HBO Max surfaces all live linear channels, and the one page the channel rail is read from. Discovery lands here through
// provider.guideUrl, which withProviderGuidePage loads before it walks, and a tune lands here through the strategy's navigator below, so this is the single
// landing URL for tuning and discovery alike.
const HBO_CHANNELS_URL = "https://play.hbomax.com/channels";

// The wait the strategy's navigator loads with, stated once here so the provider profile below reads the same preference rather than restating it. The load
// event, because the hub and the watch page render by then.
const HBO_DOCUMENT_LOAD: DocumentLoadOptions = { readiness: "load" };

// Internal cache entry combining discovery metadata and tuning data. The discovered field provides the API-facing DiscoveredChannel (name, channelSelector), and
// the watchUrl provides the direct navigation target for tuning. Both are populated from the same readHboChannelRail() result, ensuring a single source of truth
// for "what channels exist" and "how to tune to them."
interface HboChannelEntry {

  discovered: DiscoveredChannel;
  watchUrl: string;
}

// Unified channel cache for HBO Max. Maps normalized channel names (e.g., "hbo", "hbo hits") to their combined discovery and tuning data. Populated during the
// first tune (when the strategy reads all channels from the channel rail) or the first discovery call. Both tuning (via resolveHboDirectUrl) and discovery (via
// getCachedChannels / discoverHboChannels) read from this single cache. The strategy's cache clear empties it when the browser restarts, since watch URLs
// cached in one browser session may be stale in the next.
const hboCache = createProviderChannelCache<HboChannelEntry>((entry) => entry.discovered);

/**
 * Returns a cached HBO Max watch URL for the given channel selector, or null if no cached URL exists.
 * @param channelSelector - The channel selector string (e.g., "HBO", "HBO Hits").
 * @returns The cached watch URL or null.
 */
function resolveHboDirectUrl(channelSelector: string): Nullable<string> {

  const entry = hboCache.map.get(normalizeChannelName(channelSelector));

  if(entry) {

    LOG.debug("tuning:hbo", "HBO cache hit for %s: %s.", channelSelector, entry.watchUrl);

    return entry.watchUrl;
  }

  return null;
}

/**
 * Returns HBO Max's durable lineup for the persisted lineup store: each cached channel's identity paired with its watch URL. The URL is a stable per-channel play
 * address rather than a session token, so it is worth carrying across a restart - a boot whose rail read comes back empty can still tune directly from it. The
 * entries are reduced to one occurrence per entry object first, matching the discipline every provider hook uses so a cache that files one channel under several
 * keys reports it once.
 * @returns The durable lineup rows, or null when the cache is cold.
 */
function exportHboLineup(): Nullable<PersistedLineupChannel[]> {

  if(hboCache.map.size === 0) {

    return null;
  }

  return dedupeCacheEntries(hboCache.map.values()).map((entry) => ({

    channelSelector: entry.discovered.channelSelector,
    name: entry.discovered.name,
    watchUrl: entry.watchUrl
  }));
}

/**
 * Fills a draft of the unified channel cache from raw channel rail data. For each channel, builds a DiscoveredChannel and pairs it with the full watch URL. The
 * caller commits the draft, which replaces the cached lineup whole rather than merging into it: the cache is a picture of the current rail, and carrying entries
 * the rail no longer lists would keep serving dead watch URLs for removed or renamed channels until the browser restarts. A found rail whose extraction matched
 * nothing leaves the draft empty, and an empty draft never commits, so that remote failure never discards the stale-but-live entries every later tune still
 * serves. Shared by hboGridStrategy (tuning-time population) and discoverHboChannels (discovery endpoint).
 * @param rawChannels - Array of channel names and watch paths from readHboChannelRail().
 * @param target - The draft the rail read fills, and marks complete when the read settled.
 * @param settled - Whether the read's tile count held.
 */
function populateHboChannelCache(rawChannels: { name: string; watchPath: string }[], target: ProviderChannelCacheTarget<HboChannelEntry>, settled: boolean): void {

  for(const ch of rawChannels) {

    const watchUrl = HBO_MAX_BASE_URL + ch.watchPath;

    target.map.set(normalizeChannelName(ch.name), { discovered: { channelSelector: ch.name, name: ch.name }, watchUrl });

    LOG.debug("tuning:hbo", "Read HBO Max watch URL for %s: %s.", ch.name, watchUrl);
  }

  // A rail read whose tile count held lists every live linear channel, so what sits in the draft at this point is the complete lineup and warm reads can be served
  // from it once it commits. One the wait gave up on claims nothing.
  if(settled) {

    target.markComplete();
  }
}

// Result of reading the HBO channel rail. Distinguishes between the rail not being found (page structure changed, navigation went sideways) and the rail being
// found with its discovered channels, and tells whether the rail's tile count held.
interface HboRailResult {

  channels: { name: string; watchPath: string }[];
  railFound: boolean;
  settled: boolean;
}

/**
 * Reads the channel tiles the rail holds now. Each tile contains an anchor with the watch URL and a backup text paragraph with the channel name, and a tile with no
 * name yet is one the read does not keep.
 * @param page - The Puppeteer page object, on the /channels hub.
 * @param railSelector - The rail section's selector.
 * @returns The channel names and watch paths the tiles carry.
 */
async function readHboRailTiles(page: Page, railSelector: string): Promise<{ name: string; watchPath: string }[]> {

  return evaluateWithAbort(page, (selector: string): { name: string; watchPath: string }[] => {

    const rail = document.querySelector(selector);

    if(!rail) {

      return [];
    }

    const results: { name: string; watchPath: string }[] = [];

    for(const anchor of Array.from(rail.querySelectorAll("a"))) {

      const nameEl = anchor.querySelector("p[aria-hidden=\"true\"]");

      if(!nameEl) {

        continue;
      }

      const name = (nameEl.textContent || "").trim();

      if(name.length === 0) {

        continue;
      }

      const href = anchor.getAttribute("href");

      // Validate that the href points to a live channel watch page. Watch URLs follow the pattern /channel/watch/{channelUUID}/{programUUID}.
      if(href?.includes("/channel/watch/")) {

        results.push({ name, watchPath: href });
      }
    }

    return results;
  }, [railSelector]);
}

/**
 * Reads all channels from the "Everything You Love From HBO" rail on the /channels hub. The rail section contains tiles for each live linear channel, each with
 * a `<p aria-hidden="true">` element containing the channel name and an `<a>` whose href points to the watch page. Returns all discovered channels so the caller
 * can populate the cache in bulk.
 * @param page - The Puppeteer page object, expected to be on https://play.hbomax.com/channels.
 * @param options - The clock the read's waits, its settle and a load back from the profile screen run on. See GuideRunOptions.
 * @returns Object with `railFound` indicating whether the rail section was present, `channels` containing all discovered channel names and watch paths, and `settled`
 *   telling whether the rail's tile count held.
 */
async function readHboChannelRail(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<HboRailResult> {

  const HBO_RAIL_SELECTOR = "section[data-testid=\"channels-hub-page-everything-you-love-hbo-rail-us_rail\"]";

  /* Wait for the HBO channel rail section to appear. If it doesn't appear, the page structure may have changed or the user's HBO Max subscription may not be
   * active. The wait passes the "Who's watching?" screen HBO Max can route to first, loading the hub back through the strategy's own navigator under the
   * navigation timeout once a profile is chosen. A profile screen the pass could not answer ends the read on the pass's own error rather than as a missing rail,
   * which a tune's guide retry or a walk's incomplete-walk retry would answer by loading the same screen again. The rail waits through the shared guide wait, the
   * pass's race ending a wait it superseded beside the tune's stream: on a tune for the video timeout, and on a background read while the hub makes progress, up
   * to the walk's budget.
   */
  try {

    await waitPastProfilePicker(page, { clock, navigate: async (url: string) => enterHboMax(page, url, { ceilingMs: CONFIG.streaming.navigationTimeout, clock }),
      url: HBO_CHANNELS_URL, wait: async (signal: AbortSignal) => waitOnGuide({ clock, describe: "the HBO Max channel rail", page,
        ready: untilSelector(page, HBO_RAIL_SELECTOR), signal }) });
  } catch(error) {

    if(error instanceof ProfilePickerError) {

      throw error;
    }

    return { channels: [], railFound: false, settled: false };
  }

  // The rail uses lazy loading via IntersectionObserver - tile content only populates when the rail is visible in the viewport. The rail section element appears
  // immediately with skeleton PhantomTile placeholders, but the actual channel tiles (with names and watch URLs) are fetched asynchronously after the rail scrolls
  // into view. We scroll the rail into view and then wait for anchor elements to appear, indicating the tiles have loaded.
  await evaluateWithAbort(page, (selector: string): void => {

    document.querySelector(selector)?.scrollIntoView({ behavior: "instant", block: "center" });
  }, [HBO_RAIL_SELECTOR]);

  try {

    // This second wait only needs to catch the lazy-loaded tile content populating after the scroll above; the rail section itself already exists, so a
    // short, fixed five-second budget is sufficient here, unlike CONFIG.streaming.videoTimeout used above for the section's initial appearance. It goes through the
    // shared guide wait so it ends with a tune's stream.
    await waitOnGuide({ clock, describe: "the HBO Max channel rail's first tile", page, ready: untilSelector(page, HBO_RAIL_SELECTOR + " a"), windowMs: 5000 });
  } catch {

    return { channels: [], railFound: false, settled: false };
  }

  /* Read the tiles until the count of those the read keeps has held for the settle's quiet window. The wait above resolves the instant the FIRST anchor appears, while
   * the IntersectionObserver-driven lazy load is still filling in tiles, so a read taken at that moment can be non-empty yet partial - and the cache population
   * downstream trusts a settled read to BE the current rail, so a partial read would shrink the cache on ordinary tuning traffic. A wait that gives up answers what it
   * last read, unmarked. A tune races the whole playback initialization against channelPlayback.ts's 45-second deadline. On a page with no profile screen this read's
   * worst case - the section wait and the settle each at the video timeout, and the five-second tile wait - leaves that deadline room. A page that shows the screen adds
   * the passes the wait races, each bounded by its own ceilings and a load back under the navigation timeout, and the section wait taken again after each, which together
   * can outrun the deadline; the deadline then ends the tune as it ends any overrun, and a pass that fails ends it sooner on its own error.
   */
  const { rows: channels, settled } = await settleGuideRead({ clock, describe: "the HBO Max channel rail to fill in", page,
    read: async (): Promise<{ name: string; watchPath: string }[]> => readHboRailTiles(page, HBO_RAIL_SELECTOR) });

  return { channels, railFound: true, settled };
}

/**
 * HBO grid strategy: reads the live channel rail on the /channels hub for all channel watch URLs, then navigates to the target channel's URL. All discovered
 * channels are cached so subsequent tunes resolve via resolveDirectUrl without re-reading the rail.
 *
 * The strategy handles two phases per tune:
 *   1. Channel rail (the page is on the /channels hub, where the strategy's navigator enters the site) -> read all watch URLs.
 *   2. Watch page -> video playback begins.
 *
 * @param page - The Puppeteer page object, expected to be on https://play.hbomax.com/channels.
 * @param profile - The resolved site profile with a non-null channelSelector (channel name, e.g., "HBO", "HBO Hits").
 * @param options - The clock the rail read and the watch page's load run on. See GuideRunOptions.
 * @returns Result object with success status and optional failure reason.
 */
async function hboGridStrategy(page: Page, profile: ChannelSelectionProfile, { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

  const channelName = profile.channelSelector;

  // Phase 1: Read the channel rail in place. The strategy's navigator put the page on the /channels hub before channel selection runs, whether the channel
  // names the hub itself or the site's home page. The read fills a draft taken as it begins, and its commit replaces the lineup the cache holds.
  const draft = hboCache.refresh();
  const railResult = await readHboChannelRail(page, { clock });

  if(!railResult.railFound) {

    return { guideUnavailable: true, reason: "HBO channel rail not found on /channels. HBO Max may have restructured the page, or the subscription may not be " +
      "active.", success: false };
  }

  // Populate the unified channel cache with all discovered channels. Always repopulate rather than skipping when the cache has entries, because an entry the
  // invalidate hook dropped needs restoring with a fresh watch URL from the rail.
  populateHboChannelCache(railResult.channels, draft, railResult.settled);
  draft.commit();

  // Look up the target channel from the populated cache.
  const watchUrl = resolveHboDirectUrl(channelName);

  if(!watchUrl) {

    // Channel not found. Log available channels from the rail data to help users identify valid channelSelector values.
    logAvailableChannels({

      availableChannels: railResult.channels.map((ch) => ch.name).sort(),
      channelName,
      guideUrl: HBO_CHANNELS_URL,
      providerName: "HBO Max"
    });

    return { reason: "Channel " + channelName + " not found in HBO channel rail.", success: false };
  }

  // Phase 2: Navigate to the watch URL to start playback.
  LOG.debug("tuning:hbo", "Navigating to HBO Max watch URL for %s.", channelName);

  try {

    await loadDocument(page, watchUrl, { ...HBO_DOCUMENT_LOAD, ceilingMs: CONFIG.streaming.navigationTimeout, clock });
  } catch(error) {

    return { cause: error, reason: "Failed to navigate to HBO Max watch page: " + formatError(error) + ".", success: false };
  }

  return { success: true };
}

/**
 * Async wrapper around resolveHboDirectUrl for the ChannelStrategyEntry.resolveDirectUrl contract. The page parameter is unused because HBO watch URLs are
 * resolved purely from the in-memory cache populated during the first channel rail read.
 * @param channelSelector - The channel selector string (e.g., "HBO", "HBO Hits").
 * @param _page - Unused. Present to satisfy the async resolveDirectUrl signature.
 * @returns The cached watch URL or null.
 */
async function resolveHboDirectUrlAsync(channelSelector: string, _page: Page): Promise<Nullable<string>> {

  return resolveHboDirectUrl(channelSelector);
}

/**
 * Discovers all channels from the HBO Max channel rail, reading the rail on every call, in place on the /channels hub that withProviderGuidePage loads through
 * provider.guideUrl before it calls this. The rail read fills a draft of the cache, which the walk commits only while its page is still open, so a walk its
 * caller stopped leaves the lineup the cache holds in place, and so does a rail that is missing or lists nothing, which returns an empty list.
 * @param page - The Puppeteer page object, on https://play.hbomax.com/channels as withProviderGuidePage loaded it.
 * @param options - The clock the rail read runs on. See GuideRunOptions.
 * @returns The discovered channels, and whether they are the whole lineup.
 */
async function discoverHboChannels(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<GuideLineup> {

  return walkIntoDraft({

    cache: hboCache,
    listeners: () => ({}),
    page,
    walk: async (draft): Promise<DiscoveredChannel[]> => {

      // Read the channel rail directly, on the /channels hub withProviderGuidePage loaded through provider.guideUrl.
      const railResult = await readHboChannelRail(page, { clock });

      if(!railResult.railFound || (railResult.channels.length === 0)) {

        return [];
      }

      populateHboChannelCache(railResult.channels, draft, railResult.settled);

      return draft.discovered();
    }
  });
}

/**
 * The one route onto HBO Max, taken by every navigation and reload of a profile on this strategy. The site's home page, which a channel a user adds or
 * customizes may name, has no channel rail to read, so it enters at the /channels hub, the one page the rail is read from. Every other address loads as given:
 * a cached or persisted watch URL, a content page a user names, or the page's own URL on a reload. The navigator reads no cache, because the direct-URL
 * resolution has already chosen the address before it is handed one.
 * @param page - The Puppeteer page object.
 * @param url - The address to put the page on.
 * @param budget - The load's ceiling and clock, as the caller hands them.
 */
async function enterHboMax(page: Page, url: string, budget: DocumentLoadBudget): Promise<void> {

  const isHomePage = URL.canParse(url) && (new URL(url).pathname === "/");

  if(isHomePage) {

    LOG.debug("tuning:hbo", "Entering the HBO Max channel hub in place of the home page.");
  }

  await loadDocument(page, isHomePage ? HBO_CHANNELS_URL : url, { ...HBO_DOCUMENT_LOAD, ...budget });
}

export const hboProvider: ProviderModule = {

  discoverChannels: discoverHboChannels,
  exportDurableLineup: exportHboLineup,
  getCachedChannels: hboCache.cached,
  guideUrl: HBO_CHANNELS_URL,
  label: signIn.name,

  // Profile for HBO Max live channels (play.hbomax.com/channels). The /channels hub contains an "Everything You Love From HBO" rail showing the current live linear
  // channels (e.g., HBO, HBO Hits) as tiles. The hboGrid strategy reads the rail for the watch URL matching the channelSelector name and navigates to it. Extends
  // standard: the video plays in the watch page itself.
  profile: {

    category: "multiChannel",
    channelSelection: { strategy: "hboGrid" },
    description: "HBO Max with live channel rail selection. Set Channel Selector to the channel name (e.g., HBO, HBO Hits).",
    extends: "standard",
    summary: "HBO Max (live channels, needs selector)",
    waitForNetworkIdle: HBO_DOCUMENT_LOAD.readiness === "networkIdle"
  },
  profileName: "hboMax",
  signIn,
  slug: signIn.id,
  strategy: {

    clearCache: hboCache.clear,
    execute: hboGridStrategy,
    invalidateDirectUrl: hboCache.invalidate,
    navigate: enterHboMax,
    resolveDirectUrl: resolveHboDirectUrlAsync
  },
  strategyName: "hboGrid"
};
