/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * wbdHub.ts: Shared channel hub factory for providers built on Warner Bros. Discovery's streaming platform.
 */

import type { ChannelSelectionProfile, ChannelSelectionStrategy, ChannelSelectorResult, DiscoveredChannel, DocumentLoadBudget, GuideLineup, GuideRunOptions,
  Nullable, ProviderModule, SignIn, StrategyNavigator } from "../types/index.ts";
import { LOG, formatError } from "../utils/index.ts";
import { createProviderChannelCache, dedupeCacheEntries } from "../browser/tuning/cache.ts";
import { logAvailableChannels, normalizeChannelName, walkIntoDraft } from "../browser/tuning/shared.ts";
import { CONFIG } from "../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { DocumentLoadOptions } from "../browser/page/navigation.ts";
import type { Page } from "puppeteer-core";
import type { PersistedLineupChannel } from "../config/services/providerLineups.ts";
import type { ProviderChannelCacheTarget } from "../browser/tuning/cache.ts";
import { loadDocument } from "../browser/page/navigation.ts";
import { systemClock } from "homebridge-plugin-utils";

/* Warner Bros. Discovery runs one streaming platform under several brands, and each brand's site lists its live channels on a hub page as tiles: a tile carries
 * the channel's name and a link to its watch page, a path relative to the site's origin, and that watch page plays the channel where it loads. What differs from
 * one brand to the next is the hub itself...which page it is, how its tiles are laid out, and what proves a read saw every one. So each provider's module supplies
 * its own hub read, and this factory owns everything after "which channels does the hub list, and at which watch paths": the channel cache with the durable lineup
 * it exports, the direct-address lookup, the tune that reads the hub into a draft and loads the channel's watch page, the navigator that enters at the hub in place
 * of the site's home page, and the discovery walk. A config language of rail selectors and traversal modes with one shared read is the alternative, and it would
 * have to reproduce each hub's page reads exactly while growing a traversal per hub, so the read stays with the page it reads.
 *
 * A hub can list a channel the account's TV provider plan leaves out, as a tile with no watch page behind it. Its read names such a channel apart from the ones it
 * can play, and a tune of it answers outsidePlan, which the tune path answers with the plan's refusal rather than a channel it could not find.
 *
 * Each call holds its own channel cache, so the providers sharing the factory share no state.
 */

// The wait every load on the platform's pages ends at, the hub and a watch page alike: the load event, because each renders by then. Stated once, so the
// navigator and the provider profile read the same preference.
const WBD_DOCUMENT_LOAD: DocumentLoadOptions = { readiness: "load" };

/**
 * One channel tile a hub read keeps: the name the tile shows, and the watch path its link carries, relative to the site's origin.
 */
export interface WbdHubTile {

  readonly name: string;
  readonly watchPath: string;
}

/**
 * What one read of a provider's hub answers. Whether the hub rendered tells a page that never showed it, which a reload can cure, from a hub that does not list
 * the channel a tune asked for, and whether the read settled tells a read that proved it saw every channel from one that gave up partway.
 */
export interface WbdHubRead {

  // The channels the hub lists with a watch path, empty when it rendered none.
  readonly channels: readonly WbdHubTile[];

  // Whether the hub rendered. A read whose hub never did answers false with no channels.
  readonly found: boolean;

  // The names of the channels the hub lists as outside the account's plan, which it shows with no watch path to load.
  readonly refused: readonly string[];

  // Whether the read proved it saw every channel the hub lists, which is what lets its lineup replace a complete one and reach the saved lineup.
  readonly settled: boolean;
}

/**
 * What a hub read is handed beside the page.
 */
export interface WbdHubReadOptions {

  // The clock every wait, settle and load the read starts runs on: the tune's or the walk's.
  readonly clock: Clock;

  // The provider's own navigator, so a load the read makes, back past a profile selection screen among them, takes the route every other load of the provider
  // takes.
  readonly navigate: StrategyNavigator;
}

/**
 * Configuration for creating a provider on a Warner Bros. Discovery channel hub. Each field parameterizes what differs between the brands sharing the platform,
 * while the cache, the tune, the navigator and the walk stay the factory's.
 */
export interface WbdHubProviderConfig {

  // Debug log category (e.g., "tuning:hbo"). Must have a corresponding entry in DEBUG_CATEGORIES in debugFilter.ts.
  readonly debugCategory: string;

  // What the provider's failure reasons call its hub (e.g., "HBO channel rail"): the noun opening the reason for a hub that never rendered, and closing the one
  // for a channel the hub does not list.
  readonly hubName: string;

  // The hub's URL (e.g., "https://play.hbomax.com/channels"): the guide URL a discovery walk loads, and the page a tune enters at in place of the site's home page.
  // Its origin joined to a tile's watch path is that channel's watch URL, and its path is where a missing hub's reason says the hub was looked for.
  readonly hubUrl: string;

  // Profile description text shown in the provider setup UI.
  readonly profileDescription: string;

  // Profile name for DOMAIN_CONFIG registration (e.g., "hboMax").
  readonly profileName: string;

  // Profile summary text shown in profile selection.
  readonly profileSummary: string;

  // Reads the hub the page stands on, and makes every page read the provider makes: a tune and a discovery walk each call it once, on a page the navigator or
  // the walk's own load put on the hub. It answers rather than throws for a hub that never rendered, and a profile selection screen it could not pass leaves on
  // the pass's own error. See WbdHubRead and WbdHubReadOptions.
  readonly readHub: (page: Page, options: WbdHubReadOptions) => Promise<WbdHubRead>;

  // The provider's sign-in record, passed through to the provider module. The record's name is the provider's label and the name its reasons and log lines give
  // the service (e.g., "HBO Max"), and its id is the provider's slug (e.g., "hbomax"), so a provider states its identity once.
  readonly signIn: SignIn;

  // Channel selection strategy name for the site profile (e.g., "hboGrid").
  readonly strategyName: ChannelSelectionStrategy;
}

// One channel's cache entry: the discovery output's DiscoveredChannel and the watch URL a tune loads, each filled from the same hub read, so "what channels exist"
// and "how to tune to them" come from one source.
interface HubChannelEntry {

  readonly discovered: DiscoveredChannel;
  readonly watchUrl: string;
}

/**
 * Creates a complete ProviderModule for a provider on a Warner Bros. Discovery channel hub. Each invocation creates its own channel cache, so the providers sharing
 * the platform do not interfere with each other.
 * @param config - Provider-specific configuration values.
 * @returns A fully configured ProviderModule ready for registration in the coordinator.
 */
export function createWbdHubProvider(config: WbdHubProviderConfig): ProviderModule {

  const hub = new URL(config.hubUrl);

  // The provider's channel cache, mapping normalized channel names (e.g., "hbo", "hbo hits") to their discovery and tuning data. The first tune's hub read or the
  // first discovery walk fills it, a tune's direct-URL resolution and the discovery route read it, and the strategy's cache clear empties it when the browser
  // restarts, since watch URLs cached in one browser session may be stale in the next.
  const cache = createProviderChannelCache<HubChannelEntry>((entry) => entry.discovered);

  /**
   * Returns the cached watch URL for a channel selector, or null when the cache holds none.
   * @param channelSelector - The channel selector string (e.g., "HBO", "HBO Hits").
   * @returns The cached watch URL or null.
   */
  function lookupWatchUrl(channelSelector: string): Nullable<string> {

    const entry = cache.map.get(normalizeChannelName(channelSelector));

    if(entry) {

      LOG.debug(config.debugCategory, "%s cache hit for %s: %s.", config.signIn.name, channelSelector, entry.watchUrl);

      return entry.watchUrl;
    }

    return null;
  }

  /**
   * Returns the provider's durable lineup for the persisted lineup store: each cached channel's identity paired with its watch URL. The URL is a stable per-channel
   * play address rather than a session token, so it is worth carrying across a restart - a boot whose hub read comes back empty can still tune directly from it.
   * The entries are reduced to one occurrence per entry object first, matching the discipline every provider hook uses so a cache that files one channel under
   * several keys reports it once.
   * @returns The durable lineup rows, or null when the cache is cold.
   */
  function exportLineup(): Nullable<PersistedLineupChannel[]> {

    if(cache.map.size === 0) {

      return null;
    }

    return dedupeCacheEntries(cache.map.values()).map((entry) => ({

      channelSelector: entry.discovered.channelSelector,
      name: entry.discovered.name,
      watchUrl: entry.watchUrl
    }));
  }

  /**
   * Fills a draft of the channel cache from one hub read, pairing each channel with its full watch URL. The caller commits the draft, which replaces the cached
   * lineup whole rather than merging into it: the cache is a picture of the current hub, and carrying entries missing from the hub would keep serving dead watch
   * URLs for removed or renamed channels until the browser restarts. A read that rendered the hub but kept no tile leaves the draft empty, and an empty draft never
   * commits, so that remote failure never discards the stale-but-live entries every later tune still serves.
   * @param channels - The channel names and watch paths the hub read kept.
   * @param target - The draft the hub read fills, and marks complete when the read settled.
   * @param settled - Whether the read proved it saw every channel.
   */
  function populateCache(channels: readonly WbdHubTile[], target: ProviderChannelCacheTarget<HubChannelEntry>, settled: boolean): void {

    for(const channel of channels) {

      const watchUrl = hub.origin + channel.watchPath;

      target.map.set(normalizeChannelName(channel.name), { discovered: { channelSelector: channel.name, name: channel.name }, watchUrl });

      LOG.debug(config.debugCategory, "Read %s watch URL for %s: %s.", config.signIn.name, channel.name, watchUrl);
    }

    // A settled read lists every live channel, so what sits in the draft at this point is the complete lineup and warm reads can be served from it once it
    // commits. A read that gave up claims nothing.
    if(settled) {

      target.markComplete();
    }
  }

  /**
   * The one route onto the provider's site, taken by every navigation and reload of a profile on this strategy. The site's home page, which a channel a user adds
   * or customizes may name, has no hub to read, so it enters at the hub, the one page the read is made from. Every other address loads as given: a cached or
   * persisted watch URL, a content page a user names, or the page's own URL on a reload. The navigator reads no cache, because the direct-URL resolution has
   * already chosen the address before it is handed one.
   * @param page - The Puppeteer page object.
   * @param url - The address to put the page on.
   * @param budget - The load's ceiling and clock, as the caller hands them.
   */
  async function enterHub(page: Page, url: string, budget: DocumentLoadBudget): Promise<void> {

    const isHomePage = URL.canParse(url) && (new URL(url).pathname === "/");

    if(isHomePage) {

      LOG.debug(config.debugCategory, "Entering the %s channel hub in place of the home page.", config.signIn.name);
    }

    await loadDocument(page, isHomePage ? config.hubUrl : url, { ...WBD_DOCUMENT_LOAD, ...budget });
  }

  /**
   * The hub strategy: reads the hub for every channel's watch path, then loads the target channel's watch page. Every channel the read found is cached, so later
   * tunes resolve through resolveDirectUrl without reading the hub again.
   *
   * The strategy handles each tune in phases:
   *   1. The hub (the page is on it, where the strategy's navigator enters the site) -> read every watch path.
   *   2. The watch page -> video playback begins.
   *
   * @param page - The Puppeteer page object, expected to be on the hub.
   * @param profile - The resolved site profile with a non-null channelSelector (the channel's name on the hub, e.g., "HBO", "HBO Hits").
   * @param options - The clock the hub read and the watch page's load run on. See GuideRunOptions.
   * @returns Result object with success status and optional failure reason.
   */
  async function execute(page: Page, profile: ChannelSelectionProfile, { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

    const channelName = profile.channelSelector;

    // Phase 1: Read the hub in place. The strategy's navigator put the page on the hub before channel selection runs, whether the channel names the hub itself or
    // the site's home page. The read fills a draft taken as it begins, and its commit replaces the lineup the cache holds.
    const draft = cache.refresh();
    const read = await config.readHub(page, { clock, navigate: enterHub });

    if(!read.found) {

      return { guideUnavailable: true, reason: config.hubName + " not found on " + hub.pathname + ". " + config.signIn.name +
        " may have restructured the page, or the subscription may not be active.", success: false };
    }

    // Populate the channel cache with every channel the read found. Always repopulate rather than skipping when the cache has entries, because an entry the
    // invalidate hook dropped needs restoring with a fresh watch URL from the hub.
    populateCache(read.channels, draft, read.settled);
    draft.commit();

    // A channel the hub lists as outside the account's plan answers the plan's refusal ahead of the lookup, because an empty draft never commits and a cache left
    // standing could still hold that channel's earlier watch URL. Its name is matched as the cache's keys are.
    const target = normalizeChannelName(channelName);

    if(read.refused.some((name) => normalizeChannelName(name) === target)) {

      return { outsidePlan: true, reason: "Channel " + channelName + " is outside the TV provider plan " + config.signIn.name + " is linked through.",
        success: false };
    }

    // Look up the target channel from the populated cache.
    const watchUrl = lookupWatchUrl(channelName);

    if(!watchUrl) {

      // Channel not found. Log the channels the hub lists to help users identify valid channelSelector values.
      logAvailableChannels({

        availableChannels: read.channels.map((channel) => channel.name).sort(),
        channelName,
        guideUrl: config.hubUrl,
        providerName: config.signIn.name
      });

      return { reason: "Channel " + channelName + " not found in " + config.hubName + ".", success: false };
    }

    // Phase 2: Navigate to the watch URL to start playback.
    LOG.debug(config.debugCategory, "Navigating to %s watch URL for %s.", config.signIn.name, channelName);

    try {

      await loadDocument(page, watchUrl, { ...WBD_DOCUMENT_LOAD, ceilingMs: CONFIG.streaming.navigationTimeout, clock });
    } catch(error) {

      return { cause: error, reason: "Failed to navigate to " + config.signIn.name + " watch page: " + formatError(error) + ".", success: false };
    }

    return { success: true };
  }

  /**
   * Async wrapper around the cache lookup for the ChannelStrategyEntry.resolveDirectUrl contract. The page parameter is unused because watch URLs are resolved
   * purely from the in-memory cache the hub reads fill.
   * @param channelSelector - The channel selector string (e.g., "HBO", "HBO Hits").
   * @param _page - Unused. Present to satisfy the async resolveDirectUrl signature.
   * @returns The cached watch URL or null.
   */
  async function resolveDirectUrl(channelSelector: string, _page: Page): Promise<Nullable<string>> {

    return lookupWatchUrl(channelSelector);
  }

  /**
   * Discovers every channel the hub lists, reading the hub on every call, in place on the hub that withProviderGuidePage loads through provider.guideUrl before it
   * calls this. The hub read fills a draft of the cache, which the walk commits only while its page is still open, so a walk its caller stopped leaves the lineup
   * the cache holds in place, and so does a hub that is missing or lists nothing, which returns an empty list.
   * @param page - The Puppeteer page object, on the hub as withProviderGuidePage loaded it.
   * @param options - The clock the hub read runs on. See GuideRunOptions.
   * @returns The discovered channels, and whether they are the whole lineup.
   */
  async function discoverChannels(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<GuideLineup> {

    return walkIntoDraft({

      cache,
      listeners: () => ({}),
      page,
      walk: async (draft): Promise<DiscoveredChannel[]> => {

        const read = await config.readHub(page, { clock, navigate: enterHub });

        if(!read.found || (read.channels.length === 0)) {

          return [];
        }

        populateCache(read.channels, draft, read.settled);

        return draft.discovered();
      }
    });
  }

  return {

    discoverChannels,
    exportDurableLineup: exportLineup,
    getCachedChannels: cache.cached,
    guideUrl: config.hubUrl,
    label: config.signIn.name,

    // Profile for the provider's live channels. The hub lists the current live channels as tiles, and the strategy reads the hub for the watch URL matching the
    // channelSelector name and navigates to it. Extends standard: the video plays in the watch page itself.
    profile: {

      category: "multiChannel",
      channelSelection: { strategy: config.strategyName },
      description: config.profileDescription,
      extends: "standard",
      summary: config.profileSummary,
      waitForNetworkIdle: WBD_DOCUMENT_LOAD.readiness === "networkIdle"
    },
    profileName: config.profileName,
    signIn: config.signIn,
    slug: config.signIn.id,
    strategy: {

      clearCache: cache.clear,
      execute,
      invalidateDirectUrl: cache.invalidate,
      navigate: enterHub,
      resolveDirectUrl
    },
    strategyName: config.strategyName
  };
}
