/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.ts: Sling TV guide grid channel selection strategy with binary search and row caching.
 */

import type { ChannelSelectionProfile, ChannelSelectorResult, ClickTarget, DiscoveredChannel, DocumentLoadBudget, GuideLineup, GuideRunOptions, Nullable,
  ProviderModule } from "../../types/index.ts";
import type { HTTPRequest, HTTPResponse, Page } from "puppeteer-core";
import { LOG, chromeFetch, evaluateWithAbort, formatError, getStreamSignal, pollUntil, startTimer, timeoutSignal, withEvaluateBound } from "../../utils/index.ts";
import { ProfilePickerError, waitPastProfilePicker } from "../../browser/page/profilePicker.ts";
import { composeSignals, systemClock } from "homebridge-plugin-utils";
import { installChannelNameNormalizer, logAvailableChannels, normalizeChannelName, untilCountHolds, untilSelector, waitOnGuide, waitOnTunePage,
  walkIntoDraft } from "../../browser/tuning/shared.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { GridProbeResult } from "../../browser/tuning/gridSearch.ts";
import type { ProviderChannelCacheDraft } from "../../browser/tuning/cache.ts";
import { createProviderChannelCache } from "../../browser/tuning/cache.ts";
import { loadDocument } from "../../browser/page/navigation.ts";
import { searchVirtualizedGrid } from "../../browser/tuning/gridSearch.ts";
import { slingSignIn as signIn } from "./signIn.ts";

// Sling TV guide grid row index cache. Maps normalized channel names (from data-testid="channel-{NAME}" attributes) to their row indices extracted from the
// parent .guide-row-container CSS class (gridGuideRow-{N}). Separate from Hulu's row tracking - the rowNumber field on its channel cache entries - because Sling
// uses a different row index system (CSS class-based) and different scroll mechanics (.guide-cell scrollTop vs document.documentElement.scrollTop).
const slingRowCache = new Map<string, number>();

// Internal cache entry combining tuning data (GUID for resolving ephemeral player URLs) and discovery metadata (display name, tier). Populated from the grid
// guide API responses intercepted during page load. Unlike YTTV/HBO, Sling has no stable watch URLs - player URLs are ephemeral per-program asset_ids resolved
// at tune time via the playback_info endpoint. The GUID is the stable tuning artifact.
interface SlingChannelEntry {

  displayName: string;
  guid: string;
  tier?: string;
}

// Unified channel cache for Sling TV. Maps normalized channel names to their combined tuning and discovery data. Populated by intercepting grid guide API
// responses during guide page load: a tune's listener fills the cache directly, and a discovery walk reads into a draft that replaces it whole once the walk's
// read succeeds. Channel GUIDs are permanent infrastructure identifiers that never change - only the per-program asset_id rotates. Both tuning (via
// findChannelGuid / resolvePlayerUrl) and discovery (via the cache's own projection) read from this single cache. Cleared on browser disconnect via
// clearSlingCache(). Only a complete discovery walk may mark the lineup complete: an individual tune populates the cache from whichever API pages happen to arrive
// during its guide page load, which is a small subset, and serving that as the lineup would report an incomplete list.
const slingCache = createProviderChannelCache<SlingChannelEntry>((entry) => {

  const result: DiscoveredChannel = { channelSelector: entry.displayName, name: entry.displayName };

  if(entry.tier) {

    result.tier = entry.tier;
  }

  return result;
});

// Playback info URL template captured from the grid API response. The CDN hostname (e.g., cbd46b77.cdn.cms.movetv.com) may change, so we derive it at runtime
// from the first PLAY_CONTENT tile's playback_info.url rather than hardcoding it. The template stores everything up to and including "/channels" - the caller
// appends "/{channel_guid}/schedule/now/playback_info.qvt".
let slingPlaybackInfoBase: Nullable<string> = null;

// The record of the grid guide API requests each page with a tune's listener has sent and not yet seen end. A request that has a response leaves it as that
// response settles (filed, unparsed or not 200), and one without leaves on its failure or its finish. The cache wait reads it, so a guide still loading a
// page it asked for never reads as a guide done filling, and a page holds a record exactly while it carries the listeners.
const gridRequestsInFlight = new WeakMap<Page, Set<HTTPRequest>>();

// Base URL for constructing direct player URLs. This is the user-facing Sling domain, not a CDN edge - stable.
const SLING_PLAYER_BASE = "https://watch.sling.com/1/asset";

// The longest the playback info lookup may take, its response and its body together, in milliseconds. A lookup past it falls back to the guide as a failed one does.
const SLING_PLAYBACK_LOOKUP_TIMEOUT_MS = 5000;

// The A-Z grid guide page. The discovery walk navigates here, the provider module advertises it as its guide URL, and the not-found diagnostic points the user
// at it, so all three read the one constant.
const SLING_GUIDE_URL = "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z";

// The path segment a grid guide API request's URL carries, by which the response listener and the in-flight count recognize those requests.
const GRID_API_PATH = "pres/grid_guide_a_z";

// The status the grid API answers past about 100 requests a minute. Each page it refuses asks about four times more and then never again, so only a load of the guide
// recovers one, and every page asked for past it is refused too (measured 2026-11-02).
const GRID_RATE_LIMITED = 429;

/**
 * Reads whether a grid response's status refuses its page: any status at or above 400, because such a page delivers no channels, so the walk cannot claim the whole
 * lineup. A rested pass answers nothing at or above 400, its preflights 204 and its pages 200 (measured 2026-11-02).
 * @param status - The response's status.
 * @returns True when the page's channels did not arrive.
 */
const isGridRefusal = (status: number): boolean => status >= 400;

// Polling interval for the cache wait, and so the span the cache must grow within for the wait to go on. The grid API delivers the pages the guide's viewport
// asks for rather than the whole alphabet (measured 2026-10-31), so a guide's load files its opening viewport's pages in one burst and nothing more until a
// scroll asks for others, and a read that finds the cache the same size as the read one interval before, with no grid request in flight, marks that burst's end.
const FRONTIER_POLL_INTERVAL = 300;

// The ceiling on the cache wait, the bound on a guide whose pages are still arriving. The grid API delivers only the pages the guide's viewport asks for
// (measured 2026-10-31), so a target outside the opening viewport never arrives during a cold guide's load, and the wait ends once the cache stops growing
// with no grid request in flight, well before this ceiling. A grid request that never settles holds the wait to it.
const FRONTIER_MAX_WAIT = 5000;

// The bound on a scrolled read's wait for what it reads, in milliseconds: the row it scrolled to, and the target's on-now cell wherever the target's row
// stands. The virtualizer renders a scrolled-to region 4 to 83 ms after the scroll (measured 2026-10-31), and the wait answers the moment the page holds what
// the read needs, so the bound runs out only for a read that never finds it. The page enforces it on its own timer, so a slow round trip to the browser never
// stretches it.
const SCROLL_ROW_BOUND_MS = 200;

// Minimum expected channel count for a complete Sling guide enumeration. Sling's grid includes hundreds of channels across all subscription tiers (paid channels
// plus Freestream). If the cache has fewer than this after the initial waitForNetworkIdle, API responses are likely still in flight on a slow connection. The
// precache loop retries waitForNetworkIdle up to PRECACHE_MAX_NETWORK_IDLE_RETRIES additional times to give the remaining responses time to arrive.
const PRECACHE_MIN_CHANNELS = 200;

// Maximum number of additional waitForNetworkIdle attempts when the channel cache appears incomplete after the initial wait. Each retry waits up to the standard
// videoTimeout, and every retry runs inside the walk's deadline, which closes the walk's page: a full scroll pass of the guide takes about 38 seconds of a
// minute's deadline (measured 2026-10-31), so it leaves room for about one retry, and a walk that would need more is ended by the deadline. Retries bail early
// if the cache reaches PRECACHE_MIN_CHANNELS.
const PRECACHE_MAX_NETWORK_IDLE_RETRIES = 3;

/**
 * Clears all Sling TV caches: the unified channel cache along with its completeness mark, the playback info base URL, and the row indices. Called by
 * clearChannelSelectionCaches() in the coordinator when the browser restarts, since cached state may be stale in a new browser session.
 */
function clearSlingCache(): void {

  slingCache.clear();
  slingPlaybackInfoBase = null;
  slingRowCache.clear();
}

// Rendered channel entry from the Sling TV guide grid. Captures the normalized name from data-testid="channel-{NAME}" and the row index from the parent
// .guide-row-container CSS class (gridGuideRow-{N}).
interface SlingRenderedChannel {

  name: string;
  rowIndex: number;
}

// Combined result from readSlingChannelsAndLocate(). Contains all rendered channels for binary search direction and cache population, plus click coordinates for
// the target channel's on-now cell if it was found among the rendered channels. The matchedName field captures the actual channel name that matched (which may
// differ from the target when a local affiliate prefix match fires).
interface SlingReadResult {

  channels: Nullable<SlingRenderedChannel[]>;
  clickTarget: Nullable<ClickTarget>;
  matchedName: Nullable<string>;
}

// The scroll a read makes before it reads: the offset it sets on the guide's .guide-cell scroll host, the row it waits for, and its wait's bound in milliseconds.
interface SlingScroll {

  readonly boundMs: number;
  readonly row: number;
  readonly top: number;
}

/**
 * Reads all rendered channel entries from the Sling TV guide grid in a single browser evaluate call. Extracts names from data-testid="channel-{NAME}" attributes
 * and row indices from the parent .guide-row-container CSS class containing gridGuideRow-{N}. When the target channel is found, also locates the on-now program
 * cell, scrolls it into view, and returns its center coordinates - eliminating a second evaluate round-trip. Populates the slingRowCache as a side effect. For
 * local affiliates, which Sling labels in the "network (callsign)" format (e.g., "ABC (WXXD)"), also matches any channel whose name starts with the target
 * followed by " (".
 *
 * A read handed a scroll sets the .guide-cell host's offset first and waits in the page until the guide holds what the read needs: a channel element whose row
 * container names the scrolled-to row and, wherever a channel matching the target stands, a match's on-now cell. The virtualizer renders a region as one
 * update, so the scrolled-to row standing means its window stands with it, and a read before it would find the prior scroll's rows; the target's own row can
 * stand before its on-now cell does, and a read then would name the match with nothing to click. The wait and the read share one set of helpers in the one page
 * function, so the wait holds for exactly what the read looks for, and joining them saves the scroll its own round trip. A guide already holding it answers
 * at once; otherwise an observer over the guide answers on the change that completes it, watching attributes as well as children because a virtualizer can
 * recycle a row container by rewriting its class and a program cell reads as on-now by a class of its own, and the bound answers a read that never finds it,
 * which then reads the guide as it stands. The observer and the timer are released before the wait answers, so nothing the wait armed outlives it.
 * @param page - The Puppeteer page object.
 * @param targetName - The normalized channel name to match, or null to skip click target resolution.
 * @param scroll - The scroll to make and wait on before the read, or null to read the guide as it stands.
 * @returns Object with all rendered channels, optional click coordinates for the target's on-now cell, and the actual matched name (which may differ from
 *   targetName for local affiliates).
 */
async function readSlingChannelsAndLocate(page: Page, targetName: Nullable<string>, scroll: Nullable<SlingScroll> = null): Promise<SlingReadResult> {

  const raw = await evaluateWithAbort(page, async (target: Nullable<string>, scrollTo: Nullable<SlingScroll>): Promise<Nullable<{
    channels: { name: string; rowIndex: number }[];
    clickTarget: Nullable<{ x: number; y: number }>;
    matchedName: Nullable<string>;
  }>> => {

    // What the wait and the read share: the channel elements, an element's normalized name, the row its row container's gridGuideRow-{N} class names (or -1
    // for none), whether a name is the target's, and the on-now cell of the element's row. Sling local affiliates use the format "network (callsign)", so a
    // name starting with the target followed by " (" matches as well, which handles market-specific call signs without hardcoding them.
    const normalize = window.__prismcastNormalizeChannelName;

    // A page without the shared normalizer can match no name, so it reads as a guide with no channels.
    if(!normalize) {

      return null;
    }

    const channelElements = (): Element[] => Array.from(document.querySelectorAll("[data-testid^=\"channel-\"]"));
    const nameOf = (el: Element): string => normalize((el.getAttribute("data-testid") ?? "").slice("channel-".length));
    const rowOf = (el: Element): number => {

      const classMatch = /gridGuideRow-(\d+)/.exec(el.closest(".guide-row-container")?.className ?? "")?.[1];

      return (classMatch === undefined) ? -1 : parseInt(classMatch, 10);
    };
    const isTarget = (name: string): boolean => !!target && ((name === target) || name.startsWith(target + " ("));
    const onNowOf = (el: Element): Nullable<Element> => el.closest(".guide-row-container")?.querySelector(".grid-program-cell-container.active") ?? null;

    // The read can trust the guide once the scrolled-to row stands and no channel matches the target or a match has its on-now cell.
    const ready = (row: number): boolean => {

      const elements = channelElements();
      const matches = elements.filter((el) => isTarget(nameOf(el)));

      return elements.some((el) => rowOf(el) === row) && ((matches.length === 0) || matches.some((el) => onNowOf(el) !== null));
    };

    const guideCell = scrollTo ? document.querySelector(".guide-cell") : null;

    if(scrollTo && guideCell) {

      const { boundMs, row, top } = scrollTo;

      guideCell.scrollTop = top;

      if(!ready(row)) {

        const { promise, resolve } = Promise.withResolvers<undefined>();

        const settle = (): void => {

          observer.disconnect();
          clearTimeout(timer);
          resolve(undefined);
        };

        const observer = new MutationObserver(() => {

          if(ready(row)) {

            settle();
          }
        });

        const timer = setTimeout(settle, boundMs);

        observer.observe(guideCell, { attributeFilter: ["class"], attributes: true, childList: true, subtree: true });

        await promise;
      }
    }

    const containers = channelElements();

    if(containers.length === 0) {

      return null;
    }

    const channels: { name: string; rowIndex: number }[] = [];
    let clickTarget: Nullable<{ x: number; y: number }> = null;
    let matchedName: Nullable<string> = null;

    for(const el of containers) {

      const name = nameOf(el);

      channels.push({ name, rowIndex: rowOf(el) });

      // When the target is found, locate the on-now program cell in the same pass. This avoids a second querySelectorAll + normalize loop in a separate evaluate.
      if(!clickTarget && isTarget(name)) {

        matchedName = name;

        const onNow = onNowOf(el);

        if(onNow) {

          onNow.scrollIntoView({ behavior: "instant", block: "center", inline: "center" });

          const rect = onNow.getBoundingClientRect();

          if((rect.width > 0) && (rect.height > 0)) {

            clickTarget = { x: rect.x + (rect.width / 2), y: rect.y + (rect.height / 2) };
          }
        }
      }
    }

    return { channels, clickTarget, matchedName };
  }, [ targetName, scroll ]);

  if(!raw) {

    return { channels: null, clickTarget: null, matchedName: null };
  }

  // Populate the row index cache with discovered mappings.
  const rendered: SlingRenderedChannel[] = [];

  for(const ch of raw.channels) {

    rendered.push({ name: ch.name, rowIndex: ch.rowIndex });

    if(ch.rowIndex >= 0) {

      slingRowCache.set(ch.name, ch.rowIndex);
    }
  }

  return { channels: rendered, clickTarget: raw.clickTarget, matchedName: raw.matchedName };
}

// Shorter timeout for non-final click attempts. Successful navigations typically complete in 1-2 seconds, so 5 seconds is generous while still failing fast enough
// to allow meaningful retries within the overall time budget.
const CLICK_RETRY_TIMEOUT = 5000;

// The guide page URL contains this path segment. Used to detect whether the page has navigated away from the guide after a click attempt.
const GUIDE_URL_MARKER = "grid_guide";

// Maximum number of click attempts before giving up. Three attempts (5-second timeouts on the first two, a full timeout on the last) give a worst-case wall-clock
// time of roughly 20 seconds, but with a much higher success rate for transient failures than a single longer timeout.
const MAX_CLICK_ATTEMPTS = 3;

/**
 * Options for clickSlingOnNowAndWaitForNavigation().
 */
interface PlayerClickOptions {

  // The clock the attempt's window runs on. Defaults to the system clock; the strategy hands the clock its tune was handed.
  readonly clock?: Clock;

  // The attempt's window in milliseconds. Defaults to CONFIG.streaming.navigationTimeout.
  readonly timeout?: number;
}

/**
 * Clicks the on-now program cell and waits for Sling to open the player. The click routes within the document to a /1/program/{id}/watch URL rather than loading
 * a new one (measured 2026-10-31), and the navigation wait answers that same-document route as it answers a full load's DOMContentLoaded, so initializePlayback()
 * never runs against a page that is mid-transition - either finding nothing or grabbing a stale element from the guide page. DOMContentLoaded rather than load
 * for a full load, because the player page only needs to render a <video> element and waitForVideoReady() independently waits for it. The wait runs through
 * the shared tune page wait at the attempt's window, so it ends with the tune's stream and the page's close, and its give-up names the page it waited for. No
 * settle delay before the click because readSlingChannelsAndLocate() already called scrollIntoView and read getBoundingClientRect, confirming the element is
 * positioned, and any mispositioned click is caught by the wait's window.
 * @param page - The Puppeteer page object.
 * @param target - The x/y coordinates of the on-now cell to click.
 * @param options - The attempt's window and the clock it runs on. See PlayerClickOptions.
 * @returns Result object with success status and optional failure reason.
 * @throws The stream's reason when the tune's stream ended during the attempt.
 */
async function clickSlingOnNowAndWaitForNavigation(
  page: Page, target: ClickTarget, { clock = systemClock, timeout = CONFIG.streaming.navigationTimeout }: PlayerClickOptions = {}
): Promise<ChannelSelectorResult> {

  // The tune's stream signal, read once as the attempt starts. Termination aborts the signal and then unregisters it, so the catch below looking it up after
  // the stream ended would find nothing registered; the signal held from here still reads as aborted.
  const streamSignal = getStreamSignal();

  try {

    // The navigation wait is created before the click fires, and the page wait arms its readiness before its first await, so a route that lands during the click
    // is never missed.
    await Promise.all([
      waitOnTunePage({ clock, describe: "Sling TV's player page", page, ready: async ({ signal }): Promise<unknown> => page.waitForNavigation({ signal, timeout: 0,
        waitUntil: "domcontentloaded" }), windowMs: timeout }),
      withEvaluateBound(() => page.mouse.click(target.x, target.y))
    ]);

    return { success: true };
  } catch(error) {

    // An attempt the tune's stream ended leaves on the stream's reason, as the fast path's lookup does, so no attempt follows a stopped stream.
    streamSignal?.throwIfAborted();

    return { cause: error, reason: "Sling TV's guide click did not open the player: " + formatError(error) + ".", success: false };
  }
}

/**
 * Attempts to click the on-now program cell up to MAX_CLICK_ATTEMPTS times with in-place retry. On each non-final attempt, uses a shorter timeout (CLICK_RETRY_TIMEOUT)
 * to fail fast and allow a retry within the same time budget as a single full-timeout attempt plus the expensive full-retry cycle. Between retries, checks whether the
 * page has already navigated away from the guide (indicating the click triggered navigation but the player page was slow to load) and re-reads on-now cell coordinates
 * from the guide page to handle any virtualizer layout shifts that occurred during the timeout.
 * @param page - The Puppeteer page object.
 * @param initialTarget - The x/y coordinates from the initial readSlingChannelsAndLocate() call.
 * @param normalizedName - The normalized channel name for re-reading coordinates on retry.
 * @param channelName - The original channel name for log messages.
 * @param options - The clock each attempt's window runs on. See GuideRunOptions.
 * @returns Result object with success status and optional failure reason from the last attempt.
 */
async function clickWithRetry(
  page: Page, initialTarget: ClickTarget, normalizedName: string, channelName: string, { clock = systemClock }: GuideRunOptions = {}
): Promise<ChannelSelectorResult> {

  let target = initialTarget;
  let lastResult: ChannelSelectorResult = { reason: "No click attempts made.", success: false };

  for(let attempt = 0; attempt < MAX_CLICK_ATTEMPTS; attempt++) {

    // On retry attempts, re-read on-now cell coordinates. The virtualizer may have shifted layout during the timeout, making the original coordinates stale.
    if(attempt > 0) {

      // If the page has navigated away from the guide, the click did trigger navigation - it was just slow. Return success and let initializePlayback's
      // waitForVideoReady handle the rest rather than re-clicking a page that is already mid-navigation.
      if(!page.url().includes(GUIDE_URL_MARKER)) {

        LOG.debug("tuning:sling", "Sling page navigated away from guide after click attempt %s for %s. Treating as success.", attempt, channelName);

        return { success: true };
      }

      LOG.debug("tuning:sling", "Sling click attempt %s of %s for %s.", attempt + 1, MAX_CLICK_ATTEMPTS, channelName);

      // Re-read coordinates from the still-loaded guide page. Wrapped in try/catch because the page might commit a pending navigation between the URL check above
      // and this evaluate call, destroying the execution context. In that case, fall through with the previous coordinates - the next URL check will detect the
      // navigation and return success.
      try {

        // eslint-disable-next-line no-await-in-loop
        const retryResult = await readSlingChannelsAndLocate(page, normalizedName);

        if(retryResult.clickTarget) {

          target = retryResult.clickTarget;
        }
      } catch {

        // The page navigated away during the re-read, which the next iteration's URL check catches, or the read's bound ended it (its stream ended or the page
        // stopped answering), which this iteration's bounded click meets in turn.
      }
    }

    // Use a shorter timeout on non-final attempts to fail fast. The final attempt gets the full navigationTimeout as a last-ditch effort.
    const timeout = (attempt < (MAX_CLICK_ATTEMPTS - 1)) ? CLICK_RETRY_TIMEOUT : CONFIG.streaming.navigationTimeout;

    // eslint-disable-next-line no-await-in-loop
    lastResult = await clickSlingOnNowAndWaitForNavigation(page, target, { clock, timeout });

    if(lastResult.success) {

      return lastResult;
    }
  }

  return lastResult;
}

/**
 * Looks up a channel GUID from the unified cache by normalized name. Falls back to local affiliate prefix matching where the cache key starts with the target
 * name followed by " (" (e.g., "abc" matches "abc (wxxd)"). On a prefix match, caches the full entry under the primary name for O(1) on subsequent lookups.
 * @param normalizedName - The normalized channel name.
 * @returns The channel GUID or null if not cached.
 */
function findChannelGuid(normalizedName: string): Nullable<string> {

  const exact = slingCache.map.get(normalizedName);

  if(exact) {

    return exact.guid;
  }

  /* The prefix fallback is safe on a cache the grid fills in alphabetical order. A name sorts before its suffixed siblings, so a guide that lists the exact
   * name has filed it before the affiliate a prefix would match, and the exact lookup above finds it first. A later grid response that captures the exact
   * name after a prefix resolution files it under the same key and overwrites the alias filed here, and a discovery walk's commit replaces the whole lineup,
   * the alias with it.
   */
  for(const [ key, entry ] of slingCache.map) {

    if(key.startsWith(normalizedName + " (")) {

      // Cache the full entry under the primary name for O(1) on next lookup.
      slingCache.map.set(normalizedName, entry);

      return entry.guid;
    }
  }

  return null;
}

/**
 * Returns the alphabetically latest key in the channel cache. Used by the cache wait to end once the cache holds channels past the target's position. The grid
 * API delivers the pages the guide's viewport asks for (measured 2026-10-31), so a frontier past the target says only that the pages filed so far run past it
 * without holding it: a cache an earlier tune's scroll filled can pass a target whose own page never arrived, and the search that follows finds such a channel.
 * @returns The alphabetically latest cache key, or null if the cache is empty.
 */
function getCacheFrontier(): Nullable<string> {

  let max: Nullable<string> = null;

  for(const key of slingCache.map.keys()) {

    if(!max || (key > max)) {

      max = key;
    }
  }

  return max;
}

/**
 * Fetches the current asset_id for a Sling channel from the public playback info endpoint. Returns null if the playback info base URL has not been captured yet
 * (cold cache), the endpoint returns a non-2xx (non-ok) response, or the response does not contain an asset GUID. The request and its body read end together at
 * SLING_PLAYBACK_LOOKUP_TIMEOUT_MS or with the tune's stream, whichever comes first, because the lookup only spares the tune its guide and an endpoint that
 * never answers would hold the tune instead. Callers catch a failed lookup, its bound's lapse, a network or JSON parse error, and fall back to the guide, while a
 * lookup the tune's stream ended leaves on the stream's reason.
 * @param channelGuid - The stable Sling channel GUID.
 * @returns The current asset_id string or null.
 */
async function fetchSlingAssetId(channelGuid: string): Promise<Nullable<string>> {

  if(!slingPlaybackInfoBase) {

    return null;
  }

  const bound = timeoutSignal(SLING_PLAYBACK_LOOKUP_TIMEOUT_MS);

  try {

    const response = await chromeFetch(slingPlaybackInfoBase + "/" + channelGuid + "/schedule/now/playback_info.qvt",
      { signal: composeSignals(getStreamSignal(), bound.signal) });

    if(!response.ok) {

      return null;
    }

    const data = await response.json() as { playback_info?: { asset?: { guid?: string } } };

    return data.playback_info?.asset?.guid ?? null;
  } finally {

    bound.cancel();
  }
}

/**
 * Resolves a direct player URL from the unified channel cache. Looks up the channel GUID by normalized name (with local affiliate prefix fallback), fetches the
 * current asset_id from the public playback info endpoint, and returns the full player URL. Returns null if the channel is not in the cache, the playback info
 * base URL is unknown, or the asset_id fetch fails. Shared by both resolveSlingDirectUrl (pre-navigation) and the slingGridStrategy fast path (post-guide-load).
 * @param normalizedName - The normalized channel name.
 * @returns The direct player URL (e.g., "https://watch.sling.com/1/asset/{id}/watch") or null.
 */
async function resolvePlayerUrl(normalizedName: string): Promise<Nullable<string>> {

  const channelGuid = findChannelGuid(normalizedName);

  if(!channelGuid) {

    return null;
  }

  const assetId = await fetchSlingAssetId(channelGuid);

  if(!assetId) {

    return null;
  }

  return SLING_PLAYER_BASE + "/" + assetId + "/watch";
}

// Partial type for Sling's grid guide API response. Only the fields we need are typed - the response contains many more fields per ribbon and tile.
interface SlingGridApiTile {

  actions?: {

    DETAIL_VIEW?: { adobe?: { Channel?: string; ChannelName?: string; PackageName?: string } };
    PLAY_CONTENT?: { playback_info?: { url?: string } };
  };
}

interface SlingGridApiRibbon {

  stitch_id?: string;
  tiles?: SlingGridApiTile[];
}

interface SlingGridApiResponse {

  href?: string;
  ribbons?: SlingGridApiRibbon[];
  vertical_next?: string;
  vertical_prev?: string;
}

/**
 * Reads whether a tile's label calls its row a live channel. The label reads "<name>|Linear|<call sign>" on a live channel and "<name>|VOD|<call sign>" on an on-demand
 * catalog (measured 2026-11-03). The kind is read second from the end, because a name can hold the separator.
 * @param tile - The tile.
 * @returns True when the tile's label reads Linear.
 */
const isLinearTile = (tile: SlingGridApiTile): boolean => tile.actions?.DETAIL_VIEW?.adobe?.Channel?.split("|").at(-2) === "Linear";

/**
 * Processes a single Sling grid guide API response, extracting channel data and the playback info base URL. Called by the response interception listener for
 * each paginated grid_guide_a_z response. Populates the map it is handed and, on the first tile with a PLAY_CONTENT action, captures slingPlaybackInfoBase,
 * which is session state rather than lineup state, so a discovery walk's response sets it for every later tune as a tune's own does.
 * @param data - The parsed JSON response from the grid guide API.
 * @param target - The map the channels are filed in: the live cache's on a tune, the walk's draft's on a discovery walk.
 */
function processGridApiResponse(data: SlingGridApiResponse, target: Map<string, SlingChannelEntry>): void {

  if(!data.ribbons) {

    return;
  }

  for(const ribbon of data.ribbons) {

    /* A row with a play action is a channel, and its first tile with one is the show on now. A tile loses its action when its show ends, and the guide's window moves
     * on only at the half hour, so the ribbon's first tile can stand without one while the channel plays. Sling can also replace a live channel's whole row with a
     * browse placeholder that keeps its label, so a row with no play action reads from its first tile labeled Linear. The label sits in undocumented analytics data,
     * so the play action stays ahead of it and a row that has one files whatever its label reads.
     */
    const tile = ribbon.tiles?.find((candidate) => candidate.actions?.PLAY_CONTENT) ?? ribbon.tiles?.find(isLinearTile);
    const channelName = tile?.actions?.DETAIL_VIEW?.adobe?.ChannelName;
    const channelGuid = ribbon.stitch_id;

    // A row with neither a play action nor that label is an on-demand catalog with no live stream behind it, so it files nothing. Such a catalog (e.g., "truTV Sneak
    // Peak") can share its ChannelName with the live channel under a GUID that doesn't resolve via playback_info.
    if(channelName && channelGuid) {

      const normalized = normalizeChannelName(channelName);

      // Compute tier at population time from the PackageName field. Freestream channels have PackageName containing "Freestream".
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition
      const packageName = tile?.actions?.DETAIL_VIEW?.adobe?.PackageName;
      const tier = packageName ? (packageName.includes("Freestream") ? "free" : "paid") : undefined;

      target.set(normalized, { displayName: channelName, guid: channelGuid, tier });
    }

    // Extract the playback info base URL from the first tile that has one. The CDN hostname varies (e.g., cbd46b77.cdn.cms.movetv.com), so we derive it
    // from the actual API response rather than hardcoding. We take everything up to and including "/channels" from the tile's playback_info.url.
    if(!slingPlaybackInfoBase) {

      const playbackUrl = tile?.actions?.PLAY_CONTENT?.playback_info?.url;

      if((typeof playbackUrl === "string") && playbackUrl.includes("/channels/")) {

        slingPlaybackInfoBase = playbackUrl.substring(0, playbackUrl.indexOf("/channels/") + "/channels".length);
      }
    }
  }

}

// One discovery walk's page chain: what it records of each parsed body, and whether every page those bodies name has been filed.
interface GridPageChain {

  readonly record: (data: SlingGridApiResponse) => void;
  readonly whole: () => boolean;
}

/**
 * Reads a grid page's number from its address: its vertical_page, or 0 for an address with none, because the first page is asked for with no number and page 1 names it
 * page 0 (measured 2026-11-03).
 * @param address - The page's address.
 * @returns The page's number.
 */
const gridPageNumber = (address: string): number => Number(URL.parse(address)?.searchParams.get("vertical_page") ?? 0);

/**
 * Builds the page chain one discovery walk keeps, which reads whether the guide's pages all arrived from the links those pages carry, so it needs no expected count for
 * a lineup change to falsify. Each body states its own address in href and its neighbors' in vertical_next and vertical_prev, and the pages are compared by number,
 * because the same page's addresses differ in query order (measured 2026-11-03). A body with no href files nothing, and a read whose bodies carry no links names nothing,
 * so it reads as whole.
 * @returns The chain.
 */
function createGridPageChain(): GridPageChain {

  const filed = new Set<number>();
  const named = new Set<number>();

  return {

    record: (data: SlingGridApiResponse): void => {

      if(data.href) {

        filed.add(gridPageNumber(data.href));
      }

      for(const link of [ data.vertical_next, data.vertical_prev ]) {

        if(link) {

          named.add(gridPageNumber(link));
        }
      }
    },
    whole: (): boolean => named.isSubsetOf(filed)
  };
}

// What a grid response listener does beside filing the channels each response holds.
interface GridResponseListenerOptions {

  // Receives each parsed body before it is filed. A discovery walk's page chain reads it, and a tune's listener keeps no chain.
  readonly onPage?: (data: SlingGridApiResponse) => void;

  // Called once for each grid response that settles, with the request it answers: filed, unparsed or not 200. A tune's listener takes that request out of its page's
  // record with it, and a discovery walk's keeps no record.
  readonly settle?: (request: HTTPRequest) => void;
}

/**
 * Builds the response listener that captures Sling's grid guide API responses into the map it is built for. As the guide page loads, Sling fetches paginated
 * channel data from the grid_guide_a_z API. Each response contains ribbons with channel GUIDs (stitch_id) and channel names (DETAIL_VIEW.adobe.ChannelName). We
 * intercept these to populate the channel cache, enabling the API fast path on subsequent tunes. Also extracts the playback info base URL from the first
 * PLAY_CONTENT tile to avoid hardcoding the CDN hostname.
 * @param target - The map the channels are filed in: the live cache's for a tune's listener, the walk's draft's for a discovery walk's.
 * @param options - What the listener does beside filing. See GridResponseListenerOptions.
 * @returns The listener.
 */
function createGridResponseListener(target: Map<string, SlingChannelEntry>, { onPage, settle }: GridResponseListenerOptions = {}): (response: HTTPResponse) => void {

  return (response: HTTPResponse): void => {

    if(!response.url().includes(GRID_API_PATH)) {

      return;
    }

    const request = response.request();

    if(response.status() !== 200) {

      settle?.(request);

      return;
    }

    void response.json().then((data: SlingGridApiResponse) => {

      onPage?.(data);
      processGridApiResponse(data, target);
    }).catch(() => {

      // Response parsing failed. A tune's binary search fallback handles it, and a discovery walk's page chain reads the page as never filed.
    }).finally(() => {

      settle?.(request);
    });
  };
}

/**
 * Sets up a tune's response interception on the page, filing Sling's grid guide API responses in the live cache and keeping the page's record of grid requests
 * in flight for the cache wait. A grid request joins the record as the page sends it. One that has a response leaves as that response settles (filed,
 * unparsed or not 200), and one without leaves on its failure or its finish. Puppeteer releases a response's body as it reports the request failed or
 * finished, so the settle follows either end, and the record never empties ahead of a page still being filed, even when the request fails after its
 * response arrived. The record holds each request rather than a count of events: a request that has left is gone, a second end removes nothing, a request
 * that ends without a response leaves rather than holding every later wait on the page to its ceiling, and a response to a request sent before these
 * listeners were registered removes nothing. A page that already holds a record already carries the listeners, so a recovery re-tune, which resolves a direct
 * URL on the page again, registers none.
 * @param page - The Puppeteer page object.
 */
function setupGridResponseInterception(page: Page): void {

  if(gridRequestsInFlight.has(page)) {

    return;
  }

  const requests = new Set<HTTPRequest>();

  gridRequestsInFlight.set(page, requests);

  const leave = (request: HTTPRequest): void => {

    requests.delete(request);
  };

  const end = (request: HTTPRequest): void => {

    if(request.response() === null) {

      leave(request);
    }
  };

  page.on("request", (request: HTTPRequest): void => {

    if(request.url().includes(GRID_API_PATH)) {

      requests.add(request);
    }
  });

  page.on("requestfailed", end);
  page.on("requestfinished", end);

  page.on("response", createGridResponseListener(slingCache.map, { settle: leave }));
}

/**
 * Resolves a direct player URL for a Sling channel. When the channel cache is warm (populated by grid API response interception), fetches the current asset_id
 * from the public playback_info endpoint and returns a direct player URL. When the cache is cold, sets up response interception on the page so that the next
 * guide page navigation will populate the cache for future tunes.
 * @param channelSelector - The channel selector string (e.g., "ESPN", "ABC").
 * @param page - The Puppeteer page for setting up response interception on cold cache.
 * @returns The direct player URL or null.
 */
async function resolveSlingDirectUrl(channelSelector: string, page: Page): Promise<Nullable<string>> {

  const normalizedName = normalizeChannelName(channelSelector);

  // The tune's stream signal, read once as the resolution starts. Termination aborts the signal and then unregisters it, so the catch below looking it up after
  // the stream ended would find nothing registered; the signal held from here still reads as aborted.
  const streamSignal = getStreamSignal();

  // Warm cache: resolve the player URL from the channel cache and the public playback info endpoint.
  try {

    const playerUrl = await resolvePlayerUrl(normalizedName);

    if(playerUrl) {

      LOG.debug("tuning:sling", "Sling direct URL resolved for %s: %s.", channelSelector, playerUrl);

      return playerUrl;
    }
  } catch(error) {

    // A lookup the tune's stream ended leaves on the stream's reason rather than sending a stopped tune on to the guide.
    streamSignal?.throwIfAborted();

    LOG.debug("tuning:sling", "Sling playback info fetch failed for %s: %s.", channelSelector, formatError(error));

    return null;
  }

  // Cold cache: set up response interception for the upcoming guide page navigation. The listener will populate the channel cache as the guide loads, making
  // the channel GUID available for the execute fast path and subsequent resolveDirectUrl calls.
  setupGridResponseInterception(page);

  return null;
}

/**
 * Loads a Sling page through the shared document load, returning at the load event: how the discovery walk loads the guide, under the load's default ceiling,
 * and how a profile screen Sling routed to is loaded back from, under the navigation timeout, the window a tune's load-back holds.
 * @param page - The Puppeteer page object.
 * @param url - The page to load.
 * @param budget - The load's ceiling and its clock. Each defaults to the shared load's own.
 * @throws PageWaitError when the page stalls or the ceiling arrives, and the navigation's own failure otherwise.
 */
async function loadSlingPage(page: Page, url: string, budget: DocumentLoadBudget = {}): Promise<void> {

  await loadDocument(page, url, { ...budget, readiness: "load" });
}

/**
 * Waits for the guide grid's channel entries to render, as data-testid="channel-{NAME}" elements within the virtualized list, passing the "Who's watching?"
 * screen Sling routes to on a page load. Sling asks on every load until its own "Don't Ask Again" is set, and a pick lands on the dashboard home rather than the
 * guide, so the profile picker pass sets that option once and loads the guide back. A pass that cannot answer the screen rejects with its ProfilePickerError.
 * The rows wait through the shared guide wait, the pass's race ending a wait it superseded beside the tune's stream: on a tune for the video timeout, the window
 * every first-row wait holds, and on a background read while the guide makes progress, up to the walk's budget.
 * @param page - The Puppeteer page object, on the guide.
 * @param options - The clock the rows wait, the pass and its load back run on. See GuideRunOptions.
 */
async function waitForSlingRows(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<void> {

  await waitPastProfilePicker(page, { clock, navigate: async (url: string) => loadSlingPage(page, url, { ceilingMs: CONFIG.streaming.navigationTimeout, clock }),
    url: SLING_GUIDE_URL, wait: async (signal: AbortSignal) => waitOnGuide({ clock, describe: "the Sling TV guide's channel rows", page,
      ready: untilSelector(page, "[data-testid^=\"channel-\"]", { visible: true }), signal }) });
}

/**
 * Sling TV grid strategy: finds a channel in the virtualized, alphabetically sorted guide grid at watch.sling.com/dashboard/grid_guide/grid_guide_a_z using binary
 * search on the .guide-cell scroll container, then clicks the on-now program cell to navigate to the player page. The guide renders ~8-10 of ~638 rows at a time,
 * sorted A-Z by channel name. Row height and scroll offset are measured dynamically from rendered elements. Channel identification uses
 * data-testid="channel-{NAME}" attributes.
 *
 * The selection process:
 * 1. Wait for channel entries to appear in the DOM (confirms guide grid has loaded and API data is flowing), passing any profile screen Sling routes to first
 * 2. API fast path with frontier polling: poll the channel cache until the target channel appears, the cache stops growing between two reads with no grid
 *    request in flight (each request the page sent leaves the page's record of them once, however it ends), the cache frontier passes the target's position,
 *    or the FRONTIER_MAX_WAIT ceiling elapses - the grid API delivers the pages the guide's viewport asks for (measured 2026-10-31), so a target outside it is
 *    searched for at once - then fetch the current asset_id and navigate directly, skipping all steps below
 * 3. Read grid metadata: locate the .guide-cell scroll host, measure row height from a rendered .guide-row-container, and compute total rows from
 *    (scrollHeight - rowOffset) / that measured height
 * 4. Check the slingRowCache for a direct-scroll shortcut from a previous tune
 * 5. Binary search: scroll .guide-cell to the midpoint row, read rendered channels, compare alphabetically to adjust bounds. A search that misses a channel the
 *    cache lacked at the fast path looks it up once more when the search's own scrolls filed it, and loads its player directly
 * 6. Click the on-now program cell via clickWithRetry() - retries up to 3 times on navigation timeout before giving up
 * @param page - The Puppeteer page object.
 * @param profile - The resolved site profile with a non-null channelSelector (channel name).
 * @param options - The clock the strategy's waits, its frontier poll, its player load and its clicks' windows run on. See GuideRunOptions.
 * @returns Result object with success status and optional failure reason.
 */
async function slingGridStrategy(page: Page, profile: ChannelSelectionProfile, { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

  const channelName = profile.channelSelector;
  const normalizedName = normalizeChannelName(channelName);

  // The tune's stream signal, read once as the strategy starts and handed to the frontier poll and the lookup below. Termination aborts the signal and then
  // unregisters it, so a check looking it up after the stream ended would find nothing registered; the signal held from here still reads as aborted.
  const streamSignal = getStreamSignal();

  // Phase 1: Wait for the guide grid to render, passing the profile screen Sling may route to first. A profile screen the pass could not answer ends the tune on
  // the pass's own error rather than as a guide that did not render, which would reload the page into the same screen.
  try {

    await waitForSlingRows(page, { clock });
  } catch(error) {

    if(error instanceof ProfilePickerError) {

      throw error;
    }

    return { guideUnavailable: true, reason: "Sling TV guide grid did not load.", success: false };
  }

  /* API fast path with frontier-based polling, stated through the project's poll policy. The channel cache fills as the grid API's responses arrive during the
   * guide's load, and the API delivers the pages the guide's viewport asks for (measured 2026-10-31): the opening viewport's pages arrive in one burst, and
   * nothing more arrives until a scroll asks for it. So rather than checking the cache once, which would miss a page still on its way, the poll reads it until
   * the target channel's GUID appears, the cache stops growing (a read that finds it non-empty and the size of the read before, with no grid request in
   * flight, the burst having ended), the cache frontier (alphabetically latest entry) passes the target's position, or the ceiling elapses. A grid request in
   * flight is a page the guide asked for and has not yet filed, so a stop counts only with none in flight, and a slow page holds the poll up to the ceiling. A
   * channel the cache holds tunes through the playback info lookup, and any other is searched for in the guide once the cache is done filling. The poll ends
   * with the tune's stream, and a poll the stream ended leaves on the stream's reason, as the lookup below does, rather than sending a stopped tune on to the
   * guide.
   */
  const elapsed = startTimer();

  const sizeHolds = untilCountHolds(1);

  const frontierPoll = await pollUntil({ cadenceMs: FRONTIER_POLL_INTERVAL, ceilingMs: FRONTIER_MAX_WAIT, clock,
    read: async (): Promise<{ found: boolean; frontier: Nullable<string>; stopped: boolean }> => {

      const size = slingCache.map.size;
      const stopped = sizeHolds(size) && (size > 0) && ((gridRequestsInFlight.get(page)?.size ?? 0) === 0);

      return { found: findChannelGuid(normalizedName) !== null, frontier: getCacheFrontier(), stopped };
    },
    signal: streamSignal,
    until: (state): boolean => state.found || state.stopped || ((state.frontier !== null) && (state.frontier > normalizedName)) });

  if(frontierPoll.status === "aborted") {

    throw streamSignal?.reason;
  }

  // Report a frontier that passed the target's alphabetical position: the pages filed so far run past the target without holding it, so the poll ends and the
  // search below looks for the channel in the guide itself.
  if(!frontierPoll.value.found && (frontierPoll.value.frontier !== null) && (frontierPoll.value.frontier > normalizedName)) {

    LOG.debug("tuning:sling", "Cache frontier \"%s\" passed target \"%s\" without holding it.", frontierPoll.value.frontier, normalizedName);
  }

  // After polling, attempt the full resolve pipeline: GUID lookup -> asset_id fetch -> player URL construction. A failed lookup falls back to the guide, unless the
  // tune's stream ended it, which leaves the tune on the stream's reason. The lookup and the player load are each one closure, because a search that misses a
  // channel it filed looks the channel up once more through them.
  const lookUpPlayerUrl = async (): Promise<Nullable<string>> => resolvePlayerUrl(normalizedName).catch((): null => {

    streamSignal?.throwIfAborted();

    return null;
  });

  const loadPlayer = async (playerUrl: string): Promise<ChannelSelectorResult> => {

    try {

      await loadDocument(page, playerUrl, { ceilingMs: CONFIG.streaming.navigationTimeout, clock, readiness: "domcontentloaded" });

      return { success: true };
    } catch(error) {

      return { cause: error, reason: "Sling TV API fast path navigation failed: " + formatError(error) + ".", success: false };
    }
  };

  // Whether the cache held the channel as the fast path looked it up. Such a channel has had its lookup, so a search that misses it answers not found without
  // asking the playback endpoint the same question again.
  const cachedAtFastPath = findChannelGuid(normalizedName) !== null;
  const playerUrl = await lookUpPlayerUrl();

  if(playerUrl) {

    LOG.debug("tuning:sling", "Sling API fast path for %s (%sms): %s.", channelName, elapsed(), playerUrl);

    return await loadPlayer(playerUrl);
  }

  LOG.debug("tuning:sling", "Sling binary search fallback for %s after %sms polling (channel cache: %s, base URL: %s).",
    channelName, elapsed(), slingCache.map.size, slingPlaybackInfoBase ? "yes" : "no");

  // Phase 2: Read grid metadata. The .guide-cell element is the scroll host for the virtualized channel list. We measure the row height dynamically from a rendered
  // row element and read the time header offset from the first row's top position within the scroll container.
  const gridMeta = await evaluateWithAbort(page, (): Nullable<{ rowHeight: number; rowOffset: number; totalRows: number }> => {

    const guideCell = document.querySelector(".guide-cell");

    if(!guideCell) {

      return null;
    }

    // Measure row height from a rendered row element rather than assuming a hardcoded value.
    const row = document.querySelector(".guide-row-container");

    if(!row) {

      return null;
    }

    const rowHeight = row.getBoundingClientRect().height;

    if(rowHeight <= 0) {

      return null;
    }

    // The first row's offset from the top of the scroll container accounts for the time header. Using the element's actual position is more robust than
    // hardcoding a pixel value that could change if Sling updates their UI.
    const rowOffset = (row as HTMLElement).offsetTop;
    const totalRows = Math.round((guideCell.scrollHeight - rowOffset) / rowHeight);

    if(totalRows <= 0) {

      return null;
    }

    return { rowHeight, rowOffset, totalRows };
  });

  if(!gridMeta) {

    return { reason: "Could not locate Sling TV guide grid scroll container.", success: false };
  }

  const { rowHeight, rowOffset, totalRows } = gridMeta;

  // The scroll a read makes to a row: the row's offset in the .guide-cell scroll host, past the time header, and the bound on the read's wait.
  const rowScroll = (row: number): SlingScroll => ({ boundMs: SCROLL_ROW_BOUND_MS, row, top: rowOffset + (row * rowHeight) });

  // Phase 3: Check the cache for a direct-scroll shortcut. If we've tuned to this channel before, skip binary search and scroll directly.
  const cachedRow = slingRowCache.get(normalizedName);

  if(cachedRow !== undefined) {

    LOG.debug("tuning:sling", "Sling row cache hit for %s at row %s.", channelName, cachedRow);

    const { channels, clickTarget } = await readSlingChannelsAndLocate(page, normalizedName, rowScroll(cachedRow));

    if(channels && clickTarget) {

      return await clickWithRetry(page, clickTarget, normalizedName, channelName, { clock });
    }

    // Cache hit but channel not found at expected position. Clear this entry and fall through to binary search.
    LOG.debug("tuning:sling", "Sling cache miss for %s. Falling back to binary search.", channelName);

    slingRowCache.delete(normalizedName);
  }

  // Phase 4: Binary search through the virtualized channel list. Each probe's read scrolls to the midpoint of the remaining range and reads the rendered
  // channels, resolving the target's on-now cell coordinates in the same pass when it is among them - one browser round-trip serves the scroll, the direction
  // decision and the click that follows.

  // Binary search over ~638 rows converges in roughly log2(638) ~= 10 iterations, so 12 provides a small safety margin. This bound guards against pathological
  // virtualizer behavior rather than serving as the normal exit condition; if the search legitimately exhausts it, the channel is reported as not found.
  const maxIterations = 12;

  const outcome = await searchVirtualizedGrid<SlingRenderedChannel, { clickTarget: ClickTarget; matchedName: Nullable<string> }>({

    maxIterations,
    nameOf: (ch): string => ch.name,
    probe: async (rowIndex): Promise<GridProbeResult<SlingRenderedChannel, { clickTarget: ClickTarget; matchedName: Nullable<string> }>> => {

      const { channels, clickTarget, matchedName } = await readSlingChannelsAndLocate(page, normalizedName, rowScroll(rowIndex));

      // Sort by name so first/last reflect alphabetical extremes. querySelectorAll returns DOM insertion order, which may not match visual order in a virtualizer
      // that recycles elements by appending new rows rather than inserting in visual position.
      if(channels) {

        channels.sort((a, b) => a.name.localeCompare(b.name));
      }

      // A located target arrives with its click coordinates already resolved, so no second evaluate is needed. A name that matched without a click point - its
      // on-now cell still missing at the read's bound, or standing with no box - is not a hit, and the target then sorts inside the window it was read in, so
      // with no in-range-miss policy for Sling the search ends not found on this probe. A local affiliate's name sorts after the target's, so an affiliate's match
      // standing first in the window leaves the target sorting above the window instead, and the search goes on there until a probe reads a match it can click
      // or the search ends not found.
      return { found: clickTarget ? { clickTarget, matchedName } : null, rows: channels };
    },
    targetName: normalizedName,
    totalRows
  });

  if(outcome.kind === "notFound") {

    // The search's own scrolls ask the grid API for the pages they bring into view, and the tune's listener files each one as it lands, so a channel the search
    // missed can stand in the cache once the search ends. A channel the cache lacked at the fast path and holds then is one the search filed, and one more
    // lookup tunes it through the fast path's player load.
    const missedUrl = (!cachedAtFastPath && (findChannelGuid(normalizedName) !== null)) ? await lookUpPlayerUrl() : null;

    if(missedUrl) {

      LOG.debug("tuning:sling", "Sling API fast path for %s after the guide search missed it: %s.", channelName, missedUrl);

      return await loadPlayer(missedUrl);
    }

    // Log available channels from the row cache to help users identify the correct channelSelector value. The cache contains channels seen during binary search
    // iterations and any prior tune attempts in this session - a partial but often actionable subset of Sling's ~638 channel catalog.
    const availableChannels = Array.from(slingRowCache.keys()).toSorted();

    if(availableChannels.length > 0) {

      logAvailableChannels({

        availableChannels,
        channelName,
        guideUrl: SLING_GUIDE_URL,
        presetSuffix: "-sling",
        providerName: "Sling TV"
      });
    }

    return { reason: "Could not find channel " + channelName + " in Sling TV guide grid.", success: false };
  }

  const { clickTarget: foundClickTarget, matchedName: foundMatchedName } = outcome.found;

  // When a local affiliate was matched via prefix, cache the network name as an alias so subsequent tunes skip binary search and scroll directly to the
  // affiliate's row.
  if(foundMatchedName && (foundMatchedName !== normalizedName)) {

    const affiliateRow = slingRowCache.get(foundMatchedName);

    if(affiliateRow !== undefined) {

      slingRowCache.set(normalizedName, affiliateRow);
    }
  }

  // Phase 5: Click the on-now program cell and wait for Sling to navigate to the player page. Uses the retry loop to handle transient click or navigation failures
  // without tearing down the entire attempt and reloading the guide page.
  return await clickWithRetry(page, foundClickTarget, normalizedName, channelName, { clock });
}

/**
 * Discovers all channels from Sling TV by setting up grid API response interception, navigating to the guide page, and scrolling through the entire guide to
 * trigger all lazy-loaded API page fetches. The Sling guide API only delivers data for the currently visible viewport, so we scroll in viewport-sized increments
 * to ensure complete coverage, then wait for network idle to confirm all triggered API responses have arrived, reading the guide on every call. Requires
 * handlesOwnNavigation on the provider module because response interception must be registered before navigation.
 *
 * The walk reads into a draft of the channel cache, which replaces the live lineup only when the read succeeds, so the held lineup serves every reader and tune
 * while the walk runs and stays in place when the walk finds nothing, and a partial walk never replaces a complete lineup.
 * @param page - The Puppeteer page object (fresh page, not yet navigated).
 * @param options - The clock the walk's load, its waits and its scroll pauses run on. See GuideRunOptions.
 * @returns The discovered channels with tier tagging, and whether they are the whole lineup.
 */
async function discoverSlingChannels(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<GuideLineup> {

  // The statuses the guide refused this walk's grid pages with, which the walk reads, and which end with this read.
  const refusals = new Set<number>();

  // The page chain this walk's grid bodies fill, which the walk reads, and which ends with this read too.
  const chain = createGridPageChain();

  // The walk's listener is registered BEFORE navigation so it captures all paginated grid API responses during page load, filling the draft discovery reads.
  return walkIntoDraft({

    cache: slingCache,
    listeners: (draft) => {

      const fileGridResponse = createGridResponseListener(draft.map, { onPage: chain.record });

      return { response: (response: HTTPResponse): void => {

        if(response.url().includes(GRID_API_PATH) && isGridRefusal(response.status())) {

          refusals.add(response.status());
        }

        fileGridResponse(response);
      } };
    },
    page,
    walk: async (draft): Promise<DiscoveredChannel[]> => walkSlingGuide(page, draft, refusals, chain, { clock })
  });
}

/**
 * Walks the Sling guide for discovery, filling the draft it is handed. The draft starts empty, so the completeness threshold below measures this walk's own capture
 * rather than a union with entries earlier walks or individual tunes left in the live cache. The row cache and the playback-info base are tune-path state the
 * walk's draft does not hold, and they keep their own lifecycles: the session-end clear, and each tune's own stale-row self-heal.
 * @param page - The Puppeteer page object (fresh page, not yet navigated).
 * @param draft - The draft the walk reads, marks and projects.
 * @param refusals - The statuses the guide has refused this walk's grid pages with.
 * @param chain - The page chain this walk's grid bodies fill.
 * @param options - The clock the walk's load, its waits and its scroll pauses run on. See GuideRunOptions.
 * @returns Array of discovered channels with tier tagging, projected from the draft.
 */
async function walkSlingGuide(
  page: Page, draft: Pick<ProviderChannelCacheDraft<SlingChannelEntry>, "discovered" | "map" | "markComplete">, refusals: ReadonlySet<number>,
  chain: Pick<GridPageChain, "whole">, { clock = systemClock }: GuideRunOptions = {}
): Promise<DiscoveredChannel[]> {

  await loadSlingPage(page, SLING_GUIDE_URL, { clock });

  // Wait for channel entries to appear in the DOM (confirms guide grid has loaded), passing the profile screen Sling may route to first. A profile screen the pass
  // could not answer ends the walk on the pass's own error, because the incomplete-walk retry an empty answer would earn meets the same screen.
  try {

    await waitForSlingRows(page, { clock });
  } catch(error) {

    if(error instanceof ProfilePickerError) {

      throw error;
    }

    return [];
  }

  // Phase 1: Scroll through the entire guide to trigger all lazy-loaded API fetches. The Sling guide API only delivers data for the currently visible viewport -
  // without scrolling, only the first ~8-10 channels are fetched. We scroll the .guide-cell container in viewport-sized increments so the virtualizer requests
  // API pages for every region. The response interceptor captures everything, so we don't need to read the DOM at each scroll position.
  const scrollMeta = await evaluateWithAbort(page, (): Nullable<{ clientHeight: number; scrollHeight: number }> => {

    const guideCell = document.querySelector(".guide-cell");

    if(!guideCell) {

      return null;
    }

    return { clientHeight: guideCell.clientHeight, scrollHeight: guideCell.scrollHeight };
  });

  if(scrollMeta) {

    const { clientHeight, scrollHeight } = scrollMeta;

    // Scroll through the entire guide in viewport-sized steps. Each scroll triggers the virtualizer to fetch API pages for the newly visible region, and the
    // pause between scrolls holds each region in view while it asks for them. The pause waits for no response itself: the listener files each response
    // whenever it lands, and the network-idle wait after the pass collects any still in flight. A rate limit ends the pass, because every page asked for past it is
    // refused too and spends the next window. Any other refusal costs the read its claim and leaves the rest of the guide worth asking for.
    for(let scrollTop = 0; (scrollTop < scrollHeight) && !refusals.has(GRID_RATE_LIMITED); scrollTop += clientHeight) {

      // eslint-disable-next-line no-await-in-loop
      await evaluateWithAbort(page, (pos: number): void => {

        const guideCell = document.querySelector(".guide-cell");

        if(guideCell) {

          guideCell.scrollTop = pos;
        }
      }, [scrollTop]);

      // eslint-disable-next-line no-await-in-loop
      await clock.delay(300);
    }

  }

  // Phase 2: Wait for network idle to ensure all triggered API responses have arrived. The scroll pass above fires lazy-loaded API fetches for every viewport
  // region, but some responses may still be in flight when scrolling completes. Network idle (zero in-flight requests for 500ms) confirms all data has been
  // received and processed by the response interceptor before we read the draft. On slow connections, the initial wait may time out before all pages arrive. If
  // the draft looks incomplete (below PRECACHE_MIN_CHANNELS), retry up to PRECACHE_MAX_NETWORK_IDLE_RETRIES additional times to give the remaining responses
  // time to land. The retries run inside the walk's deadline, which closes the page and ends the walk, and after a full scroll pass that deadline leaves room
  // for about one of them (measured 2026-10-31). A rate limit ends the retries, because a page it refused never asks again.
  try {

    await page.waitForNetworkIdle({ idleTime: 500, timeout: CONFIG.streaming.videoTimeout });
  } catch {

    // Timeout is non-fatal - check the draft's completeness below.
  }

  for(let retry = 0; (retry < PRECACHE_MAX_NETWORK_IDLE_RETRIES) && (draft.map.size < PRECACHE_MIN_CHANNELS) && !refusals.has(GRID_RATE_LIMITED); retry++) {

    try {

      // eslint-disable-next-line no-await-in-loop
      await page.waitForNetworkIdle({ idleTime: 500, timeout: CONFIG.streaming.videoTimeout });
    } catch {

      // Timeout is non-fatal - check the draft's completeness on next iteration.
    }
  }

  /* Each exit below has its own outcome for the completeness mark. An empty draft returns nothing and leaves the mark unset - no subscription or an API failure -
   * and a walk that returns nothing never commits, so the held lineup stands. A draft below PRECACHE_MIN_CHANNELS returns what this walk did capture, so the
   * calling request is still served, but leaves the mark unset as well: the retry loop above has waited all it will for a lineup that never filled out, and
   * recording the complete-lineup claim over a truncated capture would teach every reader of the mark to serve that truncation for the life of the process.
   * An unmarked draft never replaces a complete lineup. A draft at or above the threshold records the claim, and since the draft started empty, the claim is
   * about this walk's own capture rather than an accumulated union. A walk the guide refused a page of leaves the mark unset at any size, because that page's channels
   * never reached the draft, and the deferred re-attempt loads the guide again once any limit has lifted. A walk whose page chain is not whole leaves the mark unset at
   * any size for the same reason: the guide's own bodies named a page that never reached the draft, because its body failed to parse or had not arrived when the waits
   * ended. A read that met a refusal as well is told by its refusal alone.
   *
   * The gate's floor is the retry loop's, so the two stay one rule: the size the loop waits for is the size the mark asks for. A refusal reaches each apart: a rate limit
   * ends the waits, and any refusal withholds the mark. A page chain short of whole withholds the mark and earns no wait of its own: a body later than the first wait
   * leaves the read unmarked, and the deferred re-attempt loads the guide again.
   */
  if(draft.map.size === 0) {

    return [];
  }

  if(refusals.size > 0) {

    LOG.warn("The Sling TV guide refused a page of its channels, so this read stays short of the whole lineup.");
  } else if(!chain.whole()) {

    LOG.warn("The Sling TV guide left a page of its channels unread, so this read stays short of the whole lineup.");
  } else if(draft.map.size >= PRECACHE_MIN_CHANNELS) {

    draft.markComplete();
  }

  return draft.discovered();
}

export const slingProvider: ProviderModule = {

  // The grid API allows about 100 requests a minute and a walk asks for 80 pages (measured 2026-11-02), so a second walk straight after a short read is refused.
  deferShortReadRetry: true,
  discoverChannels: discoverSlingChannels,
  getCachedChannels: slingCache.cached,
  guideUrl: SLING_GUIDE_URL,
  handlesOwnNavigation: true,
  label: signIn.name,

  // A guide click opens /1/program/{id}/watch and a direct load opens /1/asset/{id}/watch, while the channel, browse and dashboard pages hold no channel's stream.
  playerPathPattern: /\/watch$/,

  // Sling TV live guide grid profile. The A-Z guide renders a virtualized grid of ~638 rows (120px each) with channel identification via
  // data-testid="channel-{NAME}" attributes. The slingGrid strategy performs binary search on .guide-cell scrollTop to locate the target channel, then clicks
  // the on-now program cell which navigates to a player page where a single <video> element auto-plays. Does not use waitForNetworkIdle - the strategy's own
  // waitForSelector on channel entries is the readiness signal, and the SPA's persistent connections would delay network idle unnecessarily.
  profile: {

    category: "multiChannel",
    channelSelection: { strategy: "slingGrid" },
    description: "Sling TV with guide grid channel selection. Set Channel Selector to the channel's internal guide name (may differ from logo).",
    extends: "standard",
    summary: "Sling TV (guide grid, needs selector)"
  },
  profileName: "slingLive",
  signIn,
  slug: signIn.id,
  strategy: {

    clearCache: clearSlingCache,
    execute: slingGridStrategy,
    invalidateDirectUrl: slingCache.invalidate,
    prepare: installChannelNameNormalizer,
    resolveDirectUrl: resolveSlingDirectUrl
  },
  strategyName: "slingGrid",

  // Sling returns a guide lineup even without authentication - Freestream channels (tier: "free") are always visible. A non-empty result alone does not prove
  // the user has a paid subscription. We require at least one paid-tier channel in the results to confirm authenticated access. The same free guide is a
  // logged-out guide with no login page to recognize, so a walk this validator rejects is answered by its page instead, by the signed-out marker the record
  // declares and the account controls a signed-in page shows.
  validatePrecache: (channels): boolean => channels.some((ch) => (ch.tier === "paid")),

  // A successful tune on a free-tier Freestream channel does not prove the user has a paid subscription. Only paid-tier channels vouch for provider auth.
  validateTune: (channelSelector): boolean => {

    const entry = slingCache.map.get(normalizeChannelName(channelSelector));

    return (entry?.tier === "paid");
  }
};
