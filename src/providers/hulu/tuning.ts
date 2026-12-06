/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.ts: Hulu Live TV channel selection. Fetch interception for direct tuning, with guide grid fallback (binary search, position-based inference, row caching).
 */

import { BROADCAST_NETWORKS, installChannelNameNormalizer, installOrReplaceOnNewDocument, logAvailableChannels, normalizeChannelName, untilRead, untilSelector,
  waitOnGuide, waitOnTunePage, walkIntoDraft } from "../../browser/tuning/shared.ts";
import type { ChannelSelectionProfile, ChannelSelectorResult, ClickTarget, DiscoveredChannel, DocumentLoadBudget, GuideLineup, GuideRunOptions, Nullable,
  ProviderModule } from "../../types/index.ts";
import type { ConsoleMessage, Frame, HTTPResponse, NewDocumentScriptEvaluation, Page } from "puppeteer-core";
import { LOG, assertNever, evaluateWithAbort, formatError, getStreamSignal, isCategoryEnabled, pollUntil, withDisposingBound,
  withEvaluateBound } from "../../utils/index.ts";
import { PageWaitError, isPageWaitError } from "../../browser/page/pageWait.ts";
import { ProfilePickerError, waitPastProfilePicker } from "../../browser/page/profilePicker.ts";
import { clickAtPoint, clickSelectorByCoordinate } from "../../browser/page/pointerClick.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { DocumentLoadOptions } from "../../browser/page/navigation.ts";
import type { GridProbeResult } from "../../browser/tuning/gridSearch.ts";
import type { GuideReadListeners } from "../../browser/tuning/shared.ts";
import type { PageWaitSlice } from "../../browser/page/pageWait.ts";
import type { ProviderChannelCacheTarget } from "../../browser/tuning/cache.ts";
import { createProviderChannelCache } from "../../browser/tuning/cache.ts";
import { loadDocument } from "../../browser/page/navigation.ts";
import { searchVirtualizedGrid } from "../../browser/tuning/gridSearch.ts";
import { huluSignIn as signIn } from "./signIn.ts";
import { systemClock } from "homebridge-plugin-utils";

// Unified channel cache entry combining discovery metadata, tuning data, and guide grid scroll positions. Populated from two sources: (1) details and listing API
// responses intercepted during page load (provides uuid, programs, displayName), and (2) guide grid DOM reads during binary search or discovery linear scan
// (provides rowNumber, displayName). When position inference maps a network name to a call sign's entry, both keys share the same object reference - mutating
// programs on one propagates to the other.
interface HuluChannelEntry {

  affiliate?: string;
  displayName: string;
  programs?: HuluListingProgram[];
  rowNumber?: number;
  uuid?: string;
}

// Unified channel cache for Hulu. Maps normalized channel names to their combined entry. Aliases (e.g., "abc" -> same entry as "wxxd") share object references for
// automatic propagation of fresh programs and EAB data. A tune's interception and guide reads fill it directly, and a discovery walk reads into a draft that
// replaces it whole once the walk's read succeeds. Cleared on browser disconnect via clearHuluCache(). An affiliate projects into discovery output with its
// network name as the channelSelector; every other channel projects with its display name.
const huluCache = createProviderChannelCache<HuluChannelEntry>((entry) => {

  const result: DiscoveredChannel = { channelSelector: entry.affiliate ?? entry.displayName, name: entry.displayName };

  if(entry.affiliate) {

    result.affiliate = entry.affiliate;
  }

  return result;
});

// Transient staging map for listing API response data. Maps channel UUIDs to their program schedules. Populated from listing API responses (which arrive before
// details responses due to the interceptor's listingCapturedPromise hold). Read by populateHuluChannelCache when the details response arrives, joining UUID-keyed
// programs with name-keyed entries. Also used to propagate fresh programs to existing cache entries when a new listing response arrives.
const huluListingStaging = new Map<string, HuluListingProgram[]>();

// Tracks pages with details API response listeners to avoid duplicate registration.
const huluPagesWithListeners = new WeakSet<Page>();

// The Hulu live page URL. The evaluateOnNewDocument fetch interceptor swaps channel_id and content_eab_id in the playlist API request, making the app play the
// target channel through its own pipeline without guide grid interaction. On warm cache, UUID and EAB are injected at install time. On cold cache, the guide
// grid's Channels tab click triggers full API expansion, and the interceptor captures UUID+EAB from those expanded responses.
const HULU_LIVE_URL = "https://www.hulu.com/live";

// A hub the live guide is entered from: its address, and the name a hub that does not route to the guide is called by.
interface HuluHub {

  readonly name: string;
  readonly url: string;
}

// The Live TV hub a tune enters the live guide from. Its header carries the Live link, which routes to the guide inside the page rather than requesting the
// guide's URL, and that in-page route is the one the site itself takes: a direct request for the guide's URL is answered by Hulu's server with an error. The
// Live TV hub carries the same header as the home hub at a fraction of its weight, about 90 KB against 1.35 MB, so its Live link is ready to click about a
// second sooner (measured 2026-11-15).
const HULU_LIVE_TV_HUB: HuluHub = { name: "Live TV hub", url: "https://www.hulu.com/hub/live-tv" };

/* The home hub a guide read enters the live guide from. A login leaves an account with several profiles signed in with none chosen, and while none is, the home
 * hub routes to the "Who's Watching?" screen the profile picker pass answers, while the Live TV hub answers with Hulu's signed-out page, whose LOG IN link the
 * guide read's login watch reads as the login page (observed 2026-11-21). The guide read is the check every login gets, so it pays the home hub's weight to
 * meet that screen and choose the profile, and the tunes that follow find it chosen. A signed-out account's home hub shows the same LOG IN link, so a lapsed
 * login still reads as one.
 */
const HULU_HOME_HUB: HuluHub = { name: "home hub", url: "https://www.hulu.com/hub/home" };

// The header's Live link. It carries no test id, so its route is what identifies it; the first match in document order is the header's.
const HULU_LIVE_NAV_SELECTOR = "a[href=\"/live\"]";

// The guide's path the Live link routes to: what the hub entry waits for the main frame to reach before handing the page back.
const HULU_LIVE_PATH = "/live";

// The guide's Channels tab, which reveals the channel list and triggers the guide's full API expansion. The provider profile below declares it as its list
// selector, which the tune reads, and the discovery walk opens the list through it.
const HULU_CHANNELS_TAB_SELECTOR = "#CHANNELS";

// The guide's channel rows.
const GUIDE_ROW_SELECTOR = "[data-testid=\"live-guide-row\"]";

// The prefix of each channel container's test id, which the rest of the test id names the channel by.
const GUIDE_CHANNEL_PREFIX = "live-guide-channel-kyber-";

// Any element of the guide, each carrying a test id that opens "live-guide": what the wait after the guide's dismissal reads the center of the viewport against.
const HULU_GUIDE_SELECTOR = "[data-testid^=\"live-guide\"]";

// The bound on the wait after the Escape that dismisses the guide for the guide to stop covering the center of the viewport, where the player shows, in
// milliseconds. The guide had left the center by the first sample, 16 ms after the Escape (measured 2026-11-01). The wait answers the moment the center is
// uncovered, so the bound is paid in full only by a guide that never leaves it, and the page enforces it on its own timer, so a slow round trip to the browser
// never stretches it.
const GUIDE_DISMISS_BOUND_MS = 300;

// The bound on a guide step's wait, a scroll's for the rows its read needs and a cell read's for the on-now cell its click needs, in milliseconds. The wait
// answers the moment what it waits for renders, so the bound is paid in full only by a step whose rows or cell never render, and the page enforces it on its own
// timer, so a slow round trip to the browser never stretches it.
const GUIDE_STEP_BOUND_MS = 200;

// How many rows each step of a linear scan of the guide moves: about the rows the virtualizer renders at once, so the windows the steps read cover the whole
// list. Each step's scroll waits for every row of its step, so a step never reads the window the scroll before it left.
const GUIDE_SCAN_STEP = 10;

// The bound on the wait after a click of the channel list's tab for the tab to read selected, in milliseconds. The tab read selected at the first sample after
// its click, 102 ms later, when the previous panel was gone and no guide row showed (measured 2026-10-31), so the rows wait that follows reads the panel the
// tab opened rather than the one it closed. The wait answers the moment the tab reads selected, so the bound is paid in full only by a tab that never does, and
// the page enforces it on its own timer, so a slow round trip to the browser never stretches it.
const GUIDE_TAB_SELECT_BOUND_MS = 300;

// How long the rows wait lets a click of the channel list's tab stand, in milliseconds, before it clicks the tab again while the panel the tab controls holds no
// guide row. The first selection's listing and details answered within 400 ms of the click (measured 2026-10-31), so a panel still empty a second after a
// click is one that click left without its listing, which a click on the selected tab draws.
const GUIDE_TAB_RECLICK_MS = 1000;

// The bound on the frame wait before the play click, in milliseconds, which the page enforces on its own timer.
const PLAY_FRAME_BOUND_MS = 100;

// How often the guide rows wait reads whether the interceptor resolved the tune and whether the tab's panel is still empty, in milliseconds. The reads run for as
// long as the rows wait does, so they take the slower cadence the profile screen's watch reads at. A found row's wait for its channel and the click path's
// confirmation read the interceptor at the same cadence.
const RESOLUTION_CADENCE_MS = 250;

// The bound on a found row's wait for its channel to be identified, in milliseconds, read at the cadence above. The guide's full details response is what names
// every channel, and it arrived 0.4 to 0.6 seconds after the full listing that renders the rows (measured 2026-11-15), so a row is usually found before its
// channel is known. Releasing the held playlist at that moment sends the page's own request for the channel it opened on, and that channel plays unless the
// clicks that follow land. The bound holds several times the measured gap. The interceptor's own hold on the playlist request runs from the page's request,
// which comes before the guide opens, so a row found late can see that hold lapse inside this wait, and the click path then tunes it.
const IDENTIFY_BOUND_MS = 3000;

// The bound on the wait after the click path's clicks for the playlist request they draw, in milliseconds, read at the cadence above. A click that landed drew
// its request within milliseconds (measured 2026-11-15), so a second is ample, and a click still unanswered at the bound is one Hulu swallowed.
const CLICK_CONFIRM_BOUND_MS = 1000;

// The bound on a guide read's one read of every on-air channel's details after its scan, in milliseconds. The read sends a details request for every EAB the
// listing named, the request a tune's widened details request makes, and a guide read's whole walk with this read in it took as long as one
// without it (measured 2026-11-15). The read takes the bound a found row's wait for the same response takes, and a read still out at the bound leaves the guide
// read with what its scan found.
const DETAILS_READ_BOUND_MS = IDENTIFY_BOUND_MS;

// How every Hulu document load waits. The guide is a heavy single-page application whose documents never fire the load event, so a load ends at the main
// frame's own DOMContentLoaded and then settles the network; the provider profile below declares the same preference from this one statement.
const HULU_DOCUMENT_LOAD: DocumentLoadOptions = { readiness: "networkIdle" };

// Partial type for Hulu's guide details API response. Each item represents a scheduled program and includes channel_info with the channel's UUID and display name.
// Multiple items may share the same channel_info (different programs on the same channel).
interface HuluDetailsItem {

  channel_info?: {

    id?: string;
    name?: string;
  };
}

interface HuluDetailsResponse {

  items?: HuluDetailsItem[];
}

// What a guide read's details read answers: one item for each on-air channel, carrying its name and identifier alone, or why the read named none. The answer is
// built in the page and crosses to Node by value, so a miss carries its detail as plain data: the HTTP status Hulu answered with, or the message of the send
// that failed.
type HuluDetailsRead =
  { readonly items: HuluDetailsItem[]; readonly outcome: "items" } |
  { readonly outcome: "noEab" | "noInterceptor" | "noItems" | "noListing" } |
  { readonly error: string; readonly outcome: "sendFailed" } |
  { readonly outcome: "status"; readonly status: number };

// Partial type for a single program in Hulu's guide listing API response. Each program has an EAB ID and an airing window used to determine which program is
// currently live on a given channel.
export interface HuluListingProgram {

  airingEnd: string;
  airingStart: string;
  eab: string;
}

// Partial type for a channel entry in Hulu's guide listing API response. Each channel has a UUID and an array of scheduled programs.
interface HuluListingChannel {

  id?: string;
  programs?: HuluListingProgram[];
}

interface HuluListingResponse {

  channels?: HuluListingChannel[];
}

/**
 * Clears all Hulu caches: the unified channel cache along with its completeness mark, and the listing staging map. Called by clearChannelSelectionCaches() in the
 * coordinator when the browser restarts, since cached state may be stale in a new browser session.
 */
function clearHuluCache(): void {

  huluCache.clear();
  huluListingStaging.clear();
}

/**
 * Resolves the actual cache key for a normalized channel name, with a fuzzy fallback that strips all non-alphanumeric characters to handle formatting mismatches
 * between channelSelector values and Hulu's API naming (e.g., "C-SPAN3" vs "C-SPAN 3", "HBO2" vs "HBO 2"). Used by findHuluChannelEntry (lookup) and
 * invalidateHuluDirectUrl (deletion) to ensure both paths handle the same set of name variants.
 * @param normalizedName - The normalized channel name to resolve.
 * @returns The actual cache key, or null if no match found.
 */
function resolveHuluCacheKey(normalizedName: string): Nullable<string> {

  if(huluCache.map.has(normalizedName)) {

    return normalizedName;
  }

  // Fuzzy fallback: strip all non-alphanumeric characters and compare. Handles formatting differences in spaces, hyphens, ampersands, and other punctuation
  // between channelSelector definitions and Hulu's Details API channel_info.name values.
  const stripped = normalizedName.replace(/[^a-z0-9]/g, "");

  for(const key of huluCache.map.keys()) {

    if(key.replace(/[^a-z0-9]/g, "") === stripped) {

      return key;
    }
  }

  return null;
}

/**
 * Looks up a channel in the unified cache by normalized name, with fuzzy fallback via resolveHuluCacheKey. Only used for lookups keyed by channelSelector -
 * internal cache operations that use API-derived names should use huluCache.map.get() directly.
 * @param normalizedName - The normalized channel name to look up.
 * @returns The matching cache entry, or null if no match found.
 */
function findHuluChannelEntry(normalizedName: string): Nullable<HuluChannelEntry> {

  const key = resolveHuluCacheKey(normalizedName);

  return key ? huluCache.map.get(key) ?? null : null;
}

/**
 * Populates a channel cache's map from a details API response. For each item with channel_info, creates or updates the entry keyed by normalized name, joining
 * the details data (name, UUID) with programs from the listing staging map. Updates existing entries in-place to preserve alias references and supplementary
 * fields (rowNumber, affiliate) that may have been set by guide grid operations.
 * @param items - Array of details response items containing channel_info with name and id.
 * @param target - The map the entries are filed in: the live cache's on a tune, the walk's draft's on a discovery walk.
 */
function populateHuluChannelCache(items: HuluDetailsItem[], target: Map<string, HuluChannelEntry>): void {

  const channelsSeen = new Set<string>();

  for(const item of items) {

    const info = item.channel_info;

    if(info?.name && info.id) {

      const normalized = normalizeChannelName(info.name);
      const existing = target.get(normalized);
      const programs = huluListingStaging.get(info.id) ?? existing?.programs;

      if(existing) {

        // Update in-place to preserve alias references and supplementary fields (rowNumber, affiliate).
        existing.displayName = info.name;
        existing.uuid = info.id;

        if(programs) {

          existing.programs = programs;
        }
      } else {

        target.set(normalized, { displayName: info.name, programs, uuid: info.id });
      }

      channelsSeen.add(info.name);
    }
  }

  LOG.debug("tuning:hulu", "Details API: %s items, %s unique channels. Channel cache size: %s.", items.length, channelsSeen.size, target.size);
}

/**
 * Finds the currently-airing EAB from a program schedule array. Searches the programs for one whose airing window brackets the current time. Returns null if the
 * array is empty or no program is currently airing (stale data or program boundary gap).
 * @param programs - Array of programs with EAB IDs and airing times.
 * @param now - The instant the airing windows are compared against.
 * @returns The currently-airing EAB string, or null if no match.
 */
export function findCurrentEabFromPrograms(programs: HuluListingProgram[], now: number): Nullable<string> {

  for(const program of programs) {

    if((now >= new Date(program.airingStart).getTime()) && (now < new Date(program.airingEnd).getTime())) {

      return program.eab;
    }
  }

  return null;
}

// Rendered channel entry from the guide grid. Captures the normalized name from data-testid (for matching) and the original-cased display name from
// sr-only text (for discovery output). The DOM position index reflects the guide's network-name sort order.
interface RenderedChannel {

  displayName: string;
  domIndex: number;
  name: string;
  rowNumber: number;
}

/**
 * Reads all rendered channel containers from the guide grid, extracting their names from data-testid attributes and row numbers from sr-only text. Populates a
 * channel cache's map with rowNumber and displayName as a side effect.
 * @param page - The Puppeteer page object.
 * @param target - The map the row numbers are filed in: the live cache's on a tune, the walk's draft's on a discovery walk.
 * @returns Array of rendered channels in DOM order, or null if no channels are rendered.
 */
async function readRenderedChannels(page: Page, target: Map<string, HuluChannelEntry>): Promise<Nullable<RenderedChannel[]>> {

  const channels = await evaluateWithAbort(page, (prefix: string): Nullable<{ displayName: string; name: string; rowNumber: number }[]> => {

    const containers = document.querySelectorAll("[data-testid^=\"" + prefix + "\"]");
    const normalize = window.__prismcastNormalizeChannelName;

    // A page without the shared normalizer can read no name, so it reads as a guide with no channels.
    if((containers.length === 0) || !normalize) {

      return null;
    }

    const results: { displayName: string; name: string; rowNumber: number }[] = [];

    for(const el of Array.from(containers)) {

      const testid = el.getAttribute("data-testid") ?? "";
      const name = normalize(testid.slice(prefix.length));

      // Extract the original-cased display name and row number from sr-only text. Format: "{Name} Details, row {N} of {Total}. ..." The data-testid attribute
      // is lowercased by Hulu's app, so the sr-only text is the only source of original casing (e.g., "CNN" vs "cnn", "A&E" vs "a&e").
      let displayName = name;
      let rowNumber = -1;
      const btn = el.querySelector("[data-testid=\"live-guide-channel-button\"]");

      if(btn) {

        const srOnly = btn.querySelector(".sr-only, [class*=\"sr-only\"]");

        if(srOnly) {

          // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition
          const text = srOnly.textContent ?? "";

          const nameMatch = /^(.+?) Details, row/.exec(text);

          if(nameMatch?.[1]) {

            displayName = nameMatch[1].trim();
          }

          const rowMatch = /row (\d+) of/.exec(text);

          if(rowMatch?.[1]) {

            // Row numbers in sr-only text are 1-based. Convert to 0-based for scroll offset calculation.
            rowNumber = parseInt(rowMatch[1], 10) - 1;
          }
        }
      }

      results.push({ displayName, name, rowNumber });
    }

    return results;
  }, [GUIDE_CHANNEL_PREFIX]);

  if(!channels) {

    return null;
  }

  // Assign DOM indices and populate the target map with row numbers and display names.
  const rendered: RenderedChannel[] = [];

  for(const [ domIndex, ch ] of channels.entries()) {

    rendered.push({ displayName: ch.displayName, domIndex, name: ch.name, rowNumber: ch.rowNumber });

    // Cache the row number and display name for future direct-scroll lookups.
    if(ch.rowNumber >= 0) {

      const existing = target.get(ch.name);

      if(existing) {

        existing.rowNumber = ch.rowNumber;
      } else {

        target.set(ch.name, { displayName: ch.displayName, rowNumber: ch.rowNumber });
      }
    }
  }

  return rendered;
}

// Result type for readGridMeta. Contains the document-level offset for scroll targeting, the measured row height, and the total number of channel rows.
interface HuluGridMeta {

  gridDocTop: number;
  rowHeight: number;
  totalRows: number;
}

/**
 * Reads grid metadata from the Hulu live guide by walking up from a rendered row element to find the spacer and viewport divs. Measures the actual row height
 * from the first rendered row's bounding rect rather than assuming a hardcoded pixel value. The spacer div is the direct parent of all absolutely-positioned
 * rows, and its height equals totalRows * rowHeight. The viewport div is the spacer's parent (overflow: hidden). We calculate gridDocTop as the viewport's
 * document-level offset, so that scrolling to gridDocTop + (rowIndex * rowHeight) places that row at the top of the browser viewport. Shared by both
 * guideGridStrategy and discoverHuluChannels.
 * @param page - The Puppeteer page object.
 * @returns Grid metadata or null if the grid structure is not found.
 */
async function readGridMeta(page: Page): Promise<Nullable<HuluGridMeta>> {

  return await evaluateWithAbort(page, (rowSelector: string): Nullable<{ gridDocTop: number; rowHeight: number; totalRows: number }> => {

    const row = document.querySelector(rowSelector);

    if(!row) {

      return null;
    }

    // Measure the actual row height from the rendered element rather than assuming a hardcoded value.
    const rowHeight = row.getBoundingClientRect().height;

    if(rowHeight <= 0) {

      return null;
    }

    // The spacer div is the parent of all row elements.
    const spacer = row.parentElement;

    if(!spacer) {

      return null;
    }

    const spacerHeight = spacer.offsetHeight;

    if(spacerHeight < rowHeight) {

      return null;
    }

    // The viewport div is the spacer's parent. Its position relative to the document determines our scroll offset.
    const viewport = spacer.parentElement;

    if(!viewport) {

      return null;
    }

    const gridDocTop = viewport.getBoundingClientRect().top + document.documentElement.scrollTop;

    return { gridDocTop, rowHeight, totalRows: Math.round(spacerHeight / rowHeight) };
  }, [GUIDE_ROW_SELECTOR]);
}

/**
 * In-page read of the guide's stated row count. This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only
 * its argument and the page's document global. Exported so unit tests can run it against a synthetic DOM.
 * @param prefix - The data-testid prefix of a channel container.
 * @returns The stated total, or null when no rendered button states one.
 */
export function readStatedRowTotal(prefix: string): Nullable<number> {

  const button = document.querySelector("[data-testid^=\"" + prefix + "\"] [data-testid=\"live-guide-channel-button\"]");
  const total = /row \d+ of (\d+)/.exec(button?.querySelector(".sr-only, [class*=\"sr-only\"]")?.textContent ?? "")?.[1];

  return (total === undefined) ? null : parseInt(total, 10);
}

/**
 * Reads the guide's own statement of its row count: the "of {Total}" of the first rendered channel button's screen-reader text, "{Name} Details, row {N} of {Total}.".
 * A page read of its own for the discovery walk, so that every function a tune runs stays as it is.
 * @param page - The Puppeteer page object.
 * @returns The stated total, or null when no rendered button states one.
 */
async function readGuideRowTotal(page: Page): Promise<Nullable<number>> {

  return evaluateWithAbort(page, readStatedRowTotal, [GUIDE_CHANNEL_PREFIX]);
}

// A step on the guide, as the page function guideCellStep takes it, each with the bound on its wait in milliseconds: a scroll, the document offset to scroll
// to and the first and last rows the read after it needs, or the read of the on-now cell of the channel a click is aimed at, by its normalized name.
type GuideStep = { readonly boundMs: number; readonly firstRow: number; readonly kind: "scroll"; readonly lastRow: number; readonly top: number } |
  { readonly boundMs: number; readonly kind: "cell"; readonly target: string };

// A channel's on-now cell as the click reads it: the center of the cell and whether React has hydrated it, which the click's failure diagnostics report.
interface OnNowCell extends ClickTarget {

  readonly hydrated: boolean;
}

/**
 * Runs one step on the guide in the page, a scroll and the wait for the rows the read after it needs, or the wait for a channel's on-now cell and its read,
 * through one page function written inline at its evaluate because the clock-port lint rule exempts only such a page function's timers. What already stands
 * answers at once; otherwise an observer over the document answers on the change that renders the last of it, watching attributes and text as well as
 * children because a virtualizer can recycle a row by rewriting it, and the step's bound answers for what never renders. The observer and the timer are
 * released before the wait answers, so nothing the wait armed outlives it.
 *
 * A scroll sets the document's offset and waits for every row of its range to render, each read from its channel button's screen-reader text as
 * readRenderedChannels reads it, "row N of" counting from 1, and answers null.
 *
 * A cell read waits for the on-now cell of the channel it names to have a box, because the virtualizer can render a row's channel before its programs, and the
 * click reads the cell: the channel's container matched on its test id's name, normalized through the shared normalizer as readRenderedChannels normalizes it,
 * the container's row, and that row's .LiveGuideProgram--first. It then scrolls the cell into view and answers its center and whether React has hydrated it,
 * or null when the cell never gets a box, or when the page has no shared normalizer to match a name with.
 * @param page - The Puppeteer page object.
 * @param step - The scroll to make and wait on, or the cell to wait for and read.
 * @returns The on-now cell for a cell read, and null for a scroll or a cell that cannot be clicked.
 */
async function guideCellStep(page: Page, step: GuideStep): Promise<Nullable<OnNowCell>> {

  return evaluateWithAbort(page, async (taken: GuideStep, prefix: string, rowSelector: string): Promise<Nullable<OnNowCell>> => {

    const normalize = window.__prismcastNormalizeChannelName;
    const containers = (): Element[] => Array.from(document.querySelectorAll("[data-testid^=\"" + prefix + "\"]"));

    const hasBox = (el: Element): boolean => {

      const rect = el.getBoundingClientRect();

      return (rect.width > 0) && (rect.height > 0);
    };

    // The on-now cell of the named channel, once it has a box.
    const clickable = (target: string): Nullable<Element> => {

      const found = normalize ? containers().find((el) => (normalize((el.getAttribute("data-testid") ?? "").slice(prefix.length)) === target)) : undefined;
      const cell = found?.closest(rowSelector)?.querySelector(".LiveGuideProgram--first") ?? null;

      return (cell && hasBox(cell)) ? cell : null;
    };

    // Every row of a scroll's range rendered.
    const rendered = (firstRow: number, lastRow: number): boolean => {

      const rows = new Set<number>();

      for(const el of containers()) {

        const text = el.querySelector("[data-testid=\"live-guide-channel-button\"]")?.querySelector(".sr-only, [class*=\"sr-only\"]")?.textContent ?? "";
        const rowMatch = /row (\d+) of/.exec(text);

        if(rowMatch?.[1]) {

          rows.add(parseInt(rowMatch[1], 10) - 1);
        }
      }

      for(let row = firstRow; row <= lastRow; row++) {

        if(!rows.has(row)) {

          return false;
        }
      }

      return true;
    };

    const ready = (): boolean => (taken.kind === "scroll") ? rendered(taken.firstRow, taken.lastRow) : (clickable(taken.target) !== null);

    if(taken.kind === "scroll") {

      document.documentElement.scrollTop = taken.top;
    }

    if(!ready()) {

      const { promise, resolve } = Promise.withResolvers<null>();

      const settle = (): void => {

        observer.disconnect();
        clearTimeout(timer);
        resolve(null);
      };

      const observer = new MutationObserver(() => {

        if(ready()) {

          settle();
        }
      });

      const timer = setTimeout(settle, taken.boundMs);

      observer.observe(document.body, { attributes: true, characterData: true, childList: true, subtree: true });

      await promise;
    }

    if(taken.kind === "scroll") {

      return null;
    }

    const cell = clickable(taken.target);

    if(!cell) {

      return null;
    }

    cell.scrollIntoView({ behavior: "instant", block: "center", inline: "center" });

    const rect = cell.getBoundingClientRect();
    const hydrated = Object.keys(cell).some((key) => key.startsWith("__reactFiber") || key.startsWith("__reactProps"));

    return hasBox(cell) ? { hydrated, x: rect.x + (rect.width / 2), y: rect.y + (rect.height / 2) } : null;
  }, [ step, GUIDE_CHANNEL_PREFIX, GUIDE_ROW_SELECTOR ]);
}

/**
 * Scrolls the Hulu live guide to the specified row index and waits in the page for every row the caller's read needs, from the scrolled-to row through the
 * last row it names (guideCellStep). The scroll target is calculated from the grid's document-level offset and the dynamically measured row height. Shared by
 * guideGridStrategy (binary search) and discoverHuluChannels (linear scan).
 *
 * A read needs every row of its range rather than the scrolled-to row alone, because a scan's step lands inside the window the scroll before it left, where
 * that row already stands while the rest of the step has yet to render.
 * @param page - The Puppeteer page object.
 * @param gridDocTop - The grid viewport's document-level top offset (from readGridMeta).
 * @param rowHeight - The measured row height in pixels (from readGridMeta).
 * @param rowIndex - The zero-based row index to scroll to.
 * @param lastRow - The zero-based index of the last row the caller's read needs, the scrolled-to row itself for a read that needs only that one.
 */
async function scrollToGuideRow(page: Page, gridDocTop: number, rowHeight: number, rowIndex: number, lastRow: number): Promise<void> {

  await guideCellStep(page, { boundMs: GUIDE_STEP_BOUND_MS, firstRow: rowIndex, kind: "scroll", lastRow, top: gridDocTop + (rowIndex * rowHeight) });
}

/**
 * Locates the on-now program cell for the channel at the given data-testid name (normalized), waiting for it up to the step's bound, scrolls it into view, and
 * returns its center coordinates for a subsequent page.mouse.click(). The wait is keyed on the name the click is aimed at, so a row found under another name
 * than the one requested, an alias or an inferred local affiliate, is waited for as the requested name's row is. We return coordinates rather than clicking
 * inside the evaluate because page.mouse.click() generates the full pointer event chain (pointerdown -> mousedown -> pointerup -> mouseup -> click) that
 * React's event delegation requires, whereas a bare DOM .click() dispatches only a synthetic click event that may not be processed reliably in a Puppeteer
 * automation context.
 * @param page - The Puppeteer page object.
 * @param targetName - The normalized channel name to match against data-testid.
 * @returns The on-now cell's center and hydration, or null if it never appears.
 */
async function locateOnNowCell(page: Page, targetName: string): Promise<Nullable<OnNowCell>> {

  return guideCellStep(page, { boundMs: GUIDE_STEP_BOUND_MS, kind: "cell", target: targetName });
}

// US broadcast call sign pattern. Local affiliate stations have 3-4 uppercase letter call signs starting with W (east of the Mississippi) or K (west). This
// pattern is used to identify call signs in the guide grid so position-based inference can find local affiliates that sort by their hidden network name.
const CALL_SIGN_PATTERN = /^[WK][A-Z]{2,3}$/i;

/**
 * Position-based inference for local affiliates. When binary search returns "missing" (target name sorts between rendered channels but no exact match), this
 * function identifies the local affiliate at the target's alphabetical insertion point.
 *
 * The guide sorts most local affiliates by their network name (ABC, CBS, etc.), but displays call signs in data-testid. The binary search converges to the
 * correct scroll position because the target network name sorts correctly, but the name match fails because the data-testid contains the call sign. The
 * affiliate occupies the DOM position where the network name would be if it existed.
 *
 * Algorithm:
 * 1. Filter rendered channels to non-call-sign names (these sort correctly by their displayed name)
 * 2. Find where the target would insert alphabetically among the non-call-sign neighbors
 * 3. The channel at the DOM position between those two neighbors is the local affiliate
 * @param rendered - The rendered channels in DOM order.
 * @param targetName - The normalized target channel name.
 * @returns The name of the inferred local affiliate channel, or null if inference fails.
 */
function inferLocalAffiliate(rendered: RenderedChannel[], targetName: string): Nullable<string> {

  // Build a list of non-call-sign channels with their DOM indices. These channels sort alphabetically by their displayed name and serve as position anchors.
  const anchors: RenderedChannel[] = [];

  for(const ch of rendered) {

    if(!CALL_SIGN_PATTERN.test(ch.name)) {

      anchors.push(ch);
    }
  }

  // If no non-call-sign channels are rendered, we have no position anchors and cannot infer the affiliate.
  if(anchors.length === 0) {

    return null;
  }

  // Find the insertion point: the first anchor whose name sorts after the target.
  const insertBeforeIndex = anchors.findIndex((anchor) => targetName.localeCompare(anchor.name) < 0);

  // Determine the DOM index range between the two surrounding anchor channels. The anchor indexing is guaranteed in-range by construction of
  // insertBeforeIndex above, but noUncheckedIndexedAccess needs explicit narrowing.
  let lowerDomIndex: number;
  let upperDomIndex: number;

  if(insertBeforeIndex === 0) {

    // Target sorts before all anchors. Look for call signs before the first anchor.
    lowerDomIndex = -1;
    upperDomIndex = anchors[0]?.domIndex ?? rendered.length;
  } else if(insertBeforeIndex === -1) {

    // Target sorts after all anchors. Look for call signs after the last anchor.
    lowerDomIndex = anchors.at(-1)?.domIndex ?? (rendered.length - 1);
    upperDomIndex = rendered.length;
  } else {

    // Target sorts between two anchors.
    lowerDomIndex = anchors[insertBeforeIndex - 1]?.domIndex ?? -1;
    upperDomIndex = anchors[insertBeforeIndex]?.domIndex ?? rendered.length;
  }

  // Find call sign channels in the DOM range between the two anchors.
  for(const ch of rendered) {

    if((ch.domIndex > lowerDomIndex) && (ch.domIndex < upperDomIndex) && CALL_SIGN_PATTERN.test(ch.name)) {

      return ch.name;
    }
  }

  return null;
}

/**
 * Waits for the play button to appear and clicks it using coordinate-based mouse events. Called by clickOnNowCellAndPlay after each on-now cell click attempt.
 * @param page - The Puppeteer page object.
 * @param playSelector - The CSS selector for the play button, or undefined if no play button is needed.
 * @param timeout - Optional timeout in milliseconds for the play button to appear. Defaults to CONFIG.streaming.videoTimeout.
 * @param options - The clock the click's settle runs on. See GuideRunOptions.
 * @returns Result object with success status and optional failure reason.
 */
async function waitForPlayButton(page: Page, playSelector?: string, timeout?: number, { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

  if(!playSelector) {

    return { success: true };
  }

  try {

    await page.waitForSelector(playSelector, { timeout: timeout ?? CONFIG.streaming.videoTimeout, visible: true });

    /* Wait two animation frames for React to flush pending state updates. The play button may be visible in the DOM before React's concurrent mode has committed
     * the channel selection state to the component's event handlers. Without this, clicking immediately can trigger playback of the previously-selected channel
     * rather than the one we just chose. The double-rAF pattern synchronizes with the browser's rendering pipeline rather than using a fixed delay. Frames come
     * only in a page Chrome draws, so the wait also answers at PLAY_FRAME_BOUND_MS, whichever comes first: without a bound of its own, the wait in a page Chrome
     * does not draw runs to the evaluate's own bound, DEFAULT_EVALUATE_TIMEOUT, and fails the attempt (inferred).
     */
    await evaluateWithAbort(page, async (boundMs: number): Promise<void> => new Promise<void>((resolve) => {

      const timer = setTimeout(() => { resolve(); }, boundMs);

      requestAnimationFrame(() => requestAnimationFrame(() => {

        clearTimeout(timer);
        resolve();
      }));
    }), [PLAY_FRAME_BOUND_MS]);

    // Get the play button's coordinates for a real mouse click. Like the on-now cell click, we use page.mouse.click() to generate the full pointer event chain
    // rather than a bare DOM .click().
    const playTarget = await evaluateWithAbort(page, (selector: string): Nullable<{ x: number; y: number }> => {

      const el = document.querySelector(selector);

      if(!el) {

        return null;
      }

      el.scrollIntoView({ behavior: "instant", block: "center", inline: "center" });

      const rect = el.getBoundingClientRect();

      if((rect.width > 0) && (rect.height > 0)) {

        return { x: rect.x + (rect.width / 2), y: rect.y + (rect.height / 2) };
      }

      return null;
    }, [playSelector]);

    if(!playTarget) {

      return { reason: "Play selector " + playSelector + " found but has no dimensions.", success: false };
    }

    await clickAtPoint(page, playTarget, { clock });

    return { success: true };
  } catch(error) {

    return { reason: "Could not click play selector " + playSelector + ": " + formatError(error) + ".", success: false };
  }
}

/**
 * Clicks the on-now program cell and waits for the play button, retrying on failure. Handles two distinct failure modes: (1) the on-now cell click doesn't
 * register because React hasn't fully hydrated event handlers - the play button never appears; (2) the play button appears and is clicked but the click is
 * silently swallowed - Hulu requests no playlist for the row's channel, and the channel its page opened on plays on. waitForPlayButton detects the first and
 * confirmClickedChannel the second, and either triggers a retry of the full on-now cell and play button sequence after a brief delay.
 * @param page - The Puppeteer page object.
 * @param clickTarget - The normalized channel name to locate in the guide grid.
 * @param playSelector - The CSS selector for the play button, or undefined if no play button is needed.
 * @param channelName - The original channel name for logging.
 * @param options - The clock the clicks' settles, the confirmation's poll and the pause between attempts run on. See GuideRunOptions.
 * @returns Result object with success status and optional failure reason.
 */
async function clickOnNowCellAndPlay(page: Page, clickTarget: string, playSelector: string | undefined, channelName: string,
  { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

  // Maximum number of on-now cell click attempts. The first click may not register if React hasn't finished hydrating the guide's event handlers.
  const MAX_CLICK_ATTEMPTS = 3;

  // Shorter timeout for the play button on non-final attempts. When a click registers, the play button appears in under 10ms - this timeout only determines how
  // quickly we detect a missed click and retry. Keeping it low lets a failed attempt fall through to the next one promptly rather than stalling on a dead wait.
  const RETRY_PLAY_TIMEOUT = 1000;

  // Delay between click retries. Gives React additional time to finish hydrating event handlers.
  const CLICK_RETRY_DELAY = 1500;

  // Track the last click coordinates for diagnostic logging on failure.
  let lastClickCoords: Nullable<ClickTarget> = null;

  // Whether the last attempt's clicks went through and Hulu still requested no playlist for the row's channel, which the failure names apart from a play button
  // that never appeared.
  let swallowed = false;

  // The row's own channel id as the guide's data filed it, read before any click. A click's request can refile the row's name under the channel it asked for,
  // through the [HULU-CACHE] alias, so an id read after a click could be the clicked channel's own and confirm a click on the wrong row.
  const expectedChannelId = huluCache.map.get(clickTarget)?.uuid ?? null;

  for(let attempt = 0; attempt < MAX_CLICK_ATTEMPTS; attempt++) {

    // eslint-disable-next-line no-await-in-loop
    const onNowTarget = await locateOnNowCell(page, clickTarget);

    if(!onNowTarget) {

      return { reason: "Found channel " + channelName + " but could not locate on-now program cell.", success: false };
    }

    lastClickCoords = onNowTarget;

    // eslint-disable-next-line no-await-in-loop
    await clickAtPoint(page, onNowTarget, { clock });

    // Use a shorter timeout on non-final attempts to enable quick retries. The final attempt uses the full default timeout as a last chance.
    const playTimeout = (attempt < MAX_CLICK_ATTEMPTS - 1) ? RETRY_PLAY_TIMEOUT : undefined;

    // eslint-disable-next-line no-await-in-loop
    const clicked = await waitForPlayButton(page, playSelector, playTimeout, { clock });

    // Clicks that landed drew a playlist request for the row's channel. Clicks Hulu swallowed drew none, and the channel its page opened on plays on under the
    // tune's name, so they count as a missed attempt.
    // eslint-disable-next-line no-await-in-loop
    swallowed = clicked.success && !await confirmClickedChannel(page, expectedChannelId, { clock });

    const result: ChannelSelectorResult = swallowed ? { reason: "Hulu requested no playlist for " + channelName + " after the click.", success: false } : clicked;

    if(result.success) {

      return result;
    }

    // The play button either didn't appear (on-now cell click missed) or appeared and was clicked but playback didn't start (play button click swallowed).
    // Retry the full sequence after a brief delay to allow further React hydration.
    if(attempt < MAX_CLICK_ATTEMPTS - 1) {

      LOG.debug("tuning:hulu", "Channel selection attempt failed for %s: %s. Retrying (attempt %s of %s).",
        channelName, formatError(result.reason), attempt + 2, MAX_CLICK_ATTEMPTS);

      // eslint-disable-next-line no-await-in-loop
      await clock.delay(CLICK_RETRY_DELAY);
    }
  }

  // All click attempts exhausted. Run diagnostics to capture the page state at the moment of failure. This information is critical for debugging intermittent
  // guide interaction failures where the on-now cell is found but clicking it never produces the play button modal.
  if(lastClickCoords) {

    try {

      const atClick = await evaluateWithAbort(page, (x: number, y: number): { elementStack: string[]; pageAge: number } => {

        // What elements are at the click coordinates, from topmost to bottommost? If something other than the on-now cell is intercepting clicks, it will
        // appear first in this list.
        const elements = document.elementsFromPoint(x, y);
        const elementStack = elements.slice(0, 5).map((el) => {

          const tag = el.tagName.toLowerCase();
          const id = el.id ? ("#" + el.id) : "";
          const cls = el.className && (typeof el.className === "string") ? ("." + el.className.trim().split(/\s+/).slice(0, 2).join(".")) : "";
          const testId = el.getAttribute("data-testid") ?? "";
          const testIdStr = testId ? ("[data-testid=\"" + testId + "\"]") : "";

          return tag + id + cls + testIdStr;
        });

        return { elementStack, pageAge: Math.round(performance.now()) };
      }, [ lastClickCoords.x, lastClickCoords.y ]);

      // The on-now cell as the click's own read finds it, read after the stack because the read scrolls the cell into view. A hydrated cell carries React's
      // __reactFiber$ and __reactProps$ properties, without which it is rendered but not interactive.
      const onNow = await locateOnNowCell(page, clickTarget);

      LOG.warn("Guide click diagnostics for %s: pageAge=%sms, onNowCell=%s, reactHydrated=%s, elementsAtClick=[%s].",
        channelName, atClick.pageAge, onNow ? "present" : "missing", onNow?.hydrated ? "yes" : "no", atClick.elementStack.join(" > "));
    } catch(error) {

      LOG.warn("Could not collect guide click diagnostics for %s: %s.", channelName, formatError(error));
    }
  }

  return { reason: swallowed ? ("Hulu did not switch to " + channelName + " after " + String(MAX_CLICK_ATTEMPTS) + " on-now cell click attempts.") :
    ("Play button did not appear after " + String(MAX_CLICK_ATTEMPTS) + " on-now cell click attempts for " + channelName + "."), success: false };
}

/**
 * Reads whether the in-page fetch interceptor has resolved the tune, through the flag its query endpoint answers. This is the one reader of that flag: a tune's
 * guide rows wait asks it while the rows render, and the fast path asks it once the wait answers and then, for a found row, at the resolution cadence until
 * it tunes or its bound passes. A page the interceptor was never installed on answers false.
 * @param page - The Puppeteer page object.
 * @returns True when the interceptor resolved the tune.
 */
async function readDirectTuneResolved(page: Page): Promise<boolean> {

  return evaluateWithAbort(page, (): boolean => {

    const checker = (window as unknown as Record<string, unknown>)["__prismcastIsDirectTuneResolved"];

    if(typeof checker === "function") {

      return (checker as () => boolean)();
    }

    return false;
  });
}

// What the in-page fetch interceptor saw of the page's live playlist requests: the channel the page opened on, and the channel the last request sent on to Hulu
// carried, each null until a request has shown it.
interface PlaylistChannels {

  readonly opening: Nullable<string>;
  readonly sent: Nullable<string>;
}

/**
 * Confirms that the click path's clicks drew a playlist request for the row's own channel, from the interceptor's record of what it sent on to Hulu. The page
 * asks for the channel it opened on as it loads, and the release that precedes the clicks sends that request on unmodified, so a click Hulu swallowed leaves
 * that channel playing under the tune's name. A row whose channel the guide's data identified is confirmed by its id, which also holds when the row is the
 * channel the page opened on and the click drew no request of its own. A row it never identified is confirmed by a request for any channel other than the one
 * the page opened on, so an unidentified row that is itself the channel the page opened on cannot be confirmed and its tune fails: nothing here tells that
 * row's playing channel from clicks Hulu swallowed. A page with no interceptor has no record to read, so its click is accepted unread. A read that fails
 * answers nothing, and the confirmation asks again.
 * @param page - The Puppeteer page object.
 * @param expected - The row's own channel id as the guide's data filed it before the clicks, or null for a row it never identified.
 * @param options - The clock the confirmation's poll runs on. See GuideRunOptions.
 * @returns True when the last playlist request sent on carries the row's channel, or when the page holds no interceptor to ask.
 */
async function confirmClickedChannel(page: Page, expected: Nullable<string>, { clock = systemClock }: GuideRunOptions = {}): Promise<boolean> {

  const streamSignal = getStreamSignal();
  const confirmed = await pollUntil({ cadenceMs: RESOLUTION_CADENCE_MS, ceilingMs: CLICK_CONFIRM_BOUND_MS, clock, read: async (): Promise<boolean> => {

    const channels = await evaluateWithAbort(page, (): Nullable<PlaylistChannels> => {

      const reader = (window as unknown as Record<string, unknown>)["__prismcastPlaylistChannels"];

      return (typeof reader === "function") ? (reader as () => PlaylistChannels)() : null;
    }).catch((): undefined => undefined);

    if(channels === undefined) {

      return false;
    }

    if(!channels) {

      return true;
    }

    return (channels.sent !== null) && (expected ? (channels.sent === expected) : (channels.sent !== channels.opening));
  }, signal: streamSignal, until: (answer: boolean): boolean => answer });

  // A wait the tune's stream ended leaves on the stream's reason, so no further click follows a stopped stream.
  streamSignal?.throwIfAborted();

  return confirmed.status === "satisfied";
}

/**
 * Attempts a fast-path tune by either injecting UUID+EAB from the unified cache into the in-page interceptor, or detecting that the interceptor has already
 * self-resolved from in-page API data. Two resolution mechanisms handle different channel types:
 *
 * 1. Server-side injection: finds the currently-airing EAB from the entry's program schedule and calls __prismcastResolveDirectTune to inject both values into the
 *    held playlist request. Primary mechanism for local affiliates whose call signs don't match the channelSelector network name - the interceptor can't
 *    self-resolve by name for these, so external injection is the only path.
 * 2. Self-resolution detection: queries __prismcastIsDirectTuneResolved to check if the interceptor already captured UUID+EAB from the expanded
 *    Details+Listing API responses and resolved the playlist autonomously. Primary mechanism for non-affiliate channels on cold cache, where the interceptor's
 *    in-page name matching succeeds once the expanded details response arrives, which a found row waits for.
 *
 * On success, dismisses the guide overlay and waits in the page for it to stop covering the player, so the video player is visible for capture.
 * @param page - The Puppeteer page object.
 * @param entry - The unified cache entry for the target channel, or null if not yet available.
 * @param channelName - The original channel name for logging.
 * @returns True if the tune was resolved (via injection or self-resolution), false otherwise.
 */
async function tryFastPathTune(page: Page, entry: Nullable<HuluChannelEntry>, channelName: string): Promise<boolean> {

  let resolved = false;
  let resolveDetail = "";

  // Phase 1: If UUID and programs are available from the unified cache, attempt to inject the UUID along with the current EAB into the in-page interceptor. This
  // is the primary mechanism for local affiliates (where the interceptor can't self-resolve by name) and a secondary mechanism for exact-match channels.
  if(entry?.uuid && entry.programs) {

    const currentEab = findCurrentEabFromPrograms(entry.programs, systemClock.now());

    if(currentEab) {

      const injected = await evaluateWithAbort(page, (u: string, e: string): boolean => {

        // The __prismcast* bridge functions are installed on window by the evaluateOnNewDocument fetch interceptor earlier in this module. The double cast reads
        // them off window without committing to a global declaration, and the typeof === "function" guard below tolerates their absence when the interceptor was
        // not installed (for example on a profile that does not use fetch interception). The same rationale applies to the other reads of these bridge functions.
        const resolver = (window as unknown as Record<string, unknown>)["__prismcastResolveDirectTune"];

        if(typeof resolver === "function") {

          return (resolver as (uuid: string, eab: string) => boolean)(u, e);
        }

        return false;
      }, [ entry.uuid, currentEab ]);

      if(injected) {

        resolved = true;
        resolveDetail = "uuid=" + entry.uuid;
      }
    }
  }

  // Phase 2: If injection didn't succeed, check if the interceptor self-resolved from in-page API data. This happens on cold cache for non-affiliate channels
  // whose names match the Details API response (e.g., "CNN International", "ESPN"). The interceptor captures UUID+EAB from the expanded Details+Listing
  // responses triggered by the Channels tab click and resolves the held playlist autonomously, making the guide grid click redundant.
  if(!resolved) {

    const selfResolved = await readDirectTuneResolved(page);

    if(selfResolved) {

      resolved = true;
      resolveDetail = "interceptor self-resolved from API data";
    }
  }

  if(!resolved) {

    return false;
  }

  // Dismiss the guide overlay so the video player is visible for capture. The guide was opened to find the channel and still covers the player.
  try {

    await withEvaluateBound(() => page.keyboard.press("Escape"));

    /* The guide leaving the center of the viewport is the dismissal's own signal, because the player the capture shows sits there. A center already
     * uncovered answers at once; otherwise an observer over the document answers on the change that uncovers it, watching attributes as well as children
     * because the guide can leave by restyling rather than by removal, and the bound answers for a guide that never leaves. The observer and the timer are
     * released before the wait answers, so nothing the wait armed outlives it.
     */
    await evaluateWithAbort(page, async (selector: string, boundMs: number): Promise<void> => {

      const uncovered = (): boolean => ((document.elementFromPoint(window.innerWidth / 2, window.innerHeight / 2)?.closest(selector) ?? null) === null);

      if(uncovered()) {

        return;
      }

      const { promise, resolve } = Promise.withResolvers<undefined>();

      const settle = (): void => {

        observer.disconnect();
        clearTimeout(timer);
        resolve(undefined);
      };

      const observer = new MutationObserver(() => {

        if(uncovered()) {

          settle();
        }
      });

      const timer = setTimeout(settle, boundMs);

      observer.observe(document.body, { attributes: true, childList: true, subtree: true });

      await promise;
    }, [ HULU_GUIDE_SELECTOR, GUIDE_DISMISS_BOUND_MS ]).catch((): void => { /* A read that fails leaves the tune to go on. */ });
  } catch(error) {

    LOG.debug("tuning:hulu", "Could not dismiss guide after fast-path tune: %s.", formatError(error));
  }

  LOG.debug("tuning:hulu", "Direct tune via fetch interception for %s (%s).", channelName, resolveDetail);

  return true;
}

/**
 * Releases the held playlist request in the in-page fetch interceptor, reverting to the click-based flow. Called once a found row's wait for its channel has
 * passed its bound with neither server-side injection nor interceptor self-resolution succeeding. Sets holdActive to false in the interceptor so subsequent
 * playlist requests from the play button click follow the affiliate capture path ([HULU-CACHE]).
 * @param page - The Puppeteer page object.
 */
async function releaseHeldPlaylist(page: Page): Promise<void> {

  await evaluateWithAbort(page, (): void => {

    const release = (window as unknown as Record<string, unknown>)["__prismcastReleasePlaylist"];

    if(typeof release === "function") {

      (release as () => void)();
    }
  });
}

/**
 * Waits on Hulu's hub or guide, passing the "Who's Watching?" screen Hulu shows when the account has more than one profile, laid over the page or, from the home
 * hub, on a profiles page of its own. The screen blocks every control beneath it until a profile is chosen, and it arrives at no fixed moment, so the wait is
 * raced against the profile picker pass rather than preceded by a single probe. A pass that cannot answer the screen rejects with its ProfilePickerError.
 * @param page - The Puppeteer page object.
 * @param wait - The page wait for the element, handed the race's signal, which ends a wait the pass superseded.
 * @param options - The clock the pass's polls, its presses' settles and its load run on. See GuideRunOptions.
 */
async function waitPastHuluProfiles(page: Page, wait: (signal: AbortSignal) => Promise<void>, { clock = systemClock }: GuideRunOptions = {}): Promise<void> {

  // Hulu's screen is declared as an overlay, so the pass never loads a page back: over a hub or the guide the screen clears in place, and on the profiles page
  // the home hub routes to, Hulu itself returns to the hub once a profile is chosen. The URL only names the site whose declared screen the pass reads.
  await waitPastProfilePicker(page, { clock, navigate: async (url: string) => loadDocument(page, url, { ...HULU_DOCUMENT_LOAD, clock }), url: HULU_LIVE_URL, wait });
}

/**
 * Clicks a hub's Live link at the link's own coordinates, and fails when the hub laid out no link to click. The visible wait has just passed, so a link that
 * cannot be located is a layout race rather than a hub without a Live link. The failure is not a page wait's give-up, so the route's catch carries it back as it
 * stands instead of rewording it as a route that did not land.
 * @param page - The Puppeteer page object.
 * @param hub - The hub the route loaded, which the failure names.
 * @param options - The clock the click's settle runs on. See GuideRunOptions.
 */
async function clickLiveLink(page: Page, hub: HuluHub, { clock = systemClock }: GuideRunOptions = {}): Promise<void> {

  const clicked = await clickSelectorByCoordinate(page, HULU_LIVE_NAV_SELECTOR, { clock });

  if(!clicked) {

    throw new Error("Hulu's " + hub.name + " laid out no Live link to click.");
  }
}

/**
 * Options for enterHuluGuide().
 */
interface EnterHuluGuideOptions {

  // The route's ceiling and clock: the navigate step's remaining deadline on a tune, the reload's ceiling on a reload, and none on a walk.
  readonly budget?: DocumentLoadBudget;

  // The hub the route loads: the Live TV hub on a tune and the home hub on a guide read.
  readonly hub: HuluHub;
}

/**
 * The one way into the live guide, used by discovery and by every tune, and it enters the way a viewer does: load a hub, the Live TV hub on a tune and the home
 * hub on a guide read, then click the Live link in its header and wait for the application to route to the guide. The link routes inside the single-page
 * application rather than requesting the guide's URL, which Hulu's edge answers with an error. The document the route renders is the guide's own, so the
 * Channels tab wait and everything after it run on it unchanged.
 *
 * The route runs inside the budget it is handed, a pass over the "Who's Watching?" screen aside, whose polls hold ceilings of their own. The hub load takes the
 * budget, and each wait after it holds the navigation timeout as its ceiling and its stall window, or what is left of the budget's ceiling when that is less, so
 * a tune's route ends inside the navigate step's deadline and a reload's inside the reload's ceiling. A budget with no ceiling, a walk's or the monitor's
 * re-tune's, leaves each wait the navigation timeout. The waits end with the tune's stream as every wait on a stream's page does.
 *
 * Errors propagate. A hub that will not route is a failed navigation, and the callers' own retry and failure handling own what happens next.
 * @param page - The Puppeteer page object.
 * @param options - The hub to load and the route's budget. See EnterHuluGuideOptions.
 */
async function enterHuluGuide(page: Page, { budget = {}, hub }: EnterHuluGuideOptions): Promise<void> {

  /* The route runs its waits and its load on the budget's clock and measures what it has spent there too, so its windows and its waits share one timeline. What
   * it has spent is a difference of the clock's monotonic readings, so a step of the time of day moves none of its windows.
   */
  const { ceilingMs, clock = systemClock } = budget;
  const startedAt = clock.monotonic();

  await loadDocument(page, hub.url, { ...HULU_DOCUMENT_LOAD, ...budget });

  /* Each wait reads what is left of the budget as it starts, inside the closure the profile screen's pass runs again after it answers the screen, so a wait the
   * pass restarts holds only what the pass left. A wait with nothing left gives up at once as a wait whose ceiling ran out, the budget's whole ceiling, rather
   * than starting a wait it has no time for.
   */
  const waitOnRoute = async <T>(describe: string, ready: (slice: PageWaitSlice) => Promise<T>, signal?: AbortSignal): Promise<T> => {

    const windowMs = (ceilingMs === undefined) ? CONFIG.streaming.navigationTimeout :
      Math.min(CONFIG.streaming.navigationTimeout, Math.max(0, ceilingMs - (clock.monotonic() - startedAt)));

    if((ceilingMs !== undefined) && (windowMs === 0)) {

      throw new PageWaitError({ describe, elapsedMs: 0, kind: "ceiling", lastActivity: null, windowMs: ceilingMs });
    }

    return waitOnTunePage({ clock, describe, page, ready, signal, windowMs });
  };

  /* A give-up on any of the route's waits below is the route's own lapse, which states the give-up after its own sentence and carries it as the cause, because
   * the page wait's wording alone says nothing about the route. The lapse names no limit of its own, since the give-up it states names the window its wait
   * held. The lapse is a plain Error rather than a TimeLimitError, because a hub that will not route is the site's failure rather than a capture fault, and the
   * capture-fault classifier reads PrismCast's time limits by that type. A give-up the page wait reads as its ceiling would also end the navigate step at once,
   * while the route's lapse is retried like any other stall, so a hub whose Live link never shows is navigated again while the step's deadline lasts. A profile
   * screen the pass could not answer, and a link laid out nowhere to click, leave as raised.
   */
  try {

    // We wait for the link to become VISIBLE rather than merely present, for the same reason the Channels tab wait does: the header renders before it is
    // interactive, and clicking it early dispatches an event the application ignores. The wait passes the "Who's Watching?" screen, which can front the hub
    // exactly as it fronts the guide and would swallow the click. The click goes through the real pointer chain, so the page receives the pointer's arrival
    // (the move, the press, the release) and the user activation a trusted click grants. Hulu's live page reveals its guide chrome on pointer activity, and a
    // DOM click carries none of that: the route lands and the guide never renders (measured 2026-09-13). The helper hit-tests the point before it dispatches,
    // falling back to the in-page click only when another element covers the link. The link waits on the route's window, handed the pass race's signal.
    await waitPastHuluProfiles(page, async (signal: AbortSignal) => waitOnRoute("Hulu's Live link", untilSelector(page, HULU_LIVE_NAV_SELECTOR, { visible: true }),
      signal), { clock });

    /* The route is awaited on the navigation signal the application's own history push raises: Chrome reports the main frame's new URL over the protocol and
     * Puppeteer raises its frame-navigated event on it, so the wait needs nothing from inside the page - a condition polled from within the document is never
     * evaluated in a document Chrome is not painting, and neither a discovery tab nor a tune's tab is always one it is (measured 2026-09-13). The frame wait
     * rather than the navigation wait, because the navigation wait also requires the frame's lifecycle events and Hulu's documents never fire the load event,
     * while one of the hub's child frames never reports DOMContentLoaded either. The frame wait runs on the route's window and is armed before the click so a
     * route that lands first is never missed.
     */
    await Promise.all([
      waitOnRoute("Hulu's route to the live guide", async ({ signal }): Promise<Frame> => page.waitForFrame((frame) => (frame === page.mainFrame()) &&
        (new URL(frame.url()).pathname === HULU_LIVE_PATH), { signal, timeout: 0 })),
      clickLiveLink(page, hub, { clock })
    ]);
  } catch(error) {

    if(isPageWaitError(error)) {

      throw new Error("Hulu's " + hub.name + " did not route to the live guide: " + formatError(error) + ".", { cause: error });
    }

    throw error;
  }
}

/**
 * Options for openChannelList().
 */
interface ChannelListOptions {

  // The clock the tab's wait, the profile screen's pass and the click run on, and the click's moment is read from. Defaults to the system clock; a tune and a
  // walk hand the clock their entry was handed.
  readonly clock?: Clock;

  // The selector of the tab that reveals the channel list.
  readonly tabSelector: string;
}

/**
 * Opens the guide's channel list: waits for the tab to become visible, clicks it, and waits in the page for the tab to read selected. The wait is for VISIBLE
 * rather than present because the guide overlay may exist in the DOM while still hidden during page initialization or animation, and clicking a hidden tab
 * dispatches a DOM event with no visual effect - the guide remains hidden and the virtualizer never populates rows. The wait passes the "Who's Watching?"
 * screen, which blocks the tab and the rows beneath it. The click is dispatched as a real pointer chain at the tab's own coordinates, which is what React's
 * handlers on Hulu's application answer to, and the click helper hit-tests the point first, so a spinner or an overlay covering the tab is reached by the
 * in-page click instead. The tab waits through the shared guide wait: on a tune for the video timeout, ending with the tune's stream, and on a walk while the
 * guide makes progress, up to the walk's budget.
 *
 * A click that landed answers the moment it resolved, which the rows wait counts its first click again from, once the tab reads selected or
 * GUIDE_TAB_SELECT_BOUND_MS has passed; a click that answered false waits for nothing and answers null. A selection read that fails is let go, leaving the rows
 * wait to decide, so only a rejection of the visible wait or the click leaves this function, and each caller decides what that rejection means for its own
 * path, a ProfilePickerError ending each caller's path at once.
 * @param page - The Puppeteer page object, on the live guide.
 * @param options - The tab that reveals the channel list and the clock the waits and the click run on. See ChannelListOptions.
 * @returns When the click resolved, as the clock's monotonic reading, or null when the click answered false.
 */
async function openChannelList(page: Page, { clock = systemClock, tabSelector }: ChannelListOptions): Promise<Nullable<number>> {

  await waitPastHuluProfiles(page, async (signal: AbortSignal) => waitOnGuide({ clock, describe: "Hulu's channel list tab", page,
    ready: untilSelector(page, tabSelector, { visible: true }), signal }), { clock });

  if(!await clickSelectorByCoordinate(page, tabSelector, { clock })) {

    return null;
  }

  const clickedAt = clock.monotonic();

  /* The tab's selection is the tab switch's own signal: the panel it closed is gone by the time the tab reads selected, so the rows wait that follows never
   * answers on the closed panel's rows. A tab already selected answers at once; otherwise an observer over the document answers on the change that selects it,
   * watching for added nodes as well as the attribute because the application can render the tab anew rather than rewrite it, and the bound answers for a tab
   * that never reads selected. The observer and the timer are released before the wait answers, so nothing the wait armed outlives it.
   */
  await evaluateWithAbort(page, async (selector: string, boundMs: number): Promise<void> => {

    const selected = (): boolean => document.querySelector(selector)?.getAttribute("aria-selected") === "true";

    if(selected()) {

      return;
    }

    const { promise, resolve } = Promise.withResolvers<undefined>();

    const settle = (): void => {

      observer.disconnect();
      clearTimeout(timer);
      resolve(undefined);
    };

    const observer = new MutationObserver(() => {

      if(selected()) {

        settle();
      }
    });

    const timer = setTimeout(settle, boundMs);

    observer.observe(document.body, { attributeFilter: ["aria-selected"], attributes: true, childList: true, subtree: true });

    await promise;
  }, [ tabSelector, GUIDE_TAB_SELECT_BOUND_MS ]).catch((): void => { /* A read that fails leaves the rows wait to decide. */ });

  return clickedAt;
}

/**
 * Reads whether the panel a tab controls holds no guide row: the tab's aria-controls names a panel in the document and no row renders inside it. A tab that
 * names no panel, or a panel not yet in the document, answers false.
 * @param page - The Puppeteer page object, on the live guide.
 * @param tabSelector - The tab whose panel is read.
 * @returns True when the tab's panel stands empty.
 */
async function readTabPanelEmpty(page: Page, tabSelector: string): Promise<boolean> {

  return evaluateWithAbort(page, (selector: string, rowSelector: string): boolean => {

    const panelId = document.querySelector(selector)?.getAttribute("aria-controls");
    const panel = panelId ? document.getElementById(panelId) : null;

    return (panel !== null) && (panel.querySelector(rowSelector) === null);
  }, [ tabSelector, GUIDE_ROW_SELECTOR ]);
}

/**
 * Options for waitForGuideRows().
 */
interface GuideRowsWaitOptions {

  // When the tab's opening click resolved, as the clock's monotonic reading, which the first click again counts its second from. Defaults to the wait's start,
  // for a caller whose click landed nowhere or that made none.
  readonly clickedAt?: number;

  // The clock the wait, its reads' cadence and the clicks again run on, and each click's moment is read from. Defaults to the system clock; a tune and a walk
  // hand the clock their entry was handed.
  readonly clock?: Clock;

  // The tab to click again while its panel holds no guide row, or undefined when the caller opened no tab.
  readonly tabSelector?: string;

  // Whether the wait also answers once the interceptor resolves the tune, which a tune asks for and a walk, which tunes nothing, does not. Defaults to false.
  readonly untilTuned?: boolean;
}

/**
 * Waits for the guide's channel rows to become visible, answering whether they did. The wait is one shared guide wait on its path's windows: the video timeout
 * on a tune, ending with the tune's stream, and on a walk while the guide makes progress, up to the walk's budget.
 *
 * A first click of the channel list's tab can select the tab and leave its panel empty: the panel draws the opening listing's few channels and never the rest,
 * and a click on the selected tab draws the full listing (measured 2026-10-31). So, given the tab, the wait's readiness also runs a loop on the resolution
 * read's cadence that clicks the tab again GUIDE_TAB_RECLICK_MS after the last click while the panel the tab controls holds no row. The loop counts the
 * opening click's second from the moment its caller hands it, the moment that click resolved, or from the wait's start when it is handed none, and answers
 * nothing: it ends with the slice it runs in, and a click of its own still settling then is dropped before it is sent. A panel read or a click that fails
 * counts as a panel the loop leaves alone, so the rows wait decides.
 *
 * A tune asks for the interceptor's resolution as well, because the details response the guide's data request draws can identify the channel before the rows
 * render, and a tune it resolved has no rows left to wait for (measured 2026-10-31). The readiness then races the rows against a read of the resolution on its
 * own cadence, and a read that fails counts as unresolved, so a destroyed context or a read past its bound leaves the rows wait waiting rather than ending it
 * as rows that never rendered.
 * @param page - The Puppeteer page object, on the live guide.
 * @param options - The tab to click again, when its opening click resolved, whether the interceptor's resolution also answers the wait, and the clock. See
 *   GuideRowsWaitOptions.
 * @returns True when the rows rendered or, on a wait that asked for it, the interceptor resolved the tune.
 */
async function waitForGuideRows(page: Page, options: GuideRowsWaitOptions = {}): Promise<boolean> {

  const { clickedAt, clock = systemClock, tabSelector, untilTuned = false } = options;
  const racers: ((slice: PageWaitSlice) => Promise<unknown>)[] = [untilSelector(page, GUIDE_ROW_SELECTOR, { visible: true })];

  if(untilTuned) {

    racers.push(untilRead({ cadenceMs: RESOLUTION_CADENCE_MS, clock, read: async (): Promise<boolean> => readDirectTuneResolved(page).catch((): boolean => false),
      until: (resolved: boolean): boolean => resolved }));
  }

  if(tabSelector) {

    // A caller handing no click counts the first click again from the wait's start. Each moment is the clock's monotonic reading, so the second a click stands is
    // a difference of those readings, and a step of the time of day neither hastens a click again nor holds one off.
    let lastClickAt = clickedAt ?? clock.monotonic();

    // The click is skipped once the slice has ended, because the panel read is a round trip during which the rows can render and the wait answer, and a click
    // started after the wait answered would land on a guide the tune has moved on to read. For the same reason the click carries the slice's signal, so a click
    // still in its settle when the rows show and the wait answers is dropped rather than sent.
    racers.push(async (slice: PageWaitSlice): Promise<unknown> => untilRead({ cadenceMs: RESOLUTION_CADENCE_MS, clock, read: async (): Promise<boolean> => {

      if(((clock.monotonic() - lastClickAt) >= GUIDE_TAB_RECLICK_MS) && await readTabPanelEmpty(page, tabSelector).catch((): boolean => false) &&
        !slice.signal.aborted) {

        LOG.debug("tuning:hulu", "Hulu's %s panel showed no guide rows a second after its click, so the tab is clicked again.", tabSelector);

        await clickSelectorByCoordinate(page, tabSelector, { clock, signal: slice.signal }).catch((): boolean => false);

        lastClickAt = clock.monotonic();
      }

      return false;
    }, until: (): boolean => false })(slice));
  }

  try {

    await waitOnGuide({ clock, describe: "Hulu's guide rows", page,
      ready: async (slice: PageWaitSlice): Promise<unknown> => Promise.race(racers.map((racer) => racer(slice))) });

    return true;
  } catch {

    return false;
  }
}

/**
 * Guide grid strategy: finds a channel in a virtualized, alphabetically sorted channel grid by scrolling the page to the target row using binary search, then
 * clicking the on-now program cell to open the playback overlay. This strategy works for sites like Hulu Live TV where the channel guide is rendered as a
 * virtualized list - only ~13 of ~124 rows exist in the DOM at any time, positioned absolutely within a tall spacer div. The virtualizer renders rows based on
 * the page scroll position (`document.documentElement.scrollTop`), so we scroll to bring the target channel into the DOM, then interact with it directly.
 *
 * Four mechanisms handle different channel types:
 * 1. Binary search with passive row number caching - primary mechanism for most channels, a cache hit scrolling once to the row it remembers
 * 2. Position-based inference - handles local affiliates when searching by network name (e.g., "ABC" finds the local call sign at the right sort position)
 * 3. Linear scan fallback - safety net for raw call sign searches or any channel the binary search cannot find
 * 4. Fast-path direct tune (tryFastPathTune) - an interceptor that resolved the tune itself while the rows wait ran ends the tune before any search, and once
 *    the channel is located a direct tune is attempted via unified cache injection or interceptor self-resolution; a successful outcome returns success without
 *    reaching the on-now-cell click or play-button steps
 *
 * The selection process:
 * 1. If listSelector is provided, click the tab/button to reveal the channel list (e.g., a "Channels" tab), passing any "Who's Watching?" screen over the guide
 * 2. Wait for the channel grid rows to render in the DOM or for the interceptor to resolve the tune itself, and return success at once when it did
 * 3. Check the unified cache for a row number direct-scroll shortcut, a row found there going straight on to step 6
 * 4. Binary search: scroll to the midpoint row, read rendered channels (caching row numbers), check for exact match or infer local affiliate
 * 5. If binary search fails, linear scan from top to bottom as a universal fallback
 * 6. Attempt a fast-path direct tune via tryFastPathTune again, with the cache entry the guide's data and any search have filled, asking until it tunes or
 *    IDENTIFY_BOUND_MS passes; on success, return immediately, skipping steps 7 and 8, and otherwise release the held playlist, which the shortcut's row and
 *    the search's alike meet before the click
 * 7. Click the on-now program cell (`.LiveGuideProgram--first`) in the target channel's row to open the playback overlay
 * 8. If playSelector is provided, wait for and click the play button to start live playback
 * @param page - The Puppeteer page object.
 * @param profile - The resolved site profile with a non-null channelSelector (channel name) and channelSelection config.
 * @param options - The clock every wait, poll, pause and click of the selection runs on. See GuideRunOptions.
 * @returns Result object with success status and optional failure reason.
 */
async function guideGridStrategy(page: Page, profile: ChannelSelectionProfile, { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

  const { channelSelection, channelSelector: channelName } = profile;
  const { listSelector, playSelector } = channelSelection;

  // Ensure the guide is open and on the correct tab. A tab that cannot be opened is warned about rather than fatal to the tune, because the row wait below still
  // decides whether the guide rendered, clicking the tab again while its panel holds no rows, a second after the tab's click where one landed. A profile screen
  // the pass could not answer is the exception: the rows beneath it never render, so the tune ends on the pass's own error.
  let clickedAt: Nullable<number> = null;

  if(listSelector) {

    try {

      clickedAt = await openChannelList(page, { clock, tabSelector: listSelector });
    } catch(error) {

      if(error instanceof ProfilePickerError) {

        throw error;
      }

      LOG.warn("Could not click channel list selector %s: %s.", listSelector, formatError(error));
    }
  }

  if(!await waitForGuideRows(page, { clickedAt: clickedAt ?? undefined, clock, tabSelector: listSelector, untilTuned: true })) {

    return { guideUnavailable: true, reason: "Channel grid rows did not render.", success: false };
  }

  // The rows wait also answers when the interceptor resolved the tune, so the resolution is read once here with no cache entry to inject: a resolved tune is
  // done, and an unresolved one searches the guide as the rows wait left it.
  if(await tryFastPathTune(page, null, channelName)) {

    return { success: true };
  }

  // Normalize the channel name for matching against data-testid suffixes.
  const normalizedName = normalizeChannelName(channelName);

  /* Every row the tune finds, through the cached-row shortcut or the search, ends here, so a found row meets the fast path and the playlist release alike. Fast
   * path: attempt a direct tune via unified cache injection or interceptor self-resolution detection. The Channels tab click (before the search) triggers full
   * Details+Listing API responses. For non-affiliates, the in-page interceptor self-resolves from those responses (capturing UUID+EAB and swapping the playlist
   * autonomously). For channels where the interceptor cannot self-resolve, the unified cache provides UUID+EAB for injection. Either path avoids the on-now
   * cell click. A row is usually found before those responses arrive, so the fast path is asked again at the resolution cadence until it tunes or
   * IDENTIFY_BOUND_MS passes...giving up at the first miss would release the page's request for the channel it opened on and leave the tune to the clicks
   * alone. Each miss returns without side effects, so asking again costs a read. Note: for affiliates, the inference block below may have already called
   * tryFastPathTune with the same entry - that call is redundant here but harmless (~10ms), and avoiding it with a flag would create a fragile coupling to the
   * inference block.
   */
  const tuneFoundRow = async (rowName: string): Promise<ChannelSelectorResult> => {

    const streamSignal = getStreamSignal();
    const identified = await pollUntil({ cadenceMs: RESOLUTION_CADENCE_MS, ceilingMs: IDENTIFY_BOUND_MS, clock,
      read: async (): Promise<boolean> => tryFastPathTune(page, findHuluChannelEntry(normalizedName), channelName), signal: streamSignal,
      until: (tuned: boolean): boolean => tuned });

    // A wait the tune's stream ended leaves on the stream's reason, so no release and no click follow a stopped stream.
    streamSignal?.throwIfAborted();

    if(identified.status === "satisfied") {

      return { success: true };
    }

    // Release the held playlist before falling through to the click path, for a channel the guide's data never identified. Neither tryFastPathTune nor the
    // inference block calls releaseHeldPlaylist - they either inject successfully (resolving the held playlist directly) or return false without side effects.
    // The release is a no-op if the hold was already resolved.
    await releaseHeldPlaylist(page);

    // Click the on-now program cell and wait for the play button, with click retries to handle React hydration timing.
    return clickOnNowCellAndPlay(page, rowName, playSelector, channelName, { clock });
  };

  const gridMeta = await readGridMeta(page);

  if(!gridMeta) {

    return { guideUnavailable: true, reason: "Could not locate channel grid spacer element.", success: false };
  }

  const { gridDocTop, rowHeight, totalRows } = gridMeta;

  // The name of the channel to click. This starts as the normalized target name but may be replaced by a local affiliate call sign via position inference.
  let clickTarget = normalizedName;

  // Check the unified cache for a row number direct-scroll shortcut. If we've seen this channel before, we can skip binary search entirely and scroll directly
  // to it. Uses fuzzy lookup to handle channelSelector/API name formatting mismatches.
  const cachedEntry = findHuluChannelEntry(normalizedName);

  if(cachedEntry?.rowNumber !== undefined) {

    LOG.debug("tuning:hulu", "Guide cache hit for %s at row %s.", channelName, cachedEntry.rowNumber);

    await scrollToGuideRow(page, gridDocTop, rowHeight, cachedEntry.rowNumber, cachedEntry.rowNumber);

    // Read rendered channels to update the cache and confirm the channel is present.
    const rendered = await readRenderedChannels(page, huluCache.map);

    if(rendered) {

      /* The entry this shortcut trusted may be filed under a key that is not the name its row renders under - an affiliate's network-name alias, or a key the
       * fuzzy lookup resolved through - so entry identity is what recognizes the row the scroll landed on. The exact-name pass runs first and the identity pass
       * only picks up what it leaves, so a row rendering under the requested name always wins over one that merely shares its entry.
       */
      const match = rendered.find((ch) => ch.name === normalizedName) ?? rendered.find((ch) => huluCache.map.get(ch.name) === cachedEntry);

      if(match) {

        return await tuneFoundRow(match.name);
      }
    }

    // Cache hit but channel not found at expected position. The guide may have changed. Clear the row number and fall through to binary search.
    LOG.debug("tuning:hulu", "Guide cache miss for %s. Falling back to binary search.", channelName);

    cachedEntry.rowNumber = undefined;
  }

  // The ~13-row render window covers a large fraction of whatever range is left after each step, so the search converges in ~3-4 iterations; ten is a bound on
  // pathological virtualizer behavior rather than the normal exit.
  const maxIterations = 10;

  const outcome = await searchVirtualizedGrid<RenderedChannel, string, ChannelSelectorResult>({

    // Call sign channels (W*/K* local affiliates) are excluded from the direction comparison because they sort by hidden network name, not by their displayed
    // call sign - using them for localeCompare would send the search the wrong way.
    isDirectionAnchor: (ch): boolean => !CALL_SIGN_PATTERN.test(ch.name),
    maxIterations,
    nameOf: (ch): string => ch.name,
    onInRangeMiss: async (rendered): Promise<Nullable<{ found?: string; resolved?: ChannelSelectorResult }>> => {

      // The target is alphabetically between the first and last rendered channels but was not found by exact data-testid match. This is the "missing" case - the
      // channel may be a local affiliate whose call sign doesn't match the network name we're searching for. Try position-based inference.
      const inferred = inferLocalAffiliate(rendered, normalizedName);

      if(!inferred) {

        return null;
      }

      LOG.debug("tuning:hulu", "Inferred local affiliate %s for network name %s.", inferred, channelName);

      // Cross-reference the unified cache so the network name resolves to a warm-cache direct tune on subsequent requests. The details API returns the local
      // call sign as channel_info.name, so the cache is keyed by call sign. The user's channelSelector uses the network name (e.g., "ABC"). Without this
      // cross-reference, local affiliates would always fall through to cold-cache guide grid tunes because the names never match.
      const inferredEntry = huluCache.map.get(inferred);

      if(inferredEntry) {

        huluCache.map.set(normalizedName, inferredEntry);

        LOG.debug("tuning:hulu", "Cross-referenced cache: %s -> %s (from inferred affiliate %s).", channelName, inferredEntry.uuid ?? "no-uuid", inferred);

        const fastPathSuccess = await tryFastPathTune(page, inferredEntry, channelName);

        if(fastPathSuccess) {

          return { resolved: { success: true } };
        }
      }

      return { found: inferred };
    },
    probe: async (rowIndex): Promise<GridProbeResult<RenderedChannel, string>> => {

      await scrollToGuideRow(page, gridDocTop, rowHeight, rowIndex, rowIndex);

      // Read all rendered channels, populating the unified cache with row numbers as a side effect.
      const rendered = await readRenderedChannels(page, huluCache.map);

      // The rows go back in DOM order untouched, because DOM order is this guide's visual order: Hulu files most local affiliates under their hidden network
      // name, so sorting by the displayed name would scramble the very positions the affiliate inference reads.
      return { found: rendered?.find((ch) => ch.name === normalizedName)?.name ?? null, rows: rendered };
    },
    targetName: normalizedName,
    totalRows
  });

  // The inference hook tuned the channel itself through the fast path, which leaves the post-search fast-path retry, the playlist release, and the click path
  // with nothing left to do.
  if(outcome.kind === "resolved") {

    return outcome.result;
  }

  let found = false;

  if(outcome.kind === "found") {

    // The name to click: the target's own on an exact match, the local affiliate's call sign where position inference identified one.
    clickTarget = outcome.found;
    found = true;
  }

  // If binary search did not find the channel (and position inference didn't identify a local affiliate), fall back to a linear scan through all channels. This
  // handles edge cases like raw call sign searches where localeCompare gives the wrong direction, or channels like "Cascade PBS" that sort by hidden network
  // name but don't match the W/K call sign pattern.
  if(!found) {

    LOG.debug("tuning:hulu", "Binary search did not find %s. Starting linear scan fallback.", channelName);

    for(let row = 0; row < totalRows; row += GUIDE_SCAN_STEP) {

      // eslint-disable-next-line no-await-in-loop
      await scrollToGuideRow(page, gridDocTop, rowHeight, row, Math.min(row + GUIDE_SCAN_STEP - 1, totalRows - 1));

      // eslint-disable-next-line no-await-in-loop
      const rendered = await readRenderedChannels(page, huluCache.map);

      if(!rendered) {

        continue;
      }

      const match = rendered.find((ch) => ch.name === normalizedName);

      if(match) {

        found = true;

        break;
      }
    }
  }

  if(!found) {

    // Log available channels from the unified cache to help users identify the correct channelSelector value. The cache accumulates all channel names
    // encountered during binary search and linear scan, so it contains most or all channels even though the virtualized grid only renders ~13 at a time.
    const availableChannels = Array.from(huluCache.map.keys()).toSorted();

    if(availableChannels.length > 0) {

      logAvailableChannels({

        availableChannels,
        channelName,
        guideUrl: HULU_LIVE_URL,
        presetSuffix: "-hulu",
        providerName: "Hulu"
      });
    }

    return { reason: "Could not find channel " + channelName + " in guide grid.", success: false };
  }

  return await tuneFoundRow(clickTarget);
}

/**
 * Builds the listeners that capture channel data from Hulu's guide APIs into the map they are built for. As the live page loads, Hulu fetches program details from
 * guide.hulu.com/guide/details in batches and program schedules from guide.hulu.com/guide/listing. The response listener reads both: listing data goes into the
 * staging map (UUID -> programs), which is session state shared by every read, and is propagated to the entries the target already holds, then details data
 * triggers populateHuluChannelCache, which joins name -> UUID with staged programs. A guide read's response listener leaves details responses unread, because
 * the guide read's own details read after its scan files every channel's identifier, and reading a response's body here pulls it across from the browser a
 * second time. The console listener bridges in-page console signals (HULU-DIAG, HULU-CACHE, HULU-FAIL) to the Node.js LOG, filing a [HULU-CACHE] alias in the
 * target.
 * @param target - The map the channel data is filed in: the live cache's for a tune's listeners, the walk's draft's for a discovery walk's.
 * @param reader - What the listeners serve: a tune, or a guide read.
 * @returns The console and response listeners.
 */
function createHuluListeners(target: Map<string, HuluChannelEntry>, reader: HuluInterceptorMode["kind"]): Required<GuideReadListeners> {

  // Bridge in-page console.log("[HULU-DIAG]", ...) messages from the evaluateOnNewDocument interceptor to our LOG system. This is the only way to get
  // diagnostic output from code running in the browser context back to the Node.js process.
  const onConsole = (msg: ConsoleMessage): void => {

    const text = msg.text();

    if(text.startsWith("[HULU-DIAG]")) {

      LOG.debug("tuning:hulu", text);
    }

    // Affiliate UUID capture: the in-page interceptor emits "[HULU-CACHE] targetName=channelUuid" when it observes a playlist passthrough for an affiliate guide
    // grid tune. Find the existing entry by UUID and create an alias under the channelSelector key so subsequent tunes resolve via warm direct tuning.
    if(text.startsWith("[HULU-CACHE] ")) {

      const payload = text.slice("[HULU-CACHE] ".length);
      const eqIdx = payload.indexOf("=");

      if(eqIdx > 0) {

        const name = payload.slice(0, eqIdx);
        const channelUuid = payload.slice(eqIdx + 1);

        // Find the existing entry by UUID to create an alias (shared object reference). If no entry exists yet, create a new one with programs from staging.
        let existingEntry: Nullable<HuluChannelEntry> = null;

        for(const e of target.values()) {

          if(e.uuid === channelUuid) {

            existingEntry = e;

            break;
          }
        }

        if(existingEntry) {

          target.set(name, existingEntry);
        } else {

          target.set(name, { displayName: name, programs: huluListingStaging.get(channelUuid), uuid: channelUuid });
        }

        LOG.debug("tuning:hulu", "Cached affiliate UUID from playlist: %s -> %s. Channel cache size: %s.", name, channelUuid, target.size);
      }
    }

    // Direct tune failure: the interceptor's hold period expired without resolving UUID+EAB for the target channel. The 503 response prevents Hulu from playing
    // the wrong channel. The guide grid binary search runs as the fallback. Since all cold tunes go through the guide grid (triggering full API expansion), this
    // path should rarely be reached - it provides defense-in-depth against silent false positives.
    if(text.startsWith("[HULU-FAIL]")) {

      LOG.warn(text);
    }
  };

  const onResponse = (response: HTTPResponse): void => {

    const url = response.url();

    if(response.status() !== 200) {

      return;
    }

    // Details API: populate the target by joining name -> UUID from this response with programs from the listing staging map. A guide read leaves the
    // response unread, since its details read files every channel's identifier.
    if(url.includes("guide.hulu.com/guide/details")) {

      if(reader === "guideRead") {

        return;
      }

      void response.json().then((data: HuluDetailsResponse) => {

        if(!Array.isArray(data.items)) {

          return;
        }

        populateHuluChannelCache(data.items, target);
      }).catch(() => {

        // CORS preflight responses (OPTIONS) return empty bodies that fail JSON parsing. This is expected and harmless.
      });

      return;
    }

    // Listing API: capture program schedules (EABs with airing times) into the staging map, then propagate fresh programs to the target's existing entries. The
    // app fires listing requests on every page load covering all ~130 channels with ~8 hours of programs.
    if(url.includes("guide.hulu.com/guide/listing")) {

      void response.json().then((data: HuluListingResponse) => {

        if(!Array.isArray(data.channels)) {

          return;
        }

        let programCount = 0;

        for(const channel of data.channels) {

          if(channel.id && Array.isArray(channel.programs) && (channel.programs.length > 0)) {

            huluListingStaging.set(channel.id, channel.programs);
            programCount += channel.programs.length;
          }
        }

        // Propagate fresh programs to the target's existing entries. Aliases share object references, so updating one entry automatically propagates to all
        // aliases for the same channel.
        for(const entry of target.values()) {

          if(entry.uuid) {

            const freshPrograms = huluListingStaging.get(entry.uuid);

            if(freshPrograms) {

              entry.programs = freshPrograms;
            }
          }
        }

        LOG.debug("tuning:hulu", "Listing API: %s channels, %s programs. Staging size: %s.", data.channels.length, programCount, huluListingStaging.size);
      }).catch(() => {

        // CORS preflight responses (OPTIONS) return empty bodies that fail JSON parsing. This is expected and harmless.
      });
    }
  };

  return { console: onConsole, response: onResponse };
}

/**
 * Sets up a tune's listeners on the page, filing Hulu's guide API data in the live cache. Uses a WeakSet to prevent duplicate listener registration, since a
 * recovery re-tune resolves a direct URL on the page again.
 * @param page - The Puppeteer page object.
 */
function setupDetailsResponseInterception(page: Page): void {

  if(huluPagesWithListeners.has(page)) {

    return;
  }

  huluPagesWithListeners.add(page);

  const listeners = createHuluListeners(huluCache.map, "tune");

  page.on("console", listeners.console);
  page.on("response", listeners.response);
}

// What the fetch interceptor is installed for. A tune names its channel and the tokens the live cache holds for it, which the interceptor swaps into the page's
// live playlist request, holding that request until it can. A guide read tunes nothing, so its interceptor leaves every playlist request to the page and does
// everything else a tune's does.
type HuluInterceptorMode = { readonly kind: "guideRead" } |
  { readonly eab: Nullable<string>; readonly kind: "tune"; readonly targetName: string; readonly uuid: Nullable<string> };

/**
 * Installs the in-page fetch interceptor on a page ahead of its next document, for a tune or for a guide read, and answers whether it went in. Every interceptor
 * widens the guide's listing requests with every channel identifier the live cache holds and its details requests with every current EAB, so one page load
 * reads the whole lineup's data, and exposes the read of every on-air channel's details that a guide read makes after its scan. A tune's interceptor also holds
 * the page's live playlist request for the target channel, and a guide read's leaves the page's playlist requests alone, because a guide read tunes nothing.
 * An install that fails is logged and answers false.
 * @param page - The Puppeteer page the interceptor is installed on, before the navigation it serves.
 * @param mode - What the interceptor is installed for: a tune, with its channel and the tokens known for it, or a guide read. See HuluInterceptorMode.
 * @returns True when the interceptor was installed.
 */
async function installHuluInterceptor(page: Page, mode: HuluInterceptorMode): Promise<boolean> {

  // A guide read has no channel to match and no tokens to swap in, which the page function reads as a target it never finds.
  const target = (mode.kind === "tune") ? mode : { eab: null, targetName: "", uuid: null };

  // Collect all unique UUIDs and current EABs from the unified cache for API request expansion. On warm tunes, this keeps EAB schedules fresh for all known
  // channels. On cold tunes after the first, and on guide reads once the cache holds channels, this expands requests beyond the mini-guide's ~10 channels. Empty
  // on the very first cold tune.
  const seenEntries = new Set<HuluChannelEntry>();
  const allCachedUuids: string[] = [];
  const allCurrentEabs: string[] = [];

  for(const entry of huluCache.map.values()) {

    if(!entry.uuid || seenEntries.has(entry)) {

      continue;
    }

    seenEntries.add(entry);
    allCachedUuids.push(entry.uuid);

    if(entry.programs) {

      const currentEab = findCurrentEabFromPrograms(entry.programs, systemClock.now());

      if(currentEab) {

        allCurrentEabs.push(currentEab);
      }
    }
  }

  /* Install the fetch interceptor before navigation on warm and cold tunes alike and on guide reads. On warm tunes, it swaps channel_id and content_eab_id in
   * playlist requests immediately. On cold tunes, the guide grid's Channels tab click triggers full API expansion, and the interceptor holds the playlist
   * request until both UUID and EAB are captured from those responses. On every install, it captures listing API responses to build an in-page EAB map and
   * expands subsequent details API requests, populating the UUID cache to ~123 channels on a single page load. The script runs via evaluateOnNewDocument - it
   * executes before any page JavaScript, patching window.fetch so Hulu's module-scoped fetch reference captures the interceptor. The page sends its diagnostic
   * lines to Node only when the tuning:hulu debug category is on at install, so with it off the page's console carries only the signals tuning acts on.
   *
   * The install goes through installOrReplaceOnNewDocument. Every tune resolves a direct URL first, so resolveHuluDirectUrl runs again on the same page when the
   * monitor re-tunes it for recovery - and the UUID/EAB cache that drives this script's arguments can warm from empty (cold first tune) to
   * populated (warm re-tune) in between. The script bakes those tokens in as evaluateOnNewDocument arguments, so re-installing each time is required to carry the
   * CURRENT tokens; installOrReplaceOnNewDocument removes the prior script before adding the fresh one, keeping exactly one live interceptor with up-to-date
   * arguments rather than an accumulating stack of competing window.fetch patches frozen at their respective install-time values. (Gating with installOncePerPage
   * instead would freeze the cold first-tune's empty tokens and stall the warm recovery re-tune - the page would hold the playlist on a fast-path that the stale
   * cold-mode script cannot complete, time out, and fall back to a full guide re-tune.) A guide read's retry walks the page its first walk used, and its install
   * replaces that walk's the same way.
   */
  try {

    /* An install that lands after its bound gave up was never recorded for the next replace to remove, so its script is removed as it arrives, by the identifier
     * it carries. Removing on landing rather than recording means a newer install's recorded script is never the one removed.
     */
    const removeLateInterceptor = async (late: NewDocumentScriptEvaluation | undefined): Promise<void> => {

      if(late) {

        await page.removeScriptToEvaluateOnNewDocument(late.identifier);
      }
    };

    await installOrReplaceOnNewDocument(page, "fetch-interceptor", async () => await withDisposingBound(() => page.evaluateOnNewDocument((
      initialUuid: string, initialEab: string, cachedUuids: string[], cachedEabs: string[],
      targetName: string, diagnostics: boolean, mode: HuluInterceptorMode["kind"]
    ): void => {

      // evaluateOnNewDocument reaches the frames Puppeteer knows at attach as well as the main frame, ad iframes among them, and a cross-site frame attached later can
      // miss it. We only want to intercept fetches in the main frame - iframes don't make Hulu API calls. The try/catch handles cross-origin iframes where accessing
      // window.top throws a SecurityError.
      try {

        if(window.self !== window.top) {

          return;
        }
      } catch {

        return;
      }

      /* Save original fetch before any page script runs. Using bind(window) ensures correct this-context when called outside window's property access chain,
       * since Hulu's modules capture window.fetch in closures and invoke it as a plain function call.
       */
      const originalFetch = window.fetch.bind(window);

      // Mutable copies of the warm-cache values. On warm cache, these are set at install time. On cold cache, they start empty and are populated by
      // captureDetailsData (uuid) and captureListingData (eab) as API responses arrive during page load.
      let uuid = initialUuid;
      let eab = initialEab;

      // Whether a tune's playlist request is held. It starts held: on warm cache the interceptor swaps immediately, and on cold cache (including affiliates)
      // the guide grid strategy either injects UUID+EAB via the fast path (resolving the held playlist) or sets this to false via __prismcastReleasePlaylist
      // before falling through to the click path, reverting to the click-based flow where the playlist should pass through immediately and capture the
      // affiliate UUID via [HULU-CACHE]. A guide read's interceptor never reaches the playlist branch that reads it.
      let holdActive = true;

      // The channel the page opened on: the channel_id of the first live playlist request the page makes, whenever it arrives. The page asks for that channel on
      // its own as it loads, and asks more than once, so a request carrying this id after the hold is released is still the page's own, and only a request
      // carrying another id is the one the guide grid's play button click drew.
      let openingChannelId: Nullable<string> = null;

      // The channel_id of the last live playlist request sent on to Hulu, as it was sent: the target's after a swap, and the request's own on a pass-through.
      let sentChannelId: Nullable<string> = null;

      // Sends a diagnostic line to Node, which logs it under the tuning:hulu debug category. A page installed with that category off sends none, because every
      // console message crosses to Node whether or not it is logged.
      function logDiagnostic(message: string): void {

        if(diagnostics) {

          // eslint-disable-next-line no-console
          console.log("[HULU-DIAG] " + message);
        }
      }

      // The install line announces a tune's interceptor and its tokens. A guide read tunes nothing, so its install logs nothing.
      if(mode === "tune") {

        logDiagnostic("Fetch interceptor installed (" + ((uuid && eab) ? "warm" : "cold") + ")." + (uuid ? " uuid=" + uuid + " eab=" + (eab || "pending") : ""));
      }

      // Promise that resolves when both UUID and EAB are available for the playlist swap. On warm cache, resolves immediately (both injected at install time).
      // On cold cache, resolves when the in-page listing and details API response parsers have captured both values. The playlist handler awaits this Promise
      // to hold the request until the target channel's data is ready. We use Promise.withResolvers() (Chrome 119+) for the deferred case so the resolver can be
      // invoked later by the in-page API parsers as they capture UUID and EAB, matching the resolver-extraction pattern of inPageTimeout below.
      let directTuneResolve: Nullable<() => void> = null;
      let directTunePromise: Promise<void>;

      if(uuid && eab) {

        directTunePromise = Promise.resolve();
      } else {

        // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
        const deferred = Promise.withResolvers<void>();

        directTunePromise = deferred.promise;
        directTuneResolve = deferred.resolve;
      }

      // Tracks whether the direct tune has been successfully resolved (UUID+EAB available and playlist swap in progress). Set by tryResolveDirectTune when both
      // values are captured from API responses or injected externally. Warm cache starts resolved. Used by __prismcastIsDirectTuneResolved to let the guide grid
      // strategy detect that the interceptor already handled the tune autonomously, avoiding a redundant on-now cell click.
      let directTuneResolved = Boolean(uuid && eab);

      // Checks whether both UUID and EAB are now known and resolves directTunePromise if so. Called after each successful capture from listing or details API
      // responses. Order-independent - handles both "listing first, details second" and "details first, listing second" sequences.
      function tryResolveDirectTune(): void {

        if(uuid && eab && directTuneResolve) {

          directTuneResolved = true;
          directTuneResolve();
          directTuneResolve = null;
        }
      }

      // Returns a Promise that resolves after the given delay. Used as the timeout side of Promise.race against a deferred Promise. Defined in-page because
      // node:timers/promises is not reachable from browser context, but Promise.withResolvers (Chrome 119+) is.
      async function inPageTimeout(ms: number): Promise<void> {

        // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
        const { promise, resolve } = Promise.withResolvers<void>();

        setTimeout(resolve, ms);

        return promise;
      }

      // Injection endpoint for the guide grid strategy's fast-path tune. After binary search identifies the target channel and the unified cache provides the
      // UUID and EAB, the strategy calls this function via page.evaluate to feed both values into the interceptor. The held playlist request then resumes with the
      // swapped channel_id and content_eab_id. Returns true if the injection was accepted (the deferred resolver is still present), false once that resolver has
      // been consumed - by self-resolution from API data or a prior injection (both via tryResolveDirectTune) or by __prismcastReleasePlaylist. The 8s playlist
      // hold timeout wins the Promise.race below without clearing the resolver, so it does not by itself flip this to false.
      (window as unknown as Record<string, unknown>)["__prismcastResolveDirectTune"] = (u: string, e: string): boolean => {

        if(!directTuneResolve) {

          return false;
        }

        uuid = u;
        eab = e;
        tryResolveDirectTune();

        return true;
      };

      // Release endpoint for the guide grid strategy's click-path fallback. When the fast-path injection can't proceed (UUID or EAB not in unified cache),
      // the strategy calls this to unblock the held playlist request and revert to the click-based flow. Sets holdActive to false so the playlist handler follows
      // the affiliate capture path ([HULU-CACHE]) on subsequent requests from the play button click.
      (window as unknown as Record<string, unknown>)["__prismcastReleasePlaylist"] = (): void => {

        holdActive = false;

        if(directTuneResolve) {

          directTuneResolve();
          directTuneResolve = null;
        }
      };

      // Query endpoint for the guide grid strategy to check if the interceptor has already resolved the direct tune. Returns true if the playlist was swapped
      // (self-resolution from API data, external injection, or warm cache). A tune's guide rows wait reads this as the rows render, and the strategy reads it
      // again once the wait answers and after it finds the target channel - if the interceptor already handled the tune, the search and the on-now cell click
      // are redundant and can be skipped.
      (window as unknown as Record<string, unknown>)["__prismcastIsDirectTuneResolved"] = (): boolean => directTuneResolved;

      // Query endpoint for the click path's confirmation: the channel the page opened on and the channel the last playlist request sent on carried, which
      // together say whether the clicks drew a request of their own.
      (window as unknown as Record<string, unknown>)["__prismcastPlaylistChannels"] = (): PlaylistChannels => ({ opening: openingChannelId, sent: sentChannelId });

      // In-page EAB map built dynamically from listing API responses. On the first cold tune, cachedEabs is empty (no pre-computed data from Node.js), so this
      // map is the sole source of expansion data for details API requests. Populated asynchronously when the first listing response arrives.
      const capturedCurrentEabs = new Map<string, string>();

      // The address and options of the guide's last listing request, which the read of every channel's details models its own details request on. The page
      // makes a listing request on every load, because the guide's rows need it, and the guide's details request differs from it only in its path, its lack of
      // a query and its body. Null until the page makes one.
      let listingRequest: Nullable<{ readonly options: RequestInit; readonly url: string }> = null;

      // Deferred Promise that resolves when captureListingData finishes parsing the first listing response. Details API requests await this Promise (with a 2s
      // timeout) before expanding, so even the very first details request gets expanded with listing-derived EABs. The listing response typically arrives
      // ~200-600ms after the request fires, adding minimal latency to the details response - and the details API is not on the critical path for the channel
      // grid that binary search needs (it only provides program info for the mini-guide overlay).
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const { promise: listingCapturedPromise, resolve: signalListingCaptured } = Promise.withResolvers<void>();
      let listingCaptureSignaled = false;

      // Fire-and-forget: parses a listing API response to build the in-page EAB map. For each channel, finds the currently-airing program by comparing airing
      // times against the current time, mirroring the server-side findCurrentEabFromPrograms() logic. Called on all listing return paths (expanded and passthrough).
      function captureListingData(response: Response): void {

        try {

          void response.clone().json().then((data: Record<string, unknown>) => {

            const channels = data["channels"];

            if(!Array.isArray(channels)) {

              return;
            }

            const now = Date.now();
            let captured = 0;

            for(const channel of channels as Record<string, unknown>[]) {

              if((typeof channel["id"] !== "string") || !Array.isArray(channel["programs"])) {

                continue;
              }

              for(const program of channel["programs"] as Record<string, unknown>[]) {

                if((typeof program["eab"] === "string") && (typeof program["airingStart"] === "string") && (typeof program["airingEnd"] === "string")) {

                  if((now >= new Date(program["airingStart"]).getTime()) && (now < new Date(program["airingEnd"]).getTime())) {

                    capturedCurrentEabs.set(channel["id"], program["eab"]);
                    captured++;

                    break;
                  }
                }
              }
            }

            if(captured > 0) {

              logDiagnostic("Listing response captured: " + String(captured) + " current EABs for details expansion.");
            }

            // If the target UUID is already known (from a details response that arrived first), look up its EAB in the freshly captured listing data. This
            // handles the "details first, listing second" ordering - the details parser set uuid but couldn't find the EAB yet.
            if(uuid && !eab) {

              const capturedEab = capturedCurrentEabs.get(uuid);

              if(capturedEab) {

                eab = capturedEab;
                tryResolveDirectTune();
              }
            }

            // Signal that listing data is available. Any details request awaiting listingCapturedPromise will now proceed with expansion.
            if(!listingCaptureSignaled) {

              signalListingCaptured();
              listingCaptureSignaled = true;
            }
          }).catch(() => { /* Intentional no-op. */ });
        } catch {

          // Response doesn't support clone() or json() - silently skip capture.
        }
      }

      // Fire-and-forget: parses a details API response to extract the target channel's UUID for cold direct tune. On warm cache (uuid already set at install
      // time), this is a no-op - the UUID is already available. On cold cache, this is the primary mechanism for discovering the target's UUID: the expanded
      // details response contains channel_info for all ~123 channels, and we match by normalized name. After finding the UUID, looks up the EAB in the captured
      // listing data and calls tryResolveDirectTune to release the held playlist request.
      function captureDetailsData(response: Response): void {

        if(uuid) {

          return;
        }

        try {

          void response.clone().json().then((data: Record<string, unknown>) => {

            const items = data["items"];

            if(!Array.isArray(items)) {

              return;
            }

            for(const item of items as Record<string, unknown>[]) {

              const info = item["channel_info"] as Record<string, unknown> | undefined;

              if(info && (typeof info["name"] === "string") && (typeof info["id"] === "string")) {

                const name = window.__prismcastNormalizeChannelName?.(info["name"]);

                if(name === targetName) {

                  uuid = info["id"];

                  logDiagnostic("Details response: found UUID " + uuid + " for " + targetName + ".");

                  // Look up the EAB for this UUID in already-captured listing data. If the listing response arrived before this details response, the EAB is
                  // already in capturedCurrentEabs and we can resolve directTunePromise immediately.
                  const capturedEab = capturedCurrentEabs.get(uuid);

                  if(capturedEab) {

                    eab = capturedEab;
                  }

                  tryResolveDirectTune();

                  break;
                }
              }
            }
          }).catch(() => { /* Intentional no-op. */ });
        } catch {

          // Response doesn't support clone() or json() - silently skip capture.
        }
      }

      // Extracts the request body from either the init options or a cloned Request object. Returns null if the body is not a string and the input is not a
      // Request. Used by all three API handlers to normalize body extraction across the two fetch call patterns Hulu uses.
      async function getBodyText(input: RequestInfo | URL, init?: RequestInit): Promise<Nullable<string>> {

        if(init && (typeof init.body === "string")) {

          return init.body;
        }

        if(input instanceof Request) {

          return await input.clone().text();
        }

        return null;
      }

      // The kinds of guide API request whose shape this document has logged.
      const shapesLogged = new Set<string>();

      /* Logs the shape of the guide's listing or details request once per kind for each document: the method, the address without its query values, the query's
       * names, the header names, the credentials mode and the body's top-level fields. No value is logged, because the query, the headers and the body can carry
       * tokens. The shapes show whether the details request the read of every channel's details builds from the listing request still matches the guide's own.
       */
      function logRequestShape(kind: string, url: string, input: RequestInfo | URL, init: RequestInit | undefined, body: Record<string, unknown>): void {

        if(!diagnostics || shapesLogged.has(kind)) {

          return;
        }

        shapesLogged.add(kind);

        const address = new URL(url, location.href);
        const request = (input instanceof Request) ? input : null;
        const headerNames: string[] = [];

        // The page's type library gives Headers no iterator, so its names are read through the forEach it does declare.
        new Headers(request ? request.headers : init?.headers).forEach((_value, name) => {

          headerNames.push(name);
        });

        logDiagnostic("Guide " + kind + " request shape: " + (request?.method ?? init?.method ?? "GET") + " " + address.origin + address.pathname + " query=[" +
          Array.from(address.searchParams.keys()).join(",") + "] headers=[" + headerNames.join(",") + "] credentials=" +
          (request?.credentials ?? init?.credentials ?? "default") + " body=[" + Object.keys(body).join(",") + "].");
      }

      // Reads the channel a live playlist request's body asks for, and answers null for any other request and for a body that does not parse.
      function readLiveChannelId(bodyText: Nullable<string>): Nullable<string> {

        try {

          const body = JSON.parse(bodyText ?? "") as Record<string, unknown>;

          return ((body["play_intent"] === "live") && (typeof body["channel_id"] === "string")) ? body["channel_id"] : null;
        } catch {

          return null;
        }
      }

      // Sends a fetch request with a modified body, reconstructing the request from a URL string when the input is a Request object. Using input.url as a
      // string sidesteps the Fetch spec's body-lock check - getBodyText() locked the ReadableStream via input.clone().text(), and the spec checks lock status
      // on the first argument BEFORE applying init overrides, causing a TypeError even though we provide a replacement body.
      async function fetchWithBody(input: RequestInfo | URL, init: RequestInit | undefined, body: string): Promise<Response> {

        if(input instanceof Request) {

          return await originalFetch(input.url, {

            body,
            credentials: input.credentials,
            headers: input.headers,
            method: input.method,
            mode: input.mode
          });
        }

        return await originalFetch(input, Object.assign({}, init ?? {}, { body }));
      }

      /* Read endpoint for a guide read's one read of every on-air channel's details. It sends a details request of its own, asking for every EAB the page's
       * listing has captured, because the guide makes no details request of its own on most guide reads. The request is the guide's listing request moved to the
       * details path, with no query and with the EABs as its whole body, carrying the listing request's headers, credentials and mode, which is the shape of the
       * details request the guide makes on a tune. Hulu's answer names a channel once for each of its programs, so the endpoint answers each channel once, its
       * name with its identifier, leaving the program details in the page, because the guide read files nothing else and the answer crosses to Node by value.
       * A read that names no channel answers why: the page made no listing request, its listing captured no EAB, the send failed, Hulu answered with an error
       * status, or Hulu's answer named no channel. The send goes through the original fetch the interceptor saved, past its own handling of the guide's requests.
       */
      (window as unknown as Record<string, unknown>)["__prismcastFetchFullDetails"] = async (): Promise<HuluDetailsRead> => {

        if(!listingRequest) {

          return { outcome: "noListing" };
        }

        if(capturedCurrentEabs.size === 0) {

          return { outcome: "noEab" };
        }

        let response: Response;

        try {

          response = await originalFetch(new URL("/guide/details", listingRequest.url).href,
            { ...listingRequest.options, body: JSON.stringify({ eabs: Array.from(capturedCurrentEabs.values()) }), method: "POST" });
        } catch(error) {

          return { error: (error instanceof Error) ? error.message : String(error), outcome: "sendFailed" };
        }

        if(!response.ok) {

          return { outcome: "status", status: response.status };
        }

        const channels = new Map<string, HuluDetailsItem>();

        try {

          const items = ((await response.json()) as Record<string, unknown>)["items"];

          for(const item of (Array.isArray(items) ? items : []) as Nullable<HuluDetailsItem>[]) {

            const info = item?.channel_info;

            if((typeof info?.id === "string") && (typeof info.name === "string") && !channels.has(info.id)) {

              channels.set(info.id, { "channel_info": { id: info.id, name: info.name } });
            }
          }
        } catch {

          // An answer that is not JSON names no channel, which the return below answers.
        }

        return (channels.size > 0) ? { items: Array.from(channels.values()), outcome: "items" } : { outcome: "noItems" };
      };

      // The fetch replacement is async because it awaits the underlying fetch and request-body reads while rewriting matching requests.
      window.fetch = async function(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {

        const url = (typeof input === "string") ? input : (input instanceof URL) ? input.href : input.url;

        // Expand listing API requests to include all cached UUIDs. The mini-guide listing only sends ~10 channel UUIDs, but we have UUIDs from previous
        // tunes. Injecting them into the request keeps the EAB cache fresh for all known channels, so subsequent warm tunes can resolve a current EAB without
        // falling back to the guide grid. The full guide already sends all ~130 UUIDs, so the API handles larger arrays without issue.
        if(url.includes("guide.hulu.com") && url.includes("/guide/listing")) {

          const listingSource = (input instanceof Request) ? input : init;

          listingRequest = { options: { credentials: listingSource?.credentials, headers: listingSource?.headers, mode: listingSource?.mode }, url };

          const listingBody = await getBodyText(input, init);

          if(listingBody) {

            try {

              const listingObj = JSON.parse(listingBody) as Record<string, unknown>;

              logRequestShape("listing", url, input, init, listingObj);

              if(Array.isArray(listingObj["channels"])) {

                const existing = new Set(listingObj["channels"] as string[]);

                for(const id of cachedUuids) {

                  existing.add(id);
                }

                listingObj["channels"] = [...existing];

                const listingResponse = await fetchWithBody(input, init, JSON.stringify(listingObj));

                captureListingData(listingResponse);

                return listingResponse;
              }
            } catch {

              // Body parse error - pass through unmodified.
            }
          }

          const listingPassthrough = await originalFetch(input, init);

          captureListingData(listingPassthrough);

          return listingPassthrough;
        }

        // Expand details API requests to include EABs for all known channels. The mini-guide details request only covers ~7 visible channels (~19 EABs),
        // but we have EABs from two sources: pre-injected cachedEabs from Node.js (available on warm tunes and subsequent cold tunes), and dynamically
        // captured capturedCurrentEabs from the listing API response (the primary source on the first cold tune). Merging both ensures the details response
        // returns channel_info (name->UUID mappings) for all ~123 channels on any tune, even the very first cold tune after a restart.
        if(url.includes("guide.hulu.com") && url.includes("/guide/details")) {

          // If the in-page EAB map is empty and no pre-injected EABs are available, wait for the listing response to be parsed before proceeding. This holds
          // the first details request for ~200-600ms until captureListingData resolves the Promise. The 2s timeout is a safety net - if the listing response
          // never arrives, the details request proceeds without expansion (same behavior as before).
          if((capturedCurrentEabs.size === 0) && (cachedEabs.length === 0)) {

            await Promise.race([ listingCapturedPromise, inPageTimeout(2000) ]);
          }

          const detailsBody = await getBodyText(input, init);

          if(detailsBody) {

            try {

              const detailsObj = JSON.parse(detailsBody) as Record<string, unknown>;

              logRequestShape("details", url, input, init, detailsObj);

              if(Array.isArray(detailsObj["eabs"])) {

                const existing = new Set(detailsObj["eabs"] as string[]);

                // Add pre-injected EABs from Node.js cache (available on warm tunes and subsequent cold tunes with partial cache data).
                for(const id of cachedEabs) {

                  existing.add(id);
                }

                // Add dynamically captured EABs from in-page listing response (primary source on the first cold tune when cachedEabs is empty).
                for(const capturedEab of capturedCurrentEabs.values()) {

                  existing.add(capturedEab);
                }

                detailsObj["eabs"] = [...existing];

                const expandedResponse = await fetchWithBody(input, init, JSON.stringify(detailsObj));

                captureDetailsData(expandedResponse);

                return expandedResponse;
              }
            } catch {

              // Body parse error - pass through unmodified.
            }
          }

          const detailsPassthrough = await originalFetch(input, init);

          captureDetailsData(detailsPassthrough);

          return detailsPassthrough;
        }

        // Intercept every live playlist request and swap channel_id and content_eab_id to the target channel. The 204 CORS preflight precedes the real POST,
        // so we keep swapping rather than one-shot to ensure the real request gets the modified body. Each stream gets its own page, so persistence is safe. A
        // guide read tunes nothing, so its interceptor sends every playlist request on as the page made it, with no hold, no record of its channel and no
        // [HULU-CACHE] line.
        if((mode === "tune") && url.includes("play.hulu.com") && url.includes("playlist")) {

          // Wait for UUID and EAB to be available. On warm cache, directTunePromise resolved immediately at creation time. On cold cache with holdActive
          // enabled, this holds the playlist request until either: (1) the guide grid strategy injects UUID+EAB via __prismcastResolveDirectTune (fast path), or
          // (2) the in-page listing/details parsers capture both values from the guide grid's Channels tab expansion, or (3) the 8-second timeout expires and the
          // interceptor returns a 503 (safety net). When holdActive is false (set by __prismcastReleasePlaylist after fast-path failure), the playlist passes
          // through with affiliate UUID capture for the click fallback. The request's body is read once as it arrives, ahead of the hold, so the page's own
          // request is known by its channel however long it is then held, and every path below works from that one read. A body that cannot be read is no
          // body, which every path below already answers.
          const playlistBody = await getBodyText(input, init).catch((): null => null);
          const arrivingChannelId = readLiveChannelId(playlistBody);

          openingChannelId ??= arrivingChannelId;

          if(holdActive) {

            await Promise.race([ directTunePromise, inPageTimeout(8000) ]);
          }

          if(!uuid || !eab) {

            // Affiliate guide grid click fallback: holdActive was set to false by __prismcastReleasePlaylist. The guide grid handles channel
            // selection via clicking, and Hulu's app fires this playlist request with the affiliate's channel_id. Capture it and emit a console signal so the
            // server-side listener can cache it under the channelSelector key for warm direct tuning on subsequent tunes. A request for the channel the page opened
            // on is the page's own, released from the hold or repeated after it, and names no channel the click chose, so it is never cached under the target.
            if(!holdActive) {

              if(arrivingChannelId && (arrivingChannelId !== openingChannelId)) {

                // eslint-disable-next-line no-console
                console.log("[HULU-CACHE] " + targetName + "=" + arrivingChannelId);
              }

              sentChannelId = arrivingChannelId ?? sentChannelId;

              if(playlistBody) {

                // Must use fetchWithBody - getBodyText may have locked the Request's ReadableStream via clone().
                return fetchWithBody(input, init, playlistBody);
              }

              return originalFetch(input, init);
            }

            // eslint-disable-next-line no-console
            console.log("[HULU-FAIL] Direct tune failed for " + targetName + ": uuid/eab not resolved within hold period.");

            return new Response("", { status: 503 });
          }

          if(playlistBody) {

            try {

              const bodyObj = JSON.parse(playlistBody) as Record<string, unknown>;

              if(bodyObj["play_intent"] === "live") {

                const originalChannelId = String(bodyObj["channel_id"]);

                bodyObj["channel_id"] = uuid;
                bodyObj["content_eab_id"] = eab;
                sentChannelId = uuid;

                logDiagnostic("Playlist swapped: channel_id " + originalChannelId + " -> " + uuid + ", eab -> " + eab);

                return await fetchWithBody(input, init, JSON.stringify(bodyObj));
              }
            } catch {

              // Body parse error - pass through unmodified.
            }
          }
        }

        return originalFetch(input, init);
      };
    }, target.uuid ?? "", target.eab ?? "", allCachedUuids, allCurrentEabs, target.targetName, isCategoryEnabled("tuning:hulu"), mode.kind), removeLateInterceptor));
  } catch(error) {

    LOG.debug("tuning:hulu", "Failed to install Hulu fetch interceptor: %s.", formatError(error));

    return false;
  }

  return true;
}

/**
 * Resolves a direct URL for Hulu channel tuning and installs a fetch interceptor that handles both warm and cold tunes. On warm cache (UUID and EAB known from
 * previous API responses), the interceptor has both values at install time and swaps the first playlist request immediately. On cold cache (no UUID), returns
 * null so the guide grid runs - the Channels tab click triggers full Details+Listing API expansion for all ~123 channels, and the interceptor captures UUID+EAB
 * from those expanded responses to resolve the held playlist. Without the Channels tab click, the initial page load only provides data for ~10 visible channels.
 * On all tunes, the interceptor also expands listing and details API requests to populate the full cache for future warm tunes.
 * @param channelSelector - The channel selector string (e.g., "Fox", "CNN", "ESPN").
 * @param page - The Puppeteer page for evaluateOnNewDocument installation and response interception setup.
 * @returns The Hulu live URL for direct tuning, or null on cold cache (no UUID) or interceptor installation failure.
 */
async function resolveHuluDirectUrl(channelSelector: string, page: Page): Promise<Nullable<string>> {

  const normalizedName = normalizeChannelName(channelSelector);
  const cachedEntry = findHuluChannelEntry(normalizedName);
  const cachedUuid = cachedEntry?.uuid ?? null;

  // Set up server-side response listeners to populate the unified channel cache. Must be set up before navigation so we capture details and listing API responses
  // during both the guide grid flow (cold cache) and the intercepted page load (warm cache).
  setupDetailsResponseInterception(page);

  // Look up the currently-airing EAB for the target channel (if UUID and programs are known). On warm cache (both UUID and EAB available), the interceptor has
  // both at install time and swaps immediately. On cold cache (no UUID), we return null below so the guide grid runs - the Channels tab click triggers full API
  // expansion.
  const cachedEab = (cachedEntry?.programs) ? findCurrentEabFromPrograms(cachedEntry.programs, systemClock.now()) : null;
  const isWarmCache = Boolean(cachedUuid && cachedEab);

  if(isWarmCache) {

    LOG.debug("tuning:hulu", "resolveHuluDirectUrl: warm cache for %s (uuid=%s, eab=%s).", channelSelector, cachedUuid, cachedEab);
  } else if(!cachedUuid) {

    // On cold cache, all channels fall through to the guide grid - the Channels tab click triggers full Details+Listing API expansion for all ~123 channels.
    // The affiliate/non-affiliate distinction is diagnostic only (both return null). Affiliates use position-based inference; non-affiliates use exact match.
    // The details API returns an affiliate's call sign as its channel name, so a network name never matches a details entry.
    if(BROADCAST_NETWORKS.has(normalizedName)) {

      LOG.debug("tuning:hulu", "resolveHuluDirectUrl: cold cache for %s (local affiliate). Falling through to guide grid.", channelSelector);
    } else {

      LOG.debug("tuning:hulu", "resolveHuluDirectUrl: cold cache for %s. Falling through to guide grid for full API expansion.", channelSelector);
    }
  } else {

    LOG.debug("tuning:hulu", "resolveHuluDirectUrl: UUID cached for %s but no current EAB. Attempting direct tune via API interception.", channelSelector);
  }

  // The tune's interceptor goes in before navigation and holds the page's playlist request, which the guide grid strategy resolves or releases on a cold cache.
  if(!await installHuluInterceptor(page, { eab: cachedEab, kind: "tune", targetName: normalizedName, uuid: cachedUuid })) {

    return null;
  }

  // On cold cache (no UUID), fall through to the guide grid. The initial page load only provides Details API data for ~10 visible channels - the guide grid's
  // Channels tab click triggers full expansion for all ~123 channels, and the interceptor captures UUID+EAB from those expanded responses to resolve the held
  // playlist. Affiliates additionally need position-based inference because their channel_info.name uses call signs rather than network names.
  if(!cachedUuid) {

    return null;
  }

  LOG.debug("tuning:hulu", "Fetch interceptor installed. Returning URL: %s.", HULU_LIVE_URL);

  return HULU_LIVE_URL;
}

/**
 * Invalidates the cached entry for the given channel selector. Called when a cached direct URL fails to produce a working stream, so the next tune attempts the
 * cold cache path (details API extraction) or falls back to the guide grid. Uses resolveHuluCacheKey for fuzzy name matching so invalidation works even when the
 * channelSelector format doesn't exactly match the API-derived key. Deletes the specific key without affecting entries that share the same object reference
 * via aliasing.
 * @param channelSelector - The channel selector string to invalidate.
 */
function invalidateHuluDirectUrl(channelSelector: string): void {

  const key = resolveHuluCacheKey(normalizeChannelName(channelSelector));

  if(key) {

    huluCache.map.delete(key);
  }
}

/**
 * Discovers all channels from Hulu Live TV by clicking the Channels tab to trigger full API expansion and performing a complete linear scan through the
 * virtualized guide grid, reading the guide on every call. This function enters the live guide itself. The walk reads into a draft of the channel cache, which
 * replaces the live lineup only when the read succeeds, so the held lineup serves every reader and tune while the walk runs and stays in place when the walk finds
 * nothing.
 * @param page - The Puppeteer page object; this function enters the Hulu live guide on it.
 * @param options - The clock every wait, pause, load and click of the walk runs on. See GuideRunOptions.
 * @returns The discovered channels with affiliate detection and selector mapping, and whether they are the whole lineup.
 */
async function discoverHuluChannels(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<GuideLineup> {

  /* The walk's listeners are registered BEFORE navigation so they capture the listing API responses the guide's own requests draw as it loads, which stage
   * each channel's programs. The guide makes no details request on most guide reads, so what fills the draft with every on-air channel's UUID is the walk's own
   * read of every channel's details after its scan, which warms the tuning cache once the draft commits, and the walk's listeners leave details responses
   * unread. The listeners come from the same createHuluListeners the tuning path registers, so every API response the page draws is processed by one code path.
   */
  return walkIntoDraft({

    cache: huluCache,
    listeners: (draft) => createHuluListeners(draft.map, "guideRead"),
    page,
    walk: async (draft): Promise<DiscoveredChannel[]> => walkHuluGuide(page, draft, { clock })
  });
}

/**
 * Names why a guide read's details read named no channel, as the clause its warning gives after "because".
 * @param miss - The page's answer to a details read that named no channel.
 * @returns The clause.
 */
function describeDetailsMiss(miss: Exclude<HuluDetailsRead, { outcome: "items" }>): string {

  switch(miss.outcome) {

    case "noEab": {

      return "the guide's listing named no program on air";
    }

    case "noInterceptor": {

      return "the page had no fetch interceptor installed";
    }

    case "noItems": {

      return "Hulu's answer to its details read named no channel";
    }

    case "noListing": {

      return "the guide made no listing request to model its details request on";
    }

    case "sendFailed": {

      return "the details request it sent to Hulu failed: " + miss.error;
    }

    case "status": {

      return "Hulu answered its details read with HTTP status " + String(miss.status);
    }

    default: {

      return assertNever(miss);
    }
  }
}

/**
 * Reads every on-air channel's details from the fetch interceptor a guide read installed, which sends a details request modeled on the guide's listing request
 * for every EAB the page's listing captured. A details item names its channel with the channel's identifier, so this one read gives a guide read the identifier of every
 * channel on air. The read waits under DETAILS_READ_BOUND_MS. A read that names no channel answers null and warns once with the reason the page gave, and a
 * read that fails or passes its bound answers null and logs its failure once.
 * @param page - The Puppeteer page object, on the live guide.
 * @param options - The clock the read's bound runs on. See GuideRunOptions.
 * @returns The details response's items, or null when the read learned nothing.
 */
async function readEveryChannelDetails(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<Nullable<HuluDetailsItem[]>> {

  try {

    const read = await evaluateWithAbort(page, async (): Promise<HuluDetailsRead> => {

      const reader = (window as unknown as Record<string, unknown>)["__prismcastFetchFullDetails"];

      return (typeof reader === "function") ? (reader as () => Promise<HuluDetailsRead>)() : { outcome: "noInterceptor" };
    }, undefined, { clock, timeoutMs: DETAILS_READ_BOUND_MS });

    if(read.outcome === "items") {

      return read.items;
    }

    LOG.warn("Hulu's guide read learned no channel identifiers, because %s. Hulu tunes go through the guide until a tune learns them.", describeDetailsMiss(read));

    return null;
  } catch(error) {

    // A read its own walk ended, by closing the page, says nothing of Hulu, so it stays a debug line. Any other failed read is one a healthy guide read never
    // makes, and it leaves every Hulu tune on the guide's slower path with nothing else in the log to say so, which is why it warns.
    if(page.isClosed()) {

      LOG.debug("tuning:hulu", "Hulu's guide read learned no channel identifiers, because its page closed during its details read.");
    } else {

      LOG.warn("Hulu's guide read learned no channel identifiers, because its details read failed: %s. Hulu tunes go through the guide until a tune learns them.",
        formatError(error));
    }

    return null;
  }
}

/**
 * Walks the Hulu live guide for discovery, filling the draft it is handed. Detects local affiliates using the same CALL_SIGN_PATTERN and position-based
 * inference logic as the tuning strategy. Affiliates get the network name as their selector; non-affiliates get their display name. Enriches the draft's entries
 * with affiliate metadata for the cache's projection, and marks the draft complete only when the walk read as many rows as the guide's own row text counts. The
 * walk reads that total at each step, keeping the largest, so a total stated after the guide opened is scanned; a walk that never reads one claims nothing.
 *
 * Before it enters the guide, the walk installs the fetch interceptor in the guide read's mode, which widens the guide's listing and details requests and
 * leaves its playlist requests alone, and after its scan it reads every on-air channel's details once, filing each channel's identifier in the draft, so a
 * channel no tune has opened tunes directly once the draft commits. A read that learns nothing leaves the walk's channels and its mark as its scan made them.
 * @param page - The Puppeteer page object; this function enters the Hulu live guide on it.
 * @param draft - The draft the walk reads, writes and marks.
 * @param options - The clock every wait, pause, load and click of the walk runs on. See GuideRunOptions.
 * @returns Array of discovered channels with affiliate detection and selector mapping, built from the guide rows the walk read.
 */
async function walkHuluGuide(page: Page, draft: ProviderChannelCacheTarget<HuluChannelEntry>, { clock = systemClock }: GuideRunOptions = {}):
Promise<DiscoveredChannel[]> {

  // The interceptor goes in ahead of the hub's document, so it sees the guide's own requests the route to the guide makes. An install that fails leaves the
  // walk reading the guide without it, and the details read after the scan then answers nothing.
  await installHuluInterceptor(page, { kind: "guideRead" });

  // The walk enters through the home hub, where a login that left no profile chosen meets the screen the pass answers (HULU_HOME_HUB). A guide the walk cannot
  // enter ends it with nothing found, which the incomplete-walk retry in withProviderGuidePage answers. A profile screen the pass could not answer ends it on
  // the pass's own error instead, because a retry would meet the same screen.
  try {

    await enterHuluGuide(page, { budget: { clock }, hub: HULU_HOME_HUB });
  } catch(error) {

    if(error instanceof ProfilePickerError) {

      throw error;
    }

    return [];
  }

  // Click the Channels tab to reveal the channel list and trigger full API expansion, through the same tab click and row wait the tuning path opens the list
  // with. A walk has no use for a guide it cannot open, so a tab that fails or rows that never render end it with nothing found, and a profile screen the pass
  // could not answer ends it on the pass's error.
  let clickedAt: Nullable<number>;

  try {

    clickedAt = await openChannelList(page, { clock, tabSelector: HULU_CHANNELS_TAB_SELECTOR });
  } catch(error) {

    if(error instanceof ProfilePickerError) {

      throw error;
    }

    return [];
  }

  if(!await waitForGuideRows(page, { clickedAt: clickedAt ?? undefined, clock, tabSelector: HULU_CHANNELS_TAB_SELECTOR })) {

    return [];
  }

  // Read grid metadata to determine total rows and scroll offset. Reuses the shared readGridMeta helper.
  const gridMeta = await readGridMeta(page);

  if(!gridMeta) {

    return [];
  }

  const { gridDocTop, rowHeight, totalRows } = gridMeta;

  // Linear scan through the entire guide grid to collect all channels, a window of GUIDE_SCAN_STEP rows at a time to cover the full list.
  const allChannels: RenderedChannel[] = [];
  const seenNames = new Set<string>();

  // The rows this walk read, by number, and the largest total the guide's own row text has stated.
  const rowsRead = new Set<number>();

  let guideTotal = await readGuideRowTotal(page) ?? 0;

  for(let row = 0; row < Math.max(guideTotal, totalRows); row += GUIDE_SCAN_STEP) {

    // eslint-disable-next-line no-await-in-loop
    await scrollToGuideRow(page, gridDocTop, rowHeight, row, Math.min(row + GUIDE_SCAN_STEP - 1, Math.max(guideTotal, totalRows) - 1));

    // eslint-disable-next-line no-await-in-loop
    const rendered = await readRenderedChannels(page, draft.map);

    // eslint-disable-next-line no-await-in-loop
    guideTotal = Math.max(guideTotal, await readGuideRowTotal(page) ?? 0);

    if(!rendered) {

      continue;
    }

    for(const ch of rendered) {

      if(ch.rowNumber >= 0) {

        rowsRead.add(ch.rowNumber);
      }

      if(!seenNames.has(ch.name)) {

        seenNames.add(ch.name);
        allChannels.push(ch);
      }
    }
  }

  // The scan's rows name every channel, and the one details read after it gives each its identifier, filed ahead of the affiliate inference below so an alias
  // the inference writes shares the identified entry. A read that learns nothing files nothing.
  const detailsItems = await readEveryChannelDetails(page, { clock });

  if(detailsItems) {

    populateHuluChannelCache(detailsItems, draft.map);
  }

  // Reassign sequential domIndex values across the full accumulated list so that inferLocalAffiliate's position-based logic works correctly. The original
  // domIndex values are from individual scroll windows (0-12) and are not meaningful across the full channel list.
  const indexedChannels: RenderedChannel[] = allChannels.map((ch, i) => ({ ...ch, domIndex: i }));

  // Build a callSign -> networkName map by reusing inferLocalAffiliate for each broadcast network. This is the same position-based inference the tuning strategy
  // uses during binary search - a call sign channel occupies the alphabetical position where its network name would sort.
  const affiliateMap = new Map<string, string>();

  // The network names the inference files as aliases, which the lineup keeps beside the rows the scan read.
  const aliases = new Set<string>();

  for(const network of BROADCAST_NETWORKS) {

    const callSign = inferLocalAffiliate(indexedChannels, network);

    if(callSign) {

      affiliateMap.set(callSign, network.toUpperCase());

      // Alias the network name to the affiliate's draft entry so that resolveHuluDirectUrl can look up local affiliates by their channelSelector (e.g., "PBS")
      // without falling through to the guide grid. Without this alias, the first tune after precaching would always be cold for local affiliates because the
      // cache is keyed by call sign (e.g., "wqqc") and findHuluChannelEntry("pbs") would find no match.
      const affiliateEntry = draft.map.get(callSign);

      if(affiliateEntry) {

        draft.map.set(network, affiliateEntry);
        aliases.add(network);
      }
    }
  }

  /* The draft's commit replaces the lineup whole, so the draft keeps only the rows this scan read and the aliases filed above. A details response, the read's or
   * one the page drew while the walk ran, can name a channel under another spelling or one the guide does not list. An entry kept for it would be served as a
   * channel of the lineup, and its identifier would be asked for again by every later read, so it would outlive the guide that dropped it.
   */
  for(const key of Array.from(draft.map.keys())) {

    if(!seenNames.has(key) && !aliases.has(key)) {

      draft.map.delete(key);
    }
  }

  // Enrich the draft's entries with affiliate metadata so the cache's projection carries proper affiliate labeling on subsequent warm reads.
  for(const [ callSign, network ] of affiliateMap) {

    const entry = draft.map.get(callSign);

    if(entry) {

      entry.affiliate = network;
    }
  }

  // Build discovery results from the walk data. The draft may hold incomplete entries on cold start (no API data), so we build from the walk results directly to
  // ensure all channels are included.
  const discovered = indexedChannels.map((ch) => {

    const network = affiliateMap.get(ch.name);

    if(network) {

      return { affiliate: network, channelSelector: network, name: ch.displayName };
    }

    return { channelSelector: ch.displayName, name: ch.displayName };
  });

  // An empty walk leaves the draft unmarked. Empty results can indicate no Hulu + Live TV subscription.
  if(discovered.length > 0) {

    discovered.sort((a, b) => a.name.localeCompare(b.name));

    // A walk that read every row its guide counts, with affiliate position inference, is what makes the draft comprehensive enough to serve warm reads once it
    // commits. Anything short of it leaves the draft unmarked, so it never replaces a complete lineup and never lets the live cache report a lineup missing rows or
    // its affiliate labeling.
    if((guideTotal > 0) && (rowsRead.size >= guideTotal)) {

      draft.markComplete();
    } else {

      LOG.warn("The Hulu guide walk read %d rows against a stated total of %s, so this read stays short of the whole lineup.", rowsRead.size,
        (guideTotal > 0) ? guideTotal : "none");
    }
  }

  return discovered;
}

export const huluProvider: ProviderModule = {

  discoverChannels: discoverHuluChannels,
  getCachedChannels: huluCache.cached,
  guideUrl: "https://www.hulu.com/live",
  handlesOwnNavigation: true,
  label: signIn.name,

  // Profile for Hulu Live TV which presents a guide grid of live channels. The channel list is revealed by clicking the #CHANNELS tab (listSelector), then the
  // target channel is located by matching its normalized name against the data-testid="live-guide-channel-kyber-{name}" attribute on the virtualized guide rows
  // (binary search to scroll the target into the render window, with position-based affiliate inference). fullscreenSelector clicks the player's own maximize
  // control before the video is styled, as the layout step it is: the click takes the player out of its mini-player layout, whose sizing logic would otherwise
  // overwrite the width the capture styling sets. Hulu writes the control's aria-label in uppercase...the attribute match carries the "i" flag so it reads
  // case-insensitively. Requires selectReadyVideo because the page may have multiple video elements (ads, previews, main content). Every Hulu document load goes
  // through the module's own guide entry above, which ends at the main frame's DOMContentLoaded because the SPA's documents never fire the load event, then
  // settles the network once, bounded, and goes on to channel selection even when background requests are still pending.
  profile: {

    category: "multiChannel",
    channelSelection: { listSelector: HULU_CHANNELS_TAB_SELECTOR, playSelector: "[data-testid=\"generic-tile-thumbnail\"]", strategy: "guideGrid" },
    description: "Hulu Live TV with guide grid channel selection. Set Channel Selector to the channel's internal guide name (may differ from logo).",
    extends: "standard",
    fullscreenSelector: "[aria-label=\"Maximize\" i]",
    selectReadyVideo: true,
    summary: "Hulu Live TV (guide grid, needs selector)",
    waitForNetworkIdle: HULU_DOCUMENT_LOAD.readiness === "networkIdle"
  },
  profileName: "huluLive",
  signIn,
  slug: signIn.id,
  strategy: {

    clearCache: clearHuluCache,
    execute: guideGridStrategy,
    invalidateDirectUrl: invalidateHuluDirectUrl,

    // A tune enters through the Live TV hub whatever URL it is handed, so the navigator passes the caller's budget and that hub.
    navigate: async (page: Page, _url: string, budget: DocumentLoadBudget): Promise<void> => enterHuluGuide(page, { budget, hub: HULU_LIVE_TV_HUB }),
    prepare: installChannelNameNormalizer,
    resolveDirectUrl: resolveHuluDirectUrl
  },
  strategyName: "guideGrid"
};
