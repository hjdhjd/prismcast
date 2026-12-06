/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * managedPages.ts: The pages PrismCast manages: their registration and tracking, the stale-page sweep, and the logging a stream's page carries.
 */

import type { ChangeRejection, ConfigChange } from "../../config/settings/reactivity.ts";
import type { Config, Nullable } from "../../types/index.ts";
import type { Dialog, Page } from "puppeteer-core";
import { LOG, formatError, stripTrailingPunctuation } from "../../utils/index.ts";
import { TimerRegistry, systemClock } from "homebridge-plugin-utils";
import { AsyncLocalStorage } from "node:async_hooks";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import { evaluateStalePages } from "./pageStaleness.ts";
import { getAllStreams } from "../../streaming/registry.ts";
import { getBrowserInstance } from "../chrome/browserAccess.ts";
import { registerConfigChangeHandler } from "../../config/settings/reactivity.ts";

// The identity of the periodic sweep on the stale-page owner's registry.
const STALE_PAGE_SWEEP_KEY = "sweep";

/**
 * The stale-page owner: the registry its periodic sweep is armed on, which closes browser pages no active stream is using so a long session cannot exhaust
 * resources, and the clock the start received. The clock is kept beside the registry because a re-arm rebuilds the sweep's callback, which reads that clock.
 */
interface StalePageSweep {

  // The clock the sweep's interval arms on and whose monotonic reading each sweep judges staleness against.
  readonly clock: Clock;

  // The registry the sweep's interval lives on, disposed by the stop so the sweep can never outlive the owner.
  readonly timers: TimerRegistry;
}

// The running stale-page sweep. Null until started, and again once stopped.
let stalePageSweep: Nullable<StalePageSweep> = null;

/* We track pages that PrismCast creates to distinguish them from pages that might be opened by other means (manually by the user, by site popups, etc.). Only pages we
 * create should be subject to stale page cleanup. This prevents the cleanup from interfering with pages the user opened for debugging or pages created by
 * streaming sites for authentication flows.
 *
 * We use a WeakMap to associate Page objects with unique string IDs. The WeakMap allows garbage collection of Page objects when they're no longer referenced
 * elsewhere, while the ID strings provide stable identifiers for comparison and staleness tracking.
 */

// Counter for generating unique page IDs. Each managed page gets a unique ID when registered.
let managedPageIdCounter = 0;

// WeakMap from Page objects to their assigned unique IDs. Using a WeakMap allows the Page to be garbage collected when no longer referenced.
const pageToId = new WeakMap<Page, string>();

// Set of IDs for pages created by PrismCast. Pages are registered immediately after creation and unregistered during cleanup. Only pages with IDs in this set are
// candidates for stale page cleanup.
const managedPageIds = new Set<string>();

// Map from page ID to the sweep clock's monotonic reading when a page was first observed as potentially stale (not associated with an active stream). Pages must
// remain in this state for the configured grace period before being closed. This prevents race conditions where pages are briefly untracked during
// initialization or cleanup transitions.
const potentiallyStalePages = new Map<string, number>();

/* Set of IDs for pages an operation owns for its whole duration while nothing the cleanup walk reads records that ownership. Stream setup is one such owner: it
 * writes the registry's page reference only once it completes, which on a slow tune is long enough for the walk to see the page as unowned and close it out from
 * under the setup driving it. A channel discovery walk is another: its page is never a stream page, so no registry entry will ever speak for it, and the walk's
 * own cleanup is what releases it. Membership here exempts the page from staleness for exactly the window its owner holds it. An entry leaves the set when
 * unregisterManagedPage releases the page as its owner finishes, when the cleanup walk sees the registry record the ownership the mark stood in for, and when
 * clearPageTracking wipes the collections at the end of a browser session.
 */
const inFlightPageIds = new Set<string>();

/**
 * Registers a page as managed by PrismCast. This should be called immediately after creating a page via browser.newPage(). Registered pages are tracked for stale
 * page cleanup, while unregistered pages (manually opened, site popups, etc.) are left alone.
 *
 * Each registered page receives a unique ID that persists for the page's lifetime, read back through the Page reference by getManagedPageId. The staleness map,
 * the in-flight set and the stale page cleanup's decision core all work on this stable string key rather than on Page objects.
 * @param page - The Puppeteer Page to register.
 * @param options - Registration options. Set inFlight when an operation owns the page for its duration but nothing the stale page cleanup reads records that
 *   ownership - a stream setup that has not yet written its page into the registry, or a discovery walk whose page belongs to no stream at all - so the cleanup
 *   never closes a page out from under the operation driving it.
 */
export function registerManagedPage(page: Page, options: { inFlight?: boolean } = {}): void {

  // Generate a unique ID for this page.
  const pageId = "page-" + String(++managedPageIdCounter);

  // Associate the Page object with its ID.
  pageToId.set(page, pageId);

  // Track the ID as managed.
  managedPageIds.add(pageId);

  // Exempt the page from staleness for as long as the operation that owns it is in flight.
  if(options.inFlight) {

    inFlightPageIds.add(pageId);
  }
}

/**
 * Unregisters a page from PrismCast's management. This should be called when a page is being closed intentionally (during stream cleanup). Unregistering prevents the
 * stale page cleanup from racing with intentional page closure.
 * @param page - The Puppeteer Page to unregister.
 */
export function unregisterManagedPage(page: Page): void {

  const pageId = pageToId.get(page);

  if(pageId) {

    managedPageIds.delete(pageId);

    // Also remove from potentially stale tracking since we're intentionally closing it.
    potentiallyStalePages.delete(pageId);

    // Release any in-flight mark. The page is leaving our management, so the exemption it carried has nothing left to protect.
    inFlightPageIds.delete(pageId);

    // Note: We don't delete from pageToId because WeakMap handles cleanup automatically when the Page is garbage collected.
  }
}

/**
 * Gets the managed page ID for a page, if it exists.
 * @param page - The Puppeteer Page to look up.
 * @returns The page ID if the page is managed, undefined otherwise.
 */
function getManagedPageId(page: Page): string | undefined {

  return pageToId.get(page);
}

/**
 * Reports whether a page is still managed: registered, and not yet released by the owner retiring it. Every path that retires a stream's page releases it before
 * closing it, so a stream's page that is still managed is still its stream's page.
 * @param page - The Puppeteer Page to look up.
 * @returns True while the page is managed.
 */
function isManagedPage(page: Page): boolean {

  const pageId = getManagedPageId(page);

  return (pageId !== undefined) && managedPageIds.has(pageId);
}

/**
 * Discards every page-tracking collection. The ids they hold are scoped to one browser session's pages, so they mean nothing once that session ends and would
 * otherwise carry into the next one - which matters most for the scheduled restart, where the process lives on across the swap. Every path that ends a PUBLISHED
 * browser session routes through here, which is why the collections are cleared in one place rather than at each of those paths. A launch that is superseded
 * before it is ever published does not, and needs no clear: it never held stream pages, and its readiness-gate probe pages are released at their own registration
 * sites. The WeakMap needs no clear - it releases its entries when the Page objects are collected.
 */
export function clearPageTracking(): void {

  managedPageIds.clear();
  potentiallyStalePages.clear();
  inFlightPageIds.clear();
}

/**
 * Answers how many pages an operation holds in flight at the moment of the call, the count the restart's idleness decision reads.
 * @returns The number of pages held in flight.
 */
export function getInFlightPageCount(): number {

  return inFlightPageIds.size;
}

/**
 * Installs the listeners that log what a stream's page hits and nothing else reports: a renderer crash, which Puppeteer delivers as the page's error event, and a
 * dialog the page opens.
 *
 * Puppeteer emits a page's events from its CDP session's callbacks, outside any stream's context, so each handler is bound to the context the install runs in,
 * the stream's own, and its line carries the stream's prefix. A page keeps its listeners until it closes, and a swap or a teardown releases a stream's page from
 * management before any close of its own, so each handler logs only while the page is still managed...a page a replacement swapped out or a teardown retired says
 * nothing about the stream that left it. A renderer crash reverses that order, as the health monitor closes the crashed page while it is still managed and the swap
 * or the teardown releases it afterward, and nothing depends on the order there: the crash's line is written as the event fires, and a closed page raises nothing
 * further.
 * @param page - The stream's page, already registered as managed.
 */
export function installStreamPageLogging(page: Page): void {

  // Puppeteer raises the error event for a renderer crash alone, with a fixed message, so the line carries no cause.
  page.on("error", AsyncLocalStorage.bind((): void => {

    if(isManagedPage(page)) {

      LOG.warn("The stream's page crashed its renderer.");
    }
  }));

  /* A dialog is read and left open. Puppeteer answers one only when a listener calls accept or dismiss, and this listener calls neither, so the page goes on
   * exactly as it would with no listener at all...answering would change what the site does next. The type takes its article, and the site's own message is
   * quoted on the warning's one line, its line breaks collapsed to single spaces, without its trailing punctuation, which the sentence supplies, and left out
   * when it is empty.
   */
  page.on("dialog", AsyncLocalStorage.bind((dialog: Dialog): void => {

    if(!isManagedPage(page)) {

      return;
    }

    const type = dialog.type();
    const article = /^[aeiou]/.test(type) ? "an" : "a";
    const message = stripTrailingPunctuation(dialog.message().trim().replace(/\s*[\r\n]+\s*/g, " "));

    if(message.length === 0) {

      LOG.warn("The stream's page opened %s %s dialog, which is left unanswered.", article, type);

      return;
    }

    LOG.warn("The stream's page opened %s %s dialog, which is left unanswered. It says \"%s\".", article, type, message);
  }));
}

/* Over time, browser pages (tabs) may accumulate if cleanup fails during stream termination. This can happen due to race conditions, errors during cleanup, or
 * edge cases in stream lifecycle management. Each orphaned page consumes memory and may continue running JavaScript, so we periodically clean them up.
 *
 * The cleanup has several safeguards to prevent closing pages that shouldn't be closed:
 *
 * 1. Only managed pages: We only consider pages that PrismCast created (tracked in managedPageIds). Pages opened manually by the user for debugging, or pages opened
 *    by streaming sites (OAuth popups, etc.) are left alone.
 *
 * 2. Managed page IDs: Each managed page is assigned a string ID ("page-" plus a counter) by registerManagedPage and read back through the Page reference by
 *    getManagedPageId. The staleness map, the in-flight set and the decision core all work on these stable string keys rather than on Page objects.
 *
 * 3. Grace period: Pages must be observed as potentially stale for a configurable grace period before being closed. This handles race conditions where pages are
 *    briefly untracked during stream initialization or cleanup.
 *
 * 4. Minimum page preservation: We always keep at least one page open to prevent Chrome from exiting.
 *
 * 5. In-flight exemption: Pages an operation still holds (tracked in inFlightPageIds) are never considered stale. The registry records a stream's page only once
 *    setup completes, and a discovery page reaches the registry at no point at all, so without this a slow tune or a running walk would lose its own page.
 *
 * The safeguards are expressed as rules in browser/window/pageStaleness.ts, which decides from a snapshot what to close, track, forget, and unmark. This function is the
 * I/O shell around that decision: it reads Chrome's page list, applies the decision to the tracking collections, and performs the closes.
 */

/**
 * Cleans up browser pages that are not associated with active streams. This function runs periodically to catch any pages that were not properly closed during
 * stream termination.
 *
 * The cleanup uses a multi-stage filtering process:
 * 1. Only consider pages we created (in managedPageIds)
 * 2. Exclude pages associated with active streams, and pages an operation still holds in flight
 * 3. Apply a grace period before closing (to handle race conditions)
 * 4. Preserve at least one page to keep the browser alive
 * @param now - The interval clock's monotonic reading the sweep judges staleness against, so the staleness clocks this sweep starts and the ones it later reads
 * are stamped on one time source and a change of the system clock moves no page's grace.
 */
export async function cleanupStalePages(now: number): Promise<void> {

  // Guard against calling this when no ready browser is running.
  const browser = getBrowserInstance();

  if(!browser?.connected) {

    return;
  }

  try {

    const pages = await browser.pages();

    // If there's only one page or fewer, we must preserve it to keep the browser alive. Don't attempt cleanup.
    if(pages.length <= 1) {

      return;
    }

    // Build a set of page IDs for pages currently in use by active streams.
    const activePageIds = new Set<string>();

    for(const streamInfo of getAllStreams()) {

      if(streamInfo.page) {

        const pageId = getManagedPageId(streamInfo.page);

        if(pageId) {

          activePageIds.add(pageId);
        }
      }
    }

    // Project the browser's pages into the shape the decision core reads: the managed ids in the browser's own order, with undefined standing in for pages we
    // did not create, plus a lookup back to the Page objects so the ids it returns can be resolved to something closable.
    const idToPage = new Map<string, Page>();
    const pageIds: (string | undefined)[] = [];

    for(const page of pages) {

      const pageId = getManagedPageId(page);

      pageIds.push(pageId);

      if(pageId !== undefined) {

        idToPage.set(pageId, page);
      }
    }

    // The staleness judgment - clocks, exemptions, the dead-entry sweep, and the preserve-one budget - belongs to the pure core; this function only carries it out.
    const actions = evaluateStalePages({ activePageIds, gracePeriodMs: CONFIG.recovery.stalePageGracePeriod, inFlightPageIds, now, pageIds,
      staleFirstSeen: potentiallyStalePages });

    // Bring the tracking collections in line with the decision before any close runs, so a close that fails cannot leave the bookkeeping half-applied.
    for(const pageId of actions.forgetTrackedIds) {

      potentiallyStalePages.delete(pageId);
    }

    for(const pageId of actions.startTrackingIds) {

      potentiallyStalePages.set(pageId, now);
    }

    for(const pageId of actions.clearInFlightIds) {

      inFlightPageIds.delete(pageId);
    }

    let closedCount = 0;

    for(const pageId of actions.closeIds) {

      // Every id the core returns for closing came from the page list built above, so this resolves; the check is what narrows it to a Page.
      const page = idToPage.get(pageId);

      if(!page) {

        continue;
      }

      try {

        // Unregister the page before closing to prevent any race with re-registration.
        managedPageIds.delete(pageId);

        potentiallyStalePages.delete(pageId);

        // eslint-disable-next-line no-await-in-loop
        await page.close();

        closedCount++;
      } catch(_error) {

        // Page may have already been closed between our check and the close attempt. This is expected in race conditions.
      }
    }

    // Log only if we actually closed something, to avoid log spam from idle cleanup runs.
    if(closedCount > 0) {

      LOG.debug("browser:lifecycle", "Cleaned up %s stale page(s).", closedCount);
    }
  } catch(error) {

    // Cleanup failure is not critical - log it at debug level and let the next interval retry.
    LOG.debug("browser:lifecycle", "Stale page cleanup failed: %s.", formatError(error));
  }
}

/**
 * Arms the stale-page sweep's interval on the owner's registry: cleanupStalePages at the owner's clock's monotonic reading, every interval. Arming under the sweep's key
 * replaces an interval already armed there, so a re-arm leaves one sweep, on the new cadence from the moment it is armed.
 * @param sweep - The running stale-page owner.
 * @param interval - Milliseconds between sweeps.
 */
function armStalePageSweep(sweep: StalePageSweep, interval: number): void {

  sweep.timers.setInterval(STALE_PAGE_SWEEP_KEY, () => { void cleanupStalePages(sweep.clock.monotonic()); }, interval);
}

/**
 * Starts the periodic stale page cleanup. This should be called once during server startup, after the browser is initialized. The sweep runs indefinitely until
 * stopStalePageCleanup() is called (typically during graceful shutdown), and a saved interval re-arms it through applyStalePageCleanupChanges(). A second start
 * while one is running changes nothing.
 * @param clock - The clock the sweep's interval arms on and whose monotonic reading each sweep judges staleness against, so the cadence and the judgment share
 * one time source. Defaults to the system clock.
 */
export function startStalePageCleanup(clock: Clock = systemClock): void {

  if(stalePageSweep) {

    return;
  }

  const sweep: StalePageSweep = { clock, timers: new TimerRegistry({ clock }) };

  armStalePageSweep(sweep, CONFIG.recovery.stalePageCleanupInterval);

  stalePageSweep = sweep;
}

/**
 * Stops the periodic stale page cleanup. This should be called during graceful shutdown to prevent the sweep from running after we've started shutting down the
 * browser and streams. Disposing the registry drains the interval, and a stop with nothing running is a no-op.
 */
export function stopStalePageCleanup(): void {

  stalePageSweep?.timers.dispose();
  stalePageSweep = null;
}

/**
 * Re-arms the running stale-page sweep at a saved cleanup interval. The re-arm restarts the cadence from the save, so the next sweep runs one full interval after
 * it, and the grace period needs nothing here, because each sweep already reads it when it runs. The handler reads the running sweep and never creates one, so a
 * save before the boot's start or after the stop arms nothing, and a save can never resurrect a stopped sweep. The interval comes from the candidate, because
 * the reconcile commits CONFIG only after its handlers run. Re-arming cannot fail, so the handler refuses nothing.
 * @param _changes - The change to the cleanup interval; the candidate carries the interval, so the handler reads that instead.
 * @param next - The candidate running configuration.
 * @returns No rejections.
 */
export async function applyStalePageCleanupChanges(_changes: readonly ConfigChange[], next: Readonly<Config>): Promise<readonly ChangeRejection[]> {

  if(stalePageSweep) {

    const interval = next.recovery.stalePageCleanupInterval;

    armStalePageSweep(stalePageSweep, interval);
    LOG.debug("browser:lifecycle", "Stale page cleanup re-armed at %d ms.", interval);
  }

  return [];
}

// Module-load side effect: register the handler once per process, as every config-change handler registers, so it is in place before the first save can reach
// the reconcile.
registerConfigChangeHandler("recovery.stalePageCleanupInterval", applyStalePageCleanupChanges);
