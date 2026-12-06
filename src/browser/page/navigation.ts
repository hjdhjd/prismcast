/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * navigation.ts: Document-load primitives for PrismCast's page navigation.
 */

import type { DocumentLoadBudget, Nullable } from "../../types/index.ts";
import type { Frame, HTTPRequest, HTTPResponse, Page } from "puppeteer-core";
import { LOG, formatProseDuration, isNavigationTimeoutError } from "../../utils/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import { PAGE_WAIT_LIMIT_MS } from "../../types/index.ts";
import { systemClock } from "homebridge-plugin-utils";
import { waitForPage } from "./pageWait.ts";

/* Every document PrismCast loads goes through the functions below, putting a page on a URL and reloading the page it is on: the tune path's navigations,
 * the Hulu and HBO Max navigators' loads, the watch pages and guides a provider loads for itself and the guide recovery's reload, the background page a guide
 * walk or a session renewal opens and the walk's retry reload, the login tab, and a static capture's single load. They live in a leaf module so that the
 * strategy-aware navigation in playback.ts, a provider's own route into its guide and every other load share one implementation of how a load ends and when it
 * gives up, rather than each growing its own copy.
 *
 * The module holds mechanism only. Which route a page takes - the plain document load or a provider's own entry - is playback.ts's decision, and what a provider
 * does inside its route is the provider's. Nothing here reads a profile or knows a strategy.
 */

/**
 * The ceiling a document load waits under when its caller sets none, in milliseconds: the length of Puppeteer's own default navigation timeout, so a load
 * with no budget of its own, the monitor's re-tune among them, waits at most as long as a goto under Puppeteer's defaults would.
 */
export const DOCUMENT_LOAD_CEILING_MS = 30000;

/**
 * How far past a load's ceiling Puppeteer's own timer for its navigation runs, in milliseconds. Puppeteer releases a navigation's lifecycle watcher only once
 * the navigation settles, and on a page that never fires load, Hulu's hub among them, a navigation the load has finished with settles only by that timer. The
 * margin keeps the page wait's ceiling first, so the page wait alone decides when a load gives up and how.
 */
export const NAVIGATION_RELEASE_MARGIN_MS = 1000;

// The settle's measure of a quiet network: at most this many requests in flight, for this long. Chrome's network-almost-idle reads the same two numbers.
const SETTLE_CONCURRENCY = 2;
const SETTLE_IDLE_MS = 500;

/**
 * Where a document load ends. "load" ends at the page's load event. "domcontentloaded" ends at the main frame's own DOMContentLoaded once the load's navigation
 * has committed, rather than at a goto's lifecycle wait, which also waits on every child frame and so never ends on a page one of whose frames never reports it.
 * "networkIdle" ends there too and then settles the network, bounded: at most SETTLE_CONCURRENCY requests in flight for SETTLE_IDLE_MS, by Puppeteer's count of
 * the page's requests. That approximates Chrome's network-almost-idle without matching it, since Puppeteer counts a request done at its response's headers, a
 * long-lived response included, and keeps its count of the requests in flight from the page's creation, while the quiet window starts with the settle.
 */
export type DocumentReadiness = "domcontentloaded" | "load" | "networkIdle";

/**
 * How a document load waits: where it ends, with the caller's budget. The profile's own preference on the generic path; a provider that owns its route states
 * the readiness for its site.
 */
export interface DocumentLoadOptions extends DocumentLoadBudget {

  // Where the load ends. See DocumentReadiness.
  readonly readiness: DocumentReadiness;
}

/**
 * Answers the ceiling a reload waits under: the navigation timeout, held at or under PAGE_WAIT_LIMIT_MS. The first tune's reload forecast reads the same answer,
 * so the reload it forecasts and the reload it runs are bounded alike, whichever route the reload takes.
 * @returns The reload's ceiling, in milliseconds.
 */
export function documentReloadCeilingMs(): number {

  return Math.min(CONFIG.streaming.navigationTimeout, PAGE_WAIT_LIMIT_MS);
}

/**
 * Puts the page on the given URL and waits for it to reach the readiness the options name, through the page wait: the load holds while the page makes
 * progress, and gives up only when the page stalls or its ceiling arrives. The goto is issued once, its own Puppeteer timer NAVIGATION_RELEASE_MARGIN_MS past
 * the ceiling, so the page wait alone decides how long it may take and Puppeteer still releases the navigation once the load is done with it. A network-idle
 * load settles its network once its document has parsed, bounded by the least of the navigation timeout, what is left of the ceiling less one SETTLE_IDLE_MS
 * and the stall window, and a settle that lapses warns once and the load returns, because a page whose connections never quiet has very often rendered its
 * player anyway.
 * @param page - The Puppeteer page object.
 * @param url - The URL to load.
 * @param options - The readiness, and the caller's ceiling and clock. The ceiling defaults to DOCUMENT_LOAD_CEILING_MS and is held at or under
 *   PAGE_WAIT_LIMIT_MS, so no load runs into the protocol limit.
 * @throws PageWaitError when the page stalls or the ceiling arrives, and the navigation's own failure otherwise.
 */
export async function loadDocument(page: Page, url: string, options: DocumentLoadOptions): Promise<void> {

  const { ceilingMs = DOCUMENT_LOAD_CEILING_MS, clock = systemClock, readiness } = options;

  await waitForDocument({ ceilingMs: Math.min(ceilingMs, PAGE_WAIT_LIMIT_MS), clock, describe: "the page at " + url + " to load",
    navigate: async (timeout: number): Promise<Nullable<HTTPResponse>> => page.goto(url, { timeout }), page, readiness, requestedUrl: url });
}

/**
 * Reloads the page it is handed and waits as a load of the same readiness does, under documentReloadCeilingMs(). A give-up throws, as a load's does, and the
 * caller decides whether a page that did not finish reloading is one to go on with.
 * @param page - The Puppeteer page object.
 * @param options - The readiness, and the caller's clock.
 * @throws PageWaitError when the page stalls or the ceiling arrives, and the reload's own failure otherwise.
 */
export async function reloadDocument(page: Page, options: Omit<DocumentLoadOptions, "ceilingMs">): Promise<void> {

  const { clock = systemClock, readiness } = options;

  await waitForDocument({ ceilingMs: documentReloadCeilingMs(), clock, describe: "the page to reload",
    navigate: async (timeout: number): Promise<Nullable<HTTPResponse>> => page.reload({ timeout, waitUntil: "load" }), page, readiness });
}

/**
 * What a load or a reload hands the one wait they share.
 */
interface DocumentWaitOptions {

  // The longest the wait runs, in milliseconds, at or under PAGE_WAIT_LIMIT_MS.
  readonly ceilingMs: number;

  // The clock the page wait and the settle's remainder run on, the remainder read as a difference of its monotonic readings.
  readonly clock: Clock;

  // What the wait is for, as the page wait's give-up names it.
  readonly describe: string;

  // Issues the navigation with Puppeteer's own timer at the timeout it is handed, resolving at the page's load event. It is called once.
  readonly navigate: (timeout: number) => Promise<Nullable<HTTPResponse>>;

  // The page the navigation runs on.
  readonly page: Page;

  // Where the load ends.
  readonly readiness: DocumentReadiness;

  // The address a load requested, which its description names, so the page wait's give-up names the last activity's address only where it differs. A
  // reload's description names no address, so it leaves this unset.
  readonly requestedUrl?: string;
}

/**
 * Runs a load or a reload through the page wait to its readiness, then settles the network when the readiness asks for it. The settle runs once the page wait
 * has returned, so it never races that wait's ceiling or its stall window. Its bound stops one SETTLE_IDLE_MS short of what is left of the ceiling, so a
 * settle that lapses returns strictly inside the ceiling: a caller bounding the load at that same length, the navigate step's attempt among them, sees the load
 * return rather than its own bound lapse, and a reload stays inside the ceiling its forecast reads.
 * @param options - The navigation, the page, the readiness, the ceiling, the clock and the wait's description. See DocumentWaitOptions.
 */
async function waitForDocument({ ceilingMs, clock, describe, navigate, page, readiness, requestedUrl }: DocumentWaitOptions): Promise<void> {

  const startedAt = clock.monotonic();
  const navigation = async (): Promise<Nullable<HTTPResponse>> => navigate(ceilingMs + NAVIGATION_RELEASE_MARGIN_MS);

  // The readiness is built once and raced whole. A load's ceiling never passes the page wait's limit, so the wait runs one slice and asks for it once.
  let ready: Nullable<Promise<unknown>> = null;

  await waitForPage({

    ceilingMs,
    clock,
    describe,
    page,
    ready: async ({ signal }): Promise<unknown> => {

      ready ??= (readiness === "load") ? navigation() : untilMainFrameParsed(page, navigation, signal);

      return ready;
    },
    requestedUrl,
    stallMs: CONFIG.streaming.videoTimeout,
    startsNavigation: true
  });

  if(readiness === "networkIdle") {

    await settleNetwork(page, Math.min(CONFIG.streaming.navigationTimeout, ceilingMs - (clock.monotonic() - startedAt) - SETTLE_IDLE_MS, CONFIG.streaming.videoTimeout));
  }
}

/**
 * Issues a navigation and resolves once the main frame's own document has parsed, or at the page's load event when that comes first. Puppeteer raises the
 * page's DOMContentLoaded for the main frame alone, while a goto's lifecycle wait also waits on every child frame that has started loading, and one of Hulu's
 * hub frames never reports it. The event counts only once the main frame has committed this navigation - its navigation request, then its frame-navigated
 * event, the rule the page wait marks loading by - so a DOMContentLoaded the previous document fires while the navigation is still in flight ends nothing.
 *
 * The navigation runs on toward the load event, and its rejection before the document parsed is the load's failure. Once the document has parsed it is
 * abandoned, still subscribed to by the race here, so a rejection after that is handled, its own timer's lapse past the ceiling among them. The listeners leave
 * when the readiness settles, or when the wait's signal ends it first.
 * @param page - The Puppeteer page object.
 * @param navigate - Issues the navigation.
 * @param signal - The page wait's signal, which ends with the wait.
 */
async function untilMainFrameParsed(page: Page, navigate: () => Promise<Nullable<HTTPResponse>>, signal: AbortSignal): Promise<void> {

  const parsed = Promise.withResolvers<undefined>();
  let committed = false;
  let requested = false;

  const onRequest = (request: HTTPRequest): void => {

    if(request.isNavigationRequest() && (request.frame() === page.mainFrame())) {

      committed = false;
      requested = true;
    }
  };

  const onFrameNavigated = (frame: Frame): void => {

    if(requested && (frame === page.mainFrame())) {

      committed = true;
    }
  };

  const onDomContentLoaded = (): void => {

    if(committed) {

      parsed.resolve(undefined);
    }
  };

  const detach = (): void => {

    signal.removeEventListener("abort", detach);
    page.off("domcontentloaded", onDomContentLoaded);
    page.off("framenavigated", onFrameNavigated);
    page.off("request", onRequest);
  };

  page.on("domcontentloaded", onDomContentLoaded);
  page.on("framenavigated", onFrameNavigated);
  page.on("request", onRequest);
  signal.addEventListener("abort", detach, { once: true });

  try {

    await Promise.race([ navigate(), parsed.promise ]);
  } finally {

    detach();
  }
}

/**
 * Waits for a loaded page's network to settle, bounded, and continues either way. A settle with no time left is skipped, since Puppeteer reads a timeout of 0
 * as no timeout at all; otherwise it ends at its bound or at the page's close, which Puppeteer's own wait watches for.
 * @param page - The loaded page.
 * @param settleMs - The settle's bound, in milliseconds.
 */
async function settleNetwork(page: Page, settleMs: number): Promise<void> {

  if(settleMs <= 0) {

    return;
  }

  try {

    await page.waitForNetworkIdle({ concurrency: SETTLE_CONCURRENCY, idleTime: SETTLE_IDLE_MS, timeout: settleMs });
  } catch(error) {

    // The bound's lapse is a page that kept its connections busy, which the load goes on past; every other failure, the page's close among them, propagates.
    if(!isNavigationTimeoutError(error)) {

      throw error;
    }

    LOG.warn("The network on the page at %s did not settle within %s, so the load continues with the page as it stands.", page.url(),
      formatProseDuration(settleMs));
  }
}
