/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageWait.ts: The one wait PrismCast holds on a page, ending on the page's readiness or giving up once the page stops making progress.
 */

import type { Frame, HTTPRequest, HTTPResponse, Page } from "puppeteer-core";
import { LOG, formatProseDuration, isNavigationTimeoutError } from "../../utils/index.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import { PAGE_WAIT_LIMIT_MS } from "../../types/index.ts";

/* A page wait ends when its readiness arrives, and gives up only when the page has shown no progress for the wait's stall window or the wait's ceiling has
 * arrived. A fixed timeout stands in for readiness and cuts a page that is still working, which is what a slow provider's guide meets on a
 * fresh profile; progress is what tells a page still working apart from one that has stopped, so the wait reads it rather than a clock alone.
 *
 * A page shows progress while its main document is still loading, and while any of its frames makes a request or gets a response. Loading starts with the
 * main frame's navigation request and ends at the page's load event, but only once the main frame has committed that navigation: the load event names no
 * navigation, so a load the previous document fires after a new navigation has started must not end it. A navigation request that fails, or whose response
 * commits no document (No Content, Reset Content), will fire no load, so it ends loading there and the stall window runs from that point. A wait that attaches
 * to a page whose navigation was started by someone else cannot have seen that navigation's request, so it asks the page once for its document's readiness,
 * and whatever the page's events have said by the time the answer arrives outranks it, because the answer may describe a document that has since been left.
 *
 * Readiness is the caller's, handed in as a function of one slice: a signal that ends the slice and the slice's length. A Puppeteer wait is one pending
 * protocol command, so a wait longer than the protocol limit allows would be cut by that limit as a failure; a wait whose ceiling lies past PAGE_WAIT_LIMIT_MS
 * therefore runs its readiness in slices of that length, calling it again each time a slice ends while neither the stall nor the ceiling has come. A readiness
 * that is one promise created once - a goto, a reload - ignores its slice and is raced whole, and the loads that take one hold their ceilings at the limit, so
 * they never reach a second slice.
 *
 * Every listener, timer, slice and read the wait starts is ended on every exit, and every promise it abandons is handled where it is created, so a goto that
 * rejects after the wait gave up on it reaches no unhandled-rejection log.
 */

// The statuses a main-frame navigation can be answered with that commit no document, so the navigation fires no load event: No Content and Reset Content.
const UNCOMMITTED_STATUSES = [ 204, 205 ];

/**
 * One slice of a wait's readiness.
 */
export interface PageWaitSlice {

  // Aborts when the slice ends: at its length, or when the wait itself ends. A Puppeteer wait takes this signal with a timeout of 0, so the slice rather than a
  // timer of Puppeteer's own ends it.
  readonly signal: AbortSignal;

  // The slice's length in milliseconds, at most PAGE_WAIT_LIMIT_MS, for a readiness that can bound itself only by a duration.
  readonly timeoutMs: number;
}

/**
 * Options for waitForPage().
 */
export interface PageWaitOptions<T> {

  // The longest the wait runs, in milliseconds, whatever progress the page shows.
  readonly ceilingMs: number;

  // The clock the stall window, the ceiling and the slices run on, each window measured as a difference of its monotonic readings. Defaults to the system clock;
  // a test passes a virtual clock and advances it.
  readonly clock?: Clock;

  // What the wait is for, as a noun phrase its give-up and its log lines name, such as "the page at https://example.com/ to load".
  readonly describe: string;

  // The page the wait watches.
  readonly page: Page;

  // Resolves once the page is ready. It is handed one slice and called again for each slice that ends while the wait runs on, and a rejection propagates unless
  // the slice it was handed had ended, which the wait reads from the slice's signal.
  readonly ready: (slice: PageWaitSlice) => Promise<T>;

  // The address the wait's load requested, which the load's description names. A reload and a guide wait leave it unset, their descriptions naming no address.
  readonly requestedUrl?: string;

  // The caller's own signal, whose abort ends the wait with its reason.
  readonly signal?: AbortSignal;

  // How long the page may show no progress before the wait gives up, in milliseconds.
  readonly stallMs: number;

  // Whether the readiness issues the page's navigation itself, as a load's goto and a reload do. The navigation's own request then marks the page loading, so
  // the wait skips its read of the document's readiness. Defaults to false.
  readonly startsNavigation?: boolean;
}

/**
 * Why a wait gave up: the page showed no progress for its stall window, or its ceiling arrived.
 */
export type PageWaitGiveUp = "ceiling" | "stalled";

/**
 * The last thing the page did before a wait gave up: what it touched and how long before the give-up.
 */
export interface PageActivity {

  readonly ageMs: number;
  readonly url: string;
}

/**
 * What a give-up is built from.
 */
export interface PageWaitErrorOptions {

  // What the wait was for.
  readonly describe: string;

  // How long the wait had run when it gave up, in milliseconds.
  readonly elapsedMs: number;

  // Why the wait gave up.
  readonly kind: PageWaitGiveUp;

  // The page's last activity, or null when the wait saw none.
  readonly lastActivity: Nullable<PageActivity>;

  // The address the wait's load requested, when the wait was a load's.
  readonly requestedUrl?: string;

  // The window that ran out, in milliseconds: the stall window for a stall, the ceiling for a ceiling.
  readonly windowMs: number;
}

/**
 * A page wait that gave up. Its message names what was awaited and the page's last activity. It is no TimeLimitError, the type the stream failure
 * classification reads PrismCast's own time limits by, because a page that stopped making progress is the site's failure rather than a capture fault.
 */
export class PageWaitError extends Error {

  public readonly describe: string;

  public readonly elapsedMs: number;

  public readonly kind: PageWaitGiveUp;

  public readonly lastActivity: Nullable<PageActivity>;

  public constructor({ describe, elapsedMs, kind, lastActivity, requestedUrl, windowMs }: PageWaitErrorOptions) {

    const what = (kind === "stalled") ? ("The page made no progress for " + formatProseDuration(windowMs) + " while waiting for " + describe) :
      ("The wait for " + describe + " reached its " + formatProseDuration(windowMs, { beforeNoun: true }) + " limit");

    // A load's description already names the address it requested, so the last activity names its own address only where that differs, as a redirect's does.
    const activity = lastActivity ? ("the page's last activity was " + formatProseDuration(lastActivity.ageMs) + " earlier" +
      ((lastActivity.url === requestedUrl) ? "" : (", at " + lastActivity.url))) : "the page showed no activity";

    super(what + "; " + activity + ".");

    this.describe = describe;
    this.elapsedMs = elapsedMs;
    this.kind = kind;
    this.lastActivity = lastActivity;
    this.name = "PageWaitError";
  }
}

/**
 * Answers whether an error is a page wait's give-up.
 * @param error - The error to check.
 * @returns True when the error is a PageWaitError.
 */
export function isPageWaitError(error: unknown): error is PageWaitError {

  return error instanceof PageWaitError;
}

/**
 * Answers whether a failure is a wait on the page that gave up: the page wait's give-up, a Puppeteer wait's timeout, or a failure carrying one of those as its
 * cause, as a provider's route names the wait it gave up on. The navigate step states such a give-up in its own lapse and a reload goes on past one, so each
 * reads the same give-ups here and every other failure, a closed page or a refused load among them, stays a failure of its own.
 * @param error - The error to check.
 * @returns True when the error or its cause is a wait's give-up.
 */
export function isPageGiveUp(error: unknown): boolean {

  const isWaitGiveUp = (candidate: unknown): boolean => isPageWaitError(candidate) || isNavigationTimeoutError(candidate);

  return isWaitGiveUp(error) || ((error instanceof Error) && isWaitGiveUp(error.cause));
}

// What the wait has learned of the page, one record every listener writes, because the listeners and the timers are closures whose writes the compiler's
// narrowing of a local cannot see.
interface PageWatch {

  // The page's last activity and when it came, as the clock's monotonic reading.
  activity: Nullable<{ readonly at: number; readonly url: string }>;

  // Whether the main frame has committed the navigation the page is loading.
  committed: boolean;

  // Whether the page's main document is loading.
  loading: boolean;

  // The main-frame navigation request the page is loading, when the wait saw it.
  navigation: Nullable<HTTPRequest>;

  // When the page last showed progress, as the clock's monotonic reading: the point the stall window runs from.
  progressAt: number;

  // Whether a navigation event has spoken for the main document's state, which outranks the answer of the readiness read.
  settled: boolean;

  // The stall check, armed while the page is not loading.
  stallTimer: Nullable<Disposable>;
}

/**
 * Waits for a page to become ready, giving up only when the page has shown no progress for the stall window or the ceiling arrives. A give-up throws a
 * PageWaitError and logs it under browser:pageWait at debug, so each caller keeps its own level and line; a page that closes ends the wait with an error naming
 * the closed target; and the caller's signal ends it with the signal's reason.
 * @param options - The page, the readiness, the windows and the clock. See PageWaitOptions.
 * @returns What the readiness resolved with.
 * @throws PageWaitError when the page stalls or the ceiling arrives, and the readiness's own rejection otherwise.
 */
export async function waitForPage<T>(options: PageWaitOptions<T>): Promise<T> {

  const { ceilingMs, clock = systemClock, describe, page, ready, requestedUrl, signal, stallMs, startsNavigation = false } = options;

  signal?.throwIfAborted();

  const startedAt = clock.monotonic();
  const lifetime = new AbortController();
  const ending = Promise.withResolvers<never>();
  const watch: PageWatch = { activity: null, committed: false, loading: false, navigation: null, progressAt: startedAt, settled: false, stallTimer: null };

  // Ends the wait once, with the error its race rejects with. The lifetime's abort ends the slice and the readiness read the wait started.
  const end = (error: unknown): void => {

    if(lifetime.signal.aborted) {

      return;
    }

    ending.reject(error);
    lifetime.abort();
  };

  const giveUp = (kind: PageWaitGiveUp): void => {

    const now = clock.monotonic();
    const lastActivity = watch.activity && { ageMs: now - watch.activity.at, url: watch.activity.url };
    const error = new PageWaitError({ describe, elapsedMs: now - startedAt, kind, lastActivity, requestedUrl,
      windowMs: (kind === "stalled") ? stallMs : ceilingMs });

    LOG.debug("browser:pageWait", "%s", error.message);
    end(error);
  };

  /* The stall check fires when the window from the last progress would run out, and re-arms for the remainder when progress came since. Activity only moves the
   * point the window runs from, so a busy page costs a timestamp per event rather than a timer. While the page loads the check stands down, and the end of
   * loading arms it again.
   */
  const armStall = (): void => {

    watch.stallTimer = clock.schedule(checkStall, Math.max(0, (watch.progressAt + stallMs) - clock.monotonic()));
  };

  const checkStall = (): void => {

    watch.stallTimer = null;

    if(watch.loading) {

      return;
    }

    if((clock.monotonic() - watch.progressAt) >= stallMs) {

      giveUp("stalled");

      return;
    }

    armStall();
  };

  const noteActivity = (url: string): void => {

    watch.progressAt = clock.monotonic();
    watch.activity = { at: watch.progressAt, url };
  };

  const endLoading = (): void => {

    watch.committed = false;
    watch.loading = false;
    watch.navigation = null;
    watch.settled = true;

    if(!watch.stallTimer) {

      armStall();
    }
  };

  const onRequest = (request: HTTPRequest): void => {

    noteActivity(request.url());

    if(request.isNavigationRequest() && (request.frame() === page.mainFrame())) {

      watch.committed = false;
      watch.loading = true;
      watch.navigation = request;
      watch.settled = true;
    }
  };

  // The status is read ahead of the request, because only an uncommitted answer can end loading and every other response is activity alone.
  const onResponse = (response: HTTPResponse): void => {

    noteActivity(response.url());

    if(watch.loading && UNCOMMITTED_STATUSES.includes(response.status()) && (response.request() === watch.navigation)) {

      endLoading();
    }
  };

  const onRequestFinished = (request: HTTPRequest): void => {

    noteActivity(request.url());
  };

  const onRequestFailed = (request: HTTPRequest): void => {

    noteActivity(request.url());

    if(watch.loading && (request === watch.navigation)) {

      endLoading();
    }
  };

  const onFrameNavigated = (frame: Frame): void => {

    noteActivity(frame.url());

    if(frame === page.mainFrame()) {

      watch.committed = watch.loading;
      watch.settled = true;
    }
  };

  const onLoad = (): void => {

    noteActivity(page.url());
    watch.settled = true;

    if(watch.loading && watch.committed) {

      endLoading();
    }
  };

  const onClose = (): void => {

    end(new Error("Target closed while waiting for " + describe + "."));
  };

  const onAbort = (): void => {

    end(signal?.reason);
  };

  page.on("close", onClose);
  page.on("framenavigated", onFrameNavigated);
  page.on("load", onLoad);
  page.on("request", onRequest);
  page.on("requestfailed", onRequestFailed);
  page.on("requestfinished", onRequestFinished);
  page.on("response", onResponse);
  signal?.addEventListener("abort", onAbort, { once: true });

  const ceilingTimer = clock.schedule((): void => { giveUp("ceiling"); }, ceilingMs);

  armStall();

  // A navigation someone else started was requested before this wait could see it, so the document's own readiness is read once. The read runs beside the
  // readiness rather than ahead of it, ends with the wait, and decides nothing when it fails or when a navigation event has spoken first.
  if(!startsNavigation) {

    void waitWithSignal((async (): Promise<DocumentReadyState> => page.evaluate((): DocumentReadyState => document.readyState))(), lifetime.signal)
      .then((state: DocumentReadyState): void => {

        if(!watch.settled && (state !== "complete")) {

          watch.committed = true;
          watch.loading = true;
        }
      }, (): void => { /* A failed read leaves the page's state as the events have it. */ });
  }

  try {

    for(;;) {

      const remainingMs = ceilingMs - (clock.monotonic() - startedAt);
      const slice = (remainingMs > PAGE_WAIT_LIMIT_MS) ? new AbortController() : null;
      const sliceTimer = slice ? clock.schedule((): void => { slice.abort(); }, PAGE_WAIT_LIMIT_MS) : null;
      const sliceSignal = slice ? AbortSignal.any([ lifetime.signal, slice.signal ]) : lifetime.signal;
      const pending = (async (): Promise<T> => ready({ signal: sliceSignal, timeoutMs: Math.min(remainingMs, PAGE_WAIT_LIMIT_MS) }))();

      void pending.catch((): void => { /* The race below reads the outcome, and a readiness the wait abandoned has no reader left. */ });

      try {

        // eslint-disable-next-line no-await-in-loop -- Each slice runs only once the one before it has ended.
        return await Promise.race([ pending, ending.promise ]);
      } catch(error) {

        // A slice that ended on its own length leaves the wait running, so the readiness is asked again; every other rejection ends the wait.
        if(!lifetime.signal.aborted && (slice?.signal.aborted ?? false)) {

          continue;
        }

        throw error;
      } finally {

        sliceTimer?.[Symbol.dispose]();
      }
    }
  } finally {

    lifetime.abort();
    ceilingTimer[Symbol.dispose]();
    watch.stallTimer?.[Symbol.dispose]();
    signal?.removeEventListener("abort", onAbort);
    page.off("close", onClose);
    page.off("framenavigated", onFrameNavigated);
    page.off("load", onLoad);
    page.off("request", onRequest);
    page.off("requestfailed", onRequestFailed);
    page.off("requestfinished", onRequestFinished);
    page.off("response", onResponse);
  }
}
