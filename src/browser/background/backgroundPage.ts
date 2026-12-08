/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * backgroundPage.ts: The guarded background page and its held-page records.
 */

import { DOCUMENT_LOAD_CEILING_MS, loadDocument } from "../page/navigation.ts";
import type { Nullable, ResolvedSiteProfile } from "../../types/index.ts";
import { boundedWait, withEvaluateBound } from "../../utils/index.ts";
import { getSessionRenewalProviders, getStrategyPreparer } from "../tuning/channelSelection.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { DocumentReadiness } from "../page/navigation.ts";
import type { OverlayPhase } from "../page/consent.ts";
import type { Page } from "puppeteer-core";
import type { PrecachingDeps } from "./precachingDeps.ts";
import { defaultPrecachingDeps } from "./precachingDeps.ts";
import { getProfileForUrl } from "../../config/profiles/profiles.ts";
import { waitWithSignal } from "homebridge-plugin-utils";

/**
 * The members of PrecachingDeps the shared page helper composes on: the browser acquisition, the page creator and the page bookkeeping around it, the layout
 * declaration, the overlay poll, the window sync, and the clock that poll runs on. A caller outside this module hands the helper its own dependency set
 * carrying these members, so the helper's boundary is the one PrecachingDeps already draws rather than a second shape of it.
 */
export type BackgroundPageDeps = Pick<PrecachingDeps, "clock" | "createDiscoveryPage" | "emulateLayoutSurface" | "getCurrentBrowser" | "registerManagedPage" |
  "startOverlayHandling" | "syncWindowVisibility" | "unregisterManagedPage">;

/**
 * What the work a background page is opened for is handed: the page, prepared and loaded, the site profile its URL resolves to, and the stop for the overlay
 * poll.
 */
export interface BackgroundPageSession {

  // The prepared background page, loaded at the session's URL unless the work navigates it for itself.
  readonly page: Page;

  // The site profile the session's URL resolves to: the profile whose strategy prepared the page, and whose rules the overlay poll applies.
  readonly profile: ResolvedSiteProfile;

  // Stops the overlay poll, so a page the work goes on to inspect is quiet by construction. A no-op when the session runs no poll, and once the poll has
  // stopped.
  readonly stopOverlay: () => void;
}

/**
 * Options for withBackgroundPage().
 */
export interface BackgroundPageOptions<T> {

  // How long the page may hold its holder, in milliseconds from the helper's first statement, declared by work that can outlast heldPageWaitMs. A login check
  // waiting on a page of its own record waits heldPageWaitMs past the latest end its holder's open pages declared, so it waits through an automatic login's
  // attempt, which declares its cap here, while a channel browser read keeps its own bound and can fail busy beside it. Absent, the page declares no end and a
  // check waiting on it keeps its own bound.
  readonly holdMs?: number;

  // What the session's page is held under, from the helper's first statement until that page has closed, its opening included: the id of a sign-in record for
  // a page of its service, a provider's guide walk or a sign-in row's reading among them, or the domain of a site no record holds for a page of the site, which no
  // record's id equals since an id carries no dot.
  readonly holder: string;

  // Whether the overlay poll may click on the session's page, handed to the poll bound to the page the helper opened, which the poll reads before each click,
  // clicking nothing on a false answer. An automatic login hands its give-way, which reads no page, so the poll on its page clicks nothing once the attempt would
  // give way. A TV Everywhere login hands its give-way, its walk's end and the page's committed domain, so the poll on its page clicks nothing once the login
  // would give way, once its walk has ended, or while the page stands off the subject's own domain and the one the login found the page's way in on, its link
  // control or its TV provider picker. Absent, the poll clicks whenever its phase allows.
  readonly mayClick?: (page: Page) => boolean;

  // The phase the overlay poll runs in from before the page's first load until the work stops it or the session ends, or none for no poll. A guide walk and an
  // automatic login's attempt run the discovery phase, because a cookie banner or a per-site modal over a page hides what the work reads, and a TV Everywhere login
  // runs its own phase, which rejects a recognized cookie banner alone; a page whose work reads nothing the page shows runs none.
  readonly overlay?: Extract<OverlayPhase, "discovery" | "tvEverywhereLogin">;

  // Aborts the session. An abort that lands before the page exists, during the browser's acquisition, ends the session with no page to close; one after it closes
  // the page, which throws any in-progress Puppeteer operation through the work.
  readonly signal?: AbortSignal;

  // The URL the page is for. It resolves the site profile the page is prepared for, and the helper loads it unless waitUntil is null.
  readonly url: string;

  // The readiness the load of the URL ends at, or null when the work navigates the page for itself, as a provider that sets up response interception before its
  // first load does.
  readonly waitUntil: Nullable<DocumentReadiness>;

  // The work the page is opened for, run once the page is prepared and loaded. Its answer is the session's answer, and its rejection the session's rejection.
  readonly work: (session: BackgroundPageSession) => Promise<T>;
}

/* The holders the shared page helper holds pages for, a sign-in record under its id, a provider's or a row's, and a site no record holds under its domain, each
 * with how many of its pages are open, because a page of one holder can be opening while another of its pages is open, and the latest end any of those pages
 * declared, a monotonic reading of the helper's clock, or null when none declared one. A page counts from the helper's first statement until it has closed, its browser
 * acquisition and its opening included, so a reader that checks this and opens its own page in the same turn is never beside a page another reader began
 * opening, and a holder with no page open is absent, so a declared end leaves with the holder's last release and a page opened after it carries its own or none.
 * Work that must not open a page of a service beside one already open reads this through isBackgroundPageHeld, and a login check waiting on a page of its own
 * record reads the end through checkWaitDeadline. holdBackgroundPage and releaseBackgroundPage are its only writers.
 */
const heldBackgroundPages = new Map<string, { readonly count: number; readonly end: Nullable<number> }>();

/**
 * Reports whether the shared page helper holds a page under a holder open or opening: for a sign-in record, a precache walk, a login check's among them, an
 * on-demand discovery, a sign-in row's page reading, or any other session opened through withBackgroundPage under the record's id, from the helper's first
 * statement until its page has closed.
 * @param id - The holder: the id of a sign-in record, or a site's domain.
 * @returns True while at least one of the holder's pages is open or opening.
 */
export function isBackgroundPageHeld(id: string): boolean {

  return heldBackgroundPages.has(id);
}

/* The waiters for each sign-in record's next notice, under its id, the key deleted when its last waiter leaves. A notice is a release that leaves none of the
 * record's pages open, or a background read of a provider recording itself: the moments a channel browser request or a login check waiting for another page of
 * the service to close reads the service again, to open its own page or to join that read. A waiter is told rather than polling the held state, so it wakes as
 * the page closes.
 */
const backgroundPageWaiters = new Map<string, Set<() => void>>();

/**
 * Gives a holder's notice: tells every waiter of the holder, each of which leaves the holder's set as its wait settles. Only a sign-in record is waited on, a
 * provider's or a row's, so a site's notice finds no waiter.
 * @param id - The holder: the id of a sign-in record, or a site's domain.
 */
export function noticeBackgroundPage(id: string): void {

  for(const wake of Array.from(backgroundPageWaiters.get(id) ?? [])) {

    wake();
  }
}

/**
 * Counts a page of a holder as open from the shared page helper's first statement: the holder's count one higher, and its end the later of the end its open
 * pages declared and the one this page declares, so a page declaring none leaves the end as it stands.
 * @param holder - The holder: the id of a sign-in record, or a site's domain.
 * @param end - The end the page declares, a monotonic reading of the helper's clock, or null when it declares none.
 */
function holdBackgroundPage(holder: string, end: Nullable<number>): void {

  const held = heldBackgroundPages.get(holder);
  const kept = held?.end ?? null;

  heldBackgroundPages.set(holder, { count: (held?.count ?? 0) + 1, end: ((kept === null) || ((end !== null) && (end > kept))) ? end : kept });
}

/**
 * Gives a holder's page back once it has closed. The release that leaves none of the holder's pages open drops the holder's record, its declared end with it,
 * and gives the holder's notice, so whoever waits to open a page of their own is told.
 * @param holder - The holder: the id of a sign-in record, or a site's domain.
 */
function releaseBackgroundPage(holder: string): void {

  const held = heldBackgroundPages.get(holder);

  if(held && (held.count > 1)) {

    heldBackgroundPages.set(holder, { ...held, count: held.count - 1 });

    return;
  }

  heldBackgroundPages.delete(holder);
  noticeBackgroundPage(holder);
}

/* What the wait for another page of a sign-in record's service to close allows past the document load's ceiling and the longest declared renewal hold, for
 * the rest of a session renewal's page: its preparation ahead of its load, the hold's last cadence and read, the sign-in check and the close.
 */
const HELD_PAGE_MARGIN_MS = 20000;

/**
 * The bound on a wait for another page of a sign-in record's service to close: the document load's default ceiling, which a session renewal's load runs
 * under, plus the longest hold any sign-in record's renewal declares, read at each call, plus the margin, so a read beside a renewal page waits out a load that
 * runs to its ceiling and a hold that runs out. This is the one home of that bound, read when a wait starts. A channel browser read waits this bound alone, so
 * beside an automatic login's attempt, which can run past it, the read can fail busy. A login check waits through its own record's attempt instead: its wait
 * runs to this bound past the end the attempt's page declared, when that is later, through checkWaitDeadline, and the requested reads queued behind a
 * provider's check wait with it, for up to the attempt's cap plus this bound.
 * @returns The bound, in milliseconds.
 */
export function heldPageWaitMs(): number {

  return DOCUMENT_LOAD_CEILING_MS + Math.max(0, ...getSessionRenewalProviders().map((provider) => provider.signIn.renewal.holdMs)) + HELD_PAGE_MARGIN_MS;
}

/**
 * When a login check's wait for another page of its own record runs out: the later of the check's own bound and heldPageWaitMs past the latest end the
 * record's open pages declared, read at each turn of the wait. A page that declares no end, a session renewal's or a guide walk's among them, leaves the check
 * its own bound, so only a page declaring a longer hold, as an automatic login's attempt declares its cap, holds the check longer. A channel browser read never
 * reads this, and waits its own bound.
 * @param id - The id of the check's sign-in record.
 * @param bound - The check's own bound, heldPageWaitMs from its first held finding, a monotonic reading of the dependencies' clock.
 * @returns The instant the check's wait runs out.
 */
export function checkWaitDeadline(id: string, bound: number): number {

  const end = heldBackgroundPages.get(id)?.end ?? null;

  return (end === null) ? bound : Math.max(bound, end + heldPageWaitMs());
}

/**
 * Options for awaitBackgroundPageNotice().
 */
export interface BackgroundPageNoticeOptions {

  // The clock the wait's bound runs on.
  readonly clock: Clock;

  // Ends the wait, which then rejects with the signal's reason.
  readonly signal: AbortSignal;

  // The bound on the wait, in milliseconds.
  readonly timeoutMs: number;
}

/**
 * Waits for a sign-in record's next notice: the release that leaves none of its pages open, or a background read of its provider recording itself. The waiter
 * joins the record's set in the synchronous part of this call, so a caller that reads the held state and calls this in the same turn misses no notice between
 * the two. Resolves true at the notice and false when the bound lapses first, and rejects with the signal's reason when the signal aborts or had already aborted.
 * A lapse and an abort can land together and resolve false, so a caller reads its own signal after a false answer. On every exit the waiter leaves the set, the
 * record's key going with the last waiter, and the notice is settled, so no wait leaves a listener on the caller's signal, however long that signal lives.
 * @param id - The id of the sign-in record.
 * @param options - The clock, the abort signal and the bound. See BackgroundPageNoticeOptions.
 * @returns True at the record's next notice, false when the bound lapsed first.
 */
export async function awaitBackgroundPageNotice(id: string, { clock, signal, timeoutMs }: BackgroundPageNoticeOptions): Promise<boolean> {

  const notice = Promise.withResolvers<boolean>();
  const wake = (): void => {

    notice.resolve(true);
  };
  const waiters = backgroundPageWaiters.get(id) ?? new Set<() => void>();

  waiters.add(wake);
  backgroundPageWaiters.set(id, waiters);

  try {

    return (await boundedWait(waitWithSignal(notice.promise, signal), timeoutMs, { clock })) ?? false;
  } finally {

    // A lapse ends the bounded wait but not the wait on the notice inside it, which holds its abort listener on the caller's signal until the notice settles.
    notice.resolve(false);
    waiters.delete(wake);

    if(waiters.size === 0) {

      backgroundPageWaiters.delete(id);
    }
  }
}

/**
 * Opens a prepared background page at a URL, runs the work it was opened for, and cleans the page up. This is the single owner of a background page session,
 * shared by the guide walks and by any other background work on a provider's site or on a site no provider owns: it asks the browser layer's creator for the page
 * and holds everything that happens to it afterwards - the abort mechanics (close-on-abort plus the pre-navigation early-abort), the audio-mute override,
 * managed-page registration, the layout surface, the optional overlay poll that dismisses cookie banners and, in its discovery phase, per-site modals, the
 * strategy's preparation, the load, the record of the holder holding a page with the end the page declares, and the close.
 *
 * The holder's hold is the first statement and the browser acquisition the first await, so the hold and the acquisition each run in the caller's turn, with
 * nothing awaited before the acquisition. A reader that checks isBackgroundPageHeld and calls this in the same turn never opens a page beside another reader's,
 * an opening one included, and a caller that checks for a connected browser immediately before the call never has the helper acquire a browser that check found
 * gone. That is how a scheduler that must never launch Chrome opens its pages through the same acquisition the on-demand discovery uses to launch one. One
 * finally gives the hold back on every exit - a failed acquisition, page creation or window sync among them - once the page, when one was created, has closed,
 * and a release that leaves none of the holder's pages open drops the end its pages declared and gives the holder's notice.
 * @param options - The holder, the hold it declares, the URL, the load's wait, the optional overlay poll with its click gate and abort signal, and the work. See
 *   BackgroundPageOptions.
 * @param deps - The injected browser and overlay-poll dependencies; defaults to defaultPrecachingDeps.
 * @returns The work's answer.
 */
export async function withBackgroundPage<T>({ holdMs, holder, mayClick, overlay, signal, url, waitUntil, work }: BackgroundPageOptions<T>,
  deps: BackgroundPageDeps = defaultPrecachingDeps): Promise<T> {

  // The page is the holder's from here until it has closed, its acquisition and opening included, and the finally gives the record back on every path out,
  // so a holder's count never outlives its pages. A declared hold counts from here on the monotonic reading every check's wait reads, so the end it sets comes
  // before the end of the work it covers by however long the page took to prepare, which the heldPageWaitMs a check waits past that end covers.
  holdBackgroundPage(holder, (holdMs === undefined) ? null : (deps.clock.monotonic() + holdMs));

  // The page from its creation on, which the finally closes. An exit before the creation has no page to close.
  let page: Nullable<Page> = null;

  // Close the page the moment the caller aborts, so any in-progress Puppeteer operation throws and propagates the cancellation through the work without each
  // caller having to poll the signal. The helper owns this mechanism because it owns page creation - no caller ever holds the page reference outside the work, so
  // close-on-abort must live beside the lifecycle it cancels. The listener is registered the instant the page exists and removed in the finally.
  const onAbort = (): void => {

    void page?.close().catch(() => { /* Page may already be closed. */ });
  };

  /* The overlay poll's controller, aborted when the work stops the poll and again in the finally. A work that inspects the page after its own reads stops the poll
   * first, so the page is quiet by construction before anything classifies it - a poll still clicking could dismiss the very overlay a classification is about
   * to report. A guide walk's login watch is the exception, reading the page while the poll runs, because the poll can only take a login marker off the page, so
   * the worst it costs the watch is a missed stop, never a false one.
   */
  const overlayController = new AbortController();

  // An abort that lands before the page exists reaches no close-on-abort listener, so the session reads the signal itself at each step before the first load and
  // bails - the finally closes whatever page exists - letting the caller map this to its own abort.
  const bailIfAborted = (): void => {

    if(signal?.aborted) {

      throw new Error("The page session was aborted before its first load.");
    }
  };

  try {

    const browser = await deps.getCurrentBrowser("page");

    // An abort during the acquisition, a browser launch among them, gives the hold back here, before the tab is opened.
    bailIfAborted();

    /* The page is a background tab of the shared browser window, opened unselected and presented by the creator for the page's whole life. A provider's site renders
     * only while Chrome presents its document, and a background page is never captured, so the presentation comes from focus emulation rather than from the window
     * being shown or the tab being selected. The tab closes with the page. An abort during the open hands over a page the abort check and the finally below close.
     */
    page = await deps.createDiscoveryPage(browser);

    signal?.addEventListener("abort", onAbort, { once: true });

    // The walk is a lifecycle transition, so the window-visibility policy settles the shared window before the work begins, and a window restored since the last
    // pass, by a user or by a page load, is not left on screen for as long as the work runs. The pass follows the open, which can renew the shared
    // window. A plain page the open lapses into can come up in a window of its own, which the pass does not reach, and it stays where Chrome put it.
    await deps.syncWindowVisibility();

    // An abort between the check above and the page's creation fired while the page did not yet exist, so its listener never closed the just-created page.
    bailIfAborted();

    // Suppress audio on the page. Services like Hulu auto-play a default livestream when their guide loads. Since Chrome runs unmuted (active streams capture their
    // audio), we intercept play() at the prototype level to mute before any media element can produce audio. evaluateOnNewDocument runs before site JavaScript, in the
    // main frame and the frames Puppeteer knows at attach, and a cross-site frame attached later can miss it. The bound's closure cannot narrow the session's page, which
    // is a let, so it is held in a const for the call.
    const mutedPage = page;

    await withEvaluateBound(() => mutedPage.evaluateOnNewDocument((): void => {

      // eslint-disable-next-line @typescript-eslint/unbound-method
      const originalPlay = HTMLMediaElement.prototype.play;

      HTMLMediaElement.prototype.play = async function(this: HTMLMediaElement): Promise<void> {

        this.muted = true;

        return originalPlay.call(this);
      };
    }));

    /* Hold the page against the stale-page sweep for as long as the work runs. A background page is owned by its work rather than by any stream the registry
     * records, so without the mark the sweep starts a staleness clock on it at first sight and closes it partway through a long walk. The finally below
     * unregisters the page, which drops the mark, so the sweep stays a safety net for a leaked page while the work's own bound is what ends it.
     */
    deps.registerManagedPage(page, { inFlight: true });

    // Declare the layout the work runs against, before the first navigation so the page loads once at the surface it will be read on. A page carries no emulation
    // of its own, and every guide strategy was written against the preset's dimensions.
    await deps.emulateLayoutSurface(page);

    // The profile the URL resolves to decides the overlay rules and the preparation below, and the work is handed it too, since an incomplete walk's retry reads it.
    const { profile } = getProfileForUrl(url);

    // Launch the overlay poll before navigation: a provider that navigates inside its own walk does so after this, and the tick-error taxonomy lets the poll
    // survive that navigation. The work's stop or the session's end is the terminator, and the discovery phase's window the backstop. The page is not a tune, so
    // each of those phases forbids the embed-gate accept - only cookie rejection runs here, with per-site modal dismissal in the discovery phase, each click first
    // reading the session's click gate, bound to this page, when it has one.
    if(overlay !== undefined) {

      // The gate's closure cannot narrow the session's page, which is a let, so the page it is bound to is held in a const.
      const gatedPage = page;

      void deps.startOverlayHandling(page, profile, { clock: deps.clock, mayClick: (mayClick === undefined) ? undefined : (): boolean => mayClick(gatedPage),
        phase: overlay, signal: overlayController.signal });
    }

    // Prepare the page for its strategy before anything loads a document on it, the provider's own navigation included, so the page meets the same installs a
    // tune's page does.
    await getStrategyPreparer(profile)?.(page);

    // Load the URL unless the work navigates for itself (e.g., it sets up response interception before navigating), through the shared document load, which holds
    // while the page makes progress up to its default ceiling, on the session's clock. The caller names the readiness the load ends at, because a guide's heavy SPA
    // initialization and a page read once its document exists want different ones.
    if(waitUntil !== null) {

      await loadDocument(page, url, { clock: deps.clock, readiness: waitUntil });
    }

    return await work({ page, profile, stopOverlay: (): void => { overlayController.abort(); } });
  } finally {

    signal?.removeEventListener("abort", onAbort);
    overlayController.abort();

    if(page) {

      deps.unregisterManagedPage(page);

      try {

        await page.close();
      } catch {

        // Page may already be closed if the browser disconnected during the work or the abort handler already closed it.
      }
    }

    // The release comes after the close, so a holder's count covers its page until the page is gone, and the release that leaves none of its pages open tells
    // whoever waits to open one of their own.
    releaseBackgroundPage(holder);

    // Settle the shared browser window against the policy now that the work is done. The acquisition may have relaunched Chrome, which leaves that window as the
    // launch left it, and a walk runs long enough to span a login session's start or end; the pass is unconditional because the policy already accounts for a
    // login session.
    await deps.syncWindowVisibility();
  }
}

/**
 * Tells whether any request waits for a holder's notice. No production reader needs it, and no public surface shows whether a waiter left its set, since one
 * left behind changes no answer, so a suite reads it here.
 * @param id - A sign-in record's id or a site's domain.
 * @returns True while a waiter stands for the holder.
 */
export function hasBackgroundPageWaiters(id: string): boolean {

  return backgroundPageWaiters.has(id);
}
