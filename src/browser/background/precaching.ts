/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * precaching.ts: The precaching scheduler, which runs lineup reads, login checks and the check of linked channel websites.
 */

import type { DiscoveredChannel, LoginVerdict, Nullable, ProviderModule, SignIn, SignInSubject } from "../../types/index.ts";
import { DiscoveryWalkStoppedError, precacheService } from "./lineup/guideRead.ts";
import { LOG, assertNever, formatError, formatProseDuration, runOutsideStreamContext, startTimer } from "../../utils/index.ts";
import type { OwedRead, PrecacheScope } from "./precacheSchedule.ts";
import { PRECACHE_DELAY, mergeScopes, schedule, updateSchedule } from "./precacheSchedule.ts";
import { advanceReadOrder, lastSuccessOrder } from "./readOrder.ts";
import { answerLoginCheck, browserCannotRead, newestChecks, readerOf, tellLoginCheck } from "./loginCheck/providerCheck.ts";
import { awaitBackgroundPageNotice, checkWaitDeadline, heldPageWaitMs, isBackgroundPageHeld } from "./backgroundPage.ts";
import { checkRowLogin, checkSiteLogin, siteReadings, stopFlaggedRowPass } from "./loginCheck/pageReading.ts";
import { dueLinkedSites, readSiteLink, siteLinkReadAt } from "./loginCheck/linkedSites.ts";
import { isLoginModeActive, isLoginOnScreen } from "../window/loginMode.ts";
import { isSignInInUse, providerNeedsLogin } from "../tuning/channelSelection.ts";
import { CHANNEL_WEBSITE_TAG } from "../../config/services/services.shared.ts";
import { DISCOVERY_WALK_TIMEOUT } from "../tuning/shared.ts";
import { DiscoveryWalkTimeoutError } from "./lineup/guideWalk.ts";
import type { EndedLoginSession } from "../window/loginMode.ts";
import type { LinkedSite } from "./loginCheck/linkedSites.ts";
import type { PrecachingDeps } from "./precachingDeps.ts";
import type { ServiceOrderChange } from "../../config/services/services.ts";
import { defaultPrecachingDeps } from "./precachingDeps.ts";
import { isAutomaticLoginInEffect } from "../../config/services/services.ts";
import { isPageWaitError } from "../page/pageWait.ts";

/* Precaching reads the channel guides of the services in use ahead of any tune, so that even the first tune benefits from cached lineup data. Each service is
 * read sequentially - a read opens a tab in the shared browser window and navigates to a heavy SPA, so running all services concurrently would stress CPU and GPU
 * on resource-constrained systems - and one single-flight guard covers every read the scheduler runs, so it never runs more than one at a time. A background
 * pass runs after a settle delay, never on a request's path, and only while the browser is free: no stream is registered, pending or established, and the
 * browser carries no capture impairment.
 *
 * A read the user asks for - a service a change to the service list adds, in Service Setup or from the Channels tab - is the exception to that quiet-time
 * rule. It is queued and runs as soon as no other read holds the guard, whatever is streaming, and no stream stops it. A login session on screen holds the
 * queue, and so does a browser that is gone or impaired; the next background read's release, the end of the login, the first cycle's fire after a launch or a
 * periodic tick, or an impairment cleared in place runs it then. A background pass yields to a requested read waiting at its next turn and resumes once the
 * requested reads are done, and a service unpicked before its turn leaves the queue unread.
 *
 * The check of a provider's login after a login window closes goes through the same queue. The end of a login session requests a check of the service the
 * session was opened for, or of the sign-in record the address of its page resolves to when it named none, whatever that record's login state, through
 * requestLoginCheck, and queues each record a provider's module names. A check goes ahead of the services picked and waiting, waits for another page of its
 * service to close rather than standing aside for it, and tells the login check observer when it starts and then its verdict - confirmed, still logged out, or
 * unconfirmed - which the recorder that decides the outcome of its read gives. A check stays queued until its walk starts or it answers, and one that meets no
 * browser or an impaired one answers unconfirmed at once. Only a service's newest check answers: once a newer check of the service is requested, an older one
 * answers nothing more, its re-attempt included, and arms no re-attempt. Every record the scheduler keeps for a service is keyed by the id of the service's
 * sign-in record, so a pick, a check, a re-attempt and a page of one sign-in meet under one key.
 *
 * The background check of linked channel websites reads, about once a day while nothing plays, each channel website PrismCast holds as linked, so a link a site
 * dropped is found, and linked again, before a tune meets the drop. The restart check's tick that reads the system quiet runs it through checkLinkedSites while
 * Channel Website's automatic TV Everywhere login is in effect. A site is due while it holds a verified state SITE_LINK_CHECK_INTERVAL_MS old and no TV
 * Everywhere login's end, the check has finished no reading of it within that interval, and a channel lists it as a channel website. The check takes the guard
 * as a background read and reads its due sites one at a time, each on a page of its listed channel held under its domain, reading the site's own network answer
 * on its TV provider link and never the page: a confirmed answer marks the site verified, and an unlinked one marks it needing login at its TV provider link,
 * the mark a tune's link wall writes, so the TV Everywhere login that mark arms links the site again. A stream registering and the shutdown's stop end the
 * reading in flight and the check with it, and a person's check of the site ends the reading.
 *
 * An automatic login's submit requests its check through requestAutomaticLoginCheck, on the same queue and the same terms, or as a row's reading of its page
 * for a record no provider's module names. That check is of the automatic kind: it tells the automatic login check observer rather than the login check
 * observer and logs lines of its own, so the page that shows a person's checks hears nothing of it. A person's check of the service that still owes them an
 * answer, unanswered or still owed its re-attempt's, takes the request as a check of the person's kind instead, so the person hears Checking, its verdict and
 * its re-attempt's as they would for their own login alone.
 *
 * A pass reads the providers whose sign-in records isSignInInUse admits, in the provider registry's order, read when the pass fires and again at each service's
 * turn. Every browser launch requests a pass over all of them, because the launched browser starts with every provider cache empty, and restarts a periodic
 * tick that requests the same pass again for as long as the process runs, so a long-running browser's lineups follow its providers' changes. A pass that finds
 * the browser busy waits, re-checking it at an interval, and a stream that registers while a pass walks stops the walk in flight and hands every service the
 * pass had not finished to a pass that waits for quiet. A walk never empties a cache before it reads: each provider's discovery reads its guide on every call
 * and replaces the lineup it holds only when that read succeeds, so a walk that fails or finds nothing leaves the held lineup serving tunes. Precaching never
 * launches the browser: a pass that finds no browser running stops, and the next launch requests its own, and a requested read is queued only while a browser
 * is connected. Each service has its own try/catch - one failure does not stop the rest.
 *
 * A read that fails or falls short of the whole lineup on any path - a cycle's, a requested read's, or an on-demand discovery's - earns the service one deferred
 * re-attempt, and so does a login check that could not confirm its login; a later confirmed read of the service, by any path, cancels it. A confirmed read is one
 * the recorder accepts: a walk of the whole lineup its provider's validator, when it has one, accepts. One counter orders every failure, every request and every
 * confirmed read, which is how the re-attempt tells a failure a later read settled from one still owed, and how a requested read or a login check tells a request a
 * later read answered.
 *
 * Every timer and deadline precaching arms - the settle delay before a cycle, the busy re-check, the periodic tick, the startup pass's settle delay, the deferred
 * re-attempt, a login check's wait for another page of its service, and each walk's ceiling - runs on the clock its dependencies carry, and so does every timer a walk's
 * login watch, a page's classification, the discovery-phase overlay poll, and a page reading's load and watch arm, so one injected clock drives the whole schedule.
 * Precaching's stopwatches, which time each read and each cycle for their log lines, read that clock beside the timers.
 */

// How long in milliseconds a cycle that found the browser busy waits before it reads the browser again. A minute keeps the rest of a paused pass within a minute
// of the stream's end, and a wait through a long recording costs one timer a minute and no browser work.
const PRECACHE_BUSY_RECHECK = 60000;

// The interval in milliseconds between the full passes a running process requests on its own. Lineups change rarely, so a pass a few times a day keeps
// the held lineups current without the browser spending much of its life walking guides, and each launch restarts the interval from its own pass.
const PRECACHE_INTERVAL = 21600000;

/* Delay in milliseconds before a service whose read failed is read again. Five minutes puts the second pass well past the contention a boot creates - the browser
 * launch, the first tunes, the DVR's own channel scan - which is the likeliest reason a provider's lazy content never appeared inside its walk. Every read that
 * fails or falls short of the whole lineup, on any path, earns exactly one such pass, and a confirmed read of the service before it fires cancels it: short again
 * or failed again on a quiet system, the service has a standing problem another walk will not solve, so a failed re-attempt arms nothing rather than waking the
 * browser for it indefinitely. A read that fell short on a service it left flagged as needing login earns no pass either, because another walk would meet the same lapsed
 * login: the login wall, for a walk that found no channels, which no walk gets past until the user logs in, or a page showing the service signed out, for a walk whose
 * channels its validator rejects. A service a pass stood aside from - a login session on screen, or another page of its site open - is the separate case: its read never
 * ran, so the pass re-arms itself for it rather than spending its one attempt on a window the user is working in. A login check's service a pass leaves unread because no
 * browser is running is kept as well, with no timer rather than re-armed, since the cycle the next launch requests reads only the services in use: the next full request,
 * a launch's or a periodic tick's, arms it, so a browser that stays gone wakes nothing every few minutes.
 */
const PRECACHE_RETRY_DELAY = 300000;

// The single-flight guard, held only while a read runs: a cycle's loop, a deferred re-attempt's loop, the background check of linked channel websites, or a
// run of the requested reads, the login checks among them. It covers every kind of read, so the scheduler never runs more than one at a time. A cycle waiting
// out its settle delay or a busy browser holds nothing, so a requested read or a login check is never held back by one. Every holder releases it through
// releasePrecacheGuard, and the shutdown's stop clears it directly.
let precacheInProgress = false;

/* The scope waiting for the guard's release, merged across every write, or null when none waits: the scope of each cycle that fired while a read held the guard,
 * and the services a paused cycle had not finished, which it writes before its own release. The read holding the guard cannot take another scope on, so a fire
 * records its scope rather than dropping it - a launch's means every provider cache was just cleared. Whoever releases the guard hands it on;
 * releasePrecacheGuard is where that happens, and it is the only place. A background read's release that runs the requested reads first leaves the scope
 * waiting, and the run's own release hands it on.
 */
let requestedScope: Nullable<PrecacheScope> = null;

/* A read waiting its turn in the requested run: a pick, the read a list change asked for when it added the service, in Service Setup or from the Channels tab,
 * or a login check, the read the end of a login session or an automatic login's submit asks for. Each carries the order of its request from the read counter,
 * and a check carries whether the run has told its observer it started, which goes with the entry, so a check a gate sends back to the queue is never announced
 * twice.
 */
type RequestedRead = { readonly kind: "pick"; readonly order: number } | { readonly announced: boolean; readonly kind: "check"; readonly order: number };

/* The reads the requested run has not yet taken, each entry under its provider's sign-in record's id. The run takes the first queued check ahead of every pick,
 * and otherwise the first pick, reading the queue live at each turn. A pick leaves the queue as its turn comes, and a check only as its walk starts or it
 * answers, so no gate a check meets drops it unanswered. A run skips an entry whose last confirmed read is ordered after its request, because that read already
 * answered it. The queue lives beside the slots rather than in one, because a requested read waits for no timer: it runs as soon as no other read holds the
 * guard.
 */
const requestedReads = new Map<string, RequestedRead>();

// The controller of the walk in flight, or of a login check's wait for another page of its service to close, held from its start to its end, so the shutdown's
// stop reaches the one walk or wait running.
let walkController: Nullable<AbortController> = null;

/* The controller of the background check of linked channel websites in progress, or null while no check runs. A stream registering aborts it, which ends the
 * check's reading in flight and stops its loop at its next turn, and stopPrecaching aborts and clears it. The check clears it at its end while it is still the
 * one standing, and only then releases the guard, so a check the stop ended releases nothing.
 */
let siteLinkCheck: Nullable<AbortController> = null;

/* The services the re-attempt pass in progress has yet to finish, from the one its turn is on, each with what it owes, or null while no pass runs. A pass takes
 * its record out of the slot at its fire, so this is where an entry it holds stands until that service's turn ends, and an automatic login check's request
 * reads it beside the slot to tell whether a person's check is still owed its re-attempt's answer. runDeferredRetry is its only writer: each turn writes it
 * before its first await, and the pass's end clears it, so it never names a service whose turn has ended.
 */
let retryPassOwed: Nullable<ReadonlyMap<string, OwedRead>> = null;

// Which kind of read holds the single-flight guard: a background read - a cycle, a deferred re-attempt or the background check of linked channel websites - or
// a run of the requested reads.
type GuardHolder = "background" | "requested";

/**
 * Releases the single-flight guard, runs the requested reads waiting for it when a background read is the one releasing, and otherwise hands on any scope that
 * waited for the guard, as a fresh request.
 *
 * The guard is freed and the waiting scope cleared before the hand-off, so the module reads settled when the request lands, and the cycle the request arms reads
 * the guard only when it fires: free, the cycle walks, and held by a read begun meanwhile, the cycle waits for that read's release in turn. Every path that takes
 * the guard - the cycle, the deferred re-attempt, the background check of linked channel websites, and a run of the requested reads - releases it here, so the
 * hand-off has one home rather than a copy at each site. The scope goes to the request function rather than to startPrecaching, because a hand-off is not a
 * launch: it re-arms no periodic tick, and the cycle it arms reads which services are in use when it fires.
 *
 * A read the user asked for runs ahead of the background work: a background read's release starts the requested run when one can start, and the waiting scope
 * stays where it is for that run's own release to hand on. A requested run's release never runs the queue, because a run that ended with the rest queued did so
 * at a turn that could not walk, and running the queue again from its own release would loop on that turn.
 * @param deps - The injected dependencies, handed to the run or the cycle this may start.
 * @param holder - The kind of read releasing the guard; defaults to a background read.
 */
function releasePrecacheGuard(deps: PrecachingDeps, holder: GuardHolder = "background"): void {

  precacheInProgress = false;

  if((holder === "background") && startRequestedRun(deps)) {

    return;
  }

  const scope = requestedScope;

  if(!scope) {

    return;
  }

  requestedScope = null;

  requestPrecache(scope, deps);
}

/**
 * Arms the cycle slot for a scope after a delay: the full settle delay for a request, or the busy re-check for a cycle that found the browser busy and waits on.
 * The callback reads the slot's scope when it fires, never the scope armed here, so every request merged into the slot before the fire reaches the walk, and it
 * clears the slot through updateSchedule before the cycle runs. Arming writes the cycle slot alone, so a cycle waiting out a busy browser leaves a pending
 * re-attempt on its own delay.
 * @param scope - The scope the cycle walks unless a later request merges into it.
 * @param deps - The injected dependencies; the timer arms on their clock and the cycle runs with them.
 * @param delay - How long the cycle waits before it fires, in milliseconds; defaults to the settle delay.
 */
function armCycle(scope: PrecacheScope, deps: PrecachingDeps, delay = PRECACHE_DELAY): void {

  /* The cycle is the process's work rather than any stream's. A launch is usually requested by a stream's tune, so this timer is often armed inside that tune's
   * stream context, and a timer carries the context it was armed in into its callback...the callback runs outside any stream context, so nothing the cycle does
   * or logs is attributed to the tune that launched the browser.
   */
  const timer = deps.clock.schedule(() => runOutsideStreamContext(() => {

    const armed = schedule.cycle;

    updateSchedule({ cycle: null });

    // A fire finds its own record in the slot, because every write that drops a cycle record disposes that record's timer first.
    if(!armed) {

      return;
    }

    void runPrecacheCycle(armed.scope, deps);
  }), delay);

  updateSchedule({ cycle: { scope, timer } });
}

/**
 * Lands a precache request, and is the one place one lands. A request carries the scope it wants walked and lands in exactly one of these ways: during a
 * graceful shutdown it is dropped; with a cycle armed and not yet fired, it merges into that cycle's scope; otherwise it arms a cycle. It never reads the guard -
 * the cycle's fire does - so a request made while a read runs arms a cycle that, firing during that read, waits for its release through requestedScope.
 *
 * A scope over every service comes from a launch or the periodic tick, so merging one into a pending cycle re-arms that cycle for a full settle delay from the
 * merge, the time a new browser needs, and every full request clears the re-attempt slot of every service but those whose entry still owes its login check an
 * answer, because the cycle it arms reads every service in use the re-attempt owes and a second pass over the same guides would contend with it for one browser.
 * Such an entry reads its service whether or not it is in use, which the cycle may not read, so it stays in the slot, keeping the timer it was armed with, or
 * armed by this request on a fresh delay when a pass that met no browser kept it with none. An entry whose check a newer one superseded is cleared as a plain one
 * is. A slug scope - the services a paused cycle hands on - merged into a pending cycle keeps that cycle's timer, so a hand-off never postpones a cycle already on
 * its way.
 * @param scope - The services the request wants walked.
 * @param deps - The injected dependencies, handed to the cycle this arms.
 */
function requestPrecache(scope: PrecacheScope, deps: PrecachingDeps): void {

  // Never arm during a graceful shutdown. A request can be reached during teardown, and a cycle armed then would fire after teardown closed the browser.
  if(deps.isGracefulShutdown()) {

    return;
  }

  const pending = schedule.cycle;

  if(pending && (scope.kind === "services")) {

    updateSchedule({ cycle: { scope: mergeScopes(pending.scope, scope), timer: pending.timer } });

    return;
  }

  // A full scope absorbs a pending cycle's scope, so arming it re-arms that cycle with the merge.
  armCycle(scope, deps);

  if(scope.kind !== "all") {

    return;
  }

  const retry = schedule.retry;
  const checks = new Map(Array.from(retry?.owed ?? []).filter(([ id, owed ]) => owesCheckAnswer(id, owed)));

  if(!retry || (checks.size === 0)) {

    updateSchedule({ retry: null });

    return;
  }

  // The login checks' entries a pass that met no browser held with no timer wait for exactly this request, a launch's or a periodic tick's, to arm them.
  if(retry.timer === null) {

    armRetrySlot(checks, deps);

    return;
  }

  updateSchedule({ retry: { owed: checks, timer: retry.timer } });
}

/**
 * Requests a precache cycle over every service in use and restarts the periodic tick from now. This is the browser launch's request, made once its browser is
 * ready, because a launched browser starts with every provider cache empty, and the periodic tick's own, which keeps a long-running browser's lineups current.
 * Returns at once during a graceful shutdown, arming and logging nothing, because a launch can be reached during teardown and anything armed then would fire
 * after teardown closed the browser. Otherwise it lands the request through requestPrecache, whose cycle waits out the settle delay on the dependencies' clock,
 * so the launch is never blocked. That cycle's fire resumes the requested reads, so a launch or a tick runs a queue that a login session, a lost or impaired
 * browser, or a crash during a login left behind - a crash ends a login session without the login-end observer that would otherwise resume them. The resume
 * waits for the fire rather than running here, because a launch calls this from the ready observer before the supervisor publishes its browser, when a run
 * would find no browser connected and end with the queue untouched.
 * @param deps - The injected browser and provider-registry dependencies; defaults to defaultPrecachingDeps.
 */
export function startPrecaching(deps: PrecachingDeps = defaultPrecachingDeps): void {

  if(deps.isGracefulShutdown()) {

    return;
  }

  requestPrecache({ kind: "all" }, deps);

  /* The tick is the process's work rather than any stream's: a launch is usually requested by a stream's tune, so this timer is often armed inside that tune's
   * stream context, and its callback runs outside it, as the cycle's does. Writing the slot disposes the tick an earlier launch armed, so one tick stands, and the
   * fire clears its own slot before it requests, so a fire during a shutdown leaves the slot empty.
   */
  const timer = deps.clock.schedule(() => runOutsideStreamContext(() => {

    updateSchedule({ periodic: null });
    startPrecaching(deps);
  }), PRECACHE_INTERVAL);

  updateSchedule({ periodic: { timer } });
}

/**
 * Stops the precache scheduler: stops a walk in flight through its controller, which closes the walk's page, cancels every scheduled precache - the pending
 * cycle, the periodic tick, the startup pass and the deferred re-attempt alike - drops the waiting scope, the requested reads and the record of each service's newest
 * login check, aborts and drops every site reading, whose page the abort closes and which then answers nothing, ends the startup pass and the background check
 * of linked channel websites in progress, whose loops stop at their next turn, drops the instants that check kept, and clears the in-progress guard. Called
 * during graceful shutdown, so nothing scheduled can fire after the browser has been closed and no walk or reading drives a page teardown is closing. Safe to
 * call when nothing is pending.
 *
 * The slots are cleared through updateSchedule, which disposes their timers. The guard is cleared directly rather than through releasePrecacheGuard, and the
 * waiting scope and the queue with it: a shutdown must not hand on a pending request or run a requested read, which is exactly what releasing through the
 * hand-off would do. The pass whose walk the stop ended reads the shutdown and ends without a line, and its own release finds nothing to hand on.
 */
export function stopPrecaching(): void {

  walkController?.abort();
  walkController = null;

  for(const controller of siteReadings.values()) {

    controller.abort();
  }

  siteReadings.clear();
  stopFlaggedRowPass();
  siteLinkCheck?.abort();
  siteLinkCheck = null;
  siteLinkReadAt.clear();

  updateSchedule({ cycle: null, flaggedRows: null, periodic: null, retry: null });

  requestedScope = null;
  requestedReads.clear();
  newestChecks.clear();
  precacheInProgress = false;
}

/**
 * Reports whether a login session on screen holds the requested reads, and logs the hold when one does. A walk's tab would appear in the tab strip the user is
 * logging in through, and a walk of the service being logged into would flag it mid-login, so the queue waits for the login's end. A run's start and each of its
 * turns read the hold here.
 * @returns True when a login session holds the requested reads.
 */
function holdRequestedReadsForLogin(): boolean {

  if(!isLoginModeActive()) {

    return false;
  }

  LOG.debug("precache", "Holding the requested guide reads: a login session is on screen.");

  return true;
}

/**
 * Starts a run of the requested reads when one can start: the queue holds a service, no read holds the guard, no shutdown has begun, and no login session is on
 * screen. This is the one place a run starts, shared by a pick's request, a login check's request, a background read's release, a cycle's fire and the resume.
 * The run takes the guard in this call's own synchronous turn, so a request arriving just after finds the guard held and queues behind the run rather than
 * starting another, and the run executes outside any stream context, because a service picked during a tune is the process's work rather than that stream's.
 * @param deps - The injected dependencies, handed to the run.
 * @returns True when a run started.
 */
function startRequestedRun(deps: PrecachingDeps): boolean {

  if((requestedReads.size === 0) || precacheInProgress || deps.isGracefulShutdown() || holdRequestedReadsForLogin()) {

    return false;
  }

  runOutsideStreamContext(() => void runRequestedReads(deps));

  return true;
}

/**
 * Requests a guide read of each provider service among the slugs, run as soon as no other read is running, whatever is streaming. This is the read a service a
 * list change adds earns, picked in Service Setup or turned on from the Channels tab, so its lineup is in hand before its first tune. A TV Everywhere login in
 * tvEverywhereLogin.ts asks for one too, of a TV provider whose login page its try reached, so the verdict the read records says whether the provider is logged in.
 * Returns at once during a graceful shutdown, and queues nothing while no browser is connected, since the next launch reads every service in use. A slug that names no
 * provider has no guide to read and is left out, and a service already queued keeps its place, taking the order of the latest request, unless a login check
 * holds that place: the check reads the guide the pick asks for, so it stays as it stands. The run starts at once when no read holds the guard and no login
 * session is on screen; behind a background read in progress it waits for that read's release, behind a requested run it is read inside that run, and during
 * a login session it waits for the login's end. A tag names its provider by slug, and the read is queued under the id of the provider's sign-in record.
 * @param slugs - The service tags whose guides to read.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function requestServiceReads(slugs: ReadonlySet<string>, deps: PrecachingDeps = defaultPrecachingDeps): void {

  if(deps.isGracefulShutdown() || !deps.isBrowserConnected()) {

    return;
  }

  for(const slug of slugs) {

    const provider = deps.getProviderBySlug(slug);

    if(!provider) {

      continue;
    }

    const { id } = provider.signIn;

    if(requestedReads.get(id)?.kind !== "check") {

      requestedReads.set(id, { kind: "pick", order: advanceReadOrder() });
    }

    if(precacheInProgress) {

      LOG.debug("precache", "Queued a requested guide read for %s behind the read in progress.", provider.label);
    }
  }

  startRequestedRun(deps);
}

/**
 * Withdraws the requested reads of the given services, so a service unpicked before its turn is not read. A service whose walk has already begun finishes that
 * walk, and the outcome recorder treats it as any other read. A login check queued for one of them stays queued, because the check answers the login a session
 * just ended on rather than the pick. A tag names its provider by slug, so each is resolved to its provider and the pick withdrawn from under the id of the
 * provider's sign-in record, and a tag that names no provider has nothing queued.
 * @param slugs - The service tags whose requested reads to withdraw.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function withdrawServiceReads(slugs: ReadonlySet<string>, deps: PrecachingDeps = defaultPrecachingDeps): void {

  for(const slug of slugs) {

    const id = deps.getProviderBySlug(slug)?.signIn.id;

    if((id !== undefined) && (requestedReads.get(id)?.kind === "pick")) {

      requestedReads.delete(id);
    }
  }
}

/**
 * Runs the requested reads left queued when one can run: outside a shutdown, with no read holding the guard and no login session on screen. The clear of an
 * impairment in place calls it through the browser adapter's restored observer, since no launch follows that clear, and the end of a login starts the run through
 * requestLoginCheck. A queue a lost browser, a relaunched impaired one or a crash during a login left behind runs at the first cycle's fire after the next
 * launch, which starts the run itself, as every periodic tick's fire does.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function resumeRequestedReads(deps: PrecachingDeps = defaultPrecachingDeps): void {

  startRequestedRun(deps);
}

/**
 * Applies a change to the running service list to the requested reads: each service the user picked is requested, and each one the user unpicked is withdrawn.
 * The service list's observer, which app.ts composes, calls it with the change the list reports. That change is the difference of the running list
 * rather than of the services in use, so a pick out of the no-list state requests the picked service and no other, and clearing every pick withdraws what the
 * picks queued and requests nothing, the services the no-list set then admits waiting for the next pass.
 * @param change - The services the list gained and lost.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function applyServiceOrderPicks(change: ServiceOrderChange, deps: PrecachingDeps = defaultPrecachingDeps): void {

  withdrawServiceReads(change.removed, deps);

  if(change.added.size > 0) {

    requestServiceReads(change.added, deps);
  }
}

/**
 * Answers every queued login check unconfirmed and takes it off the queue, leaving the picks queued. A browser that cannot read a guide at this turn leaves a
 * check no read to wait for that would answer the login it was asked about, so it answers at once rather than whenever a later launch could read the guide.
 * @param deps - The injected dependencies.
 */
function answerQueuedChecksUnconfirmed(deps: PrecachingDeps): void {

  for(const [ id, queued ] of requestedReads) {

    if(queued.kind !== "check") {

      continue;
    }

    requestedReads.delete(id);

    const provider = deps.getProviderForSignIn(id);

    if(provider && answerLoginCheck(provider.signIn, queued.order, "unconfirmed", "guide")) {

      armDeferredRetry(provider, "check", deps, queued.order);
    }
  }
}

/**
 * Requests the check of the login a login session just ended on, of the sign-in record the session resolves to: the record whose id is the session's service, or the
 * record the address of the session's page resolves to when the session named none or named an id no record holds, whatever that record's login state. A login by service
 * opens its session under the id of the sign-in record its tag names, so the session's service resolves to its record through that id. The login-end observer, which
 * app.ts composes, calls it. A record a provider's module names is checked by a fresh read of the provider's guide: it is queued through queueLoginChecks as a person's
 * check at the next order, which the run takes ahead of every pick, a provider already queued keeping its place and, for a person's check, its announcement; that order
 * is the check's identity and is recorded as the record's newest check, so every earlier check of the record answers nothing more. A record no module names, a sign-in
 * row's, has no guide to read, so a person's reading of its page through checkRowLogin checks it instead, on the same newest-check rule. Then the run starts when it can,
 * which also runs the picks the login session held, and a browser that is gone or impaired answers every queued check unconfirmed at once instead. A session that names
 * no record is read as the sign-in subject its URL resolves to, and a site's login, a subject no record holds, queues no check and reads the site's own page through
 * checkSiteLogin instead, and its request still starts the run of the picks the session held. Returns at once during a graceful shutdown. Apart from the answers given in
 * this turn and a row's Checking, it tells the login check observer nothing itself: the run tells it as each queued check starts and as it answers, and a row's reading
 * as it answers.
 * @param session - The ended session: the id of the sign-in record it was opened for, or null, and its URL.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function requestLoginCheck({ service, url }: EndedLoginSession, deps: PrecachingDeps = defaultPrecachingDeps): void {

  if(deps.isGracefulShutdown()) {

    return;
  }

  const named = (service === null) ? undefined : deps.getSignIn(service);
  const subject: SignInSubject = named ? { id: named.id, kind: "signIn" } : deps.resolveSignInSubject(url);

  if(subject.kind === "site") {

    checkSiteLogin(subject.domain, deps);
  }

  const signIn = named ?? ((subject.kind === "signIn") ? deps.getSignIn(subject.id) : undefined);
  const provider = signIn && deps.getProviderForSignIn(signIn.id);

  if(signIn && !provider) {

    checkRowLogin({ automatic: false, signIn }, deps);
  }

  queueLoginChecks({ automatic: false, providers: provider ? [provider] : [] }, deps);
}

/**
 * Runs the background check of linked channel websites when it can run. The restart check's quiet observer calls it at each tick that reads the browser quiet,
 * and its gates are read in a fixed order in the call's own turn: those siteLinkCheckStandsDown reads, its own gate there a check already running or a read
 * holding the guard; then, past its subscription to stream registration, a registered stream; and last a site due. A gate that holds returns with nothing
 * started. The subscription is taken before the stream gate, as a cycle's walk takes its own, so a stream registering at any point from that gate to the
 * check's end ends the check. Past the gates the check takes the guard as a background read and reads its due sites through runSiteLinkCheck, with nothing
 * awaited between the browser gate and the first page's browser acquisition, so the check never launches a browser.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function checkLinkedSites(deps: PrecachingDeps = defaultPrecachingDeps): void {

  if(siteLinkCheckStandsDown(deps, (siteLinkCheck !== null) || precacheInProgress)) {

    return;
  }

  const check = new AbortController();
  const unsubscribe = deps.onStreamRegistered((): void => {

    check.abort();
  });
  const due = (deps.getStreamCount() > 0) ? [] : dueLinkedSites(deps);

  if(due.length === 0) {

    unsubscribe();

    return;
  }

  siteLinkCheck = check;
  precacheInProgress = true;

  void runSiteLinkCheck({ check, deps, due, unsubscribe });
}

/**
 * Reads whether the background check of linked channel websites stands down, by the gates its start and each of its turns share, in their order: a graceful
 * shutdown, Channel Website's automatic TV Everywhere login not in effect, the caller's own gate, no browser or an impaired one, and a login on screen. A gone
 * browser would have the page helper's acquisition launch one and an impaired one would have the check's page hold off its repair, and a login on screen would
 * have the check's tab appear in the tab strip the person logs in through. Each caller reads the registered stream's gate after this, past its subscription
 * to stream registration.
 * @param deps - The injected dependencies.
 * @param held - The caller's own gate: at the start, a check already running or a read holding the guard, and at a turn, the check ended or a requested read
 *   waiting.
 * @returns True when the check stands down.
 */
function siteLinkCheckStandsDown(deps: PrecachingDeps, held: boolean): boolean {

  return deps.isGracefulShutdown() || !isAutomaticLoginInEffect(CHANNEL_WEBSITE_TAG) || held || browserCannotRead(deps) || isLoginOnScreen();
}

/**
 * What the background check of linked channel websites holds from its start to its end.
 */
interface SiteLinkCheck {

  // The check's controller, the one siteLinkCheck holds while the check stands, which a stream registering and the shutdown's stop abort.
  readonly check: AbortController;

  // The injected dependencies the check runs on.
  readonly deps: PrecachingDeps;

  // The sites due at the check's start, in the listing's order.
  readonly due: readonly LinkedSite[];

  // Drops the check's subscription to stream registration.
  readonly unsubscribe: () => void;
}

/**
 * The background check of linked channel websites past its gates: reads its due sites in turn, one page at a time, until a turn's gates end it. Each turn
 * reads the gates siteLinkCheckStandsDown reads, its own gate there the check ended, by a stream registering or the shutdown's stop, or a requested read
 * waiting, and then a registered stream, any of which ends the check, so a requested read queued during the check runs at its release. A turn then passes a
 * site the due rule, read afresh, leaves out, one whose page another reader holds and one whose reading siteReadings holds, and reads the rest through
 * readSiteLink. Each turn's gates and its page's browser acquisition run with nothing awaited between them, so the check never launches a browser. The check
 * drops its subscription to stream registration on every exit, and while it is still the one standing it clears siteLinkCheck and releases the guard through
 * releasePrecacheGuard, which hands on whatever waited for it. Never rejects.
 * @param check - The check. See SiteLinkCheck.
 */
async function runSiteLinkCheck({ check, deps, due, unsubscribe }: SiteLinkCheck): Promise<void> {

  try {

    for(const { domain } of due) {

      if(siteLinkCheckStandsDown(deps, check.signal.aborted || (requestedReads.size > 0)) || (deps.getStreamCount() > 0)) {

        return;
      }

      const site = dueLinkedSites(deps).find((candidate) => candidate.domain === domain);

      if(!site || isBackgroundPageHeld(domain) || siteReadings.has(domain)) {

        continue;
      }

      // eslint-disable-next-line no-await-in-loop -- The check reads its sites one page at a time, so a quiet moment opens no burst of tabs.
      await readSiteLink(site, check, deps);
    }
  } finally {

    unsubscribe();

    // The shutdown's stop clears siteLinkCheck and the guard itself, so a check the stop ended releases nothing.
    if(siteLinkCheck === check) {

      siteLinkCheck = null;
      releasePrecacheGuard(deps);
    }
  }
}

/**
 * Requests the check of a login an automatic login just submitted on a sign-in record: a fresh read of the guide of the provider whose module names the record,
 * queued as requestLoginCheck queues a named provider, so the run takes it ahead of every pick and its order becomes the record's newest check, or for a
 * record no module names, a sign-in row's, a reading of its page through checkRowLogin. The check is of the automatic kind, which tells the automatic login
 * check observer and logs lines of its own, unless the record's newest check is a person's that still owes them an answer: one not yet answered, or one whose
 * deferred re-attempt is still owed. Then the request takes the person's kind, so the person hears Checking, its verdict and its re-attempt's as for their own
 * login. Returns at once during a graceful shutdown, and a browser that is gone or impaired answers the check unconfirmed at once instead.
 * @param signIn - The sign-in record an automatic login just submitted on.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function requestAutomaticLoginCheck(signIn: SignIn, deps: PrecachingDeps = defaultPrecachingDeps): void {

  if(deps.isGracefulShutdown()) {

    return;
  }

  /* A person's check still owes them its re-attempt's answer while that re-attempt's entry is owed, which is read rather than a mark set on the last answer,
   * because every answer, the re-attempt's own unconfirmed one included, goes out through answerLoginCheck, which cannot tell which answer is the last.
   */
  const { id } = signIn;
  const newest = newestChecks.get(id);
  const owesPerson = (newest?.automatic === false) && (!newest.answered || owesReattemptAnswer(id));

  // The check reads the guide of the module naming the record, and a record no module names has no guide, so its page is read.
  const provider = deps.getProviderForSignIn(id);

  if(!provider) {

    checkRowLogin({ automatic: !owesPerson, signIn }, deps);

    return;
  }

  queueLoginChecks({ automatic: !owesPerson, providers: [provider] }, deps);
}

/**
 * Queues a login check of each provider at the next order, which the run takes ahead of every pick, records that order and the check's kind as the provider's
 * newest check, so every earlier check of the provider answers nothing more, and then starts the run when it can, which also runs the picks a login session held.
 * A browser that is gone or impaired answers every queued check unconfirmed at once instead. A provider already queued keeps its place, and a queued check keeps
 * its announcement only for a request of its own kind: a queued check always shares its order with the newest check's record, so that record's kind is the
 * queued check's, and a request of the other kind starts unannounced, so the run tells that kind's observer Checking and starts the check's held-page bound
 * afresh. The lapse of a wait answers only an announced entry, so a check that changed kind is never answered on the bound the other kind's check started.
 * @param options - The checks to queue.
 * @param options.automatic - Whether the checks are of the automatic kind.
 * @param options.providers - The providers whose login to check.
 * @param deps - The injected dependencies.
 */
function queueLoginChecks({ automatic, providers }: { automatic: boolean; providers: readonly ProviderModule[] }, deps: PrecachingDeps): void {

  for(const provider of providers) {

    const { id } = provider.signIn;
    const queued = requestedReads.get(id);
    const order = advanceReadOrder();
    const announced = (queued?.kind === "check") && queued.announced && (newestChecks.get(id)?.automatic === automatic);

    newestChecks.set(id, { answered: false, automatic, order });
    requestedReads.set(id, { announced, kind: "check", order });
  }

  if(browserCannotRead(deps)) {

    answerQueuedChecksUnconfirmed(deps);

    return;
  }

  startRequestedRun(deps);
}

// Why a service is owed the deferred re-attempt: a pass stood aside from it without reading, its read fell short of the whole lineup, its read rejected other than by
// a stop, or a login check could not confirm its login.
type DeferredRetryCause = "check" | "deferred" | "incomplete" | "rejected";

/**
 * Reads whether a re-attempt entry still owes its login check an answer: its mark is the identity of its service's newest check. An entry no check earned, and one
 * whose check a newer check of the service superseded, owe none, so each counts as a plain re-attempt wherever the slot or a pass reads the mark.
 * @param id - The id of the sign-in record of the service the entry is for.
 * @param owedRead - The entry.
 * @returns True when the entry's check is its service's newest.
 */
function owesCheckAnswer(id: string, owedRead: OwedRead): boolean {

  return (owedRead.check !== null) && (newestChecks.get(id)?.order === owedRead.check);
}

/**
 * Reads whether the deferred re-attempt still owes a service's newest check its answer, wherever the re-attempt's entry for the service stands: in the slot, or
 * with the pass in progress, which took its record out of the slot at its fire and holds the service until its turn has ended.
 * @param id - The id of the service's sign-in record.
 * @returns True when an entry for the service owes its newest check an answer.
 */
function owesReattemptAnswer(id: string): boolean {

  return [ schedule.retry?.owed.get(id), retryPassOwed?.get(id) ].some((owedRead) => (owedRead !== undefined) && owesCheckAnswer(id, owedRead));
}

/**
 * Merges services owed a read into those the re-attempt slot holds: each service keeps the latest of its failure orders, so a failure that follows a confirmed
 * read is still owed, and keeps the newer of its entries' check marks, a mark beating none, since only the newer check can still be its service's newest.
 * @param owed - The services to add, each with its failure order and the identity of the login check that earned it, if one did.
 * @returns The slot's services with the additions merged in.
 */
function mergeOwedReads(owed: Iterable<readonly [ string, OwedRead ]>): Map<string, OwedRead> {

  const merged = new Map(schedule.retry?.owed);

  for(const [ id, { check, order } ] of owed) {

    const held = merged.get(id);
    const heldCheck = held?.check ?? null;
    const newerCheck = ((heldCheck === null) || ((check !== null) && (check > heldCheck))) ? check : heldCheck;

    merged.set(id, { check: newerCheck, order: Math.max(held?.order ?? 0, order) });
  }

  return merged;
}

/**
 * Writes the re-attempt slot with the services it owes and arms its pass a full delay out, merging into the record the slot holds as mergeOwedReads merges: a
 * pending pass, or the login checks' entries a pass that met no browser held with no timer. Every owed service waits the full delay after the newest arm rather
 * than what is left of an earlier one's wait, and updateSchedule disposes the timer the merged record replaces. A new failure reaches this through
 * armDeferredRetry, a pass re-arming what it still owes reaches it directly, with the orders and marks it already holds, and a full request reaches it to arm
 * the login checks' entries the slot holds with no timer. Arms nothing during a shutdown, where scheduling work against the browser is precisely what teardown
 * is closing down.
 * @param owed - The services to add, each with its failure order and the identity of the login check that earned it, if one did.
 * @param deps - The injected dependencies, handed to the pass this arms.
 * @returns True when the pass was armed.
 */
function armRetrySlot(owed: ReadonlyMap<string, OwedRead>, deps: PrecachingDeps): boolean {

  if(deps.isGracefulShutdown()) {

    return false;
  }

  const merged = mergeOwedReads(owed);

  LOG.debug("precache", "Scheduling one deferred discovery re-attempt for %d service%s in %d minutes.", merged.size, (merged.size === 1) ? "" : "s",
    PRECACHE_RETRY_DELAY / 60000);

  // The re-attempt is the process's work as well, so its callback runs outside any stream context for the reason the cycle's does, whatever context arms it.
  updateSchedule({ retry: { owed: merged, timer: deps.clock.schedule(() => runOutsideStreamContext(() => void runDeferredRetry(deps)), PRECACHE_RETRY_DELAY) } });

  return true;
}

/**
 * Keeps the entries that still owe their login check an answer among the services a re-attempt pass leaves unread because no browser is running, at its fire or
 * between its services, and drops the rest, whose services in use the next launch's cycle reads, an entry whose check a newer one superseded among them. A login
 * check's service may be out of use, which that cycle does not read, so its entry stays in the slot with no timer until the next full request, a launch's or a
 * periodic tick's, arms it on a fresh delay: a timer re-armed here would fire every few minutes for as long as the browser stays gone. A pass armed meanwhile, by
 * a failure or a re-arm of this pass, takes the entries onto its own timer.
 * @param unread - The services the pass did not read, each with its failure order and mark.
 */
function holdCheckRetries(unread: readonly (readonly [ string, OwedRead ])[]): void {

  const checks = unread.filter(([ id, owedRead ]) => owesCheckAnswer(id, owedRead));

  if(checks.length === 0) {

    return;
  }

  updateSchedule({ retry: { owed: mergeOwedReads(checks), timer: schedule.retry?.timer ?? null } });
}

/**
 * Arms the deferred re-attempt for a service whose read failed, fell short of the whole lineup or never ran, and is the one place such a service is handed to it,
 * from every path that reads a guide: a cycle's or a pick's walk that fell short or rejected, a service a cycle stood aside from for a login session or for another
 * page of its site, a pick standing aside for another page of its site, a login check that could not confirm its login or that a short read answered, and an
 * on-demand discovery's own short or failed walk. The failure takes the next read order, so a later confirmed read of the service, by any path, settles the re-attempt
 * it earned. A login check's re-attempt is marked with the identity of the check that earned it, and while that check is its service's newest its pass reads the
 * service whether or not it is in use and answers it.
 *
 * The check's cause takes that identity, and the overloads hold it to that cause alone: a check's cause cannot be passed without it, and every other cause keeps
 * the plain form a caller outside this module, which never arms a check's re-attempt, passes and its stand-ins take.
 *
 * It arms nothing during a shutdown, and nothing for a read that fell short on a service whose recorded outcome left it flagged as needing login: another walk
 * would meet the same lapsed login until the user logs in, at the login wall or on a page showing the service signed out, and that login's own check reads
 * the service then. A failed re-attempt never calls it, so a standing problem gets its one more pass and no loop.
 * @param provider - The provider owed a read.
 * @param cause - Why the provider is owed a read: a login check that could not confirm its login, deferred, a read short of the whole lineup, or a read that rejected.
 * @param deps - The injected dependencies, handed to the pass this arms; defaults to defaultPrecachingDeps.
 * @param check - The identity of the login check that earned the re-attempt, its request's order, which the check's cause alone takes.
 * @returns True when a re-attempt was armed for the service.
 */
export function armDeferredRetry(provider: ProviderModule, cause: Exclude<DeferredRetryCause, "check">, deps?: PrecachingDeps): boolean;
export function armDeferredRetry(provider: ProviderModule, cause: "check", deps: PrecachingDeps, check: number): boolean;
export function armDeferredRetry(provider: ProviderModule, cause: DeferredRetryCause, deps: PrecachingDeps = defaultPrecachingDeps,
  check: Nullable<number> = null): boolean {

  if((cause === "incomplete") && providerNeedsLogin(provider)) {

    return false;
  }

  return armRetrySlot(new Map([[ provider.signIn.id, { check, order: advanceReadOrder() } ]]), deps);
}

/**
 * Reads whether the browser is busy for a background read: a stream is registered, pending or established, or the browser carries a capture impairment, whose
 * repair relaunch waits for the browser to go idle. A read opened then would contend with the tune for the browser, or hold the repair off.
 * @param deps - The injected dependencies.
 * @param streamReason - How the reason names a registered stream: one found when a pass fires is active, and one found at a service's turn started meanwhile.
 * @returns The reason the browser is busy, or null when it is free.
 */
function busyReason(deps: PrecachingDeps, streamReason: string): Nullable<string> {

  if(deps.getStreamCount() > 0) {

    return streamReason;
  }

  if(deps.getCaptureImpairment() !== null) {

    return "the browser is impaired";
  }

  return null;
}

// How a service's read ended: the walk read the guide, with its channels, whether they are the whole lineup and the recorder's verdict, the walk was stopped, or it
// rejected otherwise.
type ServiceReadOutcome = { readonly channels: DiscoveredChannel[]; readonly complete: boolean; readonly kind: "read"; readonly verdict: LoginVerdict } |
  { readonly error: unknown; readonly kind: "failed" } | { readonly kind: "stopped" };

// How one service's turn in a pass ended: the browser was found busy before the walk, or the walk's read ended as ServiceReadOutcome says.
type ServiceWalkOutcome = { readonly kind: "busy"; readonly reason: string } | ServiceReadOutcome;

/**
 * Reads one service's guide through precacheService under a controller held in module state for the walk's whole run, so the shutdown's stop reaches it, and
 * answers how the read ended, a read with its channels and the verdict the recorder gave them. The walk a cycle, a deferred re-attempt or a requested read runs,
 * a login check's among them, goes through here. Nothing awaits before precacheService, so its browser acquisition runs in the caller's turn.
 * @param provider - The provider whose guide to read.
 * @param deps - The injected dependencies.
 * @param controller - The controller whose signal stops the walk; a fresh one, which only the shutdown's stop reaches, unless the caller hands its own.
 * @returns How the read ended.
 */
async function readUnderController(provider: ProviderModule, deps: PrecachingDeps, controller = new AbortController()): Promise<ServiceReadOutcome> {

  walkController = controller;

  try {

    return { ...await precacheService(provider, { signal: controller.signal }, deps), kind: "read" };
  } catch(error) {

    return (error instanceof DiscoveryWalkStoppedError) ? { kind: "stopped" } : { error, kind: "failed" };
  } finally {

    // The shutdown's stop clears the controller itself, and a walk begun after this one is never this one's to clear.
    if(walkController === controller) {

      walkController = null;
    }
  }
}

/**
 * Runs one service's walk for a cycle or a deferred re-attempt, stoppable by a stream starting. The subscription to stream registration is taken before the busy
 * read, so a stream registering at any point from that read to the walk's end stops the walk: one registering before the walk has its page aborts the
 * controller, and the page session's early-abort check closes the page as soon as it opens. The walk runs through readUnderController, which holds the controller
 * where the shutdown's stop reaches it.
 *
 * Nothing awaits between the caller's browser check, the subscription, the busy read and the browser acquisition, the first await precacheService reaches, so a
 * walk never acquires a browser the check found gone and never starts beside a stream the read missed; an await inserted between them breaks each guarantee.
 * @param provider - The provider whose guide to walk.
 * @param deps - The injected dependencies.
 * @returns How the turn ended.
 */
async function walkService(provider: ProviderModule, deps: PrecachingDeps): Promise<ServiceWalkOutcome> {

  const controller = new AbortController();
  const unsubscribe = deps.onStreamRegistered((): void => {

    controller.abort();
  });

  try {

    const reason = busyReason(deps, "a stream started");

    if(reason !== null) {

      return { kind: "busy", reason };
    }

    return await readUnderController(provider, deps, controller);
  } finally {

    unsubscribe();
  }
}

/**
 * Hands a service whose site has another page open - an on-demand discovery, or a session renewal - to the deferred re-attempt rather than reading it, because a
 * second page loaded beside that one contends for the same session, and the re-attempt reads the service once that page has closed. A cycle and a pick each
 * stand aside this way at a service's turn, while a login check waits for the page to close instead, since the login it was asked about is waiting on its answer.
 * @param provider - The provider whose turn it is.
 * @param deps - The injected dependencies, handed to the re-attempt this arms.
 * @returns True when the service was handed to the re-attempt rather than read.
 */
function deferForHeldPage(provider: ProviderModule, deps: PrecachingDeps): boolean {

  if(!isBackgroundPageHeld(provider.signIn.id)) {

    return false;
  }

  LOG.debug("precache", "Deferring the precache for %s: another page of its site is open.", provider.label);
  armDeferredRetry(provider, "deferred", deps);

  return true;
}

// The line a guide page whose load gave up writes, at the level logFailedRead takes from the read's holder, with how long the load waited.
const GUIDE_TIMEOUT_LINE = "%s's guide page was still not ready after %s; the service will be re-attempted.";

/**
 * Reports a read of a cycle or a requested run that rejected other than by a stop, which earns the deferred re-attempt. A walk stopped at its budget and a guide
 * page whose load gave up are each reported in a line of their own: each ended a walk that was still going, which says nothing about whether the guide would
 * answer on a settled system. Any other failure keeps the general warn.
 *
 * The guide page's give-up is the one line whose level follows the read that failed. A requested read, a service a change to the service list adds in Service
 * Setup or from the Channels tab, or the login check after a login window closes, is one the user is waiting on, so its give-up warns. A background cycle's
 * give-up writes the same words at debug under precache, because it usually heals at the deferred re-attempt this failure arms, and that re-attempt warns if the
 * guide gives up again. The walk budget's line and the general failure warn for every read.
 * @param provider - The provider whose read failed.
 * @param error - What the read rejected with.
 * @param holder - The kind of read that failed: the background cycle's, or a requested one.
 */
function logFailedRead(provider: ProviderModule, error: unknown, holder: GuardHolder): void {

  if(error instanceof DiscoveryWalkTimeoutError) {

    LOG.warn("%s's discovery walk exceeded its %s budget and was stopped; the service will be re-attempted.", provider.label,
      formatProseDuration(DISCOVERY_WALK_TIMEOUT, { beforeNoun: true }));
  } else if(isPageWaitError(error)) {

    const waited = formatProseDuration(error.elapsedMs);

    if(holder === "requested") {

      LOG.warn(GUIDE_TIMEOUT_LINE, provider.label, waited);
    } else {

      LOG.debug("precache", GUIDE_TIMEOUT_LINE, provider.label, waited);
    }
  } else {

    LOG.warn("Failed to precache %s: %s.", provider.label, formatError(error));
  }
}

/**
 * Reads the requested run's next turn off the live queue: the first queued login check, ahead of every pick, or else the first pick.
 * @returns The id of the service's sign-in record with its entry, or null when the queue is empty.
 */
function nextRequestedRead(): Nullable<readonly [ string, RequestedRead ]> {

  let firstPick: Nullable<readonly [ string, RequestedRead ]> = null;

  for(const queued of requestedReads) {

    if(queued[1].kind === "check") {

      return queued;
    }

    firstPick ??= queued;
  }

  return firstPick;
}

/**
 * Waits for a login check's provider to give its notice, under a controller held in walkController, so the shutdown's stop ends the wait as it ends a walk.
 * The caller reads the held state in the same turn as this call, and the waiter joins the provider's set in this call's synchronous part, so no notice between
 * the check and the call is missed.
 * @param provider - The provider whose other page the check waits on.
 * @param deadline - The dependencies' clock's monotonic reading at which the wait runs out.
 * @param deps - The injected dependencies.
 * @returns The notice when the provider gave it, a lapse when the deadline came first, and stopped when the shutdown's stop ended the wait.
 */
async function awaitHeldPageUnderController(provider: ProviderModule, deadline: number, deps: PrecachingDeps): Promise<"lapse" | "notice" | "stopped"> {

  const controller = new AbortController();

  walkController = controller;

  try {

    if(await awaitBackgroundPageNotice(provider.signIn.id, { clock: deps.clock, signal: controller.signal, timeoutMs: Math.max(0, deadline - deps.clock.monotonic()) })) {

      return "notice";
    }

    // A lapse and the stop can land together, so the wait's own signal decides which a false answer was.
    return controller.signal.aborted ? "stopped" : "lapse";
  } catch(error) {

    // The wait rejects with its signal's reason when the stop ends it, and anything else is not a wait the stop ended.
    if(controller.signal.aborted) {

      return "stopped";
    }

    throw error;
  } finally {

    // The shutdown's stop clears the controller itself, and a walk or a wait begun after this one is never this one's to clear.
    if(walkController === controller) {

      walkController = null;
    }
  }
}

/**
 * Runs the requested reads until the queue is empty or a turn cannot walk: at each turn the first queued login check, ahead of every pick, and otherwise the
 * first pick, each read off the live queue. Never rejects - every per-service failure is contained, as the cycle contains its own - and is started only through
 * startRequestedRun.
 *
 * A requested read is the user's, so nothing about streaming holds it back: the run reads no busy gate on streams and subscribes to no stream registration, so
 * a stream that starts never stops a requested walk, and only the shutdown's stop reaches its controller. Each turn reads, in order: a shutdown clears the queue
 * and ends the run silently; no browser, or an impaired one whose repair relaunch waits for the browser to go idle, answers every queued check unconfirmed and
 * ends the run with the picks queued, because a requested walk would hold that repair off, and the first cycle's fire after the next launch, a periodic tick's
 * fire or an impairment cleared in place resumes them; a login session on screen ends it with the rest queued for the login's end. No await lies between a
 * turn's browser check and the browser acquisition, the first await precacheService reaches, so the run never launches a browser.
 *
 * A pick comes off the queue past those gates: one read successfully since its request is skipped, one whose site has another page open is handed to the
 * deferred re-attempt, and one that falls short of the whole lineup or rejects arms the re-attempt by its cause, as a cycle's does. A login check stays on the queue
 * until its walk starts or it answers, so a gate that ends the run leaves it queued for the next: one a confirmed read answered since its request answers confirmed
 * without a walk; one past that has started, so the run tells the observer it is checking, once, the first time it gets that far; one whose service has another page
 * open waits for that page to close, to the later of its own bound, fixed at heldPageWaitMs from its first held finding in the run, and heldPageWaitMs past the end
 * a page of its record declared, read at each turn, and runs the turn again from its first gate at each notice, a lapse answering unconfirmed; and its walk answers
 * the recorder's verdict, a failed walk unconfirmed, and a walk short of the whole lineup arms the re-attempt whatever verdict it answers. A stopped walk or wait
 * answers nothing, and so does a walk a newer request for its service overtook, which arms no re-attempt, because only a service's newest check answers.
 *
 * So a check waits through its own record's automatic login, whose page declares the attempt's cap, while a channel browser read beside that login can fail
 * busy. The run takes one turn at a time and reorders nothing around a waiting check, so every check and pick queued behind it waits with it, for up to the
 * attempt's cap plus heldPageWaitMs where a page declaring no end holds it for heldPageWaitMs.
 *
 * The run reads the queue live, so a read requested while it runs is read in the same run, a check ahead of the picks, and a pick withdrawn before its turn is
 * not. Its release hands on any scope that waited and never runs the queue.
 * @param deps - The injected dependencies.
 * @returns A promise that resolves once the run ends.
 */
async function runRequestedReads(deps: PrecachingDeps): Promise<void> {

  precacheInProgress = true;

  /* Each check's own bound on its wait for another page of its service to close, by the id of the service's sign-in record: the instant on the clock fixed at
   * the check's first held finding in this run, so the turns a notice runs again spend one bound. Each turn waits to the later of it and heldPageWaitMs past the
   * end the record's open pages declared, read afresh, so the bound stands for a page that declares none while a check waits through an automatic login's
   * declared hold. A check that leaves the queue through the run takes its bound with it, and a check's announcement drops whatever bound its id holds, so a
   * check of the service answered outside the run, by a request that found no browser or an impaired one, never hands what is left of its bound to a check
   * queued after it. A run that ends leaves them all, so the next run starts each bound again at its first held finding.
   */
  const heldBounds = new Map<string, number>();

  try {

    for(let next = nextRequestedRead(); next !== null; next = nextRequestedRead()) {

      const [ id, queued ] = next;

      if(deps.isGracefulShutdown()) {

        requestedReads.clear();

        return;
      }

      if(browserCannotRead(deps)) {

        answerQueuedChecksUnconfirmed(deps);

        return;
      }

      if(holdRequestedReadsForLogin()) {

        return;
      }

      const provider = deps.getProviderForSignIn(id);

      if(!provider) {

        requestedReads.delete(id);

        continue;
      }

      if(queued.kind === "pick") {

        requestedReads.delete(id);

        if((lastSuccessOrder.get(id) ?? 0) > queued.order) {

          LOG.debug("precache", "Skipping the requested guide read for %s: a read has succeeded since it was requested.", provider.label);

          continue;
        }

        if(deferForHeldPage(provider, deps)) {

          continue;
        }

        // eslint-disable-next-line no-await-in-loop
        const outcome = await readUnderController(provider, deps);

        switch(outcome.kind) {

          case "read": {

            if(!outcome.complete) {

              armDeferredRetry(provider, "incomplete", deps);
            }

            break;
          }

          case "failed": {

            logFailedRead(provider, outcome.error, "requested");
            armDeferredRetry(provider, "rejected", deps);

            break;
          }

          case "stopped": {

            // Only the shutdown's stop reaches a requested walk, and the stop cleared the queue, so the run ends with this walk.
            break;
          }

          default: {

            assertNever(outcome);
          }
        }

        continue;
      }

      if((lastSuccessOrder.get(id) ?? 0) > queued.order) {

        requestedReads.delete(id);
        heldBounds.delete(id);

        LOG.debug("precache", "The %s login check was answered by a guide read made after the login window closed.", provider.signIn.name);
        answerLoginCheck(provider.signIn, queued.order, "confirmed", "guide");

        continue;
      }

      // The check has started, so the observer hears of it here, once, and the mark stays on the entry for every later turn that gate sends it back to. Its own
      // bound starts at its own first held finding, never at the one an earlier check of the service left, and its wait runs past that bound only while a page of
      // its record declares a later end, as its record's automatic login does.
      if(!queued.announced) {

        requestedReads.set(id, { ...queued, announced: true });
        heldBounds.delete(id);
        tellLoginCheck(provider.signIn, "checking");
      }

      // Another page of the service open or opening holds the check until that page closes, so its walk never contends with that page for the session. The
      // held state and the wait are read in the same turn, and every notice runs the turn again from its first gate.
      if(isBackgroundPageHeld(id)) {

        const bound = heldBounds.get(id) ?? (deps.clock.monotonic() + heldPageWaitMs());

        heldBounds.set(id, bound);

        LOG.debug("precache", "The %s login check is waiting for another page of its site to close.", provider.signIn.name);

        // eslint-disable-next-line no-await-in-loop
        const waited = await awaitHeldPageUnderController(provider, checkWaitDeadline(id, bound), deps);

        /* A lapse spends the check's bound and answers it unconfirmed while its entry is still marked announced, as the waited check's is, a later login end for
         * the service merged into it included. The answer is the live entry's, since a login end merged into the waited check gave it a newer identity than the
         * one this turn read, and only that newer check answers. The check has otherwise left the queue meanwhile, answered by a request that found no browser or
         * an impaired one, and an entry with no mark is a check queued after that answer, which waits for its own turn, its own announcement and its own bound.
         */
        if(waited === "lapse") {

          heldBounds.delete(id);

          const current = requestedReads.get(id);

          if((current?.kind === "check") && current.announced) {

            requestedReads.delete(id);

            if(answerLoginCheck(provider.signIn, current.order, "unconfirmed", "guide")) {

              armDeferredRetry(provider, "check", deps, current.order);
            }
          }
        }

        continue;
      }

      requestedReads.delete(id);
      heldBounds.delete(id);

      // eslint-disable-next-line no-await-in-loop
      const outcome = await readUnderController(provider, deps);

      // The walk answers the check it took off the queue, so a request for the service that lands while it walks queues a newer check, and this one's answer is
      // withheld and arms nothing.
      switch(outcome.kind) {

        case "read": {

          const answered = answerLoginCheck(provider.signIn, queued.order, outcome.verdict, readerOf(outcome));

          // A check its read could not confirm keeps its own re-attempt, which answers it again. One it answered on a read short of the whole lineup has its answer,
          // and its service is owed the lineup the read did not deliver.
          if(answered && (outcome.verdict === "unconfirmed")) {

            armDeferredRetry(provider, "check", deps, queued.order);
          } else if(answered && !outcome.complete) {

            armDeferredRetry(provider, "incomplete", deps);
          }

          break;
        }

        case "failed": {

          logFailedRead(provider, outcome.error, "requested");

          if(answerLoginCheck(provider.signIn, queued.order, "unconfirmed", "guide")) {

            armDeferredRetry(provider, "check", deps, queued.order);
          }

          break;
        }

        case "stopped": {

          // Only the shutdown's stop reaches a requested walk, and the stop cleared the queue, so the run ends with this walk and the check answers nothing.
          break;
        }

        default: {

          assertNever(outcome);
        }
      }
    }
  } finally {

    releasePrecacheGuard(deps, "requested");
  }
}

/**
 * Runs the deferred re-attempt for the services whose reads failed or never ran. Never rejects - it is driven by a timer with nobody to hand a rejection to, so
 * every per-service failure is contained the same way the cycle contains its own.
 *
 * A service read successfully since its failure - by a later cycle, an on-demand discovery a user triggered, a requested read or a login check - is skipped
 * rather than re-walked, because the walk it would run is the expensive part and the answer is already in hand, and so is a service PrismCast does not count as
 * in use, unless its entry still owes a login check an answer, which reads the service whether or not it is in use, since the login the user just ended is its
 * own. A login session that begins before the pass reaches a service stops the pass where it stands and re-arms everything still owed, so the walks resume once
 * the user is done rather than putting a tab in the tab strip they are logging in through or flagging the service they are logging into, and a stream starting
 * stops it the same way. A requested read waiting pauses it at the next turn after the login check the same way, so the requested reads run at its release. A
 * service another page of whose site is open is re-armed alone and the pass goes on. A read that fails or falls short here arms nothing: this is the one pass a
 * failure earns.
 * A pass that meets no browser, at its fire or between its services, keeps the entries it has not reached that still owe a login check an answer for the next
 * full request and drops the rest.
 *
 * A login check's entry answers the check once more, since the login the user ended is still owed a result: its read answers the recorder's verdict and its
 * failure unconfirmed, and an entry a confirmed read settled since its failure answers confirmed as it is skipped. That answer arms nothing, because this is the
 * one pass the check's failure earned, and it goes out only while the check is its service's newest: once a newer check of the service is requested, the entry
 * answers nothing, whichever of its answers comes due. A pass that stands aside from the entry - for a busy browser, a stop, a pause or another page of its
 * site - answers nothing and re-arms it with its mark, so the pass that reads it answers. An entry held with no timer answers at the pass the next full request
 * arms, which can come well after the login window closed.
 * @param deps - The injected browser and provider-registry dependencies.
 * @returns A promise that resolves once the pass completes, pauses or is skipped.
 */
async function runDeferredRetry(deps: PrecachingDeps): Promise<void> {

  const pending = schedule.retry;

  // Clear the slot before acting on it, through the one writer, because this fire spends its record: one left standing would tell a later cancellation or merge
  // that a pass is still scheduled when none is, and each path below that owes the services another pass, a re-arm or a hold, writes a record of its own.
  updateSchedule({ retry: null });

  // A fire finds its own record in the slot, because every write that drops a re-attempt record disposes that record's timer first.
  if(!pending) {

    return;
  }

  if(deps.isGracefulShutdown()) {

    return;
  }

  // Stop rather than walk when no browser is running, as the cycle does. The pass re-arms nothing, because the next launch requests a cycle over every service
  // in use, the ones this pass owes among them, and it holds the login checks' entries, whose services that cycle may not read, for the next full request.
  if(!deps.isBrowserConnected()) {

    LOG.debug("precache", "Skipping the deferred discovery re-attempt: no browser is running.");
    holdCheckRetries(Array.from(pending.owed));

    return;
  }

  // A busy browser holds the pass back, re-armed on its own delay with every service's failure order and mark kept.
  const reason = busyReason(deps, "a stream is active");

  if(reason !== null) {

    LOG.debug("precache", "Deferring the discovery re-attempt: %s.", reason);
    armRetrySlot(pending.owed, deps);

    return;
  }

  /* A read holding the guard is already walking guides, quite possibly these same ones, and a pending cycle is about to. This pass exists to try again on a
   * settled system, not to contend with a read in flight, so it re-arms itself for its services on its own delay, as it does for a login session, rather than
   * dropping them: the read in flight may walk a scope that leaves them out, and when the pass fires again it skips any service read successfully meanwhile.
   */
  if(precacheInProgress || (schedule.cycle !== null)) {

    LOG.debug("precache", "Deferring the discovery re-attempt: a precache run is already in progress.");
    armRetrySlot(pending.owed, deps);

    return;
  }

  precacheInProgress = true;

  const owed = Array.from(pending.owed);

  let attempted = 0;
  let succeeded = 0;

  // The services this pass leaves unread because a login session came up, a stream started or a requested read is waiting, with why, named rather than counted:
  // they are re-armed below with the failure orders and marks they already hold.
  let pause: Nullable<{ readonly reason: string; readonly remaining: readonly (readonly [ string, OwedRead ])[] }> = null;

  try {

    for(const [ index, [ id, owedRead ] ] of owed.entries()) {

      // The services from this turn's on are what the pass still owes, so a request reading them while this turn's walk runs finds this service's entry too.
      retryPassOwed = new Map(owed.slice(index));

      // Re-checked every iteration, exactly as the cycle's own loop does: a shutdown that begins mid-pass must stop opening discovery pages, or the next
      // getCurrentBrowser relaunches the Chrome that teardown just closed.
      if(deps.isGracefulShutdown()) {

        break;
      }

      // Stop the same way once the browser is gone, holding the login checks' entries from here on as the check at the fire does. No await lies between this
      // check and the browser acquisition precacheService reaches through withProviderGuidePage, so a walk never acquires a browser this check found gone and the
      // pass never launches one; an await inserted between them breaks that.
      if(!deps.isBrowserConnected()) {

        holdCheckRetries(owed.slice(index));

        break;
      }

      const provider = deps.getProviderForSignIn(id);

      if(!provider) {

        continue;
      }

      // A service PrismCast does not count as in use is owed nothing, so the pass reads that at each service's turn, as the cycle does. An entry still owing its
      // login check an answer is the exception: the service is the one the user just logged in to, in use or not.
      if(!owesCheckAnswer(id, owedRead) && !isSignInInUse(provider.signIn)) {

        LOG.debug("precache", "Skipping the deferred re-attempt for %s: PrismCast no longer counts it as in use.", provider.label);

        continue;
      }

      if((lastSuccessOrder.get(id) ?? 0) > owedRead.order) {

        LOG.debug("precache", "Skipping the deferred re-attempt for %s: a read has succeeded since it failed.", provider.label);

        // A login check's pass that a confirmed read settled answers the check with that read, as a requested run answers a check a read made since its request.
        if(owedRead.check !== null) {

          answerLoginCheck(provider.signIn, owedRead.check, "confirmed", "guide");
        }

        continue;
      }

      /* Stop where the login session found us, and take everything from here with us. A walk's tab would appear in the tab strip the user is logging in
       * through, and a walk of the service being logged into would meet its login wall and flag it mid-login. The check reads live state, so the pass that
       * re-arms below runs to the end once the session is over; the services already read are behind us and the ones skipped above are settled, so what remains
       * is exactly what is still owed.
       */
      if(isLoginModeActive()) {

        pause = { reason: "a login session is on screen", remaining: owed.slice(index) };

        break;
      }

      // Yield to a requested read waiting, as the cycle does, re-arming everything from here so the requested reads run at this pass's release. The check sits
      // after the login check, which during a session stops the pass first.
      if(requestedReads.size > 0) {

        pause = { reason: "a requested read is waiting", remaining: owed.slice(index) };

        break;
      }

      // A page of the service's site already open - an on-demand discovery, or a session renewal - defers the service alone, keeping its failure order and its
      // mark, and the pass goes on to the services behind it.
      if(isBackgroundPageHeld(id)) {

        LOG.debug("precache", "Deferring the precache for %s: another page of its site is open.", provider.label);
        armRetrySlot(new Map([[ id, owedRead ]]), deps);

        continue;
      }

      // eslint-disable-next-line no-await-in-loop
      const outcome = await walkService(provider, deps);

      switch(outcome.kind) {

        case "busy": {

          pause = { reason: outcome.reason, remaining: owed.slice(index) };

          break;
        }

        case "stopped": {

          // A walk the shutdown's stop ended ends the pass without a line, as a shutdown does.
          if(deps.isGracefulShutdown()) {

            return;
          }

          LOG.debug("precache", "Stopped the precache walk for %s: a stream started.", provider.label);
          pause = { reason: "a stream started", remaining: owed.slice(index) };

          break;
        }

        case "read": {

          attempted++;

          if(outcome.complete) {

            succeeded++;
          }

          // A login check's pass answers the check with the recorder's verdict, in the lines of what answered it, since a walk the validator rejects is answered by
          // its page.
          if(owedRead.check !== null) {

            answerLoginCheck(provider.signIn, owedRead.check, outcome.verdict, readerOf(outcome));
          }

          break;
        }

        case "failed": {

          attempted++;

          /* This is the one pass a failure earns, so every rejection other than a stop - a walk stopped at its budget, a guide page whose load gave up, or any
           * other failure - is reported here and left there. Queuing the service again would put a standing problem on an unbounded loop, waking the browser for
           * it every few minutes for the life of the process.
           */
          if(outcome.error instanceof DiscoveryWalkTimeoutError) {

            LOG.warn("%s's discovery walk exceeded its %s budget and was stopped.", provider.label, formatProseDuration(DISCOVERY_WALK_TIMEOUT, { beforeNoun: true }));
          } else if(isPageWaitError(outcome.error)) {

            LOG.warn("%s's guide page was still not ready after %s on the re-attempt.", provider.label, formatProseDuration(outcome.error.elapsedMs));
          } else {

            LOG.warn("The deferred channel discovery re-attempt failed for %s: %s.", provider.label, formatError(outcome.error));
          }

          if(owedRead.check !== null) {

            answerLoginCheck(provider.signIn, owedRead.check, "unconfirmed", "guide");
          }

          break;
        }

        default: {

          assertNever(outcome);
        }
      }

      if(pause) {

        break;
      }
    }

    if(attempted > 0) {

      LOG.info("Deferred channel discovery re-attempt complete: %d of %d service%s now have a lineup.", succeeded, attempted, (attempted === 1) ? "" : "s");
    }

    /* Re-arm what the login session, the stream or the waiting requested read interrupted, the stopped service included, each with the failure order and the
     * mark it already holds. This function drops the pending state at entry, so arming here schedules exactly one fresh pass rather than stacking on a handle that
     * is still standing.
     */
    if(pause) {

      LOG.debug("precache", "Deferring %d service%s from the discovery re-attempt: %s.", pause.remaining.length, (pause.remaining.length === 1) ? "" : "s",
        pause.reason);

      armRetrySlot(new Map(pause.remaining), deps);
    }
  } finally {

    retryPassOwed = null;
    releasePrecacheGuard(deps);
  }
}

/**
 * Executes one sequential precache cycle over the services in use its scope admits, each walk replacing its service's lineup only when its read succeeds.
 * Which services are in use is read when the cycle fires, so a service that falls out of use during the settle delay is never walked, and again at each
 * service's turn, so one that falls out of use while the cycle walks an earlier service is skipped. A service whose read fails - it fell short of the whole lineup,
 * its walk ran past its budget, its guide page's load gave up, or it rejected otherwise - and one the cycle stands aside from because a
 * login session is on screen or another page of its site is open each earn the deferred re-attempt at once, minutes later, once whatever contention or user
 * session may have starved them has passed. A stream registering stops the walk in flight and pauses the cycle, which hands every service it had not finished on
 * to a cycle that waits for quiet. A requested read waiting pauses it the same way at its next turn after the login stand-aside, and its release runs the
 * requested reads before that hand-off.
 *
 * The fire itself starts a run of the requested reads when one can start, which is how a launch and the periodic tick resume a queue: the fire comes a settle
 * delay after the launch's ready observer, so the supervisor has published the browser the run reads by then. A run it starts holds the guard, so the cycle's
 * scope waits in requestedScope for the run's release.
 * @param scope - The services the cycle walks, read from the cycle slot when the cycle fired.
 * @param deps - The injected browser and provider-registry dependencies.
 * @returns A promise that resolves once the cycle completes, pauses or stops.
 */
async function runPrecacheCycle(scope: PrecacheScope, deps: PrecachingDeps): Promise<void> {

  /* The gates, in their fixed order. Before the cycle takes the guard below, only the requested run the fire starts takes it, and only the held-guard gate
   * writes requestedScope. A graceful shutdown that began while the cycle was pending ends it: discovery opens browser pages via getCurrentBrowser(), which would
   * relaunch Chrome after shutdown closed it, so this makes the cycle a no-op during teardown regardless of how the timer-cancellation race resolves.
   */
  if(deps.isGracefulShutdown()) {

    return;
  }

  // The fire resumes the requested reads a login session, a lost or impaired browser, or a crash during a login left queued, at a point where a launched browser
  // is already published. A run this starts takes the guard in this same turn, so the gate below sends the cycle's scope to wait for the run's release.
  startRequestedRun(deps);

  // A read holding the guard cannot take this scope on, so the scope waits in requestedScope for that read's release, which hands it on as a fresh request.
  if(precacheInProgress) {

    requestedScope = requestedScope ? mergeScopes(requestedScope, scope) : scope;

    LOG.debug("precache", "Precache deferred: already in progress.");

    return;
  }

  // Stop rather than walk when no browser is running. Discovery acquires its browser through getCurrentBrowser(), which would launch Chrome for a cycle, and the
  // next launch requests its own cycle over every service in use.
  if(!deps.isBrowserConnected()) {

    LOG.debug("precache", "Skipping a precache cycle: no browser is running.");

    return;
  }

  // A busy browser holds the cycle back with its scope, re-checked after the busy re-check, and a pending re-attempt stays on its own delay.
  const reason = busyReason(deps, "a stream is active");

  if(reason !== null) {

    LOG.debug("precache", "Deferring the precache cycle: %s. Re-checking in %ds.", reason, PRECACHE_BUSY_RECHECK / 1000);
    armCycle(scope, deps, PRECACHE_BUSY_RECHECK);

    return;
  }

  // The services the cycle walks: the provider registry's, in its order, that the scope admits and isSignInInUse counts as in use when the cycle fires. A
  // scope that admits none walks nothing and announces nothing.
  const slugs = deps.getProviderSlugs().filter((slug) => {

    const provider = deps.getProviderBySlug(slug);

    return ((scope.kind === "all") || scope.slugs.has(slug)) && (provider !== undefined) && isSignInInUse(provider.signIn);
  });

  if(slugs.length === 0) {

    return;
  }

  precacheInProgress = true;

  const cycleElapsed = startTimer(deps.clock);

  // The services whose read failed and earned the deferred re-attempt; the completion line reports how many.
  const failed: string[] = [];

  let deferred = 0;
  let succeeded = 0;

  // The services this cycle had not finished when a stream started or a requested read came to wait, the stopped one included, with why. They are handed on
  // rather than owed, because their reads never ran.
  let pause: Nullable<{ readonly reason: string; readonly remaining: readonly string[] }> = null;

  LOG.info("Starting channel lineup precaching for %d service%s.", slugs.length, (slugs.length === 1) ? "" : "s");

  try {

    // Services are precached sequentially - each opens a browser page and navigates to a heavy SPA, so concurrent execution would stress system resources.
    for(const [ index, slug ] of slugs.entries()) {

      // Stop opening new discovery pages once a graceful shutdown begins mid-cycle. The entry guard above only covers a cycle that has not started; without this,
      // a cycle already in its loop when shutdown closes the browser would call getCurrentBrowser() below and relaunch Chrome. Break rather than continue so no
      // further service is processed.
      if(deps.isGracefulShutdown()) {

        break;
      }

      /* Stop the same way once the browser is gone, leaving the services this cycle has not reached to the next launch's cycle. No await lies between this check
       * and the browser acquisition precacheService reaches through withProviderGuidePage, so a walk never acquires a browser this check found gone and the
       * scheduler never launches one; an await inserted between them breaks that guarantee.
       */
      if(!deps.isBrowserConnected()) {

        break;
      }

      const provider = deps.getProviderBySlug(slug);

      if(!provider) {

        continue;
      }

      // Skip a service PrismCast does not count as in use. That is read at each turn rather than once when the cycle fired, because a list save, a login or
      // an expiry can change it while a cycle walks.
      if(!isSignInInUse(provider.signIn)) {

        LOG.debug("precache", "Skipping precache for %s: PrismCast no longer counts it as in use.", provider.label);

        continue;
      }

      /* Stand aside while a login session is on screen. A walk's tab would appear in the tab strip of the shared window, the window the user is logging in
       * through, and a walk of the service being logged into would meet its login wall and flag the service as needing login while the user is still signing in.
       * The service is handed to the deferred re-attempt at once, the machinery that exists for every service a pass still owes a read, and the re-attempt and
       * the login-end observer pick the reads up once the session ends.
       */
      if(isLoginModeActive()) {

        LOG.debug("precache", "Deferring the precache for %s: a login session is on screen.", provider.label);
        armDeferredRetry(provider, "deferred", deps);
        deferred++;

        continue;
      }

      /* Yield to a requested read waiting: the cycle pauses as a stream pauses it, handing this service and the rest on, and its release runs the requested reads
       * before that hand-off. The check sits after the login stand-aside, so a turn during a login session, when the queue could not run at the release, defers
       * its service as above rather than handing the pass on to a cycle that would only meet the session again.
       */
      if(requestedReads.size > 0) {

        pause = { reason: "a requested read is waiting", remaining: slugs.slice(index) };

        break;
      }

      // Stand aside as well while another page of the service's site is open.
      if(deferForHeldPage(provider, deps)) {

        continue;
      }

      // eslint-disable-next-line no-await-in-loop
      const outcome = await walkService(provider, deps);

      switch(outcome.kind) {

        case "busy": {

          pause = { reason: outcome.reason, remaining: slugs.slice(index) };

          break;
        }

        case "stopped": {

          // A walk the shutdown's stop ended ends the cycle without a line, as a shutdown does, and the release below finds nothing to hand on.
          if(deps.isGracefulShutdown()) {

            return;
          }

          LOG.debug("precache", "Stopped the precache walk for %s: a stream started.", provider.label);
          pause = { reason: "a stream started", remaining: slugs.slice(index) };

          break;
        }

        case "read": {

          // A walk short of the whole lineup is a failed read, and earns the re-attempt unless its own outcome left the service behind a login wall.
          if(outcome.complete) {

            succeeded++;
          } else if(armDeferredRetry(provider, "incomplete", deps)) {

            failed.push(slug);
          }

          break;
        }

        case "failed": {

          // Every rejection other than a stop earns the deferred re-attempt.
          logFailedRead(provider, outcome.error, "background");

          if(armDeferredRetry(provider, "rejected", deps)) {

            failed.push(slug);
          }

          break;
        }

        default: {

          assertNever(outcome);
        }
      }

      if(pause) {

        break;
      }
    }

    /* A paused cycle hands every service it had not finished to requestedScope before its release, which hands the scope on as a fresh request: the cycle that
     * follows waits in the cycle slot for quiet and reads only those services. A cycle that yielded to a requested read has its release run the requested reads
     * first, and the scope waits for their run's release. The pause line takes the completion line's place, because the pass is not done.
     */
    if(pause) {

      const handOff: PrecacheScope = { kind: "services", slugs: new Set(pause.remaining) };

      requestedScope = requestedScope ? mergeScopes(requestedScope, handOff) : handOff;

      LOG.info("Channel lineup precaching paused because %s: %d service%s cached and %d still to read.", pause.reason, succeeded, (succeeded === 1) ? "" : "s",
        pause.remaining.length);

      return;
    }

    const elapsed = (cycleElapsed() / 1000).toFixed(1).replace(/\.0$/, "");
    const failedSuffix = (failed.length > 0) ? ", " + String(failed.length) + " failed and will be re-attempted" : "";
    const deferredSuffix = (deferred > 0) ? ", " + String(deferred) + " deferred for a login session" : "";

    LOG.info("Channel lineup precaching complete: %d service%s cached%s%s in %ss.", succeeded, (succeeded === 1) ? "" : "s", failedSuffix, deferredSuffix, elapsed);
  } finally {

    releasePrecacheGuard(deps);
  }
}
