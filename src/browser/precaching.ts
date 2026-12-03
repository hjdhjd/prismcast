/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * precaching.ts: Service channel lineup precaching for PrismCast.
 */
import { DOCUMENT_LOAD_CEILING_MS, loadDocument, reloadDocument } from "./navigation.ts";
import type { DiscoveredChannel, GuideLineup, LoginVerdict, Nullable, ProviderModule, ResolvedChannel, ResolvedSiteProfile, SignIn, SignInReading,
  SignInSubject } from "../types/index.ts";
import { LOG, assertNever, boundedWait, formatError, formatProseDuration, pollUntil, runOutsideStreamContext, startTimer, tellObserver, timeoutSignal,
  withEvaluateBound } from "../utils/index.ts";
import type { LinkReading, LinkWatch } from "./linkReading.ts";
import { SIGN_IN_WATCH_SPAN_MS, declaredMarkers, readSignInOnce, recordSignInVerdict, watchSignInPage } from "./signInState.ts";
import type { SignInMarkers, SignInWatchAnswer } from "./signInState.ts";
import { classifyBlockedPage, landedPageOf, watchForLoginPage } from "./blockedPage.ts";
import { clearLoginAttempt, clearSignInNeedsLogin, getSignInState, getSitesVerifiedBy, getSubjectsNeedingLogin, liftTvEverywhereLoginEnd } from "../config/health.ts";
import { createDiscoveryPage, emulateLayoutSurface, getCaptureImpairment, getCurrentBrowser, isBrowserConnected, isGracefulShutdown, registerManagedPage,
  syncWindowVisibility, unregisterManagedPage } from "./index.ts";
import { getAllStreams, getStreamCount, onStreamRegistered } from "../streaming/registry.ts";
import { getPersistedLineup, persistProviderLineup } from "../config/providerLineups.ts";
import { getProfilePicker, getServiceDisplayName, getSiteAskPages, isAutomaticLoginInEffect, isChannelWebsite, resolveSignInSubject } from "../config/services.ts";
import { getProviderBySlug, getProviderForSignIn, getProviderSlugs, getStrategyPreparer, isDomainStreaming, isSignInInUse,
  providerNeedsLogin } from "./channelSelection.ts";
import { isLoginModeActive, isLoginOnScreen } from "./login.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import type { BlockedPageClassification } from "./blockedPage.ts";
import { CHANNEL_WEBSITE_TAG } from "../config/services.shared.ts";
import type { Clock } from "homebridge-plugin-utils";
import { DISCOVERY_WALK_TIMEOUT } from "./tuning/shared.ts";
import type { DocumentReadiness } from "./navigation.ts";
import type { EndedLoginSession } from "./login.ts";
import type { LoginCheckState } from "./precaching.shared.ts";
import type { OverlayPhase } from "./consent.ts";
import type { Page } from "puppeteer-core";
import type { PersistedLineupChannel } from "../config/providerLineups.ts";
import type { ServiceOrderChange } from "../config/services.ts";
import type { SignInStateEntry } from "../config/health.ts";
import { getProfileForUrl } from "../config/profiles.ts";
import { getSignIn } from "../providers/index.ts";
import { isDeepStrictEqual } from "node:util";
import { isPageWaitError } from "./pageWait.ts";
import { readListedSubjectChannels } from "../config/userChannels.ts";
import { startOverlayHandling } from "./consent.ts";
import { watchLinkAnswers } from "./linkReading.ts";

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
 * A login no guide answers for queues no check, and its end still starts the run of the picks the session held. The end reads the login's own page instead,
 * once and beside any read holding the guard. A sign-in row's login, of a record no provider's module names, is read whatever its login state, on the page of
 * the first channel listed with a source of the record and held under the record's id, so an automatic login of the record and the reading see each other's page.
 * It tells the check's observer Checking and its verdict as a guide read's check does and answers through the same newest-check rule, a reading that finds the
 * service logged in or logged out records that verdict whatever the entry reads as it lands, as a guide read's check records its walk, and one that cannot tell
 * clears the flag for a person's check while the entry stands as the check found it. It arms no re-attempt. Its reads look for the record's declared markers, signed in
 * and signed out, and a reading that ends unconfirmed on the listed channel's loaded page with no marker and no sign-in control warns that the service may have changed
 * them. A person's check of a site no record holds reads the site whatever its state, held under its domain and telling no observer: a reading that finds the site
 * logged in marks the site verified, one that cannot tell clears any flag as a dismissal would and lifts any end, and one that finds it logged out leaves the
 * state and any end standing, each only on the state it found standing. Only a record's or a site's newest reading answers.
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
 * Each launch reads once more the page of every sign-in row flagged as needing login, through the startup pass the ready observer arms with
 * armFlaggedRowReading, so a flag that stood across a restart or a relaunch is read again with nothing typed and the automatic login its mark arms can run.
 * The pass fires a settle delay after the launch, reads each flagged row in use in turn on its listed channel's page, held under the record's id beside any read
 * holding the guard, stands aside for another page of the record or a reading of the record in progress, and records what it reads through the sign-in
 * state writer alone, in lines of its own: it tells no observer, lifts no attempt record and clears no flag a reading cannot decide. A launch ends the pass
 * the launch before it left running, its reading in flight with it, and so does the shutdown's stop, so each launch reads a flagged row once, in its own pass.
 *
 * An automatic login's submit requests its check through requestAutomaticLoginCheck, on the same queue and the same terms, or as a row's reading of its page
 * for a record no provider's module names. That check is of the automatic kind: it tells the automatic login check observer rather than the login check
 * observer and logs lines of its own, so the page that shows a person's checks hears nothing of it. A person's check of the service that still owes them an
 * answer, unanswered or still owed its re-attempt's, takes the request as a check of the person's kind instead, so the person hears Checking, its verdict and
 * its re-attempt's as they would for their own login alone.
 *
 * A channel browser request that would walk a service's guide - a refresh, or a read with nothing cached - answers the scheduler's read of that service already
 * in progress, through joinBackgroundRead, rather than walking the guide a second time beside it, and meets that read's channels and its verdict: the read's own
 * settlement, which precacheService awaits on every path. While another page of the service is open or opening the request waits for that page to close through
 * awaitBackgroundPageNotice, bounded by heldPageWaitMs, so the channel browser never opens a second page of a service.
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
 * This module also owns the discovery-outcome policy (recordDiscoveryOutcome): the single source of truth for how a completed discovery walk translates into the
 * sign-in state of its provider's record and a persisted channel lineup, shared by the precache cycle here and the /services/:slug/channels endpoint. The routes
 * layer records no discovery outcome itself - the endpoint hands its walk to the recorder, which hands its verdict to the sign-in state writer and calls the
 * lineup store. A walk whose channels its provider's validator rejects proves no paid access, so the recorder answers its login by one read of its page's sign-in
 * evidence. The page session itself is owned by withBackgroundPage: the one guarded-page primitive every background page of a provider or of a site is opened
 * through, which also records the holders it holds pages for, a sign-in record by its id and a site no record holds by its domain. The guide walks of the
 * precache cycle and of that endpoint run on it through withProviderGuidePage, the one place the incomplete-walk retry policy lives, so no provider carries a
 * retry of its own.
 *
 * Every timer and deadline this module arms - the settle delay before a cycle, the busy re-check, the periodic tick, the startup pass's settle delay, the deferred
 * re-attempt, a login check's wait for another page of its service, and each walk's ceiling - runs on the clock its dependencies carry, and so does every timer a walk's
 * login watch, a page's classification, the discovery-phase overlay poll, and a page reading's load and watch arm, so one injected clock drives the whole schedule. The
 * module's stopwatches, which time each read and each cycle for their log lines, read that clock beside the timers.
 */

// The settle delay in milliseconds before a requested cycle walks its first guide. It gives a browser that just launched time to settle, and every request that
// arrives inside it joins the pending cycle rather than starting another.
const PRECACHE_DELAY = 5000;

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

/* How long the background check of linked channel websites leaves a site before it reads the site again, in milliseconds: a day from the site's last
 * confirmation, the check's own, a tune's or a login's, or from the check's last reading of it that decided nothing. A link a site drops is found at the first
 * quiet moment once the site's last confirmation is a day old, and a reading that runs to its end leaves the site unread for a day after it.
 */
const SITE_LINK_CHECK_INTERVAL_MS = 86400000;

// How often the background check's reading reads its page's watch for the site's own answer, in milliseconds, so a confirming answer ends the reading within
// this of the watch's reading of it.
const SITE_LINK_CHECK_CADENCE_MS = 1000;

/* The fraction of the saved lineup a walk has to reach before the store is allowed to replace that lineup with it. A non-empty walk returning fewer channels
 * than this fraction of what is already on file is treated as an incomplete read of the guide: a slice is replaced wholesale, so one screenful read off a
 * virtualized guide - twelve rows where the guide carries a hundred and twenty-nine - would otherwise become the whole saved lineup. A quarter sits well below
 * any plausible change a provider makes to its own channel list and well above what that truncation produces, so a count alone tells the two apart. The guard
 * backstops a read that claims the whole lineup: a read short of it by its own mark never reaches the guard.
 *
 * Below the threshold the walk is never accepted automatically, and the reason is what a count can and cannot say: it cannot tell a truncated read from a
 * provider that genuinely shrank, and a second walk agreeing with the first settles nothing either, because a one-screenful truncation reads the same twelve
 * rows every time. So a provider that really did cut its lineup by more than this keeps its extra channel rows until a walk lands at or above the threshold, an
 * on-demand discovery from the channel table refreshes it, or the saved file is corrected by hand. The warn line the guard emits carries both counts and names
 * that outcome.
 */
const SUSPECT_WALK_RATIO = 0.25;

/**
 * A discovery walk stopped at its budget. The precache cycle and the deferred re-attempt each report a wedged walk in a line of its own, apart from every other
 * discovery failure, so the lapse carries its own type rather than making either of them read a message.
 */
export class DiscoveryWalkTimeoutError extends Error {

  constructor(label: string, timeoutMs: number) {

    super("The channel discovery walk for " + label + " did not finish within " + formatProseDuration(timeoutMs) + ".");

    this.name = "DiscoveryWalkTimeoutError";
  }
}

/**
 * A precache walk its stop signal ended, a stream starting or the shutdown's stop. A caller counts a stopped walk as neither a success nor a failure, and it
 * owes nothing: one stopped before its afterWalk runs records nothing, and one stopped after has already logged and recorded its read. So it carries its own
 * type rather than reading as whatever the closed page happened to throw.
 */
export class DiscoveryWalkStoppedError extends Error {

  constructor(label: string) {

    super("The channel discovery walk for " + label + " was stopped.");

    this.name = "DiscoveryWalkStoppedError";
  }
}

/* What a precache request asks a cycle to walk: every service in use, or the services in use among a set of slugs. A launch and the periodic tick ask for
 * every service, because a launched browser starts with every provider cache empty and a running one's lineups age, and a paused cycle hands on the services it
 * had not finished as a set of slugs, so the pass that follows reads only those. A cycle walks only the services in use its scope admits.
 */
type PrecacheScope = { readonly kind: "all" } | { readonly kind: "services"; readonly slugs: ReadonlySet<string> };

/**
 * Merges a new scope into the scope already waiting, giving the one scope that answers each, so a request that reaches a pending cycle, or a cycle that fires
 * while a read holds the guard, joins what is already waiting rather than queueing behind it. A scope over every service absorbs any other, and slug scopes union
 * their slugs.
 * @param current - The scope already requested.
 * @param added - The scope a new request carries.
 * @returns The scope that answers each request.
 */
function mergeScopes(current: PrecacheScope, added: PrecacheScope): PrecacheScope {

  if(current.kind === "all") {

    return current;
  }

  if(added.kind === "all") {

    return added;
  }

  return { kind: "services", slugs: current.slugs.union(added.slugs) };
}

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

/* The background read in progress - the provider precacheService is walking and the walk's own settlement, its channels and its verdict - or null when none runs,
 * so a channel browser request that would walk that provider's guide, a refresh or a read with nothing cached, answers this read rather than opening a second
 * page of the same guide beside it. Recording a read gives the provider's notice, so a request waiting for another page of the provider to close joins the read
 * instead. joinBackgroundRead hands a joiner this same settlement, the read's channels and its verdict, and precacheService awaits it on every path, so a walk no
 * request joins leaves no rejection unhandled. The read is held under the id of its provider's sign-in record, the key a joiner asks by.
 */
let backgroundRead: Nullable<{ readonly id: string; readonly promise: Promise<GuideRead> }> = null;

/* The order each read's outcome took, from one counter: a failure takes the next order when it arms the deferred re-attempt, a request or a login check takes
 * the next one when it is queued, a sign-in row's check when it is requested, and a confirmed read takes the next one when the recorder accepts it. A
 * re-attempt compares a service's failure order with the order of the service's last confirmed read, so a failure a later read settled is skipped and one still
 * owed is read, and a requested run compares a pick's or a check's order the same way, whichever path - a cycle, a re-attempt, a requested read, a login check
 * or an on-demand discovery - made each read.
 */
let readOrder = 0;

// The order of each provider's last confirmed read, by its sign-in record's id, which only the recorder writes. A provider with none is absent.
const lastSuccessOrder = new Map<string, number>();

/* Each sign-in record's newest login check request, by its id: its order, which is that check's identity, its kind, and whether it has answered.
 * queueLoginChecks writes it beside the queued check of a provider it gives the same order, checkRowLogin writes it as a sign-in row's check is requested,
 * answerLoginCheck marks it answered, and stopPrecaching clears it. A check answers only while its identity is the one held here, so once a newer check of a
 * service is requested an older one answers nothing more, its first answer and its re-attempt's alike. The record outlives the queued entry, which leaves the
 * queue as its walk starts, and the re-attempt's entry, so each answer is read against it as the answer would go out rather than any queue or slot write keeping
 * it in step. Orders only grow, so every check whose identity differs from the one held here is older than it.
 *
 * The kind says which observer hears the check: a person's check, which the end of a login session asks for, tells the login check observer, and an automatic
 * check, which an automatic login's submit asks for, tells the automatic login check observer. The answered mark stays set once any answer has gone out, so an
 * automatic request reads it, beside the re-attempt still owed, to tell whether a person's check still owes them an answer.
 */
const newestChecks = new Map<string, { readonly answered: boolean; readonly automatic: boolean; readonly order: number }>();

/* The page readings in progress, each held as the controller that ends the reading: a sign-in row's check or the startup pass's reading of a flagged row under its
 * record's id, and under a site's domain, for a site no record holds, a site's check after its login window closed or the background check's reading of the site's
 * link. A check under a key aborts the reading standing here and takes its place, so only a key's newest reading answers, while the startup pass and the
 * background check stand aside for a reading in progress and take a key only when it is free. A startup pass reading and a background check's reading each hold a
 * controller of their own here, apart from their pass's or check's, so a check under the key ends that one reading while the pass or the background check goes
 * on. A reading drops its controller at its own end while that controller is still its key's, a startup pass reading drops it as well the moment its pass
 * ends, and stopPrecaching aborts and drops every one. The readings live in memory alone, so a restart drops a reading in progress and leaves the flag it would
 * have read standing.
 */
const siteReadings = new Map<string, AbortController>();

/* The controller of the startup pass in progress, or null while no pass runs. A launch's arm and stopPrecaching end it, which ends the pass's reading in flight
 * and stops its loop at its next turn, and clear it. The pass clears it at its end while it is still the one standing, so a pass a later launch started keeps
 * its own.
 */
let flaggedRowPass: Nullable<AbortController> = null;

/* The controller of the background check of linked channel websites in progress, or null while no check runs. A stream registering aborts it, which ends the
 * check's reading in flight and stops its loop at its next turn, and stopPrecaching aborts and clears it. The check clears it at its end while it is still the
 * one standing, and only then releases the guard, so a check the stop ended releases nothing.
 */
let siteLinkCheck: Nullable<AbortController> = null;

/* The check clock's monotonic reading as each site's latest finished reading by the background check of linked channel websites ended, by domain, so a site whose
 * reading decided nothing is due again a day after that reading rather than at the next quiet tick. A reading that a stream, a person's check of the site or the
 * shutdown's stop ended keeps none. The instants live in memory alone and are written nowhere, and the stop drops them, so a restart reads every due site afresh.
 */
const siteLinkReadAt = new Map<string, number>();

/* The scheduler's pending work, one value with a slot for each kind: the cycle armed and not yet fired, with the scope it will walk; the periodic tick that
 * requests the next full pass; the startup pass that reads each flagged sign-in row's page once a launch settles; and the deferred re-attempt, with the services it still
 * owes a read and the order each one's failure took, and its timer, or none while it holds the login checks' entries a pass that met no browser kept for the next full
 * request. The slots are independent because each can be pending beside the others - a cycle waiting out a busy browser beside a re-attempt on its own delay, and the
 * tick beside them - and updateSchedule, the one writer, ties every timer to the state that holds it.
 *
 * How each lifecycle event moves the slots:
 *
 * - A launch, made once its browser is ready, requests every service. It arms the cycle slot, or merges into a pending cycle and re-arms it for a full settle
 *   delay, and clears the re-attempt slot of every service but those whose entry still owes its login check an answer, because that cycle reads every service
 *   in use the re-attempt owes, while such an entry reads its service whether or not it is in use, and those the slot holds with no timer it arms on a fresh
 *   delay. It also re-arms the periodic slot, so the tick runs from the latest launch. The cycle's fire, a settle delay later and so after the supervisor has
 *   published the launched browser, resumes the requested reads a login session, a lost or impaired browser, or a crash during a login left queued. A launch
 *   during a shutdown does none of these.
 * - The periodic tick fires outside any stream context and makes the launch's request again through the same function, which re-arms the tick, and its
 *   cycle's fire resumes the requested reads as the launch's does. A tick that fires with no browser running arms the login checks' entries the re-attempt
 *   slot holds with no timer as a launch does, and their pass, finding no browser, holds them again: one empty pass for each tick, which wakes no browser.
 * - A requested read is queued in requestedReads rather than a slot: a pick - a service a list change adds, in Service Setup or from the Channels tab - while a
 *   browser is connected, and a login check whenever a login session ends or an automatic login submits, outside a shutdown. Its run starts at once when no read
 *   holds the guard and no login session is on screen, outside a shutdown. The run holds the guard and walks the queue whatever is streaming, every check ahead of
 *   the picks. It ends with the rest queued when it finds a login session, ends with the picks queued and every check answered unconfirmed when it finds no browser
 *   or an impaired one, and clears the queue at a shutdown. A pick it fails, or one whose site has another page open, arms the re-attempt slot as a cycle's does; a
 *   check whose site has another page open waits for that page to close, bounded by heldPageWaitMs from its first held finding or heldPageWaitMs past the end a
 *   page of its own record declared, whichever is later, so it waits through its record's automatic login while a channel browser read beside that login can
 *   fail busy. The run reorders nothing around a waiting check, so every check and pick queued behind it waits with it, for up to the attempt's cap plus
 *   heldPageWaitMs. A check that cannot confirm its login arms the re-attempt marked with the check's identity, unless a newer check of its service has been
 *   requested. Its release hands requestedScope on and never runs the queue, so a run that cannot walk ends rather than starting itself again.
 * - A background read's release - a cycle's or a re-attempt's - runs a queue that holds a service, outside a shutdown and with no login session on screen,
 *   ahead of its hand-off, and requestedScope waits for the run's release. A cycle or a re-attempt with a requested read waiting yields at its
 *   next turn after the login stand-aside, pausing as a stream pauses it, so the queue runs at its release; during a login session its turns stand aside for the
 *   session instead, because the queue could not run at the release.
 * - A cycle that fires reads its gates in a fixed order: a shutdown ends it; a run of the requested reads starts when one can, taking the guard; a read
 *   holding the guard, that run among them, takes its scope into requestedScope for that read's release to hand on; no browser ends it; a registered stream or
 *   an impaired browser re-arms its slot with the same scope after the busy re-check, clearing no re-attempt; and a scope that admits no service in use ends
 *   it. The cycle takes the guard itself only once it walks, so a cycle waiting for quiet holds nothing back.
 * - A stream registering while a cycle or a re-attempt walks stops the walk in flight through the walk's own controller, and the stopped walk owes nothing,
 *   recording nothing unless the stop came after its afterWalk had recorded the read. A paused cycle hands the services it had not finished, the stopped one
 *   included, to requestedScope before its release, so the cycle that follows waits for quiet in the cycle slot; a paused re-attempt re-arms what it still owes
 *   with their failure orders.
 * - A failed read on any path arms the re-attempt slot through armDeferredRetry at once, merging into the record the slot holds, a pending pass or the login
 *   checks' entries held with no timer, and arming it for a full delay. A re-attempt that fires while a read holds the guard or a cycle is pending, or that
 *   finds the browser busy, re-arms on its own delay. A login check's re-attempt is marked with the check's identity: the mark stays through every merge, the
 *   newer mark kept, and every re-arm, and while the check is its service's newest a launch or a periodic tick leaves the service in the slot on its timer, or
 *   arms it on a fresh delay when a pass that met no browser kept it with none, and the pass reads the service whether or not it is in use and answers the check
 *   with what it finds. Once a newer check of the service is requested, the entry counts as a plain one and its pass answers nothing.
 * - The restart check's tick that reads the system quiet runs the background check of linked channel websites through checkLinkedSites, which holds no slot and
 *   takes the guard as a background read only when no read holds it, so a cycle that fires during the check takes its scope into requestedScope for the
 *   check's release to hand on, and a requested read queued during the check ends it at its next turn and runs at that release. A stream registering ends the
 *   check and its reading in flight.
 * - A shutdown runs stopPrecaching, which stops a walk in flight, clears every slot through updateSchedule, disposing their timers, drops requestedScope, the
 *   requested reads and the record of each service's newest check, ends every site reading, the startup pass and the background check in progress, drops the
 *   instants that check kept, and frees the guard without honoring it. Every request and arm returns during a shutdown, so nothing arms a slot again, and a
 *   pass whose walk the stop ended ends there without a line. A release in the window between the shutdown's start and its stop runs no requested read.
 * - A browser disconnect changes no slot. A cycle that fires without a browser stops at its entry check, and one whose browser goes during its loop breaks at the
 *   next service's check, the services it had not reached waiting for the next launch. A re-attempt that fires without a browser, or whose browser goes during
 *   its loop, stops and re-arms nothing: the services in use it had not read wait for that same launch's cycle, and the login checks' entries among them, whose
 *   services that cycle may not read, stay in the slot with no timer for the next full request, that launch's or a periodic tick's, to arm. A requested run
 *   ends with the rest queued for the first cycle's fire after that launch to resume. An impairment the supervisor clears in place, which no launch follows,
 *   resumes the requested reads at the clear.
 * - A login session sends each service a cycle stands aside from to armDeferredRetry at once, a re-attempt that meets a session re-arms what remains, and the
 *   requested reads wait in their queue. The end of a login session queues its login check ahead of every pick and starts the run, which reads the check first
 *   and then the picks the session held. A read holding the guard as the login ends goes first: the check is read in that read's run when it is a requested
 *   run, and in the run its release starts otherwise.
 * - A launch's ready observer arms the startup pass through armFlaggedRowReading after the launch's request, a settle delay out on the same clock, so its fire
 *   follows the cycle's and the supervisor's publication of the browser. The arm ends the pass the launch before it left running, its reading in flight with
 *   it, and writes the slot, disposing a timer an earlier launch armed, so one pass fires and reads each row once; the fire clears the slot and reads each
 *   flagged sign-in row's page in turn, outside any stream context, beside the cycle's walk and taking no part in the guard. A launch during a shutdown arms
 *   nothing, and a shutdown clears the slot and ends the pass in progress.
 * - A process restart discards module state, the requested reads among it, and the next launch requests every service and arms the tick again.
 */
interface PrecacheSchedule {

  readonly cycle: Nullable<{ readonly scope: PrecacheScope; readonly timer: Disposable }>;
  readonly flaggedRows: Nullable<{ readonly timer: Disposable }>;
  readonly periodic: Nullable<{ readonly timer: Disposable }>;
  readonly retry: Nullable<{ readonly owed: ReadonlyMap<string, OwedRead>; readonly timer: Nullable<Disposable> }>;
}

/**
 * What the deferred re-attempt owes a service.
 */
interface OwedRead {

  // The identity of the login check that could not confirm its login and earned the re-attempt, its request's order, or null when no check earned it. Only a
  // service's newest check answers, so while this one is the newest the pass reads the service whether or not it is in use and answers it, and once a newer check
  // of the service is requested this one answers nothing and the entry counts as a plain re-attempt.
  readonly check: Nullable<number>;

  // The order the service's failure took from the read counter.
  readonly order: number;
}

// The scheduler's pending work. updateSchedule is its only writer.
let schedule: PrecacheSchedule = { cycle: null, flaggedRows: null, periodic: null, retry: null };

/* The services the re-attempt pass in progress has yet to finish, from the one its turn is on, each with what it owes, or null while no pass runs. A pass takes
 * its record out of the slot at its fire, so this is where an entry it holds stands until that service's turn ends, and an automatic login check's request
 * reads it beside the slot to tell whether a person's check is still owed its re-attempt's answer. runDeferredRetry is its only writer: each turn writes it
 * before its first await, and the pass's end clears it, so it never names a service whose turn has ended.
 */
let retryPassOwed: Nullable<ReadonlyMap<string, OwedRead>> = null;

/**
 * Writes the scheduler state, and is the only code that does. It builds the next value from the current one and the change, disposes each timer the current
 * value holds and the next value does not, compared by identity, and assigns the next value. A record replaced by one carrying the same timer keeps that
 * timer armed, as a slug scope merged into a pending cycle does; a record cleared, or replaced by one carrying a new timer, has its timer disposed. So no path
 * can drop a record and leave its timer armed, and none can cancel a timer the state still holds. Disposing a timer that already fired does nothing, so a fire
 * clears its own slot through here as well.
 * @param change - The slots to write; a slot the change leaves out keeps its record.
 */
function updateSchedule(change: Partial<PrecacheSchedule>): void {

  const next: PrecacheSchedule = { ...schedule, ...change };

  // The timers a schedule value holds, one per slot and none for an empty slot or a re-attempt held with no timer, so the current value's timers are compared
  // against the next value's by identity.
  const timersOf = (value: PrecacheSchedule): Nullable<Disposable | undefined>[] => [ value.cycle?.timer, value.flaggedRows?.timer, value.periodic?.timer,
    value.retry?.timer ];
  const kept = new Set(timersOf(next));

  for(const timer of timersOf(schedule)) {

    if(timer && !kept.has(timer)) {

      timer[Symbol.dispose]();
    }
  }

  schedule = next;
}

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

/* PrecachingDeps is the browser + provider-registry surface the precache cycle composes on: the shared-browser accessors, the browser-connected check that keeps
 * the scheduler from ever launching a browser, the busy gates - the stream registry's count, its registration subscription that stops a walk in flight, and
 * the capture impairment - the discovery-page creator and the page bookkeeping around it, the shutdown gate, the window-visibility sync, the provider lookups by
 * slug and by sign-in record id and the registry's slugs in order, the sign-in record lookup by id and the sign-in subject resolver a login's end resolves its
 * record through, the discovery-phase overlay-poll launcher, the durable-lineup read and write the discovery-outcome policy performs, and what a page reading of
 * a login reads before it opens a page: the stream registry's entries, for a stream holding a page on the domain, and the listed sign-in subjects with the
 * channel each one's page is read as.
 * It is injected as a default parameter threaded through the module's functions so a test can substitute stubs at the same PrecachingDeps boundary - no loader
 * mock - while production uses the real defaultPrecachingDeps built from the functions this module already imports. startOverlayHandling belongs here for the same
 * reason the browser accessors do: run for real it drives a poll against the page, so a test injects a recording stub to observe the discovery poll's phase and
 * abort timing without a live poll. The lineup store's members belong here for the same reason again: run for real they touch a file, so a test observes the
 * write - and injects a failing one - and states the saved lineup the plausibility guard reads against, both at this boundary.
 * The interface carries the library's Clock itself as one of its members, so the scheduler's time source arrives at the same boundary as its collaborators.
 */
export interface PrecachingDeps {

  // The module's clock: every timer, deadline and cadence the module arms, or hands a callee to arm, runs on it, and the module's stopwatches read it beside them
  // for each read's and each cycle's logged duration. Production wires the system clock; a test wires a virtual clock and drives the whole schedule from one advance.
  readonly clock: Clock;

  readonly createDiscoveryPage: typeof createDiscoveryPage;
  readonly emulateLayoutSurface: typeof emulateLayoutSurface;
  readonly getAllStreams: typeof getAllStreams;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly getCurrentBrowser: typeof getCurrentBrowser;
  readonly getPersistedLineup: typeof getPersistedLineup;
  readonly getProviderBySlug: typeof getProviderBySlug;
  readonly getProviderForSignIn: typeof getProviderForSignIn;
  readonly getProviderSlugs: typeof getProviderSlugs;
  readonly getSignIn: typeof getSignIn;
  readonly getStreamCount: typeof getStreamCount;
  readonly isBrowserConnected: typeof isBrowserConnected;
  readonly isGracefulShutdown: typeof isGracefulShutdown;
  readonly onStreamRegistered: typeof onStreamRegistered;
  readonly persistProviderLineup: typeof persistProviderLineup;
  readonly readListedSubjectChannels: typeof readListedSubjectChannels;
  readonly registerManagedPage: typeof registerManagedPage;
  readonly resolveSignInSubject: typeof resolveSignInSubject;
  readonly startOverlayHandling: typeof startOverlayHandling;
  readonly syncWindowVisibility: typeof syncWindowVisibility;
  readonly unregisterManagedPage: typeof unregisterManagedPage;
}

export const defaultPrecachingDeps: PrecachingDeps = {

  clock: systemClock,
  createDiscoveryPage,
  emulateLayoutSurface,
  getAllStreams,
  getCaptureImpairment,
  getCurrentBrowser,
  getPersistedLineup,
  getProviderBySlug,
  getProviderForSignIn,
  getProviderSlugs,
  getSignIn,
  getStreamCount,
  isBrowserConnected,
  isGracefulShutdown,
  onStreamRegistered,
  persistProviderLineup,
  readListedSubjectChannels,
  registerManagedPage,
  resolveSignInSubject,
  startOverlayHandling,
  syncWindowVisibility,
  unregisterManagedPage
};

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
  flaggedRowPass?.abort();
  flaggedRowPass = null;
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

      requestedReads.set(id, { kind: "pick", order: ++readOrder });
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
 * A login check as the login check observer hears of it: the service whose login is checked, by its sign-in record's id, and where the check stands - started,
 * or its verdict.
 */
export interface LoginCheck {

  // The id of the sign-in record whose login is checked.
  readonly service: string;

  // Checking once the check has started, past its browser, login and answered gates, and then the check's verdict.
  readonly state: LoginCheckState;
}

// The login check observer injected by the composition root (app.ts) through setLoginCheckObserver(), as login.ts takes its login-end observer, so this module
// stays free of the page that shows a check. Null until wired.
let loginCheckObserver: Nullable<(check: LoginCheck) => void> = null;

/**
 * Registers the observer told of each person's login check, which is every check but one of the automatic kind, whose states setAutomaticLoginCheckObserver's
 * observer hears instead: checking, once, when the check starts, and then the check's verdict, or the verdict alone for a check answered before it started, confirmed
 * by a read made since its request, or unconfirmed because its request or its turn found it could not read, no browser or an impaired one among the reasons. A
 * provider's check that could not confirm its login is answered once more, later, by its re-attempt's verdict alone, and a sign-in row's check earns no
 * re-attempt. Only a service's newest check answers: once a newer check of the service is requested, the observer hears nothing more of an older one, neither
 * its verdict nor its re-attempt's, and the newer check's own reports follow any Checking the older one left. The contract is fire-and-forget: a synchronous
 * throw is contained here, so it cannot end a run of the requested reads, a re-attempt's pass or a row's reading.
 * @param observer - Function to call with the check's service and state.
 */
export function setLoginCheckObserver(observer: (check: LoginCheck) => void): void {

  loginCheckObserver = observer;
}

// The automatic login check observer injected by the composition root (app.ts) through setAutomaticLoginCheckObserver(), so this module stays free of what an
// automatic login does with its check's answer. Null until wired.
let automaticLoginCheckObserver: Nullable<(check: LoginCheck) => void> = null;

/**
 * Registers the observer told of each automatic login check, the check an automatic login's submit requests, on the terms the login check observer is told of a
 * person's: checking, once, when the check starts, and then its verdict, with its re-attempt's verdict alone later when a provider's check could not confirm the
 * login. A check of the automatic kind is told here alone, so the page that shows a person's checks hears nothing of a check no person asked for. The contract
 * is fire-and-forget, as the login check observer's is.
 * @param observer - Function to call with the check's service and state.
 */
export function setAutomaticLoginCheckObserver(observer: (check: LoginCheck) => void): void {

  automaticLoginCheckObserver = observer;
}

/**
 * Tells the observer of a sign-in record's newest check where that check stands: the automatic login check observer for a check of the automatic kind, and the
 * login check observer for a person's. Every state told is the newest check's, because a provider's check starts only from the queue, whose entry shares the
 * newest check's order, a row's check tells Checking in the turn it takes its order, and each answers only while it is its service's newest. A throw from the
 * observer is contained with one warning that names it.
 * @param signIn - The sign-in record whose login is checked.
 * @param state - Checking, or the check's verdict.
 */
function tellLoginCheck({ id }: SignIn, state: LoginCheck["state"]): void {

  const automatic = newestChecks.get(id)?.automatic === true;
  const observer = automatic ? automaticLoginCheckObserver : loginCheckObserver;

  tellObserver(automatic ? "automatic login check" : "login check", observer, { service: id, state });
}

// What answered a login check: a provider's guide, which its guide read walks, or a page's sign-in evidence, a sign-in row's page a page reading reads or the
// page of a guide walk whose channels its provider's validator rejects.
type LoginCheckReader = "guide" | "page";

// The words a person's logged-out line ends on, whatever the check read, and the guide read's warnings of a service it finds needing login end on too, its every
// %s the service's name.
const LOG_IN_REMEDY = " Log in to %s from the alert at the top of PrismCast's web page, or from any %s channel's login icon in the channel table.";

/* The answer lines that name what a check read, by its reader: an automatic check's confirmed line, a person's confirmed line and a person's logged-out line
 * for a flag carrying no ask, each a format whose every %s is the service's name. The other lines name no reader: an ask's, which the guide read's words state
 * because no page a check reads, a row's or a rejected guide's, sits on a site declaring an ask page, an unconfirmed answer's and an automatic check's lines for
 * any verdict but a confirmed one.
 */
const CHECK_LINES: Readonly<Record<LoginCheckReader, { readonly automaticConfirmed: string; readonly confirmed: string; readonly loggedOut: string }>> = {

  guide: {

    automaticConfirmed: "PrismCast logged in to %s automatically: its guide read found its channels.",
    confirmed: "%s is logged in: its guide read after the login window closed found its channels.",
    loggedOut: "%s still needs you to log in: its guide read after the login window closed reached its login page." + LOG_IN_REMEDY
  },
  page: {

    automaticConfirmed: "PrismCast logged in to %s automatically: its page showed it signed in.",
    confirmed: "%s is logged in: its page, read after the login window closed, showed it signed in.",
    loggedOut: "%s still needs you to log in: its page, read after the login window closed, showed it signed out." + LOG_IN_REMEDY
  }
};

/**
 * What answered a guide read's login check, whose lines its answer goes out in: the guide, or its page for a walk with channels that answers logged out,
 * since recordDiscoveryOutcome answers such a walk logged out by its page's sign-in evidence alone, its login wall answering a walk that found none.
 * @param read - The read's channels and the verdict the recorder gave them.
 * @returns The reader whose lines the answer takes.
 */
function readerOf({ channels, verdict }: Pick<GuideRead, "channels" | "verdict">): LoginCheckReader {

  return ((verdict === "loggedOut") && (channels.length > 0)) ? "page" : "guide";
}

/**
 * Answers a sign-in record's login check with its verdict: logs the result, in the lines of what the check read, and tells the observer, when the check is its
 * service's newest. Only the newest check answers, so once a newer check of the service is requested an older one answers nothing more, its first answer and its
 * re-attempt's alike, and its withheld answer is logged at debug. Each answer is read against the newest check's record as it would go out, so a request landing
 * while the older check waits or walks silences it whichever path answers. A provider's check's first answer and its re-attempt's each come through here, and
 * only the first answer's call site arms the re-attempt marked with the check's identity, for a login it could not confirm and only when the answer went out, so
 * a login that stays unconfirmed earns one more read and no loop, and a superseded check earns none. A login the check found logged out earns no re-attempt,
 * because another walk would meet the same lapsed login until the user logs in, at the login wall or on a page showing the service signed out, and a sign-in
 * row's check, whose one answer comes through here as well, earns none at all. A confirmed answer is the one proof a login worked, whichever login it follows
 * and whatever it read, so it lifts the record of an automatic login attempt under the record's id, and a withheld answer lifts nothing. An answer that
 * goes out marks the check answered. A check of the automatic kind logs lines of its own, since no person closed a login window for it: an info line when it
 * confirms the login, and a debug line naming any other verdict.
 * @param signIn - The sign-in record whose login was checked.
 * @param check - The identity of the check answered, its request's order.
 * @param verdict - The check's verdict.
 * @param reader - What the check read: the provider's guide, or a page, a sign-in row's or a rejected guide walk's.
 * @returns True when the check was its service's newest and the answer went out.
 */
function answerLoginCheck(signIn: SignIn, check: number, verdict: LoginVerdict, reader: LoginCheckReader): boolean {

  const { id, name } = signIn;
  const lines = CHECK_LINES[reader];
  const newest = newestChecks.get(id);

  if(newest?.order !== check) {

    LOG.debug("precache", "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", name);

    return false;
  }

  newestChecks.set(id, { ...newest, answered: true });

  switch(verdict) {

    case "confirmed": {

      // A confirmed check is the one proof a login worked, whichever login it follows, so it lifts the record of an automatic login attempt on the sign-in.
      clearLoginAttempt(signIn);

      if(newest.automatic) {

        LOG.info(lines.automaticConfirmed, name);

        break;
      }

      LOG.info(lines.confirmed, name);

      break;
    }

    case "loggedOut": {

      if(newest.automatic) {

        LOG.debug("precache", "The automatic %s login check found the service still logged out.", name);

        break;
      }

      // The flag's entry says whether the read reached a login page or a page asking a person for something else, read as every provider-keyed read of the flag
      // reads it, so the line names what the read reached in the words the check's pop-up uses.
      if(getSignInState({ id, kind: "signIn" })?.ask !== undefined) {

        LOG.info("%s still needs you to finish logging in: its guide read after the login window closed reached a page asking for something PrismCast can't " +
          "complete on its own. Finish logging in to %s from the alert at the top of PrismCast's web page, or from any %s channel's login icon in the channel " +
          "table.", name, name, name);

        break;
      }

      LOG.info(lines.loggedOut, name, name, name);

      break;
    }

    case "unconfirmed": {

      if(newest.automatic) {

        LOG.debug("precache", "The automatic %s login check could not confirm the login.", name);

        break;
      }

      LOG.info("PrismCast could not confirm the %s login after the login window closed.", name);

      break;
    }

    default: {

      assertNever(verdict);
    }
  }

  tellLoginCheck(signIn, verdict);

  return true;
}

/**
 * Reads whether the browser can read a guide for a requested read at this turn: a browser is connected and carries no capture impairment, whose repair relaunch
 * waits for the browser to go idle and which a requested walk would hold off.
 * @param deps - The injected dependencies.
 * @returns True when no browser is connected or the connected one is impaired.
 */
function browserCannotRead(deps: PrecachingDeps): boolean {

  return !deps.isBrowserConnected() || (deps.getCaptureImpairment() !== null);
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
 * What a site's login check holds from its request to its answer.
 */
interface SiteLoginCheck {

  // The controller that ends the check's reading, the one siteReadings holds under the domain while the check is the domain's newest.
  readonly controller: AbortController;

  // The injected dependencies the check runs on.
  readonly deps: PrecachingDeps;

  // The domain of the site whose login window closed, which keys its needs-login flag.
  readonly domain: string;

  // The site's state entry as the request found it, the one entry the check answers on, none among it.
  readonly stood: Nullable<SignInStateEntry>;
}

/**
 * Reads whether a page reading of a login cannot open its page: a login is on screen, a stream holds a page on the domain the reading reads, or no
 * browser is connected or the connected one is impaired. A login on screen is a start made after the one that ended, whose tab strip a reading's tab would
 * appear in, a stream's page would contend with the reading's for the session, and the page helper's acquisition would launch a browser that is gone or hold
 * off an impaired one's repair. A reading reads these in the turn it opens its page, so no await lies between them and the acquisition.
 * @param domain - The domain the reading reads: a sign-in row's record's domain, or a site's domain.
 * @param deps - The injected dependencies.
 * @returns True when the reading cannot open its page.
 */
function pageReadingBlocked(domain: string, deps: PrecachingDeps): boolean {

  return isLoginOnScreen() || isDomainStreaming(domain, deps) || browserCannotRead(deps);
}

/**
 * Checks the login of a site no sign-in record holds after its login window closed, by reading the site's own page, whatever the site's state, so a person's login
 * verifies a site no tune has verified, and a TV Everywhere login's end the site's link entry holds is lifted by that login unless the check reads the site still
 * unlinked. The check takes the site's state entry as the one it answers on and aborts any older reading of the site, so only the newest reading answers. Then, in the
 * request's own turn, it answers that it cannot tell, with no page opened, when pageReadingBlocked reads the domain blocked or no channel lists a source on the domain
 * under a tag the running list enables. Otherwise it reads the listed channel's page through readSitePage, held under the domain, and answers what the reading found
 * through answerSiteLoginCheck, telling no login check observer. A channel website's own network answer on its TV provider link answers in place of its page's reading
 * wherever one decided, since a linked page can show its link control and an unlinked one can play a preview.
 *
 * The check takes no part in the requested reads' guard: it answers one person's act, and a background page of its kind already runs beside a walk, as a session
 * renewal's does. Its gates are read once, at the request, so a stream that starts on the domain during the reading leaves it running, as a renewal reads its
 * own gates once at its fire, and a login session started meanwhile leaves it running as it leaves a walk. A sign-in row's check is this check keyed on the
 * record, through checkRowLogin.
 * @param domain - The domain of the site whose login window closed.
 * @param deps - The injected dependencies.
 */
function checkSiteLogin(domain: string, deps: PrecachingDeps): void {

  const site: SignInSubject = { domain, kind: "site" };
  const stood = getSignInState(site);

  siteReadings.get(domain)?.abort();

  const check: SiteLoginCheck = { controller: new AbortController(), deps, domain, stood };

  siteReadings.set(domain, check.controller);

  const channel = deps.readListedSubjectChannels().sites.get(domain) ?? null;

  if((channel === null) || pageReadingBlocked(domain, deps)) {

    answerSiteLoginCheck(check, { verdict: "unconfirmed" });

    return;
  }

  // The site's own answer on its TV provider link decides where it read one, and the page's reading otherwise. A reading the check's signal ended answers nothing,
  // whatever the site answered before then.
  void readSitePage({ channel, deps, domain, holder: domain, markers: { signedIn: [], signedOut: [] }, signal: check.controller.signal }).then(({ link, reading }) => {

    answerSiteLoginCheck(check, ((reading === null) || (link === null)) ? reading : { verdict: link.verdict });
  });
}

/**
 * Options for readSitePage().
 */
interface ReadSitePageOptions {

  // The listed channel whose page the reading loads, which says whether the site is a channel website.
  readonly channel: ResolvedChannel;

  // The injected dependencies the reading runs on.
  readonly deps: PrecachingDeps;

  // The registrable domain the reading reads, a sign-in row's record's domain or a site's domain, the domain a landing under the site's declared route picker has to
  // be on to read as signed in.
  readonly domain: string;

  // What the reading's page is held under: a sign-in row's record id, or a site's domain.
  readonly holder: string;

  // The markers the reading looks for: a sign-in row's record's declared ones, and none for a site no record holds.
  readonly markers: SignInMarkers;

  // Ends the reading, which closes its page and answers a null reading.
  readonly signal: AbortSignal;
}

/**
 * What readSitePage answers: the page watch's answer, and beside it the site's own network answer on its TV provider link.
 */
interface SitePageAnswer extends SignInWatchAnswer {

  // The latest reading the site's own answers gave of its TV provider link over the page's life, or null for a site that is no channel website, whose answers
  // are never read, and for a page none of whose answers decided.
  readonly link: Nullable<LinkReading>;
}

/**
 * What the work of a page session withSitePage opens is handed.
 */
interface SitePageSession {

  // The watch over the site's own network answers on its TV provider link, reading from before the page's load until the work has answered, or null for a
  // site that is no channel website, whose answers are never read.
  readonly links: Nullable<LinkWatch>;

  // The page, its load sent and not awaited.
  readonly page: Page;
}

/**
 * Options for withSitePage().
 */
interface SitePageOptions<T> {

  // The listed channel whose page the session loads, which says whether the site is a channel website.
  readonly channel: ResolvedChannel;

  // The injected dependencies the session runs on.
  readonly deps: PrecachingDeps;

  // What the session's page is held under: a sign-in row's record id, or a site's domain.
  readonly holder: string;

  // Ends the session, which closes its page.
  readonly signal: AbortSignal;

  // The work the session runs on the page once its load is sent.
  readonly work: (session: SitePageSession) => Promise<T>;
}

/**
 * Opens a page of a listed channel for a reading of its site and answers what the work read there: the one page session a site's login check, a sign-in row's
 * check, the startup pass and the background check of linked channel websites share. The page is held under the holder through withBackgroundPage and opened
 * with no overlay poll, since a reading only reads it. A channel website's page has its network answers watched for the site's own answer on its TV provider
 * link from before its load is sent, so an answer the load brings is never missed. The load is sent and not awaited, so the work's reads follow the page as it
 * draws and a page whose load runs long is still read, and a load that fails, stalled or cut short by the page's close, has its rejection caught here. A session
 * that throws before its work has answered, its browser acquisition or its page's opening among them, answers nothing, and a throw from the session's cleanup
 * after the work has answered leaves the work's answer. Never rejects.
 * @param options - The channel, the holder, the signal, the dependencies and the work. See SitePageOptions.
 * @returns The work's answer, or undefined when the session threw before the work answered.
 */
async function withSitePage<T>({ channel, deps, holder, signal, work }: SitePageOptions<T>): Promise<T | undefined> {

  const { url } = channel;

  // What the work answered, set as it answers and left undefined when the session throws before then.
  let answer: T | undefined;

  try {

    await withBackgroundPage({ holder, signal, url, waitUntil: null, work: async ({ page }): Promise<void> => {

      // The work is awaited inside the watch's scope, so the watch reads until the work has answered.
      using links = isChannelWebsite(channel) ? watchLinkAnswers({ clock: deps.clock, page }) : null;

      void loadDocument(page, url, { clock: deps.clock, readiness: "domcontentloaded" }).catch(() => { /* The work reads the page however its load ends. */ });

      answer = await work({ links, page });
    } }, deps);
  } catch {

    // A throw before the work answered leaves no answer, and one from the session's cleanup after it leaves the work's.
  }

  return answer;
}

/**
 * Reads the page of a login's listed channel for its login check and answers what the reading found, the one page reading a site's check and a sign-in row's
 * check share, on the page session withSitePage opens. The watch's wait runs from the load's start, so a page whose load runs long is still read within the
 * watch's span. The watch reads the page by the site's declared ask pages and profile picker, each read from the config layer by the channel's address, by
 * whether the listed channel is a channel website, and by the declared markers it is handed. A session that throws before its work has read the page answers
 * that it cannot tell, with no view read, and a throw from the session's cleanup after the work has answered leaves what the work read, so a reading that finds
 * the site logged out stands whatever the cleanup does. Never rejects.
 *
 * A channel website's reading also answers, beside the page's reading, the latest the site's own answers decided on its TV provider link by the time the page
 * watch answers. Which of the two a check takes is the check's to say: a site's check takes the site's own answer, and a sign-in row's check reads its page alone.
 * @param options - The channel, the domain, the holder, the markers, the signal and the dependencies. See ReadSitePageOptions.
 * @returns The watch's answer: its reading, null when the signal ended the watch before it answered, and the view of its final read, null when that read
 *   failed or none was taken; and the site's own answer on its link, null when none decided or the site is no channel website.
 */
async function readSitePage({ channel, deps, domain, holder, markers, signal }: ReadSitePageOptions): Promise<SitePageAnswer> {

  const { url } = channel;
  const answer = await withSitePage({ channel, deps, holder, signal, work: async ({ links, page }): Promise<SitePageAnswer> => {

    const watched = await watchSignInPage(page, { askPages: getSiteAskPages(url), channelWebsite: isChannelWebsite(channel), clock: deps.clock, domain,
      markers, picker: getProfilePicker(url)?.picker, signal });

    return { ...watched, link: links?.latest() ?? null };
  } });

  return answer ?? { last: null, link: null, reading: { verdict: "unconfirmed" } };
}

/**
 * Answers a site's login check with what its reading found. Every answer first drops the check's controller while it is still its site's, and answers nothing
 * when it is not, a newer reading or the shutdown's stop having ended it, when the reading was ended before it answered, or once a graceful shutdown has begun.
 * Then it writes only while the site's state entry still stands as the check found it, so a flag raised again or dismissed during the reading takes no write.
 * A confirmed reading marks the site verified through the sign-in state writer, which lifts any TV Everywhere login's end with it. A reading that cannot tell clears any
 * flag and lifts any TV Everywhere login's end: the person's close acts as a dismissal acts, and no verdict is written, so the next page of the site that shows its wall
 * raises the flag again and a TV Everywhere login may follow it. A logged-out reading writes nothing, so the flag and any end stand. A sign-in row's check answers
 * through answerRowLoginCheck instead, which records a logged-out reading and answers the login check observer.
 * @param check - The site's login check.
 * @param reading - What the reading found, or null when the reading was ended before it answered.
 */
function answerSiteLoginCheck({ controller, deps, domain, stood }: SiteLoginCheck, reading: Nullable<SignInReading>): void {

  const newest = siteReadings.get(domain) === controller;

  if(newest) {

    siteReadings.delete(domain);
  }

  const site: SignInSubject = { domain, kind: "site" };

  if(!newest || (reading === null) || deps.isGracefulShutdown() || !isDeepStrictEqual(getSignInState(site), stood)) {

    return;
  }

  switch(reading.verdict) {

    case "confirmed": {

      recordSignInVerdict(site, reading);

      break;
    }

    case "loggedOut": {

      break;
    }

    case "unconfirmed": {

      clearSignInNeedsLogin(site);
      liftTvEverywhereLoginEnd(site);

      break;
    }

    default: {

      assertNever(reading);
    }
  }
}

/**
 * What a sign-in row's login check holds from its request to its answer.
 */
interface RowLoginCheck {

  // The controller that ends the check's wait and its reading, the one siteReadings holds under the record's id while the check is the record's newest.
  readonly controller: AbortController;

  // The injected dependencies the check runs on.
  readonly deps: PrecachingDeps;

  // The check's identity, its request's order, which newestChecks holds as the record's newest check until a newer check of the record is requested.
  readonly order: number;

  // The sign-in row's record whose login the check reads.
  readonly signIn: SignIn;

  // The record's state as the request found it, the one entry a reading that cannot tell clears.
  readonly stood: Nullable<SignInStateEntry>;
}

/**
 * Checks the login of a sign-in row, a record no provider's module names, by reading the page of the first channel listed with a source of the record: the
 * site's check keyed on the record, run whatever the record's entry reads. The request takes the next order as the record's newest check, as queueLoginChecks
 * does for a provider, so every earlier check of the record answers nothing more, and aborts any older reading under the record's id, taking its place in
 * siteReadings. Then, in the request's own turn, it answers unconfirmed, telling no Checking and opening no page, when pageReadingBlocked reads the record's
 * domain blocked or no channel lists a source of the record under a tag the running list enables. Otherwise it tells the check's observer Checking and reads the
 * page through readRowPage.
 *
 * The check takes no part in the requested reads' guard, as a site's check takes none, and arms no re-attempt, since no read of a guide answers a row.
 * @param options - The check's kind and record.
 * @param options.automatic - Whether the check is of the automatic kind, which an automatic login's submit requests.
 * @param options.signIn - The sign-in row's record.
 * @param deps - The injected dependencies.
 */
function checkRowLogin({ automatic, signIn }: { automatic: boolean; signIn: SignIn }, deps: PrecachingDeps): void {

  const { domain, id } = signIn;
  const order = ++readOrder;

  newestChecks.set(id, { answered: false, automatic, order });
  siteReadings.get(id)?.abort();

  const check: RowLoginCheck = { controller: new AbortController(), deps, order, signIn, stood: getSignInState({ id, kind: "signIn" }) };

  siteReadings.set(id, check.controller);

  const channel = deps.readListedSubjectChannels().signIns.get(id) ?? null;

  if((channel === null) || pageReadingBlocked(domain, deps)) {

    answerRowLoginCheck(check, { verdict: "unconfirmed" });

    return;
  }

  tellLoginCheck(signIn, "checking");
  void readRowPage(check, channel);
}

/**
 * Reads a sign-in row's page for its login check once no other page of the record is open, and answers what the reading found. While a page is held under the
 * record's id, an automatic login's attempt or an older reading among them, the check waits for the record's notice under its own controller, so a newer check
 * or the shutdown's stop ends the wait and the check answers nothing. Its deadline is the later of heldPageWaitMs from its first held finding and
 * heldPageWaitMs past the end a page of the record declared, read at each turn, so it waits through the record's automatic login, which declares its cap,
 * where a channel browser read beside that login can fail busy, and a lapse answers unconfirmed. After each notice it reads its gates again in the turn it
 * would open its page - the shutdown, the browser, a login on screen, a stream on the record's domain and the held state - answering unconfirmed when one fails and
 * waiting again on a page held anew, so no await lies between its last read of the browser and the page helper's acquisition, and a check never launches a
 * browser. The page is held under the record's id, so an automatic login of the record and the reading see each other's page. The reading looks for the
 * record's declared markers, signed in and signed out, and once the check has answered, warnOfUnreadMarkers reads what the reading's last view carried. Never rejects.
 * @param check - The row's login check.
 * @param channel - The first channel listed with a source of the record, whose page the reading loads.
 */
async function readRowPage(check: RowLoginCheck, channel: ResolvedChannel): Promise<void> {

  const { controller: { signal }, deps, signIn } = check;
  const { domain, id } = signIn;

  // The check's own bound, heldPageWaitMs from its first held finding, so the turns each notice runs again spend one bound. Each turn waits to the later of it
  // and heldPageWaitMs past the end the record's open pages declared, read afresh, since that end leaves with the last of those pages.
  let bound: Nullable<number> = null;

  while(isBackgroundPageHeld(id)) {

    bound ??= deps.clock.monotonic() + heldPageWaitMs();

    const deadline = checkWaitDeadline(id, bound);

    // A wait that rejects other than by the check's own abort says nothing of the record's page, so it reads as a lapse.
    // eslint-disable-next-line no-await-in-loop
    const noticed = await awaitBackgroundPageNotice(id, { clock: deps.clock, signal, timeoutMs: Math.max(0, deadline - deps.clock.monotonic()) })
      .catch((): boolean => false);

    // A lapse and an abort can land together, so the check's own signal decides first: a newer check of the record or the shutdown's stop ended the wait.
    if(signal.aborted) {

      answerRowLoginCheck(check, null);

      return;
    }

    if(!noticed || deps.isGracefulShutdown() || pageReadingBlocked(domain, deps)) {

      answerRowLoginCheck(check, { verdict: "unconfirmed" });

      return;
    }
  }

  const answer = await readSitePage({ channel, deps, domain, holder: id, markers: declaredMarkers(signIn), signal });

  answerRowLoginCheck(check, answer.reading);
  warnOfUnreadMarkers(signIn, channel.url, answer);
}

/**
 * Answers a sign-in row's login check with what its reading found. Every answer first drops the check's controller while it is still the record's, and
 * answers nothing when it is not, a newer check of the record or the shutdown's stop having ended it, when the reading was ended before it answered, or once a
 * graceful shutdown has begun. Then the reading goes to the sign-in state writer whatever the entry reads as it lands, as a guide read's check records its walk,
 * so a confirmed reading marks the record verified and a logged-out one marks it needing login. A reading that cannot tell writes no verdict and clears the
 * flag for a person's check alone, the person's close acting as a dismissal acts, and only while the entry stands as the check found it, so a flag raised again
 * during the reading stands. The answer goes out through answerLoginCheck in the page's lines, the one path a provider's check answers through, which lifts the
 * record of an automatic login attempt for a confirmed answer and tells the check's observer, and arms no re-attempt.
 * @param check - The row's login check.
 * @param reading - What the reading found, or null when the reading was ended before it answered.
 */
function answerRowLoginCheck({ controller, deps, order, signIn, stood }: RowLoginCheck, reading: Nullable<SignInReading>): void {

  const { id } = signIn;
  const subject: SignInSubject = { id, kind: "signIn" };
  const newest = siteReadings.get(id) === controller;

  if(newest) {

    siteReadings.delete(id);
  }

  if(!newest || (reading === null) || deps.isGracefulShutdown()) {

    return;
  }

  recordSignInVerdict(subject, reading);

  if((reading.verdict === "unconfirmed") && (newestChecks.get(id)?.automatic === false) && isDeepStrictEqual(getSignInState(subject), stood)) {

    clearSignInNeedsLogin(subject);
  }

  answerLoginCheck(signIn, order, reading.verdict, "page");
}

/**
 * Warns, once a reading of a record's page has answered, a sign-in row's check or the page of a guide walk whose channels its provider's validator rejects,
 * when the reading says the record's declared markers may have changed: the reading could not confirm the login, its final read answered and sat at the
 * address the reading loaded, its own host and path, with its document finished loading, the record declares markers of any kind, signed in or signed out,
 * and that read found none of them and no sign-in control of any kind. A service whose page marks its state differently reads that way, so the warning
 * names it the first time, while a page still loading, a final read that failed, reads that all failed among them, a page that moved off the address the
 * reading loaded and a record declaring no markers each stay silent, since none says anything of the markers.
 * @param signIn - The record whose page was read.
 * @param url - The address the reading loaded: a sign-in row's listed channel, or a provider's guide.
 * @param answer - What the reading answered: its reading and the view of its final read, null when that read failed.
 */
function warnOfUnreadMarkers(signIn: SignIn, url: string, { last, reading }: SignInWatchAnswer): void {

  const { signedIn, signedOut } = declaredMarkers(signIn);

  if((reading?.verdict !== "unconfirmed") || ((signedIn.length + signedOut.length) === 0) || (last === null) || !last.loaded || last.marked || last.markedOut ||
    (last.controls.length > 0)) {

    return;
  }

  const loaded = URL.parse(url);

  if((last.host !== loaded?.host) || (last.path !== loaded.pathname)) {

    return;
  }

  const { name } = signIn;

  LOG.warn("PrismCast found none of %s's sign-in markers and no sign-in control on %s, so %s may have changed the markers that show whether it is signed in.",
    name, last.host + last.path, name);
}

/**
 * Reports whether a sign-in record is a sign-in row, a record no provider's module names, which has no guide to read and whose login a reading of its page
 * alone tells.
 * @param signIn - The sign-in record.
 * @param deps - The injected dependencies, whose lookup of a module by a record's id decides.
 * @returns True when no provider's module names the record.
 */
function isSignInRow(signIn: SignIn, deps: PrecachingDeps): boolean {

  return deps.getProviderForSignIn(signIn.id) === undefined;
}

/**
 * Arms the startup pass, which reads once the page of every sign-in row flagged as needing login, so a flag that stood across a restart or a relaunch is read
 * again with nothing typed and the automatic login its mark arms can run. The ready observer calls it at each launch, after the launch's request, and it returns
 * at once during a graceful shutdown, arming nothing. Otherwise it first ends the pass the launch before it left running, whose reading in flight reads a page
 * that died with the browser before this one and whose loop would go on to its later rows beside this launch's pass. The end frees that reading's key at once,
 * so the ended reading answers nothing, and stops the loop at its next turn, so every row is this launch's to read, once. It then arms the startup pass's slot a
 * settle delay out on the dependencies' clock, which the cycle the launch requested shares, so the pass fires after that cycle's and after the supervisor
 * publishes the browser.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function armFlaggedRowReading(deps: PrecachingDeps = defaultPrecachingDeps): void {

  if(deps.isGracefulShutdown()) {

    return;
  }

  flaggedRowPass?.abort();
  flaggedRowPass = null;

  /* The pass is the process's work rather than any stream's: a launch is usually requested by a stream's tune, so this timer is often armed inside that tune's
   * stream context, and its callback runs outside it, as the cycle's does. Writing the slot disposes the pass an earlier launch armed, so one pass fires, and the
   * fire clears its own slot before it reads.
   */
  const timer = deps.clock.schedule(() => runOutsideStreamContext(() => {

    updateSchedule({ flaggedRows: null });
    void readFlaggedRows(deps);
  }), PRECACHE_DELAY);

  updateSchedule({ flaggedRows: { timer } });
}

/**
 * The startup pass: reads in turn the page of each sign-in row among the sign-in records getSubjectsNeedingLogin answers, the records that isSignInRow holds. The pass
 * stands its controller in flaggedRowPass from its start and clears it at its end while it is still the one standing. Each turn stops the pass once a shutdown has begun
 * or its pass has been ended, and passes silently a record its turn finds unflagged or flagged with an ask, since a reading of its page answers no ask, or one not in
 * use. It passes with a debug line a record the turn finds it cannot read, by flaggedRowChannel, and otherwise takes the record's entry as it stands, holds a fresh
 * controller of the reading's own in siteReadings under the record's id, reads the listed channel's page through readSitePage on that controller's signal joined with the
 * pass's, held under the record's id with its declared markers, and answers through answerFlaggedRowReading. So a check ends the one reading and the pass goes on, while
 * the pass's end ends the reading and the loop together and drops the reading's key at once while it is still the reading's, so the ended reading answers nothing,
 * whatever it read. A turn reads its gates and calls readSitePage with nothing awaited between them, so the pass never launches a browser. The pass takes no part in the
 * guard and reads beside any walk and beside streams on other domains, as a row's check does: its one stream gate is pageReadingBlocked's, on the row's own domain.
 * @param deps - The injected dependencies.
 */
async function readFlaggedRows(deps: PrecachingDeps): Promise<void> {

  const pass = new AbortController();

  flaggedRowPass = pass;

  try {

    const rows = getSubjectsNeedingLogin().flatMap((subject) => ((subject.kind === "signIn") ? (deps.getSignIn(subject.id) ?? []) : []))
      .filter((signIn) => isSignInRow(signIn, deps));

    for(const signIn of rows) {

      if(deps.isGracefulShutdown() || pass.signal.aborted) {

        return;
      }

      const { domain, id, name } = signIn;
      const stood = getSignInState({ id, kind: "signIn" });

      if((stood?.status !== "needsLogin") || (stood.ask !== undefined) || !isSignInInUse(signIn)) {

        continue;
      }

      const turn = flaggedRowChannel(signIn, deps);

      if("skip" in turn) {

        LOG.debug("precache", "The page of %s is left unread as Chrome started, since %s.", name, turn.skip);

        continue;
      }

      const controller = new AbortController();

      // The pass's end drops the reading's key at once, while the key is still the reading's, so the ended reading's answer finds it gone and answers nothing,
      // whether the end reached the reading while its page opened or after its watch answered.
      const dropKey = (): void => {

        if(siteReadings.get(id) === controller) {

          siteReadings.delete(id);
        }
      };

      siteReadings.set(id, controller);
      pass.signal.addEventListener("abort", dropKey, { once: true });

      // eslint-disable-next-line no-await-in-loop -- The pass reads its rows one page at a time, so a launch opens no burst of tabs beside its tune.
      const answer = await readSitePage({ channel: turn.channel, deps, domain, holder: id, markers: declaredMarkers(signIn),
        signal: AbortSignal.any([ controller.signal, pass.signal ]) });

      pass.signal.removeEventListener("abort", dropKey);
      answerFlaggedRowReading({ controller, deps, signIn, stood }, turn.channel, answer);
    }
  } finally {

    // A launch's arm and stopPrecaching clear flaggedRowPass as they end the pass, and a pass a later launch started is never this one's to clear.
    if(flaggedRowPass === pass) {

      flaggedRowPass = null;
    }
  }
}

/**
 * Reads, in the startup pass's turn, whether it can open a flagged row's page, and the listed channel whose page it reads when it can. The pass stands aside
 * for another page of the record held under its id, such as its automatic login's attempt or a check's reading, and for a reading of the record in progress,
 * where a check replaces such a reading; and it leaves the page unread when pageReadingBlocked blocks it or no channel lists a source of the record under a
 * tag the running list enables.
 * @param signIn - The flagged row's record.
 * @param deps - The injected dependencies.
 * @returns The listed channel whose page the pass reads, or why it leaves the page unread, in the words of its skip line.
 */
function flaggedRowChannel({ domain, id }: SignIn, deps: PrecachingDeps): { readonly channel: ResolvedChannel } | { readonly skip: string } {

  if(isBackgroundPageHeld(id) || siteReadings.has(id)) {

    return { skip: "another page of it is open" };
  }

  if(pageReadingBlocked(domain, deps)) {

    return { skip: "a login, a stream on it or the browser holds its page back" };
  }

  const channel = deps.readListedSubjectChannels().signIns.get(id) ?? null;

  return (channel === null) ? { skip: "no listed channel has a source on it" } : { channel };
}

/**
 * What a reading of the startup pass holds from its turn to its answer.
 */
interface FlaggedRowReading {

  // The controller that ends the reading, the one siteReadings holds under the record's id while the reading is the record's newest.
  readonly controller: AbortController;

  // The injected dependencies the reading runs on.
  readonly deps: PrecachingDeps;

  // The sign-in row's record whose page the reading reads.
  readonly signIn: SignIn;

  // The record's needs-login entry as the turn found it, the one entry the answer writes on.
  readonly stood: SignInStateEntry;
}

/**
 * Answers a reading of the startup pass with what it found. Every answer first drops the reading's controller from siteReadings while it is still the
 * record's, and answers nothing when it is not, a check of the record having taken the key or the end of its pass, at a later launch's arm or the shutdown's stop,
 * having dropped it, when the reading was ended before it answered, once a graceful shutdown has begun, or when the entry stands otherwise than the turn found
 * it, so a flag a person dismissed during the reading takes no write. Otherwise it records the reading through the sign-in state writer alone, so a confirmed
 * reading marks the record verified and a logged-out one marks it needing login again, whose mark arms the automatic login the trigger arms on a needs-login
 * mark, and a reading that cannot tell writes nothing and leaves the flag standing. It logs the answer's line and then lets warnOfUnreadMarkers read what the
 * reading's last view carried, so the warning follows every answer that reached its line. It tells no login check observer, reads no record of an automatic
 * login attempt, clears no flag and takes no part in the guard.
 * @param reading - The startup pass's reading.
 * @param channel - The listed channel whose page the reading loaded.
 * @param answer - What the reading answered: its reading, null when it was ended first, and the view of its final read.
 */
function answerFlaggedRowReading({ controller, deps, signIn, stood }: FlaggedRowReading, channel: ResolvedChannel, answer: SignInWatchAnswer): void {

  const { id, name } = signIn;
  const subject: SignInSubject = { id, kind: "signIn" };
  const newest = siteReadings.get(id) === controller;

  if(newest) {

    siteReadings.delete(id);
  }

  const { reading } = answer;

  if(!newest || (reading === null) || deps.isGracefulShutdown() || !isDeepStrictEqual(getSignInState(subject), stood)) {

    return;
  }

  recordSignInVerdict(subject, reading);

  switch(reading.verdict) {

    case "confirmed": {

      LOG.info("%s is logged in: its page, read as Chrome started, showed it signed in.", name);

      break;
    }

    case "loggedOut": {

      LOG.info("%s still needs you to log in: its page, read as Chrome started, showed it signed out." + LOG_IN_REMEDY, name, name, name);

      break;
    }

    case "unconfirmed": {

      LOG.debug("precache", "The page of %s, read as Chrome started, could not tell whether it is logged in, so it stays marked as needing login.", name);

      break;
    }

    default: {

      assertNever(reading);
    }
  }

  warnOfUnreadMarkers(signIn, channel.url, answer);
}

/**
 * A site the background check of linked channel websites is due to read, with the channel a page of it is read as.
 */
interface LinkedSite {

  // The resolved channel of the first source a channel lists on the site, a channel website, whose page the check's reading loads.
  readonly channel: ResolvedChannel;

  // The site's registrable domain, which keys its state, its link entry and its reading.
  readonly domain: string;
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
 * Reads the sites the background check of linked channel websites is due to read, in the listing's order. A site is due while it holds a verified state at
 * least SITE_LINK_CHECK_INTERVAL_MS old and no TV Everywhere login's end, as getSitesVerifiedBy reads the store, the check has finished no reading of it within
 * that interval, and a channel lists a source on it under a tag the running list enables whose resolved channel is a channel website. The store and the check's
 * instants are read first and the listing only when a site qualifies there, since reading the listing walks every channel's sources and the quiet observer calls
 * the check at every quiet tick. Each age is read on the dependencies' clock and never against another: the verified state's against its time of day, on which
 * production stamps the store's timestamps as well, and the check's own readings' against its monotonic reading, on which the check stamps them.
 * @param deps - The injected dependencies.
 * @returns The due sites, empty when none is due.
 */
function dueLinkedSites(deps: PrecachingDeps): LinkedSite[] {

  const now = deps.clock.now();
  const nowMonotonic = deps.clock.monotonic();
  const due = new Set(getSitesVerifiedBy(now - SITE_LINK_CHECK_INTERVAL_MS).filter((domain) => {

    const readAt = siteLinkReadAt.get(domain);

    return (readAt === undefined) || ((nowMonotonic - readAt) >= SITE_LINK_CHECK_INTERVAL_MS);
  }));

  if(due.size === 0) {

    return [];
  }

  const sites: LinkedSite[] = [];

  for(const [ domain, channel ] of deps.readListedSubjectChannels().sites) {

    if(due.has(domain) && (channel !== null) && isChannelWebsite(channel)) {

      sites.push({ channel, domain });
    }
  }

  return sites;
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
 * Reads one due site's own network answers on its TV provider link for the background check of linked channel websites, and answers what they said. The
 * reading takes the site's state entry as it stands, holds a controller of its own in siteReadings under the domain, so a person's check of the site that
 * starts meanwhile ends it and stopPrecaching aborts it, and runs on that controller's signal joined with the check's, so a stream registering ends it with the
 * check. Its page is a page session withSitePage opens on the site's listed channel, held under the domain, and the reading reads nothing of the page itself:
 * it reads the watch's latest deciding reading every SITE_LINK_CHECK_CADENCE_MS, ending at the first read that is confirmed and otherwise at
 * SIGN_IN_WATCH_SPAN_MS, the whole span a reading of the site's page waits, with the latest deciding reading at that end. A logged-out answer is read on to
 * that end, so a confirmed answer that follows it decides.
 *
 * Once the page has closed, the reading drops its controller while it is still its domain's, and answers only while it is still its domain's newest, no shutdown
 * has begun and the site's state entry stands as the reading found it. A confirmed answer marks the site verified through the sign-in state writer, which lifts
 * any TV Everywhere login's end with it, and a logged-out one marks the site needing login at its TV provider link, the mark a tune's link wall writes, so the
 * trigger arms the TV Everywhere login that links the site again, and warns of the drop, since the mark raises the login alert. An answer that decided nothing
 * writes nothing. A reading that ran to its answer keeps its instant for the due rule, whatever it answered and whether or not it wrote, so a site whose answer
 * decided nothing is due again a day later, while a reading the check's end, a person's check or the stop ended keeps none.
 * @param site - The site and the channel its page is read as.
 * @param check - The check's controller, whose end ends the reading.
 * @param deps - The injected dependencies.
 */
async function readSiteLink({ channel, domain }: LinkedSite, check: AbortController, deps: PrecachingDeps): Promise<void> {

  const subject: SignInSubject = { domain, kind: "site" };
  const stood = getSignInState(subject);
  const controller = new AbortController();
  const signal = AbortSignal.any([ controller.signal, check.signal ]);
  const elapsed = startTimer(deps.clock);

  siteReadings.set(domain, controller);

  // The work answers the poll's last deciding reading, or null when the reading's signal ended the poll.
  const answer = await withSitePage({ channel, deps, holder: domain, signal, work: async ({ links }): Promise<Nullable<{ readonly link: Nullable<LinkReading> }>> => {

    const outcome = await pollUntil({ cadenceMs: SITE_LINK_CHECK_CADENCE_MS, ceilingMs: SIGN_IN_WATCH_SPAN_MS, clock: deps.clock,
      read: async (): Promise<Nullable<LinkReading>> => links?.latest() ?? null, signal, until: (reading): boolean => reading?.verdict === "confirmed" });

    return (outcome.status === "aborted") ? null : { link: outcome.value };
  } });

  const newest = siteReadings.get(domain) === controller;

  if(newest) {

    siteReadings.delete(domain);
  }

  // A reading its signal ended answers nothing and keeps no instant: its poll answered null, or its session threw before the work answered with the signal
  // aborted. A session that threw with its signal standing, a page that could not open among them, keeps its instant as a reading that decided nothing, so a
  // page that keeps failing is tried again a day later rather than at every quiet tick.
  if((answer === null) || ((answer === undefined) && signal.aborted)) {

    return;
  }

  siteLinkReadAt.set(domain, deps.clock.monotonic());

  const link = answer?.link ?? null;
  const name = getServiceDisplayName(channel.url);

  LOG.debug("precache", "The background check read the TV provider link of %s in %s: %s.", name, formatProseDuration(elapsed()), link?.verdict ?? "undecided");

  if(!newest || (link === null) || deps.isGracefulShutdown() || !isDeepStrictEqual(getSignInState(subject), stood)) {

    return;
  }

  switch(link.verdict) {

    case "confirmed": {

      recordSignInVerdict(subject, { verdict: "confirmed" });

      break;
    }

    case "loggedOut": {

      recordSignInVerdict(subject, { providerLink: true, verdict: "loggedOut" });
      LOG.warn("%s has dropped its TV provider link. PrismCast will try to sign you in again.", name);

      break;
    }

    default: {

      assertNever(link.verdict);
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
    const order = ++readOrder;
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

/**
 * Records the consequences of a completed channel discovery: the sign-in state it proves, and the durable lineup it produced. This is the single source of
 * truth for discovery-outcome policy, consumed by the precache cycle (via precacheService) and by the /services/:slug/channels endpoint - the routes layer records
 * no discovery outcome of its own. The sign-in state and the lineup are bundled deliberately: a completed walk is one event, and what it proves about the
 * sign-in and what it found on the guide are that event's transient and durable records.
 *
 * An empty result classifies the still-open page: a confirmed authentication wall marks the provider's sign-in record needs-sign-in; a consent overlay and the unknown
 * classification change no state (an unexplained empty walk is not evidence of anything). A non-empty result that the provider's validatePrecache accepts (or that
 * needs no validation) marks the record verified and persists the lineup, unless it is short of the whole lineup by its own mark or holds too small a fraction of
 * the lineup already on file to be a complete read of the guide, in which case the mark still lands and the saved lineup stands; a non-empty result the validator
 * rejects came back without proof of paid access, so it persists nothing and takes no read order, a rejected walk being no lineup the store can safely replace a
 * slice with, and answerByGuidePage answers its login by one read of its page's sign-in evidence: confirmed by a page showing it signed in, and logged out by
 * one showing it signed out where PrismCast holds login state for the record, a flag otherwise standing until a confirmed login or the user's dismissal.
 *
 * An accepted walk of the whole lineup is the one confirmed read: beside the record's mark it takes the next read order, which is what settles a re-attempt or a
 * request the service is owed, and it takes it whether or not the walk is large enough to keep. An accepted walk short of the whole lineup answers confirmed,
 * because a verdict answers a check about the login and never the lineup, and takes no order, so whatever the service is owed still reads the guide. A walk stopped
 * before its afterWalk runs is never recorded - every caller's afterWalk skips the recorder once the walk's signal has aborted - so its partial read marks nothing
 * and settles nothing. A walk stopped after its afterWalk ran has already been recorded, and a read the recorder accepted keeps its mark and its order.
 * @param provider - The provider whose discovery completed.
 * @param walk - The walk's channels (possibly empty), whether they are the whole lineup, and any classification the caller already performed against the page state
 *   it wants recorded. When it carries none, the still-open page is classified here, which is what every caller that has not already looked does.
 * @param page - The still-open discovery page, classified when the result is empty and read for its sign-in evidence when the validator rejects the result. A
 *   first read that stands after its second walk lapsed hands the page that lapse closed, whose read fails and answers unconfirmed.
 * @param deps - The injected dependencies; the saved-lineup read and the lineup write both run through this port, and the page's classification on its clock.
 * @returns The walk's login verdict once any classification and state recording completes: confirmed for an accepted walk, whole or short, logged out for the login
 *   wall, unconfirmed for a consent overlay or a page that explains nothing, and for a walk the validator rejects what answerByGuidePage reads of its page.
 */
export async function recordDiscoveryOutcome(provider: ProviderModule, walk: GuideWalk, page: Page, deps: PrecachingDeps): Promise<LoginVerdict> {

  const { id, name } = provider.signIn;
  const subject: SignInSubject = { id, kind: "signIn" };

  if(walk.channels.length === 0) {

    const outcome = walk.classification ??
      await classifyBlockedPage(page, { clock: deps.clock, indicators: provider.signIn.wall, requestedUrl: provider.guideUrl });

    switch(outcome.kind) {

      case "authWall": {

        // The flag is read before the mark, which lands whatever the flag reads and refreshes its time, so the warning prints when a read first flags the
        // service and a read that finds a flag already standing, a background cycle's among them, logs at debug rather than warning again.
        const flagged = providerNeedsLogin(provider);

        recordSignInVerdict(subject, { ask: outcome.ask, verdict: "loggedOut" });

        if(flagged) {

          LOG.debug("precache", "%s returned no channels because it needs you to log in (%s), and it is already marked as needing login.", name,
            outcome.evidence);
        } else {

          LOG.warn("%s returned no channels because it needs you to log in (%s)." + LOG_IN_REMEDY, name, outcome.evidence, name, name);
        }

        return "loggedOut";
      }

      case "consentOverlay": {

        LOG.warn("%s returned no channels while a consent overlay was present on the page. Open the channel in PrismCast's Chrome from the channel table's " +
          "login icon to dismiss it.", provider.label);

        return "unconfirmed";
      }

      case "unknown": {

        LOG.debug("precache", "%s returned no channels and the page at %s did not classify as a login wall or consent overlay; leaving its sign-in state unchanged.",
          provider.label, landedPageOf(page));

        return "unconfirmed";
      }

      default: {

        return assertNever(outcome);
      }
    }
  }

  /* A successful discovery with results proves the service is accessible and authenticated. Mark it so the UI shows the green indicator immediately rather than
   * waiting for the first manual tune. When a provider module defines validatePrecache, defer to it - some services (e.g., Sling) return guide data even without
   * authentication, so a non-empty result alone does not prove paid access.
   *
   * A walk the validator rejects skips this block: its channels came back without proof of paid access, so the walk persists nothing and takes no read order,
   * and its page's sign-in evidence answers its login below.
   */
  if(!provider.validatePrecache || provider.validatePrecache(walk.channels)) {

    recordSignInVerdict(subject, { verdict: "confirmed" });

    // An incomplete read proves access as any read with channels does, so the mark above stands and the login it answers is confirmed. Its channels are no statement of
    // the whole guide, so the store keeps what it holds. It takes no place in the read order, because that order settles a re-attempt or a request the service is owed,
    // and this read has not delivered the lineup they are owed.
    if(!walk.complete) {

      LOG.warn("%s returned %d channels short of its whole lineup, so the saved lineup is kept.", provider.label, walk.channels.length);

      return "confirmed";
    }

    // The confirmed read takes its place in the read order beside the mark, ahead of the plausibility guard below, so it settles a re-attempt an earlier failure
    // armed, or a request queued before it, whether or not its lineup is kept.
    lastSuccessOrder.set(provider.signIn.id, ++readOrder);

    /* A walk far smaller than the lineup already on file reads as an incomplete pass over the guide rather than as a statement that the provider cut its channel
     * list, so the durable write is withheld and what is on file stands. The order here is the contract: the record is marked above regardless, because channels
     * came back and that proves access whatever the count says, and the live cache stands as the walk's own commit left it, so the session still tunes from what
     * the walk did reach. Only the write to the store is given up.
     */
    const saved = deps.getPersistedLineup(provider.slug);

    if((saved !== null) && (walk.channels.length < (saved.length * SUSPECT_WALK_RATIO))) {

      LOG.warn("%s returned %d channels where its saved lineup holds %d, so the walk is treated as incomplete and the saved lineup is kept.", provider.label,
        walk.channels.length, saved.length);

      return "confirmed";
    }

    /* Persist what the walk found so the lineup outlives this browser session. The provider states its own durable shape through exportDurableLineup - which
     * fields survive a session is provider knowledge, not the recorder's - and a provider with nothing durable to add contributes the channel identities the walk
     * returned.
     *
     * Every condition a write has to pass exists because of the store's replace semantics: a slice is replaced wholesale, so anything short of a trustworthy full
     * statement of the lineup could shrink a fuller slice written earlier, dropping channels out of the cold-listing fallback and taking their durable watch URLs
     * with them. The provider's own validator is the first, and a walk it judges untrustworthy never reaches this block at all; the walk's own mark is the second,
     * and a read short of the whole lineup stops above; the plausibility guard is the third, and it withholds a walk that claims the whole lineup and is too small to
     * be a complete read of the guide. Verify-on-use covers staleness, not a lineup the provider has already rejected or a read that plainly did not finish.
     *
     * The write is fire-and-forget by design: it never throws, and making the discovery endpoint's response wait on a file write would charge the user for a
     * durability guarantee they did not ask for.
     */
    const lineup: PersistedLineupChannel[] = provider.exportDurableLineup?.() ??
      walk.channels.map((channel) => ({ channelSelector: channel.channelSelector, name: channel.name }));

    // The real write absorbs its own failures, so the trailing catch is about the port rather than the store: whatever a caller injects here, this call site can
    // never become a rejection source that takes down the walk it belongs to. The health-state flush guards its own fire-and-forget write the same way.
    void deps.persistProviderLineup(provider.slug, lineup).catch((error: unknown) => {

      LOG.debug("precache", "The channel lineup write for %s did not complete: %s.", provider.label, formatError(error));
    });

    return "confirmed";
  }

  return answerByGuidePage(provider, page, deps);
}

/**
 * Answers the login of a guide walk whose channels its provider's validator rejects, by one read of the walk's page through readSignInOnce: the page has
 * settled by the time its walk ends, and a watch would hold the closed page of a stopped walk to its ceiling. The read takes the guide's declared ask pages and
 * profile picker, reads the guide as the account's own page and never a channel website's, and looks for the record's declared markers. A confirmed reading
 * marks the record verified and answers confirmed. A logged-out reading flags the record only where PrismCast holds login state for it, an entry
 * standing verified or needing login, since a service never seen signed in may be watched signed out on purpose, as a free-only Sling TV viewer's is: the
 * flag is read before the mark, so the first flag warns and a standing one logs at debug, as the login wall's does, and the answer is logged out. With no
 * entry standing it writes nothing, logs at debug and answers unconfirmed, and so does a reading that decides neither or a read that failed. Whatever it
 * answers, warnOfUnreadMarkers then reads what the read saw at the guide's address.
 * @param provider - The provider whose walk the validator rejected.
 * @param page - The walk's page.
 * @param deps - The injected dependencies, whose clock bounds the read.
 * @returns The walk's login verdict.
 */
async function answerByGuidePage(provider: ProviderModule, page: Page, deps: PrecachingDeps): Promise<LoginVerdict> {

  const { guideUrl, signIn } = provider;
  const { domain, id, name } = signIn;
  const subject: SignInSubject = { id, kind: "signIn" };
  const answer = await readSignInOnce(page, { askPages: getSiteAskPages(guideUrl), channelWebsite: false, clock: deps.clock, domain,
    markers: declaredMarkers(signIn), picker: getProfilePicker(guideUrl)?.picker });
  const { reading } = answer;

  let verdict: LoginVerdict = "unconfirmed";

  switch(reading?.verdict) {

    case "confirmed": {

      recordSignInVerdict(subject, reading);
      verdict = "confirmed";

      break;
    }

    case "loggedOut": {

      if(getSignInState(subject) === null) {

        LOG.debug("precache", "%s's guide read found it signed out, which marks nothing while PrismCast holds no login state for it.", name);

        break;
      }

      const flagged = providerNeedsLogin(provider);

      recordSignInVerdict(subject, reading);

      if(flagged) {

        LOG.debug("precache", "%s's guide read found it signed out, and it is already marked as needing login.", name);
      } else {

        LOG.warn("%s's guide read found it signed out, so it needs you to log in again." + LOG_IN_REMEDY, name, name, name);
      }

      verdict = "loggedOut";

      break;
    }

    default: {

      // A reading that decides neither writes nothing. The single read never answers without a reading, which the answer's type allows for the watch alone.
      break;
    }
  }

  warnOfUnreadMarkers(signIn, guideUrl, answer);

  return verdict;
}

/**
 * A guide walk's outcome: the read's channels and whether they are the whole lineup, and a classification that already describes the page when it found none.
 */
export interface GuideWalk extends GuideLineup {

  // The classification describing the page the outcome recorder will act on: the login page the login watch held when it stopped the walk, the retry's walk
  // included, or the first walk's page when the retry was declined. Absent when the recorder must classify the page in front of it, a page a second walk ran on
  // included. The recorder reads it only for a walk that found no channels.
  readonly classification?: BlockedPageClassification;
}

/**
 * Runs a provider's discovery walk under a deadline, and cancels the walk when that deadline lapses rather than merely giving up on waiting for it.
 *
 * The cancellation is the whole point. A lapse closes the page, which throws whatever Puppeteer operation the walk is sitting on and unwinds the walk itself -
 * the same mechanism the guarded session uses for a caller's abort. A bound that only stopped the wait would leave the walk driving a page the session has moved
 * on from. The lapse is held in a local and handed to the timeout as its abort reason, so the rejection carries that exact error object; every other rejection
 * travels through untouched. Each call gets its own budget, which is what lets an incomplete walk's retry be bounded exactly like the first attempt.
 *
 * A provider whose sign-in record declares a login marker selector has its walk raced against the login watch, under the same deadline. A watch that holds the
 * provider's login page cancels the walk the same way the deadline does, by closing its page, and the walk answers no channels with the watch's
 * classification, so a logged-out read ends soon after its login page renders rather than at the provider's guide wait. The watch's own stop comes only after
 * the race has settled, so the null it answers that stop with never decides the race.
 * @param provider - The provider whose walk to run.
 * @param page - The guide page the walk runs against, closed if the deadline lapses or the login watch stops the walk.
 * @param clock - The clock the deadline and the login watch arm on, and the walk's own waits run on.
 * @returns The discovered channels (possibly empty), whether they are the whole lineup, and the login page's classification when the login watch stopped the walk.
 * @throws DiscoveryWalkTimeoutError when the walk outlives its budget, and whatever the walk itself rejected with otherwise.
 */
async function walkWithDeadline(provider: ProviderModule, page: Page, clock: Clock): Promise<GuideWalk> {

  const lapse = new DiscoveryWalkTimeoutError(provider.label, DISCOVERY_WALK_TIMEOUT);
  const deadline = timeoutSignal(DISCOVERY_WALK_TIMEOUT, { clock, reason: lapse });
  const indicators = provider.signIn.wall;
  const watchController = new AbortController();
  const closePage = (): void => {

    void page.close().catch(() => { /* Page may already be closed. */ });
  };

  deadline.signal.addEventListener("abort", closePage, { once: true });

  try {

    const walking: Promise<GuideWalk> = provider.discoverChannels(page, { clock });

    // A provider whose sign-in record declares no marker selector shows the watch no login page it could recognize, so its walk runs unwatched.
    if(!indicators?.selectors?.length) {

      return await waitWithSignal(walking, deadline.signal);
    }

    // A watch that answers null saw no login page, and it defers to the walk, so the watch wins the race only with the login page's classification.
    const watching = watchForLoginPage(page, { clock, indicators, requestedUrl: provider.guideUrl, signal: watchController.signal })
      .then(async (classification): Promise<GuideWalk> => (classification ? { channels: [], classification, complete: false } : walking));
    const walk = await waitWithSignal(Promise.race([ walking, watching ]), deadline.signal);

    // Only the watch's win carries a classification, and the watch reports the login page alone.
    if(walk.classification?.kind === "authWall") {

      closePage();

      LOG.debug("precache", "%s showed its login page during its guide read (%s), so the read stopped there.", provider.signIn.name, walk.classification.evidence);
    }

    return walk;
  } finally {

    watchController.abort();
    deadline.cancel();
  }
}

/**
 * Options for withProviderGuidePage().
 */
interface WithProviderGuidePageOptions {

  /* Runs after the discovery walk completes, with the still-open (and now poll-quiet) page and the walk that stands. Used to record the discovery outcome while
   * the page still holds its evidence. A walk the login watch stopped hands its page as that page closes, with the watch's classification, so nothing reads it.
   * A first read that stands after its second walk lapsed hands the page that lapse closed, so a recorder that reads it, for a walk whose channels the
   * provider's validator rejects, reads nothing there and answers unconfirmed.
   *
   * The walk carries a classification the session already performed and whose page state is the one worth recording. That happens on these paths: a
   * walk the login watch stopped on the provider's login page, the retry's included; an incomplete walk whose page classified as blocked, where no reload is
   * attempted; and an incomplete walk whose page classified as unknown but whose reload before the retry failed, where the first walk's classification still
   * describes the page. Every other path leaves it absent, and the recorder classifies the page in front of it, which is what keeps a retried walk's outcome
   * describing the page the retry actually saw.
   */
  readonly afterWalk?: (page: Page, walk: GuideWalk) => Promise<void>;

  // Aborts the walk. When it fires, the page is closed, which throws any in-progress Puppeteer operation and propagates the cancellation through discoverChannels.
  readonly signal?: AbortSignal;
}

/**
 * Options for retryIncompleteWalk().
 */
interface RetryIncompleteWalkOptions {

  // The injected browser and overlay-poll dependencies.
  readonly deps: PrecachingDeps;

  // The walk short of the whole lineup, which answers when the retry is declined and when the second walk reads fewer channels short of it too.
  readonly first: GuideWalk;

  // The still-open page the incomplete walk ran against.
  readonly page: Page;

  // The resolved site profile for the guide URL, handed to the retry's own overlay poll.
  readonly profile: ResolvedSiteProfile;

  // The provider whose walk came back short of the whole lineup.
  readonly provider: ProviderModule;

  // The session's stop. A second walk that rejects after it fired fails the read whatever the first found.
  readonly signal?: AbortSignal;
}

/**
 * Gives a discovery walk short of the whole lineup one more chance, when the page it left behind says the shortfall is unexplained.
 *
 * The classification comes first and decides everything. A confirmed authentication wall or a standing consent overlay explains the shortfall completely, and
 * neither is something a reload can fix - so those skip the retry and hand the first walk back with their classification, because the evidence that justified it is
 * on the page as it stands and a reload would only put a fresh, undismissed banner in front of the recorder. An unclassifiable page is the case worth retrying: the
 * guide rendered, nothing blocked it, and the lineup simply never finished populating within the walk's budget, which a reload plausibly cures.
 *
 * The reload goes through the shared document reload to the load event, holding while the page makes progress up to the reload's ceiling. It is skipped for a
 * provider that navigates inside its own walk, since the retry re-navigates for itself; a reload that throws or gives up ends the retry rather than risking a
 * second walk against a page in an unknown state, and the first walk, with its classification, is what gets recorded.
 *
 * The second walk stands when it reads the whole lineup, when its login watch found the login page, or when it read at least as many channels as the first, so an
 * empty first read always takes it and a read with channels never trades them for fewer. A second walk that rejects leaves a first read with channels standing, and it
 * fails a read that found nothing, or any read once a stop or the shutdown has ended the session. A smaller second walk's draft can replace the first's in a cold live
 * cache though the first read answers, and that needs no answer of its own: both drafts are unmarked, so the cache claims nothing and no reader serves it.
 * @param options - The first walk, the page, provider, profile, stop and dependencies. See RetryIncompleteWalkOptions.
 * @returns The walk that stands, which is the first with the classification to record when the retry was declined.
 */
async function retryIncompleteWalk(options: RetryIncompleteWalkOptions): Promise<GuideWalk> {

  const { deps, first, page, profile, provider, signal } = options;
  const classification = await classifyBlockedPage(page, { clock: deps.clock, indicators: provider.signIn.wall, requestedUrl: provider.guideUrl });

  if(classification.kind !== "unknown") {

    LOG.debug("precache", "%s returned %d channels short of its whole lineup and the page classified as %s; recording that rather than retrying.", provider.label,
      first.channels.length, classification.kind);

    return { ...first, classification };
  }

  if(provider.handlesOwnNavigation) {

    LOG.debug("precache", "Retrying the incomplete discovery walk for %s without a reload: its walk navigates for itself.", provider.label);
  } else {

    LOG.debug("precache", "Reloading the guide and retrying the incomplete discovery walk for %s.", provider.label);

    try {

      await reloadDocument(page, { clock: deps.clock, readiness: "load" });
    } catch(error) {

      LOG.debug("precache", "The reload before retrying %s failed: %s. Recording the first walk's outcome instead.", provider.label, formatError(error));

      return { ...first, classification };
    }
  }

  // A fresh controller for the second walk's poll. The first one is already aborted, and the poll's entry check returns immediately on an aborted signal, so
  // reusing it would silently leave the retry unprotected against a banner that reappears after the reload.
  const retryController = new AbortController();

  try {

    void deps.startOverlayHandling(page, profile, { clock: deps.clock, phase: "discovery", signal: retryController.signal });

    const second = await walkWithDeadline(provider, page, deps.clock);

    return (second.complete || second.classification || (second.channels.length >= first.channels.length)) ? second : first;
  } catch(error) {

    if((first.channels.length === 0) || signal?.aborted || deps.isGracefulShutdown()) {

      throw error;
    }

    LOG.debug("precache", "The second walk of %s failed: %s. The first read stands.", provider.label, formatError(error));

    return first;
  } finally {

    retryController.abort();
  }
}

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
  // would give way, once its walk has ended, or while the page stands off the subject's own domain and the one its link control was found on. Absent, the poll
  // clicks whenever its phase allows.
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
function noticeBackgroundPage(id: string): void {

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

/* What the wait for another page of a sign-in record's service to close allows beyond the document load's ceiling. The longest page a channel browser read
 * waits on is a session renewal's, whose load holds while the page makes progress up to that ceiling and whose hold, last read, sign-in check and close fit
 * inside this allowance with a margin, so a read beside such a page waits out the page rather than failing on one whose load ran long.
 */
const HELD_PAGE_ALLOWANCE_MS = 50000;

/**
 * The bound on a wait for another page of a sign-in record's service to close: the document load's default ceiling, which a session renewal's load runs
 * under, plus the held-page allowance. This is the one home of that bound, read when a wait starts. A channel browser read waits this bound alone, so beside
 * an automatic login's attempt, which can run past it, the read can fail busy. A login check waits through its own record's attempt instead: its wait runs to
 * this bound past the end the attempt's page declared, when that is later, through checkWaitDeadline, and the requested reads queued behind a provider's check
 * wait with it, for up to the attempt's cap plus this bound.
 * @returns The bound, in milliseconds.
 */
export function heldPageWaitMs(): number {

  return DOCUMENT_LOAD_CEILING_MS + HELD_PAGE_ALLOWANCE_MS;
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
function checkWaitDeadline(id: string, bound: number): number {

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
 * Walks a provider's guide on a page from withBackgroundPage, under the discovery-phase overlay poll, and records nothing itself, its place in the read order
 * included: the afterWalk hook is where each caller records the outcome, through the recorder, which orders the read it accepts. This is the one discovery walk
 * the precache cycle and the /services/:slug/channels endpoint share. The overlay poll is stopped the instant the walk completes, so the page is quiet by
 * construction before the afterWalk hook inspects it - a poll still clicking could dismiss the very overlay a classification is about to report. The login
 * watch beside the walk is the exception, reading the page while the poll still runs, because the poll can only take a login marker off the page, so the worst
 * it costs the watch is a missed stop, never a false one.
 *
 * A walk short of the whole lineup, an empty one among them, gets one reload-and-retry, on the terms retryIncompleteWalk sets out, unless the login watch stopped
 * it, which explains the read already, a login session is on screen, or the walk found channels on a provider that defers a short read's retry. The hook still runs
 * exactly once, against whichever walk stands.
 * @param provider - The provider whose guide to walk.
 * @param options - The optional post-walk hook and abort signal. See WithProviderGuidePageOptions.
 * @param deps - The injected browser and overlay-poll dependencies; defaults to defaultPrecachingDeps.
 * @returns The discovered channels (possibly empty).
 */
export async function withProviderGuidePage(provider: ProviderModule, options: WithProviderGuidePageOptions = {},
  deps: PrecachingDeps = defaultPrecachingDeps): Promise<DiscoveredChannel[]> {

  const { afterWalk, signal } = options;

  return withBackgroundPage({

    holder: provider.signIn.id,
    overlay: "discovery",
    signal,
    url: provider.guideUrl,

    // A provider that handles its own navigation loads its guide inside its walk. Every other guide loads the way that provider's tune loads it, at the load
    // event through the shared document load, and its walk then waits for its own first row and for what it reads, so a guide whose network never goes quiet fails
    // no read its tune would play.
    waitUntil: provider.handlesOwnNavigation ? null : "load",
    work: async ({ page, profile, stopOverlay }): Promise<DiscoveredChannel[]> => {

      let walk = await walkWithDeadline(provider, page, deps.clock);

      // The walk is complete. Stop the overlay poll so the page is quiet by construction before anything classifies it.
      stopOverlay();

      /* A walk short of the whole lineup gets one more attempt, because the failure it most often represents is transient: a rail or grid whose lazy content never
       * finished populating inside the walk's budget, on a page that is otherwise fine. An empty read answers complete false, so one condition covers both. The gates
       * are the ones that make a second walk meaningful at all - a closed or cancelled session has nothing to retry against, and a shutdown must not open new work -
       * and the retry's own classification decides whether a reload could help. A walk the login watch stopped carries its classification and is never retried: its
       * emptiness is explained, and Puppeteer reads the page the watch is closing as open until the close's round trip completes, so the closed-page gate alone could
       * retry it. A provider that defers a short read's retry leaves a read that found channels to the deferred re-attempt, and a login session on screen keeps any read
       * from loading the guide again in the tab strip the user is logging in through.
       */
      const deferred = (provider.deferShortReadRetry === true) && (walk.channels.length > 0);

      if(!walk.complete && !walk.classification && !deferred && !page.isClosed() && !signal?.aborted && !deps.isGracefulShutdown() && !isLoginModeActive()) {

        walk = await retryIncompleteWalk({ deps, first: walk, page, profile, provider, signal });
      }

      // The hook runs once, on whichever walk stands - and receives a classification only when the page it is handed is the one that classification describes:
      // the login page the watch stopped a walk on, or the first walk's page when no second walk ran (the page classified as blocked, or the reload before the
      // retry failed).
      await afterWalk?.(page, walk);

      return walk.channels;
    }
  }, deps);
}

/**
 * Options for precacheService().
 */
interface PrecacheServiceOptions {

  // Stops the walk. When it fires, the page closes and precacheService rejects with DiscoveryWalkStoppedError: a walk it stops before the walk's afterWalk runs
  // logs and records nothing, and one it stops after has already logged and recorded its read.
  readonly signal?: AbortSignal;
}

/**
 * What a guide read settles as: the walk's own discovered channels, possibly none, whether they are the whole lineup, and the login verdict the recorder gave the walk.
 */
export interface GuideRead {

  // The walk's own discovered channels, never the held lineup.
  readonly channels: DiscoveredChannel[];

  // Whether the walk that stood read the whole lineup, which is false for a read that found nothing.
  readonly complete: boolean;

  // The login verdict the recorder gave the walk.
  readonly verdict: LoginVerdict;
}

/**
 * Precaches a single service: walks its guide through the shared guarded page session, logging the timing and recording the discovery outcome once the walk
 * completes. The per-service primitive behind the precache cycle, the deferred re-attempt and the requested reads, the login checks among them. The provider's
 * discovery reads its guide on every call and replaces the lineup its cache holds only when the read succeeds, so the held lineup serves tunes while the walk
 * runs and stays when the walk fails or finds nothing. A walk its signal stopped rejects with DiscoveryWalkStoppedError whatever it returned, so a caller reads
 * a stopped walk as neither a success nor a failure: one stopped before its afterWalk runs logs and records nothing, and one the stop overtook after its
 * afterWalk ran has already logged and recorded its read. Every other error propagates, and no in-use check happens here - each caller owns which services it
 * reads and its own per-service error containment.
 *
 * The walk is the background read joinBackgroundRead answers for its whole run, recorded with its own settlement, so a channel browser request that joins it -
 * a refresh, or a read with nothing cached - meets exactly what this function's caller meets, the walk's channels and its verdict or a stopped walk's
 * DiscoveryWalkStoppedError among them, and this function awaits that settlement on every path. Recording the read gives the provider's notice, so a request
 * waiting for another page of the provider to close joins the read rather than opening beside it. Nothing awaits before the walk starts, so the walk's hold on
 * its provider, its record and the browser acquisition, its first await, all run inside the caller's turn, which the browser check a cycle, a deferred
 * re-attempt and a requested read each make just before this call relies on.
 * @param provider - The provider to precache.
 * @param options - The optional stop signal. See PrecacheServiceOptions.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 * @returns The walk's own discovered channels (possibly empty), never the held lineup, whether they are the whole lineup, so a caller counts a walk short of it as
 *   a failed read, and the login verdict the recorder gave the walk, which a login check answers with.
 * @throws DiscoveryWalkStoppedError when the signal stopped the walk, and whatever the walk rejected with otherwise.
 */
export async function precacheService(provider: ProviderModule, options: PrecacheServiceOptions = {},
  deps: PrecachingDeps = defaultPrecachingDeps): Promise<GuideRead> {

  const read = { id: provider.signIn.id, promise: readServiceGuide(provider, options, deps) };

  backgroundRead = read;
  noticeBackgroundPage(read.id);

  try {

    return await read.promise;
  } finally {

    // A read begun after this one is never this one's to clear.
    if(backgroundRead === read) {

      backgroundRead = null;
    }
  }
}

/**
 * Answers the background read of a provider's guide in progress, any walk precacheService is running, so a channel browser request that would walk the
 * provider's guide - a refresh, or a read with nothing cached - answers that read rather than walking the guide a second time beside it. The record gives the
 * provider's notice when it is set, so a request waiting for another page of the provider to close comes here again. The promise is the record's own, the read's
 * settlement: its channels, possibly none, and the verdict the recorder gave them; the DiscoveryWalkStoppedError of a walk a stream or the shutdown stopped, which
 * answers a joiner no channels even when the stop overtook a read the walk had already recorded; or the walk's own rejection. precacheService awaits that same
 * promise on every path, so a join creates nothing a read no request joins could leave unhandled, and asking costs nothing.
 * @param id - The id of the provider's sign-in record.
 * @returns The read's channels and its verdict as the read settles, or null when no background read of the provider is in progress.
 */
export function joinBackgroundRead(id: string): Nullable<Promise<GuideRead>> {

  return (backgroundRead?.id === id) ? backgroundRead.promise : null;
}

/**
 * Walks a service's guide for precacheService, which records the walk while it runs: logs the timing and records the discovery outcome once a walk nobody stopped
 * completes, and settles a stopped walk as DiscoveryWalkStoppedError whatever it returned.
 * @param provider - The provider to precache.
 * @param options - The optional stop signal. See PrecacheServiceOptions.
 * @param deps - The injected dependencies.
 * @returns The walk's own discovered channels (possibly empty), whether they are the whole lineup, and the verdict the recorder gave them.
 * @throws DiscoveryWalkStoppedError when the signal stopped the walk, and whatever the walk rejected with otherwise.
 */
async function readServiceGuide(provider: ProviderModule, { signal }: PrecacheServiceOptions, deps: PrecachingDeps): Promise<GuideRead> {

  const serviceElapsed = startTimer(deps.clock);

  // Whether the walk read the whole lineup and the recorder's verdict on it. A walk that returns with its signal unstopped ran its afterWalk unstopped, so both stand
  // by then.
  let complete = false;
  let verdict: LoginVerdict = "unconfirmed";

  try {

    const channels = await withProviderGuidePage(provider, {

      afterWalk: async (page, walk): Promise<void> => {

        // A stop can close the page mid-load and hand an empty result here, so a stopped walk's timing and outcome are left out rather than read as an empty guide.
        if(signal?.aborted) {

          return;
        }

        LOG.info("Precached %s: %d channels (%ss).", provider.label, walk.channels.length, (serviceElapsed() / 1000).toFixed(1).replace(/\.0$/, ""));

        complete = walk.complete;

        // Record the outcome - an empty result classifies the page it walked, unless the session already classified it (the login watch stopped the walk, the
        // page classified as blocked, or the reload before the retry failed), in which case that classification travels here rather than being re-derived.
        verdict = await recordDiscoveryOutcome(provider, walk, page, deps);
      },
      signal
    }, deps);

    if(!signal?.aborted) {

      return { channels, complete, verdict };
    }
  } catch(error) {

    if(!signal?.aborted) {

      throw error;
    }
  }

  /* Every path that reaches here is a walk its signal stopped: one that failed because the stop closed its page, one that returned after the stop, partial or
   * empty, as a provider whose poll ends on a closed page does, or one whose read was recorded before the stop overtook its page's close. Whichever way it ended,
   * a caller counts it as neither a success nor a failure, so it settles as DiscoveryWalkStoppedError, and a completed read the stop overtook costs one more read
   * once the stream ends.
   */
  throw new DiscoveryWalkStoppedError(provider.label);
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

  return armRetrySlot(new Map([[ provider.signIn.id, { check, order: ++readOrder } ]]), deps);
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

/* Test-only export barrel. The waiters for a provider's notice and the controllers of the site readings are module state no production reader needs, and no
 * public surface shows whether a waiter left its set or a reading dropped its controller, since one left behind changes no answer. The suite reads each through
 * this named export. Production code must not import from this barrel; its shape is not stable and its presence in the module carries no API guarantee.
 */
export const __internalForTests = {

  hasBackgroundPageWaiters: (id: string): boolean => backgroundPageWaiters.has(id),
  hasSiteReading: (key: string): boolean => siteReadings.has(key)
};
