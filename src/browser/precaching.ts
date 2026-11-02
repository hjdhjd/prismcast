/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * precaching.ts: Service channel lineup precaching for PrismCast.
 */
import type { DiscoveredChannel, Nullable, ProviderModule, ResolvedSiteProfile } from "../types/index.ts";
import { LOG, assertNever, boundedWait, extractDomain, formatError, isNavigationTimeoutError, runOutsideStreamContext, startTimer,
  timeoutSignal } from "../utils/index.ts";
import type { Page, PuppeteerLifeCycleEvent } from "puppeteer-core";
import { createDiscoveryPage, emulateLayoutSurface, getCaptureImpairment, getCurrentBrowser, isBrowserConnected, isGracefulShutdown, registerManagedPage,
  syncWindowVisibility, unregisterManagedPage } from "./index.ts";
import { getDomainAuthState, markDomainAuth, markDomainAuthRequired } from "../config/health.ts";
import { getPersistedLineup, persistProviderLineup } from "../config/providerLineups.ts";
import { getProviderBySlug, getProviderSlugs, getProvidersForDomain, getStrategyPreparer, isProviderInUse } from "./channelSelection.ts";
import { getStreamCount, onStreamRegistered } from "../streaming/registry.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import type { BlockedPageClassification } from "./blockedPage.ts";
import { CONFIG } from "../config/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { PersistedLineupChannel } from "../config/providerLineups.ts";
import type { ServiceFilterChange } from "../config/services.ts";
import { classifyBlockedPage } from "./blockedPage.ts";
import { getProfileForUrl } from "../config/profiles.ts";
import { isLoginModeActive } from "./login.ts";
import { startOverlayHandling } from "./consent.ts";

/* Precaching reads the channel guides of the services in use ahead of any tune, so that even the first tune benefits from cached lineup data. Each service is
 * read sequentially - a read opens a tab in the shared browser window and navigates to a heavy SPA, so running all services concurrently would stress CPU and GPU
 * on resource-constrained systems - and one single-flight guard covers every read the scheduler runs, so it never runs more than one at a time. A background
 * pass runs after a settle delay, never on a request's path, and only while the browser is free: no stream is registered, pending or established, and the
 * browser carries no capture impairment.
 *
 * A read the user asks for - a service a change to the service filter adds, in Service Setup or from the Channels tab - is the exception to that quiet-time
 * rule. It is queued and runs as soon as no other read holds the guard, whatever is streaming, and no stream stops it. A login session on screen holds the
 * queue, and so does a browser that is gone or impaired; the next background read's release, the end of the login, the first cycle's fire after a launch or a
 * periodic tick, or an impairment cleared in place runs it then. A background pass yields to a requested read waiting at its next turn and resumes once the
 * requested reads are done, and a service unpicked before its turn leaves the queue unread.
 *
 * A channel browser request that would walk a service's guide - a refresh, or a read with nothing cached - answers the scheduler's read of that service already
 * in progress, through joinBackgroundRead, rather than walking the guide a second time beside it, and while another page of the service is open or opening it
 * waits for that page to close through awaitProviderPageNotice, bounded by heldPageWaitMs, so the channel browser never opens a second page of a service.
 *
 * A pass reads the providers isProviderInUse admits, in the provider registry's order, read when the pass fires and again at each service's turn. Every browser
 * launch requests a pass over all of them, because the launched browser starts with every provider cache empty, and restarts a periodic tick that requests the
 * same pass again for as long as the process runs, so a long-running browser's lineups follow its providers' changes. A pass that finds the browser busy waits,
 * re-checking it at an interval, and a stream that registers while a pass walks stops the walk in flight and hands every service the pass had not finished to a
 * pass that waits for quiet. A walk never empties a cache before it reads: each provider's discovery reads its guide on every call and replaces the lineup it
 * holds only when that read succeeds, so a walk that fails or finds nothing leaves the held lineup serving tunes. Precaching never launches the browser: a pass
 * that finds no browser running stops, and the next launch requests its own, and a requested read is queued only while a browser is connected. Each service has
 * its own try/catch - one failure does not stop the rest.
 *
 * A read that fails on any path - a cycle's, a requested read's, a post-login revalidation's, or an on-demand discovery's - earns the service one deferred
 * re-attempt, and a later successful read of the service, by any path, cancels it. One counter orders every failure, every request and every successful read,
 * which is how the re-attempt tells a failure a later read settled from one still owed, and how a requested read tells a request a later read answered.
 *
 * This module also owns the discovery-outcome policy (recordDiscoveryOutcome): the single source of truth for how a completed discovery walk translates into domain
 * auth state and a persisted channel lineup, shared by the precache cycle here and the /services/:slug/channels endpoint. The routes layer never calls a health
 * mutator or the lineup store directly - it calls the recorder, which does. The page session itself is owned by withProviderPage: the one guarded-page primitive
 * every background page of a provider is opened through, which also records the providers it holds pages for. The guide walks of the precache cycle and of that
 * endpoint run on it through withProviderGuidePage, the one place the empty-walk retry policy lives, so no provider carries a retry of its own.
 *
 * Every timer and deadline this module arms - the settle delay before a cycle, the busy re-check, the periodic tick, the deferred re-attempt, and each walk's
 * ceiling - runs on the clock its dependencies carry, so one injected clock drives the whole schedule.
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
 * launch, the first tunes, the DVR's own channel scan - which is the likeliest reason a provider's lazy content never appeared inside its walk. Every failed read,
 * on any path, earns exactly one such pass, and a successful read of the service before it fires cancels it: failed again on a quiet system, the service has a
 * standing problem another walk will not solve, so a failed re-attempt arms nothing rather than waking the browser for it indefinitely. A read that found nothing
 * on a service it left flagged as needing login earns no pass either, because that is the login wall, which no walk gets past until the user logs in. A service
 * a pass stood aside from - a login session on screen, or another page of its site open - is the separate case: its read never ran, so the pass re-arms itself
 * for it rather than spending its one attempt on a window the user is working in.
 */
const PRECACHE_RETRY_DELAY = 300000;

/* The fraction of the saved lineup a walk has to reach before the store is allowed to replace that lineup with it. A non-empty walk returning fewer channels
 * than this fraction of what is already on file is treated as an incomplete read of the guide: a slice is replaced wholesale, so one screenful read off a
 * virtualized guide - twelve rows where the guide carries a hundred and twenty-nine - would otherwise become the whole saved lineup. A quarter sits well below
 * any plausible change a provider makes to its own channel list and well above what that truncation produces, so a count alone tells the two apart without a
 * provider-declared completeness signal.
 *
 * Below the threshold the walk is never accepted automatically, and the reason is what a count can and cannot say: it cannot tell a truncated read from a
 * provider that genuinely shrank, and a second walk agreeing with the first settles nothing either, because a one-screenful truncation reads the same twelve
 * rows every time. So a provider that really did cut its lineup by more than this keeps its extra channel rows until a walk lands at or above the threshold, an
 * on-demand discovery from the channel table refreshes it, or the saved file is corrected by hand. The warn line the guard emits carries both counts and names
 * that outcome.
 */
const SUSPECT_WALK_RATIO = 0.25;

/* The ceiling on a single discovery walk, in milliseconds. Measured walks finish in a few seconds to about seventeen, and an empty walk's reload-and-retry gets a
 * budget of its own, so a minute is far past anything a healthy walk needs: a walk still running at that point is wedged on a page that is not going to answer.
 * The ceiling is a failure to report rather than a delay anyone pays, and it sits deliberately low because the alternative is worse - the stale-page sweep is a
 * safety net for pages nothing owns, not this walk's timer, so a walk without a ceiling of its own has none at all. Failing fast hands the service to the
 * deferred re-attempt, which tries again on a settled system.
 */
const DISCOVERY_WALK_TIMEOUT = 60000;

/**
 * A discovery walk stopped at its budget. The precache cycle and the deferred re-attempt each report a wedged walk in a line of its own, apart from every other
 * discovery failure, so the lapse carries its own type rather than making either of them read a message.
 */
export class DiscoveryWalkTimeoutError extends Error {

  constructor(label: string, timeoutMs: number) {

    super("The channel discovery walk for " + label + " did not finish within " + String(timeoutMs / 1000) + " seconds.");

    this.name = "DiscoveryWalkTimeoutError";
  }
}

/**
 * A precache walk its stop signal ended, a stream starting or the shutdown's stop. A stopped walk is neither a success nor a failure - it records nothing and
 * owes nothing - so it carries its own type rather than reading as whatever the closed page happened to throw.
 */
export class DiscoveryWalkStoppedError extends Error {

  constructor(label: string) {

    super("The channel discovery walk for " + label + " was stopped.");

    this.name = "DiscoveryWalkStoppedError";
  }
}

/* What a precache request asks a cycle to walk: every enabled service, or the enabled services among a set of slugs. A launch and the periodic tick ask for
 * every service, because a launched browser starts with every provider cache empty and a running one's lineups age, and a paused cycle hands on the services it
 * had not finished as a set of slugs, so the pass that follows reads only those. A cycle walks only the enabled services its scope admits.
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

// The single-flight guard, held only while a read runs: a cycle's loop, a deferred re-attempt's loop, a post-login revalidation, or a run of the requested reads.
// It covers every kind of read, so the scheduler never runs more than one at a time. A cycle waiting out its settle delay or a busy browser holds nothing, so
// a revalidation or a requested read is never held back by one. Every holder releases it through releasePrecacheGuard, and the shutdown's stop clears it directly.
let precacheInProgress = false;

/* The scope waiting for the guard's release, merged across every write, or null when none waits: the scope of each cycle that fired while a read held the guard,
 * and the services a paused cycle had not finished, which it writes before its own release. The read holding the guard cannot take another scope on, so a fire
 * records its scope rather than dropping it - a launch's means every provider cache was just cleared. Whoever releases the guard hands it on;
 * releasePrecacheGuard is where that happens, and it is the only place. A background read's release that runs the requested reads first leaves the scope
 * waiting, and the run's own release hands it on.
 */
let requestedScope: Nullable<PrecacheScope> = null;

/* The reads the user asked for and that have not yet run, each provider slug with the order of its request from the read counter, in the order they were asked
 * for. A service a filter change adds, in Service Setup or from the Channels tab, is queued here, and the run takes each slug off as its turn comes. A run
 * skips a slug whose last successful read is ordered after its request, because that read already answered it. The queue lives beside the slots rather than in
 * one, because a requested read waits for no timer: it runs as soon as no other read holds the guard.
 */
const requestedReads = new Map<string, number>();

// The controller of the walk in flight, held from the walk's start to its end, so the shutdown's stop reaches the one walk running.
let walkController: Nullable<AbortController> = null;

// The background read in progress - the provider precacheService is walking and the promise that walk settles as - or null when none runs, so a channel browser
// request that would walk that provider's guide, a refresh or a read with nothing cached, answers this read rather than opening a second page of the same guide
// beside it. Recording a read gives the provider's notice, so a request waiting for another page of the provider to close joins the read instead.
let backgroundRead: Nullable<{ readonly promise: Promise<DiscoveredChannel[]>; readonly slug: string }> = null;

/* The order each read's outcome took, from one counter: a failure takes the next order when it arms the deferred re-attempt, a request takes the next one when
 * it is queued, and a successful read takes the next one once its result stands. A re-attempt compares a service's failure order with the order of the service's
 * last successful read, so a failure a later read settled is skipped and one still owed is read, and a requested run compares a request's order the same way,
 * whichever path - a cycle, a re-attempt, a revalidation, a requested read or an on-demand discovery - made each read.
 */
let readOrder = 0;

// The order of each provider's last successful read, by slug. A provider with none is absent.
const lastSuccessOrder = new Map<string, number>();

/* The scheduler's pending work, one value with a slot for each kind: the cycle armed and not yet fired, with the scope it will walk; the periodic tick that
 * requests the next full pass; and the deferred re-attempt, with the services it still owes a read and the order each one's failure took. The slots are
 * independent because each can be pending beside the others - a cycle waiting out a busy browser beside a re-attempt on its own delay, and the tick beside them
 * - and updateSchedule, the one writer, ties every timer to the state that holds it.
 *
 * How each lifecycle event moves the slots:
 *
 * - A launch, made once its browser is ready, requests every service. It arms the cycle slot, or merges into a pending cycle and re-arms it for a full settle
 *   delay, and clears the re-attempt slot, because that cycle reads everything the re-attempt owes. It also re-arms the periodic slot, so the tick runs from the
 *   latest launch. The cycle's fire, a settle delay later and so after the supervisor has published the launched browser, resumes the requested reads a login
 *   session, a lost or impaired browser, or a crash during a login left queued. A launch during a shutdown does none of these.
 * - The periodic tick fires outside any stream context and makes the launch's request again through the same function, which re-arms the tick, and its
 *   cycle's fire resumes the requested reads as the launch's does.
 * - A requested read - a service a filter change adds, in Service Setup or from the Channels tab - is queued in requestedReads rather than a slot, while a
 *   browser is connected, and its run starts at once when no read holds the guard and no login session is on screen, outside a shutdown. The run holds the
 *   guard, walks the queue in order whatever is streaming, and ends with the rest queued when it finds no browser, an impaired browser or a login session; at
 *   a shutdown it clears the queue. A read it fails, or a service whose site has another page open, arms the re-attempt slot as a cycle's does. Its release
 *   hands requestedScope on and never runs the queue, so a run that cannot walk ends rather than starting itself again.
 * - A background read's release - a cycle's, a re-attempt's or a revalidation's - runs a queue that holds a service, outside a shutdown and with no login
 *   session on screen, ahead of its hand-off, and requestedScope waits for the run's release. A cycle or a re-attempt with a requested read waiting yields at its
 *   next turn after the login stand-aside, pausing as a stream pauses it, so the queue runs at its release; during a login session its turns stand aside for the
 *   session instead, because the queue could not run at the release.
 * - A cycle that fires reads its gates in a fixed order: a shutdown ends it; a run of the requested reads starts when one can, taking the guard; a read
 *   holding the guard, that run among them, takes its scope into requestedScope for that read's release to hand on; no browser ends it; a registered stream or
 *   an impaired browser re-arms its slot with the same scope after the busy re-check, clearing no re-attempt; and a scope that admits no enabled service ends
 *   it. The cycle takes the guard itself only once it walks, so a cycle waiting for quiet holds nothing back.
 * - A stream registering while a cycle or a re-attempt walks stops the walk in flight through the walk's own controller, and the stopped walk records and owes
 *   nothing. A paused cycle hands the services it had not finished, the stopped one included, to requestedScope before its release, so the cycle that follows
 *   waits for quiet in the cycle slot; a paused re-attempt re-arms what it still owes with their failure orders.
 * - A failed read on any path arms the re-attempt slot through armDeferredRetry at once, merging into a pending pass and re-arming it for a full delay. A
 *   re-attempt that fires while a read holds the guard or a cycle is pending, or that finds the browser busy, re-arms on its own delay.
 * - A shutdown runs stopPrecaching, which stops a walk in flight, clears every slot through updateSchedule, disposing their timers, drops requestedScope and
 *   the requested reads, and frees the guard without honoring it. Every request and arm returns during a shutdown, so nothing arms a slot again, and a pass whose
 *   walk the stop ended ends there without a line. A release in the window between the shutdown's start and its stop runs no requested read.
 * - A browser disconnect changes no slot. A cycle that fires without a browser stops at its entry check, and one whose browser goes during its loop breaks at the
 *   next service's check, the services it had not reached waiting for the next launch. A re-attempt that fires without a browser stops and re-arms nothing, its
 *   services waiting for that same launch, and a requested run ends with the rest queued for the first cycle's fire after that launch to resume. An
 *   impairment the supervisor clears in place, which no launch follows, resumes the requested reads at the clear.
 * - A login session sends each service a cycle stands aside from to armDeferredRetry at once, a re-attempt that meets a session re-arms what remains, and the
 *   requested reads wait in their queue. A post-login revalidation holds the guard while it reads, so a cycle that fires during it is recorded in requestedScope
 *   and a re-attempt that fires during it re-arms itself on its own delay; the revalidation's release runs the requested reads, then hands the recorded scope on.
 *   The end of a login starts its revalidation before it resumes the queue, so when no read holds the guard as the login ends, the read that confirms the
 *   login takes the guard first and is never deferred behind the queue.
 * - A process restart discards module state, the requested reads among it, and the next launch requests every service and arms the tick again.
 */
interface PrecacheSchedule {

  readonly cycle: Nullable<{ readonly scope: PrecacheScope; readonly timer: Disposable }>;
  readonly periodic: Nullable<{ readonly timer: Disposable }>;
  readonly retry: Nullable<{ readonly owed: ReadonlyMap<string, number>; readonly timer: Disposable }>;
}

// The scheduler's pending work. updateSchedule is its only writer.
let schedule: PrecacheSchedule = { cycle: null, periodic: null, retry: null };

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

  // The timers a schedule value holds, one per slot, so the current value's timers are compared against the next value's by identity.
  const timersOf = (value: PrecacheSchedule): (Disposable | undefined)[] => [ value.cycle?.timer, value.periodic?.timer, value.retry?.timer ];
  const kept = new Set(timersOf(next));

  for(const timer of timersOf(schedule)) {

    if(timer && !kept.has(timer)) {

      timer[Symbol.dispose]();
    }
  }

  schedule = next;
}

// Which kind of read holds the single-flight guard: a background read - a cycle, a deferred re-attempt or a post-login revalidation - or a run of the requested
// reads.
type GuardHolder = "background" | "requested";

/**
 * Releases the single-flight guard, runs the requested reads waiting for it when a background read is the one releasing, and otherwise hands on any scope that
 * waited for the guard, as a fresh request.
 *
 * The guard is freed and the waiting scope cleared before the hand-off, so the module reads settled when the request lands, and the cycle the request arms reads
 * the guard only when it fires: free, the cycle walks, and held by a read begun meanwhile, the cycle waits for that read's release in turn. Every path that takes
 * the guard - the cycle, the deferred re-attempt, the post-login revalidation, and a run of the requested reads - releases it here, so the hand-off has one home
 * rather than a copy at each site. The scope goes to the request function rather than to startPrecaching, because a hand-off is not a launch: it re-arms no
 * periodic tick, and the cycle it arms reads the enabled set when it fires.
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
 * the capture impairment - the discovery-page creator and the page bookkeeping around it, the shutdown gate, the window-visibility sync, the provider lookups and
 * the registry's slugs in order, the discovery-phase overlay-poll launcher, and the durable-lineup read and write the discovery-outcome policy performs.
 * It is injected as a default parameter threaded through the module's functions so a test can substitute stubs at the same PrecachingDeps boundary - no loader
 * mock - while production uses the real defaultPrecachingDeps built from the functions this module already imports. startOverlayHandling belongs here for the same
 * reason the browser accessors do: run for real it drives a poll against the page, so a test injects a recording stub to observe the discovery poll's phase and
 * abort timing without a live poll. The lineup store's members belong here for the same reason again: run for real they touch a file, so a test observes the
 * write - and injects a failing one - and states the saved lineup the plausibility guard reads against, both at this boundary.
 * The interface carries the library's Clock itself as one of its members, so the scheduler's time source arrives at the same boundary as its collaborators.
 */
export interface PrecachingDeps {

  // The clock the settle delay before a cycle, the busy re-check, the periodic tick, the deferred re-attempt, each walk's deadline, and the discovery-phase
  // overlay polls all run on. Production wires the system clock; a test wires a virtual clock and drives the whole schedule from one advance.
  readonly clock: Clock;

  readonly createDiscoveryPage: typeof createDiscoveryPage;
  readonly emulateLayoutSurface: typeof emulateLayoutSurface;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly getCurrentBrowser: typeof getCurrentBrowser;
  readonly getPersistedLineup: typeof getPersistedLineup;
  readonly getProviderBySlug: typeof getProviderBySlug;
  readonly getProviderSlugs: typeof getProviderSlugs;
  readonly getProvidersForDomain: typeof getProvidersForDomain;
  readonly getStreamCount: typeof getStreamCount;
  readonly isBrowserConnected: typeof isBrowserConnected;
  readonly isGracefulShutdown: typeof isGracefulShutdown;
  readonly onStreamRegistered: typeof onStreamRegistered;
  readonly persistProviderLineup: typeof persistProviderLineup;
  readonly registerManagedPage: typeof registerManagedPage;
  readonly startOverlayHandling: typeof startOverlayHandling;
  readonly syncWindowVisibility: typeof syncWindowVisibility;
  readonly unregisterManagedPage: typeof unregisterManagedPage;
}

export const defaultPrecachingDeps: PrecachingDeps = {

  clock: systemClock,
  createDiscoveryPage,
  emulateLayoutSurface,
  getCaptureImpairment,
  getCurrentBrowser,
  getPersistedLineup,
  getProviderBySlug,
  getProviderSlugs,
  getProvidersForDomain,
  getStreamCount,
  isBrowserConnected,
  isGracefulShutdown,
  onStreamRegistered,
  persistProviderLineup,
  registerManagedPage,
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
 * merge, the time a new browser needs, and every full request clears the re-attempt slot, because the cycle it arms reads every service the re-attempt owes and
 * a second pass over the same guides would contend with it for one browser. A slug scope - the services a paused cycle hands on - merged into a pending cycle
 * keeps that cycle's timer, so a hand-off never postpones a cycle already on its way.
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

  if(scope.kind === "all") {

    updateSchedule({ retry: null });
  }
}

/**
 * Requests a precache cycle over every enabled service and restarts the periodic tick from now. This is the browser launch's request, made once its browser is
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
 * cycle, the periodic tick and the deferred re-attempt alike - drops the waiting scope and the requested reads, and clears the in-progress guard. Called during
 * graceful shutdown, so nothing scheduled can fire after the browser has been closed and no walk drives a page teardown is closing. Safe to call when nothing is
 * pending.
 *
 * The slots are cleared through updateSchedule, which disposes their timers. The guard is cleared directly rather than through releasePrecacheGuard, and the
 * waiting scope and the queue with it: a shutdown must not hand on a pending request or run a requested read, which is exactly what releasing through the
 * hand-off would do. The pass whose walk the stop ended reads the shutdown and ends without a line, and its own release finds nothing to hand on.
 */
export function stopPrecaching(): void {

  walkController?.abort();
  walkController = null;

  updateSchedule({ cycle: null, periodic: null, retry: null });

  requestedScope = null;
  requestedReads.clear();
  precacheInProgress = false;
}

/**
 * Reports whether a login session on screen holds the requested reads, and logs the hold when one does. A walk opens its tab in the shared window, which during
 * a login session is the window the user is logging in through, so the queue waits for the login's end. A run's start and each of its turns read the hold here.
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
 * screen. This is the one place a run starts, shared by a request, a background read's release, a cycle's fire and the resume. The run takes the guard in this
 * call's own synchronous turn, so a request arriving just after finds the guard held and queues behind the run rather than starting another, and the run
 * executes outside any stream context, because a service picked during a tune is the process's work rather than that stream's.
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
 * filter change adds earns, picked in Service Setup or turned on from the Channels tab, so its lineup is in hand before its first tune. Returns at once during a
 * graceful shutdown, and queues nothing while no browser is connected, since the next launch reads every enabled service. A slug that names no provider has no
 * guide to read and is left out, and a slug already queued keeps its place, taking the order of the latest request. The run starts at once when no read holds
 * the guard and no login session is on screen; behind a background read in progress it waits for that read's release, behind a requested run it is read inside
 * that run, and during a login session it waits for the login's end.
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

    requestedReads.set(slug, ++readOrder);

    if(precacheInProgress) {

      LOG.debug("precache", "Queued a requested guide read for %s behind the read in progress.", provider.label);
    }
  }

  startRequestedRun(deps);
}

/**
 * Withdraws the requested reads of the given services, so a service unpicked before its turn is not read. A service whose walk has already begun finishes that
 * walk, and the outcome recorder treats it as any other read.
 * @param slugs - The service tags whose requested reads to withdraw.
 */
export function withdrawServiceReads(slugs: ReadonlySet<string>): void {

  for(const slug of slugs) {

    requestedReads.delete(slug);
  }
}

/**
 * Runs the requested reads left queued when one can run: outside a shutdown, with no read holding the guard and no login session on screen. The end of a login
 * calls it once its revalidation has started, and the clear of an impairment in place calls it through the browser adapter's restored observer, since no launch
 * follows that clear. A queue a lost browser, a relaunched impaired one or a crash during a login left behind runs at the first cycle's fire after the next
 * launch, which starts the run itself, as every periodic tick's fire does.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function resumeRequestedReads(deps: PrecachingDeps = defaultPrecachingDeps): void {

  startRequestedRun(deps);
}

/**
 * Applies a change to the running service filter to the requested reads: each service the user picked is requested, and each one the user unpicked is withdrawn.
 * The service filter's observer, which app.ts composes, calls it with the change the filter reports. That change is the difference of the running filter's list
 * rather than of the enabled set, so a pick out of the no-filter state requests the picked service and no other, and clearing every pick withdraws what the
 * picks queued and requests nothing, the services the no-filter set then admits waiting for the next pass.
 * @param change - The services the filter gained and lost.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function applyServiceFilterPicks(change: ServiceFilterChange, deps: PrecachingDeps = defaultPrecachingDeps): void {

  withdrawServiceReads(change.removed);

  if(change.added.size > 0) {

    requestServiceReads(change.added, deps);
  }
}

/**
 * Records the consequences of a completed channel discovery: the domain auth state it proves, and the durable lineup it produced. This is the single source of
 * truth for discovery-outcome policy, consumed by both the precache cycle (via precacheService) and the /services/:slug/channels endpoint - the routes layer never
 * calls a health mutator or the lineup store directly. The two halves are bundled deliberately: a completed walk is one event, and what it proves about the domain
 * and what it found on the guide are that event's transient and durable records.
 *
 * An empty result classifies the still-open page: a confirmed authentication wall marks the provider's domain needs-sign-in; a consent overlay and the unknown
 * classification change no state (an unexplained empty walk is not evidence of anything). A non-empty result that the provider's validatePrecache accepts (or that
 * needs no validation) marks the domain verified and persists the lineup, unless it holds too small a fraction of the lineup already on file to be a complete read
 * of the guide, in which case the mark still lands and the saved lineup stands; a non-empty result the validator rejects came back without proof of paid access,
 * so it leaves the domain's login state as it stands and persists nothing - a flag clears only on a confirmed login or the user's dismissal, and a rejected walk
 * is not a lineup the store can safely replace a slice with.
 * @param provider - The provider whose discovery completed.
 * @param channels - The discovered channels (possibly empty).
 * @param page - The still-open discovery page, inspected only when the result is empty.
 * @param deps - The injected dependencies; the saved-lineup read and the lineup write both run through this port.
 * @param classification - A classification the caller already performed against the page state it wants recorded. When omitted, the still-open page is classified
 *   here, which is what every caller that has not already looked does.
 * @returns A promise that resolves once any classification and state recording completes.
 */
export async function recordDiscoveryOutcome(provider: ProviderModule, channels: DiscoveredChannel[], page: Page, deps: PrecachingDeps,
  classification?: BlockedPageClassification): Promise<void> {

  const domain = extractDomain(provider.guideUrl);

  if(channels.length === 0) {

    const outcome = classification ?? await classifyBlockedPage(page, { indicators: provider.authWallIndicators, requestedUrl: provider.guideUrl });

    switch(outcome.kind) {

      case "authWall": {

        markDomainAuthRequired(domain);
        LOG.warn("%s returned no channels because the provider is presenting an authentication wall (%s). Sign in from the channel table's login icon.",
          provider.label, outcome.evidence);

        break;
      }

      case "consentOverlay": {

        LOG.warn("%s returned no channels while a consent overlay was present on the page. Open the channel in PrismCast's Chrome from the channel table's " +
          "login icon to dismiss it.", provider.label);

        break;
      }

      case "unknown": {

        LOG.debug("precache", "%s returned no channels and the page did not classify as an auth wall or consent overlay; leaving domain auth unchanged.",
          provider.label);

        break;
      }
    }

    return;
  }

  /* A successful discovery with results proves the service is accessible and authenticated. Mark it so the UI shows the green indicator immediately rather than
   * waiting for the first manual tune. When a provider module defines validatePrecache, defer to it - some services (e.g., Sling) return guide data even without
   * authentication, so a non-empty result alone does not prove paid access.
   *
   * A walk the validator rejects skips this block: its channels came back without proof of paid access, so the domain's login state stands as it is, a flag
   * clearing only on a confirmed login or the user's dismissal, and the walk persists nothing.
   */
  if(!provider.validatePrecache || provider.validatePrecache(channels)) {

    markDomainAuth(domain);

    /* A walk far smaller than the lineup already on file reads as an incomplete pass over the guide rather than as a statement that the provider cut its channel
     * list, so the durable write is withheld and what is on file stands. The order here is the contract: the domain is marked above regardless, because channels
     * came back and that proves access whatever the count says, and the live cache stands as the walk's own commit left it, so the session still tunes from what
     * the walk did reach. Only the write to the store is given up.
     */
    const saved = deps.getPersistedLineup(provider.slug);

    if((saved !== null) && (channels.length < (saved.length * SUSPECT_WALK_RATIO))) {

      LOG.warn("%s returned %d channels where its saved lineup holds %d, so the walk is treated as incomplete and the saved lineup is kept.", provider.label,
        channels.length, saved.length);

      return;
    }

    /* Persist what the walk found so the lineup outlives this browser session. The provider states its own durable shape through exportDurableLineup - which
     * fields survive a session is provider knowledge, not the recorder's - and a provider with nothing durable to add contributes the channel identities the walk
     * returned.
     *
     * Every condition a write has to pass exists because of the store's replace semantics: a slice is replaced wholesale, so anything short of a trustworthy full
     * statement of the lineup could shrink a fuller slice written earlier, dropping channels out of the cold-listing fallback and taking their durable watch URLs
     * with them. The provider's own validator is the first, and a walk it judges untrustworthy never reaches this block at all; the plausibility guard above is
     * the second, and it withholds a walk too small to be a complete read of the guide. Verify-on-use covers staleness, not a lineup the provider has already
     * rejected or a read that plainly did not finish.
     *
     * The write is fire-and-forget by design: it never throws, and making the discovery endpoint's response wait on a file write would charge the user for a
     * durability guarantee they did not ask for.
     */
    const lineup: PersistedLineupChannel[] = provider.exportDurableLineup?.() ??
      channels.map((channel) => ({ channelSelector: channel.channelSelector, name: channel.name }));

    // The real write absorbs its own failures, so the trailing catch is about the port rather than the store: whatever a caller injects here, this call site can
    // never become a rejection source that takes down the walk it belongs to. The health-state flush guards its own fire-and-forget write the same way.
    void deps.persistProviderLineup(provider.slug, lineup).catch((error: unknown) => {

      LOG.debug("precache", "The channel lineup write for %s did not complete: %s.", provider.label, formatError(error));
    });
  }
}

/**
 * Runs a provider's discovery walk under a deadline, and cancels the walk when that deadline lapses rather than merely giving up on waiting for it.
 *
 * The cancellation is the whole point. A lapse closes the page, which throws whatever Puppeteer operation the walk is sitting on and unwinds the walk itself -
 * the same mechanism the guarded session uses for a caller's abort. A bound that only stopped the wait would leave the walk driving a page the session has moved
 * on from. The lapse is held in a local and handed to the timeout as its abort reason, so the rejection carries that exact error object; every other rejection
 * travels through untouched. Each call gets its own budget, which is what lets an empty walk's retry be bounded exactly like the first attempt.
 * @param provider - The provider whose walk to run.
 * @param page - The guide page the walk runs against, closed if the deadline lapses.
 * @param clock - The clock the deadline arms on.
 * @returns The discovered channels (possibly empty).
 * @throws DiscoveryWalkTimeoutError when the walk outlives its budget, and whatever the walk itself rejected with otherwise.
 */
async function walkWithDeadline(provider: ProviderModule, page: Page, clock: Clock): Promise<DiscoveredChannel[]> {

  const lapse = new DiscoveryWalkTimeoutError(provider.label, DISCOVERY_WALK_TIMEOUT);
  const deadline = timeoutSignal(DISCOVERY_WALK_TIMEOUT, { clock, reason: lapse });

  deadline.signal.addEventListener("abort", () => {

    void page.close().catch(() => { /* Page may already be closed. */ });
  }, { once: true });

  try {

    return await waitWithSignal(provider.discoverChannels(page), deadline.signal);
  } finally {

    deadline.cancel();
  }
}

/**
 * Options for withProviderGuidePage().
 */
interface WithProviderGuidePageOptions {

  /* Runs after the discovery walk completes, with the still-open (and now poll-quiet) page and the discovered channels. Used to record the discovery outcome while
   * the page still holds its evidence.
   *
   * The third argument carries a classification the session already performed and whose page state is the one worth recording. That happens on these paths: an
   * empty walk whose page classified as blocked, where no reload is attempted, and an empty walk whose page classified as unknown but whose reload before the retry
   * failed, where the first walk's classification still describes the page. Every other path leaves it absent, and the recorder classifies the page in front of
   * it, which is what keeps a retried walk's outcome describing the page the retry actually saw.
   */
  readonly afterWalk?: (page: Page, channels: DiscoveredChannel[], classification?: BlockedPageClassification) => Promise<void>;

  // Aborts the walk. When it fires, the page is closed, which throws any in-progress Puppeteer operation and propagates the cancellation through discoverChannels.
  readonly signal?: AbortSignal;
}

/**
 * The outcome of the empty-walk retry.
 */
interface EmptyWalkRetryResult {

  // What the second walk found, or the first walk's empty result when the retry was declined.
  channels: DiscoveredChannel[];

  // The first walk's classification, present only when the retry was declined and that classification is therefore the one describing the page the outcome
  // recorder will act on. Absent when a second walk ran, because the recorder must then classify the reloaded page rather than the one before it.
  classification?: BlockedPageClassification;
}

/**
 * Options for retryAfterEmptyWalk().
 */
interface RetryAfterEmptyWalkOptions {

  // The injected browser and overlay-poll dependencies.
  readonly deps: PrecachingDeps;

  // The still-open page the empty walk ran against.
  readonly page: Page;

  // The resolved site profile for the guide URL, handed to the retry's own overlay poll.
  readonly profile: ResolvedSiteProfile;

  // The provider whose walk came back empty.
  readonly provider: ProviderModule;
}

/**
 * Gives an empty discovery walk one more chance, when the page it left behind says the emptiness is unexplained.
 *
 * The classification comes first and decides everything. A confirmed authentication wall or a standing consent overlay explains the empty result completely, and
 * neither is something a reload can fix - so those skip the retry and hand their classification back, because the evidence that justified it is on the page as it
 * stands and a reload would only put a fresh, undismissed banner in front of the recorder. An unclassifiable page is the case worth retrying: the guide rendered,
 * nothing blocked it, and the lineup simply never populated within the walk's budget, which a reload plausibly cures.
 *
 * The reload is skipped for a provider that navigates inside its own walk, since the retry re-navigates for itself; a reload that throws ends the retry rather than
 * risking a second walk against a page in an unknown state, and the first walk's classification is what gets recorded.
 * @param options - The page, provider, profile, and dependencies. See RetryAfterEmptyWalkOptions.
 * @returns The retry's channels and, when the retry was declined, the classification to record.
 */
async function retryAfterEmptyWalk(options: RetryAfterEmptyWalkOptions): Promise<EmptyWalkRetryResult> {

  const { deps, page, profile, provider } = options;
  const classification = await classifyBlockedPage(page, { indicators: provider.authWallIndicators, requestedUrl: provider.guideUrl });

  if(classification.kind !== "unknown") {

    LOG.debug("precache", "%s returned no channels and the page classified as %s; recording that rather than retrying.", provider.label, classification.kind);

    return { channels: [], classification };
  }

  if(provider.handlesOwnNavigation) {

    LOG.debug("precache", "Retrying the empty discovery walk for %s without a reload: its walk navigates for itself.", provider.label);
  } else {

    LOG.debug("precache", "Reloading the guide and retrying the empty discovery walk for %s.", provider.label);

    try {

      await page.reload({ timeout: CONFIG.streaming.navigationTimeout, waitUntil: "networkidle2" });
    } catch(error) {

      LOG.debug("precache", "The reload before retrying %s failed: %s. Recording the first walk's outcome instead.", provider.label, formatError(error));

      return { channels: [], classification };
    }
  }

  // A fresh controller for the second walk's poll. The first one is already aborted, and the poll's entry check returns immediately on an aborted signal, so
  // reusing it would silently leave the retry unprotected against a banner that reappears after the reload.
  const retryController = new AbortController();

  try {

    void deps.startOverlayHandling(page, profile, { clock: deps.clock, phase: "discovery", signal: retryController.signal });

    return { channels: await walkWithDeadline(provider, page, deps.clock) };
  } finally {

    retryController.abort();
  }
}

/**
 * The members of PrecachingDeps the shared page helper composes on: the browser acquisition, the page creator and the page bookkeeping around it, the layout
 * declaration, the discovery-phase overlay poll, the window sync, and the clock that poll runs on. A caller outside this module hands the helper its own
 * dependency set carrying these members, so the helper's boundary is the one PrecachingDeps already draws rather than a second shape of it.
 */
export type ProviderPageDeps = Pick<PrecachingDeps, "clock" | "createDiscoveryPage" | "emulateLayoutSurface" | "getCurrentBrowser" | "registerManagedPage" |
  "startOverlayHandling" | "syncWindowVisibility" | "unregisterManagedPage">;

/**
 * What the work a provider page is opened for is handed: the page, prepared and loaded, the site profile its URL resolves to, and the stop for the discovery
 * overlay poll.
 */
export interface ProviderPageSession {

  // The prepared background page, loaded at the session's URL unless the work navigates it for itself.
  readonly page: Page;

  // The site profile the session's URL resolves to: the profile whose strategy prepared the page, and whose rules the discovery overlay poll applies.
  readonly profile: ResolvedSiteProfile;

  // Stops the discovery overlay poll, so a page the work goes on to inspect is quiet by construction. A no-op when the session runs no poll, and once the poll
  // has stopped.
  readonly stopOverlay: () => void;
}

/**
 * Options for withProviderPage().
 */
export interface ProviderPageOptions<T> {

  // Runs the discovery-phase overlay poll from before the page's first load until the work stops it or the session ends. A guide walk runs it, because a cookie
  // banner or a per-site modal over a guide hides the lineup the walk reads; a page whose work reads nothing the page shows leaves it off.
  readonly discoveryOverlay?: boolean;

  // The provider whose page the session opens, recorded as holding a page from the helper's first statement until that page has closed, its opening included.
  readonly provider: ProviderModule;

  // Aborts the session. When it fires, the page is closed, which throws any in-progress Puppeteer operation and propagates the cancellation through the work.
  readonly signal?: AbortSignal;

  // The URL the page is for. It resolves the site profile the page is prepared for, and the helper loads it unless waitUntil is null.
  readonly url: string;

  // The lifecycle event the load of the URL waits for, or null when the work navigates the page for itself, as a provider that sets up response interception
  // before its first load does.
  readonly waitUntil: Nullable<PuppeteerLifeCycleEvent>;

  // The work the page is opened for, run once the page is prepared and loaded. Its answer is the session's answer, and its rejection the session's rejection.
  readonly work: (session: ProviderPageSession) => Promise<T>;
}

/* The providers the shared page helper holds pages for, each with how many of its pages are open, because a page of one provider can be opening while another
 * of its pages is open. A page counts from the helper's first statement until it has closed, its browser acquisition and its opening included, so a reader
 * that checks this and opens its own page in the same turn is never beside a page another reader began opening, and a provider with no page open is absent.
 * Work that must not open a page of a provider beside one already open reads this through isProviderPageHeld.
 */
const heldProviderPages = new Map<string, number>();

/**
 * Reports whether the shared page helper holds a page of a provider open or opening: a precache walk, a post-login revalidation, an on-demand discovery, or any
 * other session opened through withProviderPage, from the helper's first statement until its page has closed.
 * @param slug - The provider's slug.
 * @returns True while at least one of the provider's pages is open or opening.
 */
export function isProviderPageHeld(slug: string): boolean {

  return heldProviderPages.has(slug);
}

/* The waiters for each provider's next notice, the provider's key deleted when its last waiter leaves. A notice is a release that leaves none of the provider's
 * pages open, or a background read of the provider recording itself: the moments a channel browser request waiting for another page of the service to close
 * reads the service again, to open its own page or to join that read. A waiter is told rather than polling the held state, so it wakes as the page closes.
 */
const providerPageWaiters = new Map<string, Set<() => void>>();

/**
 * Gives a provider's notice: tells every waiter of the provider, each of which leaves the provider's set as its wait settles.
 * @param slug - The provider's slug.
 */
function noticeProviderPage(slug: string): void {

  for(const wake of Array.from(providerPageWaiters.get(slug) ?? [])) {

    wake();
  }
}

/* What the wait for another page of a provider to close allows beyond the navigation timeout. The longest page a channel browser read waits on is a session
 * renewal's, whose load waits out the navigation timeout and whose hold, last read, sign-in check and close fit inside this allowance with a margin, so the
 * bound follows a navigation timeout raised for a slow network rather than failing every read beside such a page.
 */
const HELD_PAGE_ALLOWANCE_MS = 50000;

/**
 * The bound on a wait for another page of a provider to close: the navigation timeout plus the held-page allowance. This is the one home of that bound, read
 * when a wait starts, so a navigation timeout saved before a wait begins applies to it.
 * @returns The bound, in milliseconds.
 */
export function heldPageWaitMs(): number {

  return CONFIG.streaming.navigationTimeout + HELD_PAGE_ALLOWANCE_MS;
}

/**
 * Options for awaitProviderPageNotice().
 */
export interface ProviderPageNoticeOptions {

  // The clock the wait's bound runs on.
  readonly clock: Clock;

  // Ends the wait, which then rejects with the signal's reason.
  readonly signal: AbortSignal;

  // The bound on the wait, in milliseconds.
  readonly timeoutMs: number;
}

/**
 * Waits for a provider's next notice: the release that leaves none of its pages open, or a background read of it recording itself. The waiter joins the
 * provider's set in the synchronous part of this call, so a caller that reads the held state and calls this in the same turn misses no notice between the two.
 * Resolves true at the notice and false when the bound lapses first, and rejects with the signal's reason when the signal aborts or had already aborted. A
 * lapse and an abort can land together and resolve false, so a caller reads its own signal after a false answer. On every exit the waiter leaves the set, the
 * provider's key going with the last waiter, and the notice is settled, so no wait leaves a listener on the caller's signal, however long that signal lives.
 * @param slug - The provider's slug.
 * @param options - The clock, the abort signal and the bound. See ProviderPageNoticeOptions.
 * @returns True at the provider's next notice, false when the bound lapsed first.
 */
export async function awaitProviderPageNotice(slug: string, { clock, signal, timeoutMs }: ProviderPageNoticeOptions): Promise<boolean> {

  const notice = Promise.withResolvers<boolean>();
  const wake = (): void => {

    notice.resolve(true);
  };
  const waiters = providerPageWaiters.get(slug) ?? new Set<() => void>();

  waiters.add(wake);
  providerPageWaiters.set(slug, waiters);

  try {

    return (await boundedWait(waitWithSignal(notice.promise, signal), timeoutMs, { clock })) ?? false;
  } finally {

    // A lapse ends the bounded wait but not the wait on the notice inside it, which holds its abort listener on the caller's signal until the notice settles.
    notice.resolve(false);
    waiters.delete(wake);

    if(waiters.size === 0) {

      providerPageWaiters.delete(slug);
    }
  }
}

/**
 * Opens a prepared background page of a provider at a URL, runs the work it was opened for, and cleans the page up. This is the single owner of a provider's
 * background page session, shared by the guide walks and by any other background work on a provider's site: it asks the browser layer's creator for the page and
 * holds everything that happens to it afterwards - the abort mechanics (close-on-abort plus the pre-navigation early-abort), the audio-mute override,
 * managed-page registration, the layout surface, the optional discovery-phase overlay poll that dismisses cookie banners and per-site modals, the strategy's
 * preparation, the load, the record of the provider holding a page, and the close.
 *
 * The provider's hold is the first statement and the browser acquisition the first await, so the hold and the acquisition each run in the caller's turn, with
 * nothing awaited before the acquisition. A reader that checks isProviderPageHeld and calls this in the same turn never opens a page beside another reader's,
 * an opening one included, and a caller that checks for a connected browser immediately before the call never has the helper acquire a browser that check found
 * gone. That is how a scheduler that must never launch Chrome opens its pages through the same acquisition the on-demand discovery uses to launch one. One
 * finally gives the hold back on every exit - a failed acquisition, page creation or window sync among them - once the page, when one was created, has closed,
 * and a release that leaves none of the provider's pages open gives the provider's notice.
 * @param options - The provider, the URL, the load's wait, the optional overlay poll and abort signal, and the work. See ProviderPageOptions.
 * @param deps - The injected browser and overlay-poll dependencies; defaults to defaultPrecachingDeps.
 * @returns The work's answer.
 */
export async function withProviderPage<T>({ discoveryOverlay = false, provider, signal, url, waitUntil, work }: ProviderPageOptions<T>,
  deps: ProviderPageDeps = defaultPrecachingDeps): Promise<T> {

  // The page is the provider's from here until it has closed, its acquisition and opening included, and the finally gives the record back on every path out,
  // so a provider's count never outlives its pages.
  heldProviderPages.set(provider.slug, (heldProviderPages.get(provider.slug) ?? 0) + 1);

  // The page from its creation on, which the finally closes. An exit before the creation has no page to close.
  let page: Nullable<Page> = null;

  // Close the page the moment the caller aborts, so any in-progress Puppeteer operation throws and propagates the cancellation through the work without each
  // caller having to poll the signal. The helper owns this mechanism because it owns page creation - no caller ever holds the page reference outside the work, so
  // close-on-abort must live beside the lifecycle it cancels. The listener is registered the instant the page exists and removed in the finally.
  const onAbort = (): void => {

    void page?.close().catch(() => { /* Page may already be closed. */ });
  };

  // The overlay poll's controller, aborted when the work stops the poll and again in the finally. A work that inspects the page after its own reads stops the poll
  // first, so the page is quiet by construction before anything classifies it - a poll still clicking could dismiss the very overlay a classification is about
  // to report.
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

    // An abort during the acquisition, a browser launch among them, gives the hold back here, before the open is queued on the tab-selection executor.
    bailIfAborted();

    /* The page is a background tab of the shared browser window, opened through the tab-selection executor and presented by the creator for the page's whole life.
     * A provider's site renders only while Chrome presents its document, and a background page is never captured, so the executor hands the user's selection back
     * inside the open's own turn, or never takes it while a login is on screen - the tab is never the window's selected tab - and the presentation comes from focus
     * emulation rather than from the window being shown. The tab closes with the page. The open carries the caller's signal, so an abort while the open still waits
     * for its turn leaves this session with no page, and one after the turn began hands over a page the abort check and the finally below close.
     */
    page = await deps.createDiscoveryPage(browser, { signal });

    signal?.addEventListener("abort", onAbort, { once: true });

    // The open restores a minimized shared window on the way in, so the window-visibility policy returns it before the work begins rather than leaving it on screen
    // for as long as the work runs.
    await deps.syncWindowVisibility();

    // An abort between the check above and the page's creation fired while the page did not yet exist, so its listener never closed the just-created page.
    bailIfAborted();

    // Suppress audio on the page. Services like Hulu auto-play a default livestream when their guide loads. Since Chrome runs unmuted (active streams capture their
    // audio), we intercept play() at the prototype level to mute before any media element can produce audio. evaluateOnNewDocument runs before site JavaScript, so
    // nothing slips through.
    await page.evaluateOnNewDocument((): void => {

      // eslint-disable-next-line @typescript-eslint/unbound-method
      const originalPlay = HTMLMediaElement.prototype.play;

      HTMLMediaElement.prototype.play = async function(this: HTMLMediaElement): Promise<void> {

        this.muted = true;

        return originalPlay.call(this);
      };
    });

    /* Hold the page against the stale-page sweep for as long as the work runs. A background page is owned by its work rather than by any stream the registry
     * records, so without the mark the sweep starts a staleness clock on it at first sight and closes it partway through a long walk. The finally below
     * unregisters the page, which drops the mark, so the sweep stays a safety net for a leaked page while the work's own bound is what ends it.
     */
    deps.registerManagedPage(page, { inFlight: true });

    // Declare the layout the work runs against, before the first navigation so the page loads once at the surface it will be read on. A page carries no emulation
    // of its own, and every guide strategy was written against the preset's dimensions.
    await deps.emulateLayoutSurface(page);

    // The profile the URL resolves to decides the overlay rules and the preparation below, and the work is handed it too, since an empty walk's retry reads it.
    const { profile } = getProfileForUrl(url);

    // Launch the discovery-phase overlay poll before navigation: a provider that navigates inside its own walk does so after this, and the tick-error taxonomy lets
    // the poll survive that navigation. The phase's window is the backstop; the work's stop is the terminator. The page is not a tune, so the phase forbids the
    // embed-gate accept - only cookie rejection and per-site modal dismissal run here.
    if(discoveryOverlay) {

      void deps.startOverlayHandling(page, profile, { clock: deps.clock, phase: "discovery", signal: overlayController.signal });
    }

    // Prepare the page for its strategy before anything loads a document on it, the provider's own navigation included, so the page meets the same installs a
    // tune's page does.
    await getStrategyPreparer(profile)?.(page);

    // Load the URL unless the work navigates for itself (e.g., it sets up response interception before navigating). The caller names the lifecycle event the load
    // waits for, because a guide's heavy SPA initialization and a page read once its document exists want different ones.
    if(waitUntil !== null) {

      await page.goto(url, { timeout: CONFIG.streaming.navigationTimeout, waitUntil });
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

    // The release comes after the close, so a provider's count covers its page until the page is gone, and the release that leaves none of its pages open tells
    // whoever waits to open one of their own.
    const held = (heldProviderPages.get(provider.slug) ?? 1) - 1;

    if(held > 0) {

      heldProviderPages.set(provider.slug, held);
    } else {

      heldProviderPages.delete(provider.slug);
      noticeProviderPage(provider.slug);
    }

    // Settle the shared browser window against the policy now that the work is done. The acquisition may have relaunched Chrome, which leaves that window as the
    // launch left it, and a walk runs long enough to span a login session's start or end; the pass is unconditional because the policy already accounts for a
    // login session.
    await deps.syncWindowVisibility();
  }
}

/**
 * Walks a provider's guide on a page from withProviderPage, under the discovery-phase overlay poll, and records nothing itself: the afterWalk hook is where each
 * caller records the outcome. This is the one discovery walk the precache cycle and the /services/:slug/channels endpoint share. The overlay poll is stopped the
 * instant the walk completes, so the page is quiet by construction before the afterWalk hook inspects it - a poll still clicking could dismiss the very overlay
 * a classification is about to report.
 *
 * A walk that comes back empty gets one reload-and-retry, on the terms retryAfterEmptyWalk sets out. The hook still runs exactly once, against whichever result
 * stands.
 * @param provider - The provider whose guide to walk.
 * @param options - The optional post-walk hook and abort signal. See WithProviderGuidePageOptions.
 * @param deps - The injected browser and overlay-poll dependencies; defaults to defaultPrecachingDeps.
 * @returns The discovered channels (possibly empty).
 */
export async function withProviderGuidePage(provider: ProviderModule, options: WithProviderGuidePageOptions = {},
  deps: PrecachingDeps = defaultPrecachingDeps): Promise<DiscoveredChannel[]> {

  const { afterWalk, signal } = options;

  return withProviderPage({

    discoveryOverlay: true,
    provider,
    signal,
    url: provider.guideUrl,

    // A provider that handles its own navigation loads its guide inside its walk. We use networkidle2 rather than load because SPA-based services (e.g., Hulu)
    // have heavy async initialization that can prevent the load event from firing reliably.
    waitUntil: provider.handlesOwnNavigation ? null : "networkidle2",
    work: async ({ page, profile, stopOverlay }): Promise<DiscoveredChannel[]> => {

      let channels = await walkWithDeadline(provider, page, deps.clock);

      // The walk is complete. Stop the overlay poll so the page is quiet by construction before anything classifies it.
      stopOverlay();

      let classification: BlockedPageClassification | undefined;

      /* An empty walk gets one more attempt, because the failure it most often represents is transient: a rail or grid whose lazy content never populated inside
       * the walk's budget, on a page that is otherwise fine. The gates are the ones that make a second walk meaningful at all - a closed or cancelled session has
       * nothing to retry against, and a shutdown must not open new work - and the retry's own classification decides whether a reload could help.
       */
      if((channels.length === 0) && !page.isClosed() && !signal?.aborted && !deps.isGracefulShutdown()) {

        ({ channels, classification } = await retryAfterEmptyWalk({ deps, page, profile, provider }));
      }

      // A result with channels, from a walk nobody stopped, takes its place in the read order, which is what settles a re-attempt an earlier failure of the
      // service armed. A stopped or aborted walk can return a partial read, as a provider whose poll ends on a closed page does, and that orders nothing.
      if((channels.length > 0) && !signal?.aborted) {

        lastSuccessOrder.set(provider.slug, ++readOrder);
      }

      // The hook runs once, on whichever result stands - and receives the first walk's classification only when no second walk ran (the page classified as
      // blocked, or the reload before the retry failed), so the page it is handed and the classification it records always describe the same moment.
      await afterWalk?.(page, channels, classification);

      return channels;
    }
  }, deps);
}

/**
 * Options for precacheService().
 */
interface PrecacheServiceOptions {

  // Stops the walk. When it fires, the page closes, the walk logs and records nothing, and precacheService rejects with DiscoveryWalkStoppedError.
  readonly signal?: AbortSignal;
}

/**
 * Precaches a single service: walks its guide through the shared guarded page session, logging the timing and recording the discovery outcome once the walk
 * completes. The per-service primitive behind the precache cycle, the deferred re-attempt, the post-login revalidation and the requested reads. The provider's
 * discovery reads its guide on every call and replaces the lineup its cache holds only when the read succeeds, so the held lineup serves tunes while the walk
 * runs and stays when the walk fails or finds nothing. A walk its signal stopped logs nothing, records nothing, and rejects with DiscoveryWalkStoppedError
 * whatever it returned, so a caller reads a stopped walk as neither a success nor a failure. Every other error propagates, and no enabled-set check happens
 * here - each caller owns its own set and its own per-service error containment.
 *
 * The walk is the background read joinBackgroundRead answers for its whole run, recorded with its own settlement, so a channel browser request that joins it -
 * a refresh, or a read with nothing cached - meets exactly what this function's caller meets, a stopped walk's DiscoveryWalkStoppedError included. Recording
 * the read gives the provider's notice, so a request waiting for another page of the provider to close joins the read rather than opening beside it. Nothing
 * awaits before the walk starts, so the walk's hold on its provider, its record and the browser acquisition, its first await, all run inside the caller's
 * turn, which the browser check a cycle, a deferred re-attempt and a requested read each make just before this call relies on.
 * @param provider - The provider to precache.
 * @param options - The optional stop signal. See PrecacheServiceOptions.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 * @returns The walk's own discovered channels (possibly empty), never the held lineup, so a caller counts a walk that found nothing as a failed read.
 * @throws DiscoveryWalkStoppedError when the signal stopped the walk, and whatever the walk rejected with otherwise.
 */
export async function precacheService(provider: ProviderModule, options: PrecacheServiceOptions = {},
  deps: PrecachingDeps = defaultPrecachingDeps): Promise<DiscoveredChannel[]> {

  const read = { promise: readServiceGuide(provider, options, deps), slug: provider.slug };

  backgroundRead = read;
  noticeProviderPage(provider.slug);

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
 * provider's notice when it is set, so a request waiting for another page of the provider to close comes here again. The promise is the read's own
 * settlement: its channels, possibly none; the DiscoveryWalkStoppedError of a walk a stream or the shutdown stopped, which read nothing; or the walk's own
 * rejection.
 * @param slug - The provider's slug.
 * @returns The read's settlement, or null when no background read of the provider is in progress.
 */
export function joinBackgroundRead(slug: string): Nullable<Promise<DiscoveredChannel[]>> {

  return (backgroundRead?.slug === slug) ? backgroundRead.promise : null;
}

/**
 * Walks a service's guide for precacheService, which records the walk while it runs: logs the timing and records the discovery outcome once a walk nobody stopped
 * completes, and settles a stopped walk as DiscoveryWalkStoppedError whatever it returned.
 * @param provider - The provider to precache.
 * @param options - The optional stop signal. See PrecacheServiceOptions.
 * @param deps - The injected dependencies.
 * @returns The walk's own discovered channels (possibly empty).
 * @throws DiscoveryWalkStoppedError when the signal stopped the walk, and whatever the walk rejected with otherwise.
 */
async function readServiceGuide(provider: ProviderModule, { signal }: PrecacheServiceOptions, deps: PrecachingDeps): Promise<DiscoveredChannel[]> {

  const serviceElapsed = startTimer();

  try {

    const channels = await withProviderGuidePage(provider, {

      afterWalk: async (page, discovered, classification): Promise<void> => {

        // A stop can close the page mid-load and hand an empty result here, so a stopped walk's timing and outcome are left out rather than read as an empty guide.
        if(signal?.aborted) {

          return;
        }

        LOG.info("Precached %s: %d channels (%ss).", provider.label, discovered.length, (serviceElapsed() / 1000).toFixed(1).replace(/\.0$/, ""));

        // Record the outcome while the page is still open - an empty result classifies the page it walked, unless the session already classified it and no second
        // walk followed (the page classified as blocked, or the reload before the retry failed), in which case that verdict travels here rather than being
        // re-derived.
        await recordDiscoveryOutcome(provider, discovered, page, deps, classification);
      },
      signal
    }, deps);

    if(!signal?.aborted) {

      return channels;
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

/**
 * Revalidates a domain's authentication after login mode ends: when the domain is currently marked needs-sign-in, re-runs channel discovery for every provider
 * whose guide lives on that domain so fresh success evidence can clear the flag through the discovery-outcome policy. Wired to the login-end observer by app.ts.
 *
 * Never rejects - the observer wiring voids the returned promise, so every failure is logged and absorbed here. Revalidation deliberately ignores the enabled
 * set: this is clearing-evidence collection for a domain the user just logged in to, not precaching. A read that finds nothing or fails earns the deferred
 * re-attempt as every failed read does, and that pass's own enabled-set check decides at its turn whether the service is read again. While it runs it holds the
 * same single-flight guard the precache cycle holds, so a cycle that fires mid-revalidation is recorded and handed on once the revalidation releases the guard,
 * instead of overlapping it. It defers only to a read already running, a requested run among them, never to a cycle waiting to fire or to a stream, and passes
 * no stop signal, so the flag a finished login can clear is cleared promptly. Its walks are background reads a channel browser request joins, and its release
 * runs the requested reads that waited, which the login-end observer resumes only after starting this revalidation, so when no read holds the guard as the
 * login ends, the read that confirms the login is never deferred behind the queue.
 * @param url - The login session's URL; its extracted domain selects the providers to revalidate.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 * @returns A promise that resolves when revalidation completes or is skipped. It never rejects.
 */
export async function revalidateDomainAuth(url: string, deps: PrecachingDeps = defaultPrecachingDeps): Promise<void> {

  try {

    const domain = extractDomain(url);

    // Only a standing needs-sign-in entry warrants an automatic discovery - a verified or unknown domain has nothing to clear.
    if(getDomainAuthState(domain)?.status !== "needsLogin") {

      return;
    }

    // The profile-test wizard and sequential multi-provider sign-in flows re-enter login mode immediately after ending it; the final Done fires this observer
    // again with login mode inactive, so deferring here loses nothing.
    if(isLoginModeActive()) {

      LOG.debug("precache", "Skipping post-login revalidation for %s: login mode is active again.", domain);

      return;
    }

    if(deps.isGracefulShutdown()) {

      return;
    }

    // Defer to a read already running rather than overlapping it. Limitation: when the flagged provider is outside what that read walks - an enabled set or a
    // scope that leaves it out - the flag persists until the next walk that reaches the provider, the next full pass when the provider is in use, or a
    // successful tune for the domain, because a read in flight cannot be retargeted.
    if(precacheInProgress) {

      LOG.info("Deferring the post-login revalidation for %s to the precache cycle already in progress.", domain);

      return;
    }

    // Match every provider whose guide lives on the domain the user just signed in to. The observer's URL may be a DOMAIN_CONFIG loginUrl override rather than a
    // channel URL, but both extract to the same registrable domain the guide URLs use.
    const providers = deps.getProvidersForDomain(domain);

    if(providers.length === 0) {

      LOG.debug("precache", "No provider guide matches %s; skipping post-login revalidation.", domain);

      return;
    }

    // Acquire the single-flight guard for the duration of the revalidation, exactly as the cycle does.
    precacheInProgress = true;

    try {

      LOG.info("Re-running channel discovery for %s to verify authentication after sign-in.", domain);

      for(const provider of providers) {

        try {

          // eslint-disable-next-line no-await-in-loop
          const channels = await precacheService(provider, {}, deps);

          if(channels.length === 0) {

            armDeferredRetry(provider, "empty", deps);
          }
        } catch(error) {

          // A provider still behind its wall commonly times out the guide navigation. Contain the failure per provider and keep going - the flag stays set, and
          // the read earns the deferred re-attempt every failed read earns.
          LOG.warn("Post-login revalidation failed for %s: %s.", provider.label, formatError(error));
          armDeferredRetry(provider, "rejected", deps);
        }
      }
    } finally {

      releasePrecacheGuard(deps);
    }
  } catch(error) {

    LOG.warn("Post-login revalidation for %s failed: %s.", url, formatError(error));
  }
}

// Why a service is owed the deferred re-attempt: a pass stood aside from it without reading, its read found nothing, or its read rejected other than by a stop.
type DeferredRetryCause = "deferred" | "empty" | "rejected";

/**
 * Writes the re-attempt slot with the services it owes and arms its pass a full delay out, merging into a pending pass: each service keeps the latest of its
 * failure orders, so a failure that follows a successful read is still owed, and every owed service waits the full delay after the newest arm rather than what
 * is left of an earlier one's wait. updateSchedule disposes the timer the merged record replaces. A new failure reaches this through armDeferredRetry, and a pass
 * re-arming what it still owes reaches it directly, with the orders it already holds. Arms nothing during a shutdown, where scheduling work against the browser
 * is precisely what teardown is closing down.
 * @param owed - The services to add, each with its failure order.
 * @param deps - The injected dependencies, handed to the pass this arms.
 * @returns True when the pass was armed.
 */
function armRetrySlot(owed: ReadonlyMap<string, number>, deps: PrecachingDeps): boolean {

  if(deps.isGracefulShutdown()) {

    return false;
  }

  const merged = new Map(schedule.retry?.owed);

  for(const [ slug, order ] of owed) {

    merged.set(slug, Math.max(merged.get(slug) ?? 0, order));
  }

  LOG.debug("precache", "Scheduling one deferred discovery re-attempt for %d service%s in %d minutes.", merged.size, (merged.size === 1) ? "" : "s",
    PRECACHE_RETRY_DELAY / 60000);

  // The re-attempt is the process's work as well, so its callback runs outside any stream context for the reason the cycle's does, whatever context arms it.
  updateSchedule({ retry: { owed: merged, timer: deps.clock.schedule(() => runOutsideStreamContext(() => void runDeferredRetry(deps)), PRECACHE_RETRY_DELAY) } });

  return true;
}

/**
 * Arms the deferred re-attempt for a service whose read failed or never ran, and is the one place such a service is handed to it, from every path that reads a
 * guide: a cycle's or a requested read's walk that found nothing or rejected, a service a cycle stood aside from for a login session or for another page of its
 * site, a requested read standing aside for another page of its site, a post-login revalidation's failed read, and an on-demand discovery's own failed walk. The
 * failure takes the next read order, so a later successful read of the service, by any path, settles the re-attempt it earned.
 *
 * It arms nothing during a shutdown, and nothing for a read that found nothing on a service whose recorded outcome left it flagged as needing login: that is the
 * login wall, which another walk cannot get past until the user logs in, and that login's own revalidation reads the service then. A failed re-attempt never
 * calls it, so a standing problem gets its one more pass and no loop.
 * @param provider - The provider owed a read.
 * @param cause - Why the provider is owed a read: deferred, a read that found nothing, or a read that rejected.
 * @param deps - The injected dependencies, handed to the pass this arms; defaults to defaultPrecachingDeps.
 * @returns True when a re-attempt was armed for the service.
 */
export function armDeferredRetry(provider: ProviderModule, cause: DeferredRetryCause, deps: PrecachingDeps = defaultPrecachingDeps): boolean {

  if((cause === "empty") && (getDomainAuthState(extractDomain(provider.guideUrl))?.status === "needsLogin")) {

    return false;
  }

  return armRetrySlot(new Map([[ provider.slug, ++readOrder ]]), deps);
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

// How a service's read ended: the walk read the guide, the walk was stopped, or it rejected otherwise.
type ServiceReadOutcome = { readonly channels: DiscoveredChannel[]; readonly kind: "read" } | { readonly error: unknown; readonly kind: "failed" } |
  { readonly kind: "stopped" };

// How one service's turn in a pass ended: the browser was found busy before the walk, or the walk's read ended as ServiceReadOutcome says.
type ServiceWalkOutcome = { readonly kind: "busy"; readonly reason: string } | ServiceReadOutcome;

/**
 * Reads one service's guide through precacheService under a controller held in module state for the walk's whole run, so the shutdown's stop reaches it, and
 * answers how the read ended. The walk a cycle, a deferred re-attempt or a requested read runs goes through here. Nothing awaits before precacheService, so its
 * browser acquisition runs in the caller's turn.
 * @param provider - The provider whose guide to read.
 * @param deps - The injected dependencies.
 * @param controller - The controller whose signal stops the walk; a fresh one, which only the shutdown's stop reaches, unless the caller hands its own.
 * @returns How the read ended.
 */
async function readUnderController(provider: ProviderModule, deps: PrecachingDeps, controller = new AbortController()): Promise<ServiceReadOutcome> {

  walkController = controller;

  try {

    return { channels: await precacheService(provider, { signal: controller.signal }, deps), kind: "read" };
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
 * second page loaded beside that one contends for the same session, and the re-attempt reads the service once that page has closed. A cycle and a requested
 * read each stand aside this way at a service's turn.
 * @param provider - The provider whose turn it is.
 * @param deps - The injected dependencies, handed to the re-attempt this arms.
 * @returns True when the service was handed to the re-attempt rather than read.
 */
function deferForHeldPage(provider: ProviderModule, deps: PrecachingDeps): boolean {

  if(!isProviderPageHeld(provider.slug)) {

    return false;
  }

  LOG.debug("precache", "Deferring the precache for %s: another page of its site is open.", provider.label);
  armDeferredRetry(provider, "deferred", deps);

  return true;
}

/**
 * Reports a read of a cycle or a requested run that rejected other than by a stop, which earns the deferred re-attempt. A walk stopped at its budget and a guide
 * page that did not finish loading within the navigation timeout are each reported in a line of their own: each ended a walk that was still going, which says
 * nothing about whether the guide would answer on a settled system. Any other failure keeps the general warn.
 * @param provider - The provider whose read failed.
 * @param error - What the read rejected with.
 */
function logFailedRead(provider: ProviderModule, error: unknown): void {

  if(error instanceof DiscoveryWalkTimeoutError) {

    LOG.warn("%s's discovery walk exceeded its %d second budget and was stopped; the service will be re-attempted.", provider.label,
      DISCOVERY_WALK_TIMEOUT / 1000);
  } else if(isNavigationTimeoutError(error)) {

    LOG.warn("%s's guide page did not finish loading within the %d second navigation timeout; the service will be re-attempted.", provider.label,
      CONFIG.streaming.navigationTimeout / 1000);
  } else {

    LOG.warn("Failed to precache %s: %s.", provider.label, formatError(error));
  }
}

/**
 * Runs the requested reads, in the order they were asked for, until the queue is empty or a turn cannot walk. Never rejects - every per-service failure is
 * contained, as the cycle contains its own - and is started only through startRequestedRun.
 *
 * A requested read is the user's, so nothing about streaming holds it back: the run reads no busy gate on streams and subscribes to no stream registration, so
 * a stream that starts never stops a requested walk, and only the shutdown's stop reaches its controller. Each turn reads, in order: a shutdown clears the queue
 * and ends the run silently; no browser, or an impaired one whose repair relaunch waits for the browser to go idle, ends the run with the rest queued, because a
 * requested walk would hold that repair off, and the first cycle's fire after the next launch, a periodic tick's fire or an impairment cleared in place resumes
 * them; a login session on screen ends it with the rest queued for the login's
 * end; then the slug comes off the queue, and a service read successfully since its request is skipped and one whose site has another page open is handed to
 * the deferred re-attempt. A read that finds nothing or rejects arms the re-attempt by its cause, as a cycle's does. No await lies between a turn's browser check
 * and the browser acquisition, the first await precacheService reaches, so the run never launches a browser.
 *
 * The run reads the queue live, so a service requested while it runs is read in the same run and one withdrawn before its turn is not. Its release hands on any
 * scope that waited and never runs the queue.
 * @param deps - The injected dependencies.
 * @returns A promise that resolves once the run ends.
 */
async function runRequestedReads(deps: PrecachingDeps): Promise<void> {

  precacheInProgress = true;

  try {

    for(const [ slug, requestOrder ] of requestedReads) {

      if(deps.isGracefulShutdown()) {

        requestedReads.clear();

        return;
      }

      if(!deps.isBrowserConnected() || (deps.getCaptureImpairment() !== null)) {

        return;
      }

      if(holdRequestedReadsForLogin()) {

        return;
      }

      requestedReads.delete(slug);

      const provider = deps.getProviderBySlug(slug);

      if(!provider) {

        continue;
      }

      if((lastSuccessOrder.get(slug) ?? 0) > requestOrder) {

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

          if(outcome.channels.length === 0) {

            armDeferredRetry(provider, "empty", deps);
          }

          break;
        }

        case "failed": {

          logFailedRead(provider, outcome.error);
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
    }
  } finally {

    releasePrecacheGuard(deps, "requested");
  }
}

/**
 * Runs the deferred re-attempt for the services whose reads failed or never ran. Never rejects - it is driven by a timer with nobody to hand a rejection to, so
 * every per-service failure is contained the same way the cycle contains its own.
 *
 * A service read successfully since its failure - by a later cycle, an on-demand discovery a user triggered, or a revalidation - is skipped rather than re-walked,
 * because the walk it would run is the expensive part and the answer is already in hand, and so is a service that has since left the enabled set. A login
 * session that begins before the pass reaches a service stops the pass where it stands and re-arms everything still owed, so the walks resume once the user is
 * done rather than opening a window over the one they are logging in through, and a stream starting stops it the same way. A requested read waiting pauses it at
 * the next turn after the login check the same way, so the requested reads run at its release. A service another page of whose site is open is re-armed alone
 * and the pass goes on. A read that fails here arms nothing: this is the one pass a failure earns.
 * @param deps - The injected browser and provider-registry dependencies.
 * @returns A promise that resolves once the pass completes, pauses or is skipped.
 */
async function runDeferredRetry(deps: PrecachingDeps): Promise<void> {

  const pending = schedule.retry;

  // Clear the slot before acting on it, through the one writer. This is the only pass there will be, so a record left standing would tell a later cancellation or
  // merge that something is still scheduled when nothing is.
  updateSchedule({ retry: null });

  // A fire finds its own record in the slot, because every write that drops a re-attempt record disposes that record's timer first.
  if(!pending) {

    return;
  }

  if(deps.isGracefulShutdown()) {

    return;
  }

  // Stop rather than walk when no browser is running, as the cycle does. The pass re-arms nothing, because the next launch requests a cycle over every enabled
  // service, the ones this pass owes among them.
  if(!deps.isBrowserConnected()) {

    LOG.debug("precache", "Skipping the deferred discovery re-attempt: no browser is running.");

    return;
  }

  // A busy browser holds the pass back, re-armed on its own delay with every service's failure order kept.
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
  // they are re-armed below with the failure orders they already hold.
  let pause: Nullable<{ readonly reason: string; readonly remaining: readonly (readonly [ string, number ])[] }> = null;

  try {

    for(const [ index, [ slug, failureOrder ] ] of owed.entries()) {

      // Re-checked every iteration, exactly as the cycle's own loop does: a shutdown that begins mid-pass must stop opening discovery pages, or the next
      // getCurrentBrowser relaunches the Chrome that teardown just closed.
      if(deps.isGracefulShutdown()) {

        break;
      }

      // Stop the same way once the browser is gone. No await lies between this check and the browser acquisition precacheService reaches through
      // withProviderGuidePage, so a walk never acquires a browser this check found gone and the pass never launches one; an await inserted between them breaks that.
      if(!deps.isBrowserConnected()) {

        break;
      }

      const provider = deps.getProviderBySlug(slug);

      if(!provider) {

        continue;
      }

      // A service outside the enabled set is owed nothing, so the pass reads the set at each service's turn, as the cycle does.
      if(!isProviderInUse(provider)) {

        LOG.debug("precache", "Skipping the deferred re-attempt for %s: it left the enabled services.", provider.label);

        continue;
      }

      if((lastSuccessOrder.get(slug) ?? 0) > failureOrder) {

        LOG.debug("precache", "Skipping the deferred re-attempt for %s: a read has succeeded since it failed.", provider.label);

        continue;
      }

      /* Stop where the login session found us, and take everything from here with us. A walk opens its tab in the shared window, which during a login session
       * is the window the user is logging in through. The check reads live state, so the pass that re-arms below runs to the end once the session is over; the
       * services already read are behind us and the ones skipped above are settled, so what remains is exactly what is still owed.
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

      // A page of the service's site already open - an on-demand discovery, or a session renewal - defers the service alone, keeping its failure order, and the
      // pass goes on to the services behind it.
      if(isProviderPageHeld(slug)) {

        LOG.debug("precache", "Deferring the precache for %s: another page of its site is open.", provider.label);
        armRetrySlot(new Map([[ slug, failureOrder ]]), deps);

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

          if(outcome.channels.length > 0) {

            succeeded++;
          }

          break;
        }

        case "failed": {

          attempted++;

          /* This is the one pass a failure earns, so every rejection other than a stop - a walk stopped at its budget, a guide page that did not finish loading
           * within the navigation timeout, or any other failure - is reported here and left there. Queuing the service again would put a standing problem on an
           * unbounded loop, waking the browser for it every few minutes for the life of the process.
           */
          if(outcome.error instanceof DiscoveryWalkTimeoutError) {

            LOG.warn("%s's discovery walk exceeded its %d second budget and was stopped.", provider.label, DISCOVERY_WALK_TIMEOUT / 1000);
          } else if(isNavigationTimeoutError(outcome.error)) {

            LOG.warn("%s's guide page did not finish loading within the %d second navigation timeout on the re-attempt.", provider.label,
              CONFIG.streaming.navigationTimeout / 1000);
          } else {

            LOG.warn("The deferred channel discovery re-attempt failed for %s: %s.", provider.label, formatError(outcome.error));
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

    /* Re-arm what the login session, the stream or the waiting requested read interrupted, the stopped service included, each with the failure order it already
     * holds. This function drops the pending state at entry, so arming here schedules exactly one fresh pass rather than stacking on a handle that is still standing.
     */
    if(pause) {

      LOG.debug("precache", "Deferring %d service%s from the discovery re-attempt: %s.", pause.remaining.length, (pause.remaining.length === 1) ? "" : "s",
        pause.reason);

      armRetrySlot(new Map(pause.remaining), deps);
    }
  } finally {

    releasePrecacheGuard(deps);
  }
}

/**
 * Executes one sequential precache cycle over the enabled services its scope admits, each walk replacing its service's lineup only when its read succeeds. The
 * enabled set is read when the cycle fires, so a service that leaves it during the settle delay is never walked, and again at each service's turn, so one that
 * leaves it while the cycle walks an earlier service is skipped. A service whose read fails - it found nothing, its walk ran past its budget, its guide page did
 * not finish loading within the navigation timeout, or it rejected otherwise - and one the cycle stands aside from because a login session is on screen or
 * another page of its site is open each earn the deferred re-attempt at once, minutes later, once whatever contention or user session may have starved them has
 * passed. A stream registering stops the walk in flight and pauses the cycle, which hands every service it had not finished on to a cycle that waits for quiet.
 * A requested read waiting pauses it the same way at its next turn after the login stand-aside, and its release runs the requested reads before that hand-off.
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
  // next launch requests its own cycle over every enabled service.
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

  // The services the cycle walks: the provider registry's, in its order, that the scope admits and isProviderInUse counts as in use when the cycle fires. A
  // scope that admits none walks nothing and announces nothing.
  const slugs = deps.getProviderSlugs().filter((slug) => {

    const provider = deps.getProviderBySlug(slug);

    return ((scope.kind === "all") || scope.slugs.has(slug)) && (provider !== undefined) && isProviderInUse(provider);
  });

  if(slugs.length === 0) {

    return;
  }

  precacheInProgress = true;

  const cycleElapsed = startTimer();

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

      // Skip a service that left the enabled set. The set is read at each turn rather than once when the cycle fired, because a filter save, a login or an
      // expiry can move it while a cycle walks.
      if(!isProviderInUse(provider)) {

        LOG.debug("precache", "Skipping precache for %s: it left the enabled services.", provider.label);

        continue;
      }

      /* Stand aside while a login session is on screen. A walk opens its tab in the shared window, which during a login session is the window the user is
       * logging in through. The service is handed to the deferred re-attempt at once, the machinery that exists for every service a pass still owes a read.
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

          // A walk that found nothing is a failed read, and earns the re-attempt unless its own outcome left the service behind a login wall.
          if(outcome.channels.length > 0) {

            succeeded++;
          } else if(armDeferredRetry(provider, "empty", deps)) {

            failed.push(slug);
          }

          break;
        }

        case "failed": {

          // Every rejection other than a stop earns the deferred re-attempt.
          logFailedRead(provider, outcome.error);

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

/* Test-only export barrel. The waiters for a provider's notice are module state no production reader needs, and no public surface shows whether a waiter left
 * its set, since a waiter left behind changes no answer. The suite reads that through this named export. Production code must not import from this barrel; its
 * shape is not stable and its presence in the module carries no API guarantee.
 */
export const __internalForTests = {

  hasProviderPageWaiters: (slug: string): boolean => providerPageWaiters.has(slug)
};
