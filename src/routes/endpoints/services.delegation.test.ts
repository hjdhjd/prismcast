/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.delegation.test.ts: Unit test asserting that the /services/:slug/channels route delegates its discovery walk to the shared guarded guide-page session
 * (withProviderGuidePage in browser/background/lineup/guideWalk.ts) rather than owning the page lifecycle itself. The route exposes a ServiceDiscoveryDeps injection
 * point; the test drives the route through the REAL withProviderGuidePage, bound to a stub PrecachingDeps so the helper reaches for a stub browser and a recording
 * overlay poll rather than a live Chrome. The helper's observable effects are asserted - the audio-mute override installs before the guide navigation, the navigation
 * targets the provider's guideUrl, exactly one discovery-phase overlay poll launches, the page is closed by the end, and the response carries the walk's channels sorted
 * by name. Those effects exist only inside withProviderGuidePage, so a route that inlined the page lifecycle instead of delegating would produce none of them - a more
 * reliable way to tell delegation from a mocked call than a spy on the helper's call.
 *
 * A second run asserts that the assertions above actually tell delegation from non-delegation apart: the same route wired to a non-delegating guide-page session - one
 * that returns the walk's channels without the real helper's page lifecycle - produces none of the mute/goto/poll/close effects, so the page-lifecycle assertions above
 * genuinely detect delegation rather than passing vacuously. recordDiscoveryOutcome is left real: for the driven provider its non-empty result takes the
 * validator-rejected branch, whose read of a stub page carrying no evidence writes no auth state and which persists nothing, so it records nothing to disk
 * while its own coverage is exercised.
 *
 * A third run asserts the refresh path through the same injection point with a controllable guide-page session that reads into a draft of a real provider cache
 * through the shared draft walk: a refresh is answered from the replacement walk it registers, and so is every request on the walk it aborted, whether that
 * walk fails while the replacement runs or returns late after the replacement has settled, its late read never reaching the live lineup and its abort warning
 * nothing; a request that arrives behind the abort joins the replacement, and a refresh never clears the lineup a non-refresh request is served while the walk
 * runs. Those assertions drive ordering, so each one owns a private service slug and proves every ordering it relies on with an awaited signal rather than with
 * request order, except the one an aborted walk's failure sets against a running replacement: that failure settles through promise chains alone, so one drained
 * turn of the event loop orders it ahead of the replacement, and the stub's event log reads the ordering back. The stub walks hold no page of their service,
 * so a replacement finds the service free and walks at once.
 *
 * A fourth run drives the join through the same sequencing deps, whose background-read lookup answers a promise the row stands in for a background read of its
 * service: a request with nothing cached answers that read, sorted, without a walk of its own; a stopped read sends it to a walk of its own; a failed read is its
 * answer; a refresh answers the read in progress as a read with nothing cached does; and a refresh that aborts a joined request's entry joins the same read and
 * answers each request from it. The same deps carry the login flag a row sets for its service: a joined read the recorder judged logged out carries the login
 * header, and a request for a flagged service joins or coalesces onto a read already running and answers that read's verdict.
 *
 * A fifth run drives the wait for another page of the service through the same sequencing deps. A row holds a real page of its service open through the shared
 * page helper, or stands in the held state and the notice itself where it needs an order no real page gives, and the wait's bound runs on a virtual clock: a
 * request waits for the page to close and then walks, or joins a background read that starts meanwhile; a wait that runs out fails as busy, beside a page
 * declaring an automatic login's hold as beside one declaring none, and one that runs out as the page closes walks instead; an abort sends a waiting request
 * to the refresh's discovery; a join never spends the wait, whether it comes before the first wait or between two; and a shutdown during the wait fails the
 * read with nothing walked.
 */

import type { Browser, Page } from "puppeteer-core";
import type { DiscoveredChannel, GuideLineup, LoginVerdict, Nullable, ProviderModule, SignIn, SignInSubject } from "../../types/index.ts";
import { DiscoveryWalkStoppedError, joinBackgroundRead, precacheService } from "../../browser/background/lineup/guideRead.ts";
import { LOG, extractDomain } from "../../utils/index.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { after, before, beforeEach, describe, test } from "node:test";
import { awaitBackgroundPageNotice, heldPageWaitMs, isBackgroundPageHeld, withBackgroundPage } from "../../browser/background/backgroundPage.ts";
import { ATTEMPT_CAP_MS } from "../../browser/background/automaticLogin/automaticLogin.ts";
import type { AddressInfo } from "node:net";
import type { BackgroundPageNoticeOptions } from "../../browser/background/backgroundPage.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { GuideRead } from "../../browser/background/lineup/guideRead.ts";
import type { ListedSubjectChannels } from "../../config/channels/userChannels.ts";
import type { PersistedLineupChannel } from "../../config/services/providerLineups.ts";
import type { PrecachingDeps } from "../../browser/background/precachingDeps.ts";
import type { ProviderChannelCache } from "../../browser/tuning/cache.ts";
import type { Server } from "node:http";
import type { ServiceDiscoveryDeps } from "./services.ts";
import type { SignInPageView } from "../../browser/signIn/signInState.ts";
import type { StartOverlayHandlingOptions } from "../../browser/page/consent.ts";
import assert from "node:assert/strict";
import { closeServer } from "../../testing.helpers.ts";
import { createProviderChannelCache } from "../../browser/tuning/cache.ts";
import express from "express";
import { setImmediate as immediate } from "node:timers/promises";
import { makeSignIn } from "../../providers/registry.helpers.ts";
import { readSignInPage } from "../../browser/signIn/signInState.ts";
import { recordDiscoveryOutcome } from "../../browser/background/lineup/outcome.ts";
import { serviceChannelsPath } from "./services.shared.ts";
import { setupServicesEndpoint } from "./services.ts";
import { systemClock } from "homebridge-plugin-utils";
import { walkIntoDraft } from "../../browser/tuning/shared.ts";
import { withProviderGuidePage } from "../../browser/background/lineup/guideWalk.ts";

// The slug the injected getProviderBySlug resolves to the stub provider. getCachedChannels returns null so the route skips its warm-cache short-circuit and reaches
// the discovery path, and validatePrecache returns false so the real recordDiscoveryOutcome takes its validator-rejected branch, whose read of the stub page
// decides nothing and writes no auth state, rather than writing health state to disk. The double-cast documents that the route and helper touch only this subset
// of the provider surface.
const DRIVEN_SLUG = "stub-delegation";
const STUB_GUIDE_URL = "https://www.stub-delegation.test/guide";

// What the stub page's sign-in read answers: a view at the stub guide's address, loaded and carrying no evidence, which a walk its validator rejects reads.
const STUB_VIEW: SignInPageView = { controls: [], host: "www.stub-delegation.test", loaded: true, marked: false, markedOut: false, path: "/guide" };

// The channels the stub discoverChannels returns, deliberately out of name order so the route's own sort (by name) is observable in the response body.
const UNSORTED_CHANNELS = [ { channelSelector: "Bravo", name: "Bravo" }, { channelSelector: "AMC", name: "AMC" } ] as unknown as DiscoveredChannel[];

const stubFields = {

  discoverChannels: async (): Promise<GuideLineup> => ({ channels: UNSORTED_CHANNELS, complete: true }),
  getCachedChannels: (): null => null,
  guideUrl: STUB_GUIDE_URL,
  handlesOwnNavigation: false,
  label: "Stub Delegation",
  slug: DRIVEN_SLUG,
  strategy: {},
  validatePrecache: (): boolean => false
};
const stubProvider = { ...stubFields, signIn: makeSignIn(stubFields) } as unknown as ProviderModule;

// An ordered log of the stub page's operations and the overlay-poll options the injected startOverlayHandling records, so the test can assert the helper's observable
// sequence - the mute-before-navigation ordering, the discovery-phase poll, the guide navigation target, and the page close - without a live Chrome.
const gotoUrls: string[] = [];
const overlayHandlingCalls: StartOverlayHandlingOptions[] = [];
const pageEvents: string[] = [];

// The lineup port the real discovery-outcome recorder would write through. The driven provider's validator rejects every walk, which persists nothing, so no
// write is expected; capturing the port keeps any write in memory rather than in the data directory.
const persistedLineups: { channels: PersistedLineupChannel[]; slug: string }[] = [];

// The re-attempts the route's own failed walks armed, each with its slug and cause, recorded by the injected arm below in place of the precache module's real one.
const reattempts: (readonly [ string, string ])[] = [];

/**
 * Records a re-attempt the route arms, in place of the precache module's real arm, so no row arms a pass on the platform's clock.
 * @param provider - The provider the route's walk failed for.
 * @param cause - Why the provider is owed a read.
 * @returns True, as an arm that took.
 */
function recordReattempt(provider: ProviderModule, cause: string): boolean {

  reattempts.push([ provider.slug, cause ]);

  return true;
}

let barePort = 0;
let bareServer: Server;
let delegatingPort = 0;
let delegatingServer: Server;
let sequencedPort = 0;
let sequencedServer: Server;

function urlFor(port: number, path: string): string {

  return "http://127.0.0.1:" + String(port) + path;
}

/**
 * Builds a discovery URL on the sequencing server for one assertion's private slug.
 * @param slug - The assertion's service slug.
 * @param options - Whether the request asks for the refresh, none when absent.
 * @returns The absolute discovery URL.
 */
function sequencedUrl(slug: string, options?: { readonly refresh?: boolean }): string {

  return urlFor(sequencedPort, serviceChannelsPath(slug, options));
}

/* Builds a stub Page satisfying the surface the guarded guide-page session touches. The mute injection, the navigation and the close push to pageEvents so the
 * delegation test can assert their order, and goto also records its target URL; the remaining members, the shared load's listener registrations among them, are
 * inert answers the session's reads need and record nothing, the sign-in page function answered with the stub view. The double-cast documents that the
 * session touches this subset, not the full Page shape.
 */
function makeStubPage(): Page {

  return {

    close: async (): Promise<void> => { pageEvents.push("close"); },
    evaluate: async (fn: unknown): Promise<unknown> => ((fn === readSignInPage) ? STUB_VIEW : false),
    evaluateOnNewDocument: async (): Promise<void> => { pageEvents.push("mute"); },
    goto: async (url: string): Promise<void> => {

      pageEvents.push("goto");
      gotoUrls.push(url);
    },
    isClosed: (): boolean => false,
    off: (): void => { /* No listener is recorded. */ },
    on: (): void => { /* No listener is recorded. */ },
    url: (): string => STUB_GUIDE_URL
  } as unknown as Page;
}

const stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;

/* The PrecachingDeps the REAL withProviderGuidePage runs against in the delegating deps below: getCurrentBrowser hands back a stub browser whose newPage returns a
 * recording page, createDiscoveryPage delegates straight to that newPage so the real creator's tab opening stays out of a route test, startOverlayHandling
 * records each poll's phase and abort signal in place of a live poll, emulateLayoutSurface answers with a fixed surface in place of a device-metrics override,
 * and the clock arms the walk deadline and the overlay poll's timers. The browser accessor, page creation, layout declaration, overlay poll and clock are
 * exercised; every other member exists because PrecachingDeps requires it and is inert, since the discovery success path never checks a login, persists a
 * lineup, or drives a real window.
 */
const stubPrecachingDeps: PrecachingDeps = {

  clock: systemClock,
  createDiscoveryPage: async (browser: Browser): Promise<Page> => browser.newPage(),
  emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
  getAllStreams: (): [] => [],
  getCaptureImpairment: (): null => null,
  getCurrentBrowser: async (): Promise<Browser> => stubBrowser,
  getPersistedLineup: (): null => null,
  getProviderBySlug: (slug: string): ProviderModule | undefined => ((slug === DRIVEN_SLUG) ? stubProvider : undefined),
  getProviderForSignIn: (id: string): ProviderModule | undefined => ((id === stubProvider.signIn.id) ? stubProvider : undefined),
  getProviderSlugs: (): string[] => [DRIVEN_SLUG],
  getSignIn: (id: string): SignIn | undefined => ((id === stubProvider.signIn.id) ? stubProvider.signIn : undefined),
  getStreamCount: (): number => 0,
  isBrowserConnected: (): boolean => true,
  isGracefulShutdown: (): boolean => false,
  onStreamRegistered: (): (() => void) => (): void => { /* No stream registers in a route test. */ },
  persistProviderLineup: async (slug: string, channels: PersistedLineupChannel[]): Promise<void> => {

    persistedLineups.push({ channels, slug });
  },
  readListedSubjectChannels: (): ListedSubjectChannels => ({ signIns: new Map(), sites: new Map() }),
  registerManagedPage: (): void => { /* Stub pages need no bookkeeping. */ },
  resolveSignInSubject: (url: string): SignInSubject => ((extractDomain(url) === stubProvider.signIn.domain) ? { id: stubProvider.signIn.id, kind: "signIn" } :
    { domain: extractDomain(url), kind: "site" }),
  startOverlayHandling: async (_page: Page, _profile: unknown, options: StartOverlayHandlingOptions): Promise<void> => {

    pageEvents.push("poll:" + options.phase);
    overlayHandlingCalls.push(options);
  },
  syncWindowVisibility: async (): Promise<void> => { /* No window to drive on a stub browser. */ },
  unregisterManagedPage: (): void => { /* Stub pages need no bookkeeping. */ }
};

/* The delegating route wiring: getProviderBySlug resolves the stub for the driven slug, recordDiscoveryOutcome is the real policy (its validator-rejected branch for
 * this non-empty result), and withProviderGuidePage is the REAL helper bound to the stub PrecachingDeps above. Binding the real helper is what makes the mute/goto/poll/
 * close effects observable while keeping guideWalk.ts exercised - the route delegates to the genuine guarded session, only its browser and overlay poll are stubbed.
 */
const delegatingDeps: ServiceDiscoveryDeps = {

  armDeferredRetry: recordReattempt,
  awaitBackgroundPageNotice,
  getProviderBySlug: (slug: string): ProviderModule | undefined => ((slug === DRIVEN_SLUG) ? stubProvider : undefined),
  isBackgroundPageHeld,
  joinBackgroundRead,
  precachingDeps: stubPrecachingDeps,
  providerNeedsLogin: (): boolean => false,
  recordDiscoveryOutcome,
  withProviderGuidePage: (provider, options): Promise<DiscoveredChannel[]> => withProviderGuidePage(provider, options, stubPrecachingDeps)
};

/* The non-delegating control: withProviderGuidePage returns the walk's channels WITHOUT the real helper's page lifecycle - no mute injection, no guide navigation, no
 * discovery poll, no page close. This stands in for a route that inlined a bare page lifecycle instead of delegating to the guarded session. recordDiscoveryOutcome is
 * present but never reached, because this stub never invokes the afterWalk hook the route wires into it.
 */
const bareDeps: ServiceDiscoveryDeps = {

  armDeferredRetry: recordReattempt,
  awaitBackgroundPageNotice,
  getProviderBySlug: (slug: string): ProviderModule | undefined => ((slug === DRIVEN_SLUG) ? stubProvider : undefined),
  isBackgroundPageHeld,
  joinBackgroundRead,
  precachingDeps: stubPrecachingDeps,
  providerNeedsLogin: (): boolean => false,
  recordDiscoveryOutcome,
  withProviderGuidePage: async (): Promise<DiscoveredChannel[]> => UNSORTED_CHANNELS
};

/* The signals one stub discovery walk exposes to the assertion that drives it. started fires when the stub guide-page session is entered, aborted fires when the signal
 * the session received is aborted, and result is the deferred whose settlement the stub returns - the assertion settles every invocation explicitly, which is what lets
 * every request it fired drain before the test ends.
 *
 * signal is the abort signal that session received, held so an assertion can ask whether the walk was ever cancelled. It answers what the aborted deferred cannot: a
 * signal aborted BEFORE the walk starts never fires a listener the walk registers afterward, so an assertion claiming a walk was left alone has to read the signal's own
 * state rather than wait on a barrier that a pre-start cancellation would silently skip.
 */
interface SequencedWalk {

  aborted: PromiseWithResolvers<void>;
  result: PromiseWithResolvers<DiscoveredChannel[]>;
  signal?: AbortSignal;
  started: PromiseWithResolvers<void>;
}

// One refresh-sequencing assertion's private service: its stub provider, the ordered log of everything observable about it, and the per-invocation signals its walks,
// cached-check and registry lookup expose.
interface SequencedService {

  // The service's channel cache, a real provider cache: the lineup its cached-check answers, and the one each walk's draft commits into.
  cache: ProviderChannelCache<DiscoveredChannel>;

  // The barrier for the nth cached-check the route performs on this service. A non-refresh request calls getCachedChannels and then runs synchronously into the
  // coalesce block, so awaiting a check proves that request has already joined or created an in-flight entry.
  cacheCheck: (index: number) => PromiseWithResolvers<void>;

  // Claims the next invocation index. Called by the stub guide-page session as it starts a walk, never by an assertion.
  claim: () => number;

  // The ordered log of this service's observable effects: each walk's start and settlement, each cache clear, and the close of a page a row holds open.
  events: string[];

  // The held state a row stands in for this service in place of the shared page helper's record, or null to read the helper's own.
  heldOverride: Nullable<() => boolean>;

  // Answers the registry lookup the route performs for this service and resolves that lookup's barrier. Called by the stub registry, never by an assertion.
  looked: () => ProviderModule;

  // The barrier for the nth registry lookup the route performs for this service. Every request looks its provider up first and runs from there through a
  // refresh's abort, the coalesce block and its discovery's first pass with nothing to await between, so awaiting a lookup proves that request's synchronous
  // turn has run, a refresh's included, which makes no cached-check.
  lookup: (index: number) => PromiseWithResolvers<void>;

  // The wait on this service's notice a row stands in, in place of the real one, or null to wait on the real notice.
  noticeOverride: Nullable<(options: BackgroundPageNoticeOptions) => Promise<boolean>>;

  // Whether the service reads as needing a login, which the injected login flag answers for its provider. A row that flags its service sets it.
  flagged: boolean;

  // The stub provider the injected registry lookup resolves for this service's slug.
  provider: ProviderModule;

  // How many stub walks have started, so an assertion can prove a request joined an existing walk instead of spawning its own.
  started: () => number;

  // The bound each wait on this service's notice was handed, in order.
  waits: number[];

  // The signals for the nth walk, created on demand so an assertion can hold them before the request that triggers the walk is dispatched.
  walk: (index: number) => SequencedWalk;
}

// The channels every sequenced replacement walk resolves with, distinct from the delegation runs' channels so an assertion's response assertion names its own fixture.
const SEQUENCED_CHANNELS = [{ channelSelector: "TNT", name: "TNT" }] as unknown as DiscoveredChannel[];

// The channels an aborted walk's read completes with, after the replacement walk has landed its own.
const DOOMED_CHANNELS = [{ channelSelector: "Doomed", name: "Doomed" }] as unknown as DiscoveredChannel[];

// The background reads the sequencing deps' lookup answers, by slug: the promise a row stands in for a background read of its service, which a request with
// nothing cached joins. A slug with none has no background read in progress.
const backgroundReads = new Map<string, Promise<GuideRead>>();

// The registry the sequencing deps resolve against. Registration is per assertion, so the route's module-level in-flight map - shared by every request in this process -
// is partitioned by slug and no assertion can inherit another's in-flight residue.
const sequencedServices = new Map<string, SequencedService>();

/**
 * Builds a list of barriers, each created on its first use, so an assertion can hold the nth barrier before the event that resolves it.
 * @returns The barrier for an index.
 */
function barrierList(): (index: number) => PromiseWithResolvers<void> {

  const records: PromiseWithResolvers<void>[] = [];

  return (index: number): PromiseWithResolvers<void> => {

    let record = records[index];

    if(!record) {

      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      record = Promise.withResolvers<void>();
      records[index] = record;
    }

    return record;
  };
}

/**
 * Registers a controllable stub service for a refresh-sequencing assertion.
 * @param slug - The assertion's private service slug. No other assertion may use it.
 * @returns The recorder for that service: its event log, its stub provider, and its per-invocation barriers.
 */
function registerSequencedService(slug: string): SequencedService {

  const cacheCheck = barrierList();
  const events: string[] = [];
  const lookup = barrierList();
  const walks: SequencedWalk[] = [];
  let checks = 0;
  let lookups = 0;
  let starts = 0;

  const walk = (index: number): SequencedWalk => {

    let record = walks[index];

    if(!record) {

      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      record = { aborted: Promise.withResolvers<void>(), result: Promise.withResolvers<DiscoveredChannel[]>(), started: Promise.withResolvers<void>() };
      walks[index] = record;
    }

    return record;
  };

  // The stub provider surface the route touches: the cached-check, which answers the real cache's lineup and misses until a walk commits one, and a clearCache
  // that records any call in the shared event log, so a clear anywhere in the sequence is observable.
  const cache = createProviderChannelCache<DiscoveredChannel>((entry) => entry);
  const stub = {

    getCachedChannels: (): Nullable<DiscoveredChannel[]> => {

      cacheCheck(checks++).resolve();

      return cache.cached();
    },
    guideUrl: "https://" + slug + ".test/guide",
    label: slug,
    slug,
    strategy: { clearCache: (): void => { events.push("cleared"); } }
  };
  const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;

  const looked = (): ProviderModule => {

    lookup(lookups++).resolve();

    return provider;
  };

  const service: SequencedService = { cache, cacheCheck, claim: (): number => starts++, events, flagged: false, heldOverride: null, looked, lookup,
    noticeOverride: null, provider, started: (): number => starts, waits: [], walk };

  sequencedServices.set(slug, service);

  return service;
}

// The clock the sequencing route's waits for another page run on, which a row advances to run a wait's bound out, and the shutdown flag those waits read.
const sequencedClock = new TestClock();

let shuttingDown = false;

// The precaching collaborators the sequencing route reads: the stub set, on the virtual clock, with the shutdown flag a row raises.
const sequencedPrecachingDeps: PrecachingDeps = { ...stubPrecachingDeps, clock: sequencedClock, isGracefulShutdown: (): boolean => shuttingDown };

/* The sequencing route wiring: the registry lookup resolves each assertion's stub provider by slug, resolving that lookup's barrier as it answers, and the guide-page
 * session is a controllable stand-in that records the walk's start, forwards the abort signal to that walk's barrier, and runs the walk through the shared draft walk
 * against the service's real cache. The walk reads the deferred the assertion settles by hand into its draft, and its page reports closed once the session's signal
 * has aborted, which is what the guarded session's close-on-abort does to a real page - so whether a walk's read reaches the live lineup is decided by the production
 * commit rule rather than by this stand-in. The settlement is logged from a finally, so the event log carries the walk's settlement at the moment the route's own
 * await of it can first observe it. The session hands the route's afterWalk hook the walk's answer as the real one does, so the route reads whether it was the whole
 * lineup, and the recorder is a stand-in of its own, because the page here answers no classification. The stand-in walk holds no page of its service, so it never holds
 * another request back.
 *
 * The background-read lookup answers the read a row stands in for its service, and otherwise the scheduler's own record, so a row can start a real background
 * read. The held-page check and the notice are the shared page helper's own unless the row stands its own in for its service, and every wait records the bound
 * it was handed.
 */
const sequencedDeps: ServiceDiscoveryDeps = {

  armDeferredRetry: recordReattempt,
  awaitBackgroundPageNotice: async (slug: string, options: BackgroundPageNoticeOptions): Promise<boolean> => {

    const service = sequencedServices.get(slug);

    service?.waits.push(options.timeoutMs);

    return service?.noticeOverride ? service.noticeOverride(options) : awaitBackgroundPageNotice(slug, options);
  },
  getProviderBySlug: (slug: string): ProviderModule | undefined => sequencedServices.get(slug)?.looked(),
  isBackgroundPageHeld: (slug: string): boolean => sequencedServices.get(slug)?.heldOverride?.() ?? isBackgroundPageHeld(slug),
  joinBackgroundRead: (slug: string): Nullable<Promise<GuideRead>> => backgroundReads.get(slug) ?? joinBackgroundRead(slug),
  precachingDeps: sequencedPrecachingDeps,
  providerNeedsLogin: (provider: ProviderModule): boolean => sequencedServices.get(provider.slug)?.flagged ?? false,
  recordDiscoveryOutcome: async (): Promise<LoginVerdict> => "unconfirmed",
  withProviderGuidePage: async (provider, options): Promise<DiscoveredChannel[]> => {

    const service = sequencedServices.get(provider.slug)!;
    const walk = service.walk(service.claim());
    const page = { isClosed: (): boolean => options?.signal?.aborted ?? false, off: (): void => { /* No listeners. */ },
      on: (): void => { /* No listeners. */ } } as unknown as Page;

    walk.signal = options?.signal;
    options?.signal?.addEventListener("abort", (): void => walk.aborted.resolve(), { once: true });
    service.events.push("walk-started");
    walk.started.resolve();

    const answer = await walkIntoDraft({ cache: service.cache, listeners: () => ({}), page, walk: async (draft): Promise<DiscoveredChannel[]> => {

      const read = await walk.result.promise;

      for(const channel of read) {

        draft.map.set(channel.name, channel);
      }

      if(read.length > 0) {

        draft.markComplete();
      }

      return read;
    } }).finally((): void => {

      service.events.push("walk-settled");
    });

    await options?.afterWalk?.(page, answer);

    return answer.channels;
  }
};

// The macrotask boundaries a row crosses before it reads what a wake started, so every continuation the route queued has run.
const SETTLE_TURNS = 10;

/**
 * Stands a deferred in for a background read of a service, which the sequencing deps' background-read lookup answers until it settles. The record clears
 * itself as the read settles, ahead of any joiner's reaction, as precacheService's record clears before its joiners see the read's settlement.
 * @param slug - The service's slug.
 * @returns The deferred the row settles.
 */
function standInBackgroundRead(slug: string): PromiseWithResolvers<GuideRead> {

  const read = Promise.withResolvers<GuideRead>();
  const clear = (): void => {

    backgroundReads.delete(slug);
  };

  backgroundReads.set(slug, read.promise);
  void read.promise.then(clear, clear);

  return read;
}

/**
 * Holds a page of a sequenced service open through the shared page helper, on the stub browser, until the row releases it, as a session renewal's page would
 * be, or as an automatic login's attempt would be when the row names the hold the page declares. Its close is logged in the service's event log, so a row
 * reads a walk that started after it.
 * @param service - The service whose page to hold.
 * @param holdMs - The hold the page declares, or undefined for a page declaring none, as a session renewal's declares none.
 * @returns The release, and the session's settlement.
 */
function holdServicePage(service: SequencedService, holdMs?: number): { release: () => void; session: Promise<void> } {

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const held = Promise.withResolvers<void>();
  const page = {

    close: async (): Promise<void> => { service.events.push("held-page-closed"); },
    evaluateOnNewDocument: async (): Promise<void> => { /* The mute override is not under test here. */ },
    isClosed: (): boolean => false
  } as unknown as Page;
  const session = withBackgroundPage({ holdMs, holder: service.provider.signIn.id, url: service.provider.guideUrl, waitUntil: null,
    work: async (): Promise<void> => held.promise }, { ...sequencedPrecachingDeps, createDiscoveryPage: async (): Promise<Page> => page });

  return { release: (): void => held.resolve(), session };
}

function startServer(deps: ServiceDiscoveryDeps): Promise<{ port: number; server: Server }> {

  const app = express();

  setupServicesEndpoint(app, deps);

  return new Promise((resolve, reject) => {

    const server = app.listen(0, "127.0.0.1", () => {

      const address = server.address() as AddressInfo;

      resolve({ port: address.port, server });
    });

    server.on("error", reject);
  });
}

before(async () => {

  const delegating = await startServer(delegatingDeps);
  const bare = await startServer(bareDeps);
  const sequenced = await startServer(sequencedDeps);

  delegatingPort = delegating.port;
  delegatingServer = delegating.server;
  barePort = bare.port;
  bareServer = bare.server;
  sequencedPort = sequenced.port;
  sequencedServer = sequenced.server;
});

after(async () => {

  await closeServer(delegatingServer);
  await closeServer(bareServer);
  await closeServer(sequencedServer);
});

beforeEach(() => {

  gotoUrls.length = 0;
  overlayHandlingCalls.length = 0;
  pageEvents.length = 0;
  reattempts.length = 0;
});

describe("setupServicesEndpoint - discovery delegates to the real guarded guide-page session", () => {

  test("drives withProviderGuidePage end-to-end: mute before navigation, the discovery poll, the guide goto, the page close, and the sorted response", async () => {

    /* Traced path: the injected getProviderBySlug resolves the stub, the empty cache skips the warm-cache short-circuit, and runDiscovery hands the walk to the real
     * withProviderGuidePage. The checks that would fail against a route that inlined the page lifecycle rather than delegating: the mute override is installed
     * before the guide navigation, exactly one poll launches under the discovery phase, the navigation targets the provider's guideUrl, the page is closed on cleanup,
     * and the response carries the walk's channels sorted by name. None of these effects exist outside withProviderGuidePage.
     */
    const res = await fetch(urlFor(delegatingPort, serviceChannelsPath(DRIVEN_SLUG)));
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the discovery request succeeds");
    assert.equal(overlayHandlingCalls.length, 1, "exactly one overlay poll was launched by the helper");

    const firstPoll = overlayHandlingCalls[0];

    assert.ok(firstPoll, "the overlay poll was recorded");
    assert.equal(firstPoll.phase, "discovery", "the guide walk runs under the discovery phase");
    assert.ok(pageEvents.includes("mute") && (pageEvents.indexOf("mute") < pageEvents.indexOf("goto")), "the mute override installs before navigation");
    assert.ok(pageEvents.indexOf("poll:discovery") < pageEvents.indexOf("goto"), "the discovery poll launches before navigation");
    assert.deepEqual(gotoUrls, [STUB_GUIDE_URL], "the navigation targets the provider's guideUrl");
    assert.ok(pageEvents.includes("close"), "the helper closes the page on cleanup");
    assert.deepEqual(body.map((c) => c.name), [ "AMC", "Bravo" ], "the response carries the walk's channels, sorted by name");
  });
});

describe("setupServicesEndpoint - the delegation checks actually tell delegation apart", () => {

  test("a route wired to a non-delegating guide-page session produces none of the real helper's page-lifecycle effects", async () => {

    // Control: bareDeps.withProviderGuidePage returns the walk's channels without the real helper's page lifecycle. This stands in for a route that inlined a bare
    // page lifecycle instead of delegating. The response still carries the channels sorted (runDiscovery sorts regardless of who walked), so the sorted body alone
    // cannot tell delegation from non-delegation - only the page-lifecycle effects can, which is exactly why the positive test asserts them. Their absence here proves
    // those checks genuinely detect delegation rather than passing vacuously.
    const res = await fetch(urlFor(barePort, serviceChannelsPath(DRIVEN_SLUG)));
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the discovery request still succeeds against the non-delegating session");
    assert.deepEqual(body.map((c) => c.name), [ "AMC", "Bravo" ], "the response is sorted regardless of who walked, so the body cannot tell delegation apart");
    assert.equal(overlayHandlingCalls.length, 0, "a non-delegating session launches no discovery poll");
    assert.deepEqual(gotoUrls, [], "a non-delegating session performs no guide navigation");
    assert.deepEqual(pageEvents, [], "a non-delegating session touches no page: no mute, no goto, no close");
  });
});

describe("setupServicesEndpoint - a refresh replaces the walk in flight, and only a completed read replaces the lineup", () => {

  test("answers the refresh from the replacement walk, which starts at once when the aborted walk holds no page, and the aborted walk's late read never reaches " +
    "the live lineup", async (t) => {

    // An abort is not a read that failed, so nothing on its path warns: the warnings are counted from the row's start, through the aborted walk's own request
    // following the replacement.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const slug = "stub-sequencing-settle";
    const service = registerSequencedService(slug);
    const doomed = service.walk(0);
    const replacement = service.walk(1);

    /* Traced path: the first request creates the in-flight entry and its walk; the refresh request aborts that entry and registers a replacement that walks at
     * once, with nothing to clear, and nothing to wait for because the stand-in walk holds no page of its service; a real walk's page holds the replacement until
     * it closes, which the held-page rows read. The barriers make this a claim about ordering rather than about timing - the first proves the doomed walk is in
     * flight before the refresh is dispatched, and the second proves the replacement started while the doomed walk had not yet settled.
     */
    const doomedResponse = fetch(sequencedUrl(slug));

    await doomed.started.promise;

    const refreshResponse = fetch(sequencedUrl(slug, { refresh: true }));

    await doomed.aborted.promise;
    await replacement.started.promise;

    assert.deepEqual(service.events, [ "walk-started", "walk-started" ], "the replacement started before the aborted walk settled, and nothing was cleared");

    replacement.result.resolve(SEQUENCED_CHANNELS);

    const refreshRes = await refreshResponse;
    const refreshBody = await refreshRes.json() as DiscoveredChannel[];

    assert.equal(refreshRes.status, 200, "the refresh request succeeds");
    assert.equal(refreshRes.headers.get("x-prismcast-refresh"), null, "unmarked, since its read completed");
    assert.deepEqual(refreshBody.map((c) => c.name), ["TNT"], "the refresh is answered by the replacement walk it registered");

    /* The aborted walk's read completes after the replacement has settled. Its page closed with the abort, so its draft never commits, and the walk settles as
     * an abort whatever it read, so the request that started it follows the entry the refresh started in its place, already settled, and is answered with that
     * entry's read.
     */
    doomed.result.resolve(DOOMED_CHANNELS);

    const doomedRes = await doomedResponse;
    const doomedBody = await doomedRes.json() as DiscoveredChannel[];

    assert.equal(doomedRes.status, 200, "the aborted walk's own request succeeds");
    assert.deepEqual(doomedBody.map((c) => c.name), ["TNT"], "answered with the replacement walk's read");
    assert.deepEqual(service.cache.cached()?.map((c) => c.name), ["TNT"], "and the live lineup is still the replacement's");
    assert.ok(!service.events.includes("cleared"), "no request cleared the cache");
    assert.equal(warn.mock.calls.length, 0, "and the abort warned nothing");
  });

  test("a request arriving behind the abort joins the replacement walk rather than starting its own", async () => {

    const slug = "stub-sequencing-piggyback";
    const service = registerSequencedService(slug);
    const doomed = service.walk(0);
    const replacement = service.walk(1);
    const doomedResponse = fetch(sequencedUrl(slug));

    await doomed.started.promise;

    const refreshResponse = fetch(sequencedUrl(slug, { refresh: true }));

    await doomed.aborted.promise;

    /* The late request is dispatched only after the abort has provably run, so the only in-flight state it can find is what the refresh left behind. Its
     * cached-check barrier proves its handler reached the coalesce block: a non-refresh request runs from that check into the coalesce block with nothing to await
     * in between, and there it finds the replacement the refresh put in the map in the abort's own turn - the walk count proves it joined that walk instead of
     * starting one of its own.
     */
    const lateResponse = fetch(sequencedUrl(slug));

    await service.cacheCheck(1).promise;

    /* The aborted walk then fails while the replacement runs, and the request that started it follows the running replacement too. One drained turn of the event
     * loop sets that ordering: the failure's settlement runs through the draft walk, the stub's settlement record, the route's abort mapping and the request's
     * catch to the replacement's await, none of which waits on a timer or on I/O, so the turn ends with the aborted walk settled and the replacement still
     * unresolved, which the event log reads back.
     */
    doomed.result.reject(new Error("Discovery aborted."));

    await immediate();

    assert.deepEqual(service.events, [ "walk-started", "walk-started", "walk-settled" ], "the aborted walk settled while the replacement still ran");

    await replacement.started.promise;

    replacement.result.resolve(SEQUENCED_CHANNELS);

    const [ doomedRes, refreshRes, lateRes ] = await Promise.all([ doomedResponse, refreshResponse, lateResponse ]);
    const [ doomedBody, , lateBody ] = await Promise.all([ doomedRes.json() as Promise<DiscoveredChannel[]>, refreshRes.json(),
      lateRes.json() as Promise<DiscoveredChannel[]> ]);

    assert.equal(doomedRes.status, 200, "the aborted walk's own request succeeds");
    assert.deepEqual(doomedBody.map((c) => c.name), ["TNT"], "answered by the replacement walk");
    assert.equal(lateRes.status, 200, "the late request succeeds");
    assert.deepEqual(lateBody.map((c) => c.name), ["TNT"], "the late request is answered by the replacement walk");
    assert.equal(service.started(), 2, "the late request joined the replacement instead of starting a third walk");

    // Joining the replacement means leaving it alone: a piggybacking request takes the walk's result and never cancels the walk it joined, so the replacement's
    // signal staying quiet is part of what this assertion claims. The signal's own state is what answers that, because a cancellation landing before the walk starts
    // would never reach a listener the walk registers afterward.
    assert.ok(replacement.signal, "the replacement walk received an abort signal");
    assert.equal(replacement.signal.aborted, false, "the replacement walk was never cancelled by the request that piggybacked on it");
    assert.deepEqual(reattempts, [], "the aborted walk's rejection armed no re-attempt, and neither did the replacement's read");
  });

  test("a walk a refresh aborted earns no re-attempt when it comes back empty, and the replacement's own empty walk earns one", async () => {

    const slug = "stub-sequencing-reattempt";
    const service = registerSequencedService(slug);
    const doomed = service.walk(0);
    const replacement = service.walk(1);
    const doomedResponse = fetch(sequencedUrl(slug));

    await doomed.started.promise;

    const refreshResponse = fetch(sequencedUrl(slug, { refresh: true }));

    await doomed.aborted.promise;
    await replacement.started.promise;

    // The aborted walk finds nothing after its abort, which says nothing about the provider; the replacement's walk then finds nothing too, which is a failed read.
    doomed.result.resolve([]);
    replacement.result.resolve([]);

    const [ doomedRes, refreshRes ] = await Promise.all([ doomedResponse, refreshResponse ]);

    await Promise.all([ doomedRes.json(), refreshRes.json() ]);

    assert.deepEqual(reattempts, [[ slug, "incomplete" ]], "only the replacement's own empty walk armed the re-attempt");
  });

  test("a refresh never clears the held lineup, which answers a request that arrives while the refresh walks", async () => {

    const slug = "stub-sequencing-cold";
    const service = registerSequencedService(slug);
    const held = service.cache.refresh();

    // The service holds a lineup before the refresh, committed the way a completed walk commits one.
    held.map.set("Held", { channelSelector: "Held", name: "Held" });
    held.markComplete();
    held.commit();

    const walk = service.walk(0);
    const response = fetch(sequencedUrl(slug, { refresh: true }));

    await walk.started.promise;

    const duringRes = await fetch(sequencedUrl(slug));
    const duringBody = await duringRes.json() as DiscoveredChannel[];

    assert.deepEqual(duringBody.map((c) => c.name), ["Held"], "a request arriving while the refresh walks is answered from the held lineup");
    assert.equal(service.started(), 1, "without a walk of its own");
    assert.deepEqual(service.events, ["walk-started"], "and nothing cleared the lineup");

    walk.result.resolve(SEQUENCED_CHANNELS);

    const res = await response;
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the refresh request succeeds");
    assert.deepEqual(body.map((c) => c.name), ["TNT"], "the response carries the fresh walk's channels");
    assert.deepEqual(service.cache.cached()?.map((c) => c.name), ["TNT"], "which replaced the held lineup");
  });
});

/* A request that would walk the guide - one with nothing cached, or a refresh - joins the background read of its service in progress rather than opening a
 * second page of the same guide. Each row stands a promise in for its service's background read and settles it by hand. Where a row expects no walk of the
 * request's own, it settles that walk's result up front anyway, so a route that walked instead of joining answers the walk's channels and fails the row's
 * assertions rather than leaving its request waiting.
 */
describe("setupServicesEndpoint - a request that would walk the guide joins the background read of its service", () => {

  test("answers the background read in progress, sorted, without a walk of its own, and leaves the read's own array as it returned it", async () => {

    const slug = "stub-join-answer";
    const service = registerSequencedService(slug);
    const background = standInBackgroundRead(slug);
    const read = [...UNSORTED_CHANNELS];

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug));

    // The cached-check proves the request reached its join before the background read lands.
    await service.cacheCheck(0).promise;

    background.resolve({ channels: read, complete: true, verdict: "confirmed" });

    const res = await response;
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the joined request succeeds");
    assert.deepEqual(body.map((c) => c.name), [ "AMC", "Bravo" ], "answered with the background read's channels, sorted by name");
    assert.equal(service.started(), 0, "without a walk of its own");
    assert.deepEqual(read.map((c) => c.name), [ "Bravo", "AMC" ], "and the background read's own array keeps the order the read returned");
    assert.deepEqual(reattempts, [], "a joined read arms no re-attempt");
  });

  test("a background read a stream stopped sends the request to a walk of its own", async () => {

    const slug = "stub-join-stopped";
    const service = registerSequencedService(slug);
    const background = standInBackgroundRead(slug);

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    background.reject(new DiscoveryWalkStoppedError(slug));

    const res = await response;
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the request succeeds");
    assert.deepEqual(body.map((c) => c.name), ["TNT"], "answered with its own walk's channels, since the stopped read read nothing");
    assert.equal(service.started(), 1, "having walked the guide once for itself");
  });

  test("a background read that fails answers the joined request with its failure, as a failed walk's is", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* The failure's warning is read from the mock's calls. */ });
    const slug = "stub-join-failed";
    const service = registerSequencedService(slug);
    const background = standInBackgroundRead(slug);

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    background.reject(new Error("The guide failed to render."));

    const res = await response;
    const body = await res.json() as { error: string };

    assert.equal(res.status, 500, "the read's failure is the answer");
    assert.match(body.error, /The guide failed to render/, "naming the read's own error");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "Channel discovery failed for %s: %s.", slug, "The guide failed to render" ]],
      "logged as every discovery failure the route answers is");
    assert.equal(service.started(), 0, "without a walk of its own");
    assert.deepEqual(reattempts, [], "and the background read's failure arms nothing here, its own policy applying where it ran");
  });

  test("a refresh answers the background read in progress, sorted, without a walk of its own", async () => {

    const slug = "stub-join-refresh";
    const service = registerSequencedService(slug);
    const background = standInBackgroundRead(slug);

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug, { refresh: true }));

    // The refresh's lookup proves its handler has joined the read, and only then does the read land.
    await service.lookup(0).promise;

    assert.equal(service.started(), 0, "the refresh opened no page beside the read in progress");

    background.resolve({ channels: UNSORTED_CHANNELS, complete: true, verdict: "confirmed" });

    const res = await response;
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the refresh succeeds");
    assert.equal(res.headers.get("x-prismcast-refresh"), null, "unmarked, since the read it shared completed");
    assert.deepEqual(body.map((c) => c.name), [ "AMC", "Bravo" ], "answered with the background read's channels, sorted by name");
    assert.equal(service.started(), 0, "without a walk of its own");
    assert.deepEqual(reattempts, [], "and a joined read arms no re-attempt");
  });

  test("a refresh that aborts a joined request's entry joins the same read, answers each request from it, and arms nothing", async () => {

    const slug = "stub-join-aborted";
    const service = registerSequencedService(slug);
    const background = standInBackgroundRead(slug);

    // Every walk a request of this row could start answers at once, so a route that walks where it should join answers the row's assertions rather than leaving a
    // request waiting.
    service.walk(0).result.resolve(SEQUENCED_CHANNELS);
    service.walk(1).result.resolve(SEQUENCED_CHANNELS);

    const joinedResponse = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    const refreshResponse = fetch(sequencedUrl(slug, { refresh: true }));

    // The refresh's lookup proves its handler has aborted the joined entry and joined the read itself, and only then does the background read land.
    await service.lookup(1).promise;

    assert.equal(service.started(), 0, "neither request opened a page beside the read in progress");

    background.resolve({ channels: UNSORTED_CHANNELS, complete: true, verdict: "confirmed" });

    const [ joinedRes, refreshRes ] = await Promise.all([ joinedResponse, refreshResponse ]);
    const [ joinedBody, refreshBody ] = await Promise.all([ joinedRes.json() as Promise<DiscoveredChannel[]>, refreshRes.json() as Promise<DiscoveredChannel[]> ]);

    assert.equal(joinedRes.status, 200, "the joined request succeeds");
    assert.deepEqual(joinedBody.map((c) => c.name), [ "AMC", "Bravo" ], "answered from the read the refresh joined in its entry's place");
    assert.deepEqual(refreshBody.map((c) => c.name), [ "AMC", "Bravo" ], "as the refresh is");
    assert.equal(service.started(), 0, "with no walk of any request's own");
    assert.deepEqual(reattempts, [], "and the abort of the joined entry is no read failure, so it arms nothing");
  });
});

/* A read the recorder judged logged out carries the login header, and the flag that a service needs a login answers a request only while no read of the
 * service runs. Each row flags its service or stands a background read in for it, and reads what the request is answered with and whether it walked.
 */
describe("setupServicesEndpoint - the login answer never pre-empts a read already running", () => {

  test("a joined background read the recorder judged logged out answers its channels with the login header", async () => {

    const slug = "stub-login-joined";
    const service = registerSequencedService(slug);
    const background = standInBackgroundRead(slug);

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    background.resolve({ channels: [], complete: false, verdict: "loggedOut" });

    const res = await response;

    assert.equal(res.status, 200, "the joined request succeeds");
    assert.deepEqual(await res.json(), [], "answered with the read's own empty list");
    assert.equal(res.headers.get("x-prismcast-login"), "needed", "marked as needing a login, from the read's own verdict");
    assert.equal(service.started(), 0, "without a walk of its own");
  });

  test("a request for a flagged service while a background read of it runs joins that read and answers the read's verdict", async () => {

    const slug = "stub-login-flagged-join";
    const service = registerSequencedService(slug);
    const background = standInBackgroundRead(slug);

    service.flagged = true;
    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    // The read finds the login completed, which is the answer a request the flag pre-empted would never see.
    background.resolve({ channels: UNSORTED_CHANNELS, complete: true, verdict: "confirmed" });

    const res = await response;
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the request succeeds");
    assert.deepEqual(body.map((c) => c.name), [ "AMC", "Bravo" ], "answered with the read's channels rather than the flag's empty list");
    assert.equal(res.headers.get("x-prismcast-login"), null, "and unmarked, since the read confirmed the login");
    assert.equal(service.started(), 0, "without a walk of its own");
  });

  test("a request for a flagged service while a refresh's own walk of it runs coalesces onto that walk and answers its read", async () => {

    const slug = "stub-login-flagged-coalesce";
    const service = registerSequencedService(slug);
    const walk = service.walk(0);

    service.flagged = true;

    // A refresh reads the guide whatever the flag says, so the refresh's walk is the read in flight when the second request arrives.
    const refreshResponse = fetch(sequencedUrl(slug, { refresh: true }));

    await walk.started.promise;

    const response = fetch(sequencedUrl(slug));

    // The cached-check proves the second request reached the coalesce block, where it finds the refresh's entry.
    await service.cacheCheck(0).promise;

    walk.result.resolve(SEQUENCED_CHANNELS);

    const [ refreshRes, res ] = await Promise.all([ refreshResponse, response ]);
    const [ refreshBody, body ] = await Promise.all([ refreshRes.json() as Promise<DiscoveredChannel[]>, res.json() as Promise<DiscoveredChannel[]> ]);

    assert.deepEqual(refreshBody.map((c) => c.name), ["TNT"], "the refresh is answered by its walk");
    assert.deepEqual(body.map((c) => c.name), ["TNT"], "and so is the flagged request coalesced onto it, rather than by the flag's empty list");
    assert.equal(res.headers.get("x-prismcast-login"), null, "unmarked, since the walk's read was not judged logged out");
    assert.equal(service.started(), 1, "one walk answered the refresh and the coalesced request");
  });
});

/* A request that would walk the guide never opens a page of its service beside another page of it that is open or opening. Most rows hold a real page of the
 * service open through the shared page helper, so the held state and the notice are the helper's own; the rows that need an order no real page gives stand
 * the held state or the notice in for their service. The wait's bound runs on the sequencing route's virtual clock. Every row settles its walks' results up
 * front, so a route that opened where it should wait or join answers the walk's channels and fails the row's assertions rather than leaving a request waiting,
 * and a row whose wake could fail reads what the wake started before it awaits a response.
 */
describe("setupServicesEndpoint - a request that would walk the guide waits for another page of its service to close", () => {

  test("a refresh while another page of its service is open waits for that page to close, then walks once", async () => {

    const slug = "stub-held-close";
    const service = registerSequencedService(slug);
    const holding = holdServicePage(service);

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug, { refresh: true }));

    await service.lookup(0).promise;

    assert.equal(service.started(), 0, "the refresh opened nothing beside the open page");
    assert.deepEqual(service.waits, [heldPageWaitMs()], "and waited for it, for the full bound");

    holding.release();
    await holding.session;
    await settle(SETTLE_TURNS);

    assert.equal(service.started(), 1, "the page's close woke the refresh, which walked once");

    const res = await response;
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the refresh succeeds");
    assert.deepEqual(body.map((c) => c.name), ["TNT"], "answered from its own walk");
    assert.deepEqual(service.events, [ "held-page-closed", "walk-started", "walk-settled" ], "which started only after the other page had closed");
  });

  test("a refresh waiting on another page of its service joins a background read that starts meanwhile, and answers from it", async (t) => {

    t.mock.method(LOG, "info", () => { /* The background read's timing line is not under test here. */ });

    const slug = "stub-held-join";
    const service = registerSequencedService(slug);
    const holding = holdServicePage(service);
    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    // The read the scheduler runs: the service's guide walked through the real precacheService, whose validator rejects it on a page that decides nothing, so
    // its outcome writes nothing.
    const readerStub = { discoverChannels: async (): Promise<GuideLineup> => ({ channels: await gate.promise, complete: true }), guideUrl: service.provider.guideUrl,
      handlesOwnNavigation: true, label: slug, slug, strategy: {}, validatePrecache: (): boolean => false };
    const reader = { ...readerStub, signIn: makeSignIn(readerStub) } as unknown as ProviderModule;

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug, { refresh: true }));

    await service.lookup(0).promise;

    assert.equal(service.waits.length, 1, "precondition: the refresh is waiting on the open page");

    // The read records itself as it starts, beside the page still open, and its record gives the service's notice.
    const background = precacheService(reader, {}, sequencedPrecachingDeps);

    await settle(SETTLE_TURNS);

    assert.equal(service.started(), 0, "the woken refresh opened no page of its own");

    gate.resolve(UNSORTED_CHANNELS);
    await background;
    await settle(SETTLE_TURNS);

    // Running the bound out turns a wait the notice failed to end into a busy answer the row reads, rather than a request left waiting.
    sequencedClock.advance(heldPageWaitMs());

    const res = await response;
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the refresh succeeds");
    assert.deepEqual(body.map((c) => c.name), [ "AMC", "Bravo" ], "answered from the background read it joined, sorted by name");
    assert.equal(service.started(), 0, "with no walk of its own");
    assert.deepEqual(reattempts, [], "and the joined read armed nothing");

    holding.release();
    await holding.session;
  });

  test("a refresh whose wait outlasts the bound fails as busy, opening nothing and arming nothing, the bound standing at a raised navigation timeout", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* The failure's warning is read from the mock's calls. */ });
    const original = CONFIG.streaming.navigationTimeout;
    const slug = "stub-held-busy";
    const service = registerSequencedService(slug);
    const holding = holdServicePage(service);

    try {

      CONFIG.streaming.navigationTimeout = 20000;
      service.walk(0).result.resolve(SEQUENCED_CHANNELS);

      const response = fetch(sequencedUrl(slug, { refresh: true }));

      await service.lookup(0).promise;

      // The renewal page a channel browser read waits beside loads under the document load's ceiling, which no navigation timeout moves, so neither does the bound.
      assert.deepEqual(service.waits, [125000],
        "the wait took the bound the load ceiling, the longest declared hold and the margin give, whatever the navigation timeout");

      sequencedClock.advance(124999);
      await settle(SETTLE_TURNS);

      assert.equal(service.started(), 0, "the refresh still waits a moment short of the bound");

      sequencedClock.advance(1);

      const res = await response;
      const body = await res.json() as { error: string };

      assert.equal(res.status, 500, "the wait that ran out is a failed read, with no lineup held to fall back on");
      assert.equal(body.error, "Channel discovery failed: Another page of " + slug + " stayed open for 125 seconds.", "naming the bound in force");
      assert.equal(warn.mock.callCount(), 1, "logged as every discovery failure the route answers is");
      assert.equal(service.started(), 0, "with no page opened");
      assert.deepEqual(reattempts, [], "and no re-attempt armed, since no walk ran");
    } finally {

      CONFIG.streaming.navigationTimeout = original;
      holding.release();
      await holding.session;
    }
  });

  test("a refresh beside an automatic login's page fails as busy at the bound, the hold that page declares lengthening no channel browser wait", async () => {

    const slug = "stub-held-attempt";
    const service = registerSequencedService(slug);
    const holding = holdServicePage(service, ATTEMPT_CAP_MS);

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug, { refresh: true }));

    await service.lookup(0).promise;

    assert.deepEqual(service.waits, [heldPageWaitMs()], "the wait took the bound, whatever hold the page declared");

    sequencedClock.advance(heldPageWaitMs());
    await settle(SETTLE_TURNS);

    // The page closes only once the bound has run out, so a wait that read the declared hold would walk at the close rather than fail.
    holding.release();
    await holding.session;

    const res = await response;
    const body = await res.json() as { error: string };

    assert.equal(res.status, 500, "the wait ran out at the bound with the attempt's page still open, a failed read");
    assert.equal(body.error, "Channel discovery failed: Another page of " + slug + " stayed open for " + String(heldPageWaitMs() / 1000) + " seconds.",
      "naming the bound");
    assert.equal(service.started(), 0, "with no page opened");
  });

  test("a wait a notice ends while the service is still held waits again only for what the deadline leaves", async () => {

    const slug = "stub-held-deadline";
    const service = registerSequencedService(slug);
    const notices: PromiseWithResolvers<boolean>[] = [];

    // The service reads held throughout, and each wait answers when the row says, as a notice that finds the service held again by the time its waiter reads it.
    service.heldOverride = (): boolean => true;
    service.noticeOverride = async (): Promise<boolean> => {

      const notice = Promise.withResolvers<boolean>();

      notices.push(notice);

      return notice.promise;
    };
    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug, { refresh: true }));

    await service.lookup(0).promise;

    sequencedClock.advance(30000);
    notices[0]?.resolve(true);
    await settle(SETTLE_TURNS);

    assert.deepEqual(service.waits, [ heldPageWaitMs(), heldPageWaitMs() - 30000 ], "the second wait took only what the first one's deadline left");

    notices[1]?.resolve(false);

    const res = await response;

    assert.equal(res.status, 500, "and its lapse failed the read as busy");
    await res.json();
    assert.equal(service.started(), 0, "with no page opened");
  });

  test("a read that joins a background read and finds a page held once it stops waits the full bound, the join spending none of it", async () => {

    const slug = "stub-held-after-join";
    const service = registerSequencedService(slug);
    const background = standInBackgroundRead(slug);
    const notices: PromiseWithResolvers<boolean>[] = [];

    let held = false;

    service.heldOverride = (): boolean => held;
    service.noticeOverride = async (): Promise<boolean> => {

      const notice = Promise.withResolvers<boolean>();

      notices.push(notice);

      return notice.promise;
    };
    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    // The join lasts most of a minute, a page of the service opens meanwhile, and then a stream stops the read.
    sequencedClock.advance(50000);
    held = true;
    background.reject(new DiscoveryWalkStoppedError(slug));
    await settle(SETTLE_TURNS);

    assert.deepEqual(service.waits, [heldPageWaitMs()], "the wait after the join took the full bound");

    notices[0]?.resolve(false);

    const res = await response;

    assert.equal(res.status, 500, "and its lapse failed the read as busy");
    await res.json();
    assert.equal(service.started(), 0, "with no page opened");
  });

  test("a join between two waits clears the deadline the first wait set, so the wait after it takes the full bound", async () => {

    const slug = "stub-held-join-between";
    const service = registerSequencedService(slug);
    const notices: PromiseWithResolvers<boolean>[] = [];

    // The service reads held throughout, and each wait answers when the row says, so the clock runs during the first wait and during the join.
    service.heldOverride = (): boolean => true;
    service.noticeOverride = async (): Promise<boolean> => {

      const notice = Promise.withResolvers<boolean>();

      notices.push(notice);

      return notice.promise;
    };
    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug, { refresh: true }));

    await service.lookup(0).promise;

    assert.deepEqual(service.waits, [heldPageWaitMs()], "the first wait took the full bound");

    // Part of the first wait passes, and then a background read starts, whose record wakes the refresh into a join.
    sequencedClock.advance(30000);

    const background = standInBackgroundRead(slug);

    notices[0]?.resolve(true);
    await settle(SETTLE_TURNS);

    assert.equal(service.waits.length, 1, "the woken refresh joined the read rather than waiting again");

    // The join lasts a while, and then a stream stops the read with the page still held.
    sequencedClock.advance(20000);
    background.reject(new DiscoveryWalkStoppedError(slug));
    await settle(SETTLE_TURNS);

    assert.deepEqual(service.waits, [ heldPageWaitMs(), heldPageWaitMs() ], "the wait after the join took the full bound, not what the first deadline left");

    notices[1]?.resolve(false);

    const res = await response;
    const body = await res.json() as { error: string };

    assert.equal(res.status, 500, "and its lapse failed the read as busy");
    assert.equal(body.error, "Channel discovery failed: Another page of " + slug + " stayed open for " + String(heldPageWaitMs() / 1000) + " seconds.",
      "naming the full bound");
    assert.equal(service.started(), 0, "with no page opened");
  });

  test("a wait that lapses as the other page closes walks rather than failing as busy", async () => {

    const slug = "stub-held-lapse-close";
    const service = registerSequencedService(slug);
    const notice = Promise.withResolvers<boolean>();

    let held = true;

    service.heldOverride = (): boolean => held;
    service.noticeOverride = async (): Promise<boolean> => notice.promise;
    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug, { refresh: true }));

    await service.lookup(0).promise;

    assert.equal(service.waits.length, 1, "precondition: the refresh waits on the held page");

    // The bound runs out as the other page closes, so the wait answers false with the service already free.
    held = false;
    notice.resolve(false);

    const res = await response;
    const body = await res.json() as DiscoveredChannel[];

    assert.equal(res.status, 200, "the refresh succeeds rather than failing as busy");
    assert.deepEqual(body.map((c) => c.name), ["TNT"], "answered from its own walk");
    assert.equal(service.started(), 1, "which it started once");
    assert.equal(service.waits.length, 1, "after its one wait");
  });

  test("a read with nothing cached that falls through a stopped background read waits for a page of the service still open, then walks", async () => {

    const slug = "stub-held-fall-through";
    const service = registerSequencedService(slug);
    const background = standInBackgroundRead(slug);
    const holding = holdServicePage(service);

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    background.reject(new DiscoveryWalkStoppedError(slug));
    await settle(SETTLE_TURNS);

    assert.equal(service.started(), 0, "the read the stop sent on opened nothing beside the open page");
    assert.deepEqual(service.waits, [heldPageWaitMs()], "and waited for it");

    holding.release();
    await holding.session;
    await settle(SETTLE_TURNS);

    assert.equal(service.started(), 1, "the page's close woke it, and it walked once");

    const res = await response;
    const body = await res.json() as DiscoveredChannel[];

    assert.deepEqual(body.map((c) => c.name), ["TNT"], "answered from its own walk");
  });

  test("a refresh that aborts a waiting request's entry is followed there by that request, and one walk answers each once the page closes", async () => {

    const slug = "stub-held-abort";
    const service = registerSequencedService(slug);
    const holding = holdServicePage(service);

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);
    service.walk(1).result.resolve(SEQUENCED_CHANNELS);

    const waitingResponse = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    const refreshResponse = fetch(sequencedUrl(slug, { refresh: true }));

    await service.lookup(1).promise;

    assert.equal(service.waits.length, 2, "precondition: the refresh waits on the open page too");

    holding.release();
    await holding.session;
    await settle(SETTLE_TURNS);

    assert.equal(service.started(), 1, "the page's close woke the refresh alone, which walked once");

    const [ waitingRes, refreshRes ] = await Promise.all([ waitingResponse, refreshResponse ]);
    const [ waitingBody, refreshBody ] = await Promise.all([ waitingRes.json() as Promise<DiscoveredChannel[]>,
      refreshRes.json() as Promise<DiscoveredChannel[]> ]);

    assert.equal(waitingRes.status, 200, "the aborted request succeeds");
    assert.deepEqual(waitingBody.map((c) => c.name), ["TNT"], "answered from the refresh's walk, which it followed");
    assert.deepEqual(refreshBody.map((c) => c.name), ["TNT"], "as the refresh is");
    assert.deepEqual(reattempts, [], "and the abort armed nothing");
  });

  test("a waiting request a notice wakes in the turn a refresh aborts it opens no page, and follows the refresh", async () => {

    const slug = "stub-held-notice-abort";
    const service = registerSequencedService(slug);

    let held = true;

    // The wait answers true from the abort itself, so its answer lands with the signal already aborted, as a notice queued ahead of an abort's rejection does,
    // and the page reads closed from that moment.
    service.heldOverride = (): boolean => held;
    service.noticeOverride = async ({ signal }): Promise<boolean> => {

      const notice = Promise.withResolvers<boolean>();

      signal.addEventListener("abort", (): void => {

        held = false;
        notice.resolve(true);
      }, { once: true });

      return notice.promise;
    };
    service.walk(0).result.resolve(SEQUENCED_CHANNELS);
    service.walk(1).result.resolve(SEQUENCED_CHANNELS);

    const waitingResponse = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    const refreshResponse = fetch(sequencedUrl(slug, { refresh: true }));
    const [ waitingRes, refreshRes ] = await Promise.all([ waitingResponse, refreshResponse ]);
    const [ waitingBody, refreshBody ] = await Promise.all([ waitingRes.json() as Promise<DiscoveredChannel[]>,
      refreshRes.json() as Promise<DiscoveredChannel[]> ]);

    assert.deepEqual(waitingBody.map((c) => c.name), ["TNT"], "the woken request answered from the refresh's walk");
    assert.deepEqual(refreshBody.map((c) => c.name), ["TNT"], "as the refresh did");
    assert.equal(service.started(), 1, "and the woken request read its aborted signal before opening anything");
  });

  test("a shutdown during a wait fails the read at debug once the page closes, with nothing walked", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* The failure's line is read from the mock's calls. */ });
    const warn = t.mock.method(LOG, "warn", () => { /* Any warning is read from the mock's calls. */ });
    const slug = "stub-held-shutdown";
    const service = registerSequencedService(slug);
    const holding = holdServicePage(service);

    service.walk(0).result.resolve(SEQUENCED_CHANNELS);

    const response = fetch(sequencedUrl(slug));

    await service.cacheCheck(0).promise;

    assert.equal(service.waits.length, 1, "precondition: the request waits on the open page");

    shuttingDown = true;

    try {

      // The shutdown's stop closes the open page, whose release wakes the request into the shutdown.
      holding.release();
      await holding.session;
      await settle(SETTLE_TURNS);

      assert.equal(service.started(), 0, "the woken request opened no page during the shutdown");

      // Running the bound out ends a wait the notice failed to end, so a lost wake leaves no request waiting past the row.
      sequencedClock.advance(heldPageWaitMs());

      const res = await response;
      const body = await res.json() as { error: string };

      assert.equal(res.status, 500, "the declined read is a failed read, with no lineup held to fall back on");
      assert.equal(body.error, "Channel discovery failed: PrismCast is shutting down, so the channel list for " + slug + " was not read.", "naming the shutdown");
      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Channel discovery failed for %s: %s.") && (call.arguments[2] === slug)),
        "logged at debug");
      assert.equal(warn.mock.callCount(), 0, "and warned nothing");
      assert.deepEqual(reattempts, [], "and armed nothing");
    } finally {

      shuttingDown = false;
    }
  });
});
