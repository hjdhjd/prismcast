/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * precaching.revalidation.test.ts: Unit tests for the check after a login window closes (requestLoginCheck), the window syncs around a discovery walk, and the
 * guarded guide-page session (withProviderGuidePage) in lineup/guideWalk.ts, with the check an automatic login asks for (requestAutomaticLoginCheck) read beside the
 * check after a login window closes. Running a login check or a guide-page walk drives getCurrentBrowser/newPage, which would launch a real Chrome; precaching accepts
 * its browser accessors, provider-registry lookups, and the discovery-phase overlay-poll launcher as an injected PrecachingDeps parameter, so we substitute stubs at
 * that PrecachingDeps injection point and never drive a browser. The injected startOverlayHandling stub records each poll's options, so the guide-page tests observe
 * the discovery phase and its abort timing without a live poll. The health and login modules are real - state assertions go through getSignInState, and login
 * mode is driven through the real startLoginMode/clearLoginState with stub accessors. A login check tells its observer where it stands, and the rows that read a
 * check install an observer that records each report.
 *
 * The same injection point carries two further surfaces: the lineup write the discovery-outcome recorder performs, observed rather than executed, and the
 * incomplete-walk retry the guarded session owns, whose rows drive a stub page that records what it was asked to do and a provider whose successive walks are scripted.
 *
 * It carries the clock as well. Every timer the scheduler arms - the settle delay before a cycle, the deferred re-attempt, and each walk's deadline - runs on
 * deps.clock, so a row drives the whole schedule by advancing one TestClock and reads what was armed off that clock's ledger. An empty walk's page
 * classification and a walk's login watch arm their timers on the same clock, so a row reading the schedule reads it by value through scheduleOf. The health
 * store's debounced flush runs on a clock of its own, established in each describe, so it arms nothing on the platform and nothing on the ledger these rows read.
 *
 * The same port carries the browser-connected check, which the rows set to stand a browser up or take it away, and a browser acquisition the rows count, so a row
 * proves that the walk a request asks for happens and that no walk ever acquires a browser the check found gone. It carries the busy gates as well - the stream
 * registry's count, the capture impairment, and the registration subscription, whose listeners a row fires the way registerStream does - and the provider
 * registry's slugs, which the stubs answer from the providers a row registers, in the order it registers them. Which of those providers are in use is the real
 * rule's answer, read from the real service list and health store, so each row states the list or the login state its pass reads.
 *
 * The reads a user asks for run through the same port. Their rows queue reads directly, and drive the service list's own observer with saves of the list
 * written to a temporary data directory; the one row that reads a channel browser request joined to a requested read stands the discovery route up on the same
 * stubs, as a row of the read order does to read a walk a refresh aborts.
 */

import type { AuthWallIndicators, DiscoveredChannel, GuideLineup, Nullable, ProviderModule, SignIn, SignInSubject } from "../../types/index.ts";
import type { Browser, Page } from "puppeteer-core";
import { CONFIG, initializeConfiguration } from "../../config/settings/configuration.ts";
import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS, documentReloadCeilingMs } from "../page/navigation.ts";
import { DiscoveryWalkStoppedError, joinBackgroundRead, precacheService } from "./lineup/guideRead.ts";
import { DiscoveryWalkTimeoutError, withProviderGuidePage } from "./lineup/guideWalk.ts";
import { LOG, extractDomain, formatProseDuration, getStreamId, runWithStreamContext } from "../../utils/index.ts";
import { TMPDIR_PREFIX, makeFakePage } from "../../testing.helpers.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { applyServiceOrderPicks, armDeferredRetry, requestAutomaticLoginCheck, requestLoginCheck, requestServiceReads, resumeRequestedReads, startPrecaching,
  stopPrecaching, withdrawServiceReads } from "./precaching.ts";
import { awaitBackgroundPageNotice, heldPageWaitMs, isBackgroundPageHeld, withBackgroundPage } from "./backgroundPage.ts";
import { clearLoginState, endLoginMode, setLoginDeps, setLoginModeEndObserver, startLoginMode } from "../window/loginMode.ts";
import { endLoginAttempt, getLoginAttemptEnd, getSignInState, markSignInNeedsLogin, markSignInVerified,
  recordLoginAttempt } from "../../config/services/health/signInHealth.ts";
import { getServiceOrder, mutateServiceOrder, setServiceOrder, setServiceOrderObserver } from "../../config/services/services.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { setAutomaticLoginCheckObserver, setLoginCheckObserver } from "./loginCheck/providerCheck.ts";
import type { AddressInfo } from "node:net";
import type { BlockedPageClassification } from "../signIn/blockedPage.ts";
import type { CaptureImpairment } from "../chrome/browserSupervisor.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { ConfigStore } from "../../config/settings/configuration.ts";
import type { GuideWalk } from "./lineup/guideWalk.ts";
import type { ListedSubjectChannels } from "../../config/channels/userChannels.ts";
import type { LoginCheck } from "./loginCheck/providerCheck.ts";
import type { PersistedLineupChannel } from "../../config/services/providerLineups.ts";
import type { PrecachingDeps } from "./precachingDeps.ts";
import type { SignInPageView } from "../signIn/signInState.ts";
import type { StartOverlayHandlingOptions } from "../page/consent.ts";
import type { StreamRegistryEntry } from "../../streaming/registry.ts";
import assert from "node:assert/strict";
import express from "express";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../../config/paths.ts";
import { isPageWaitError } from "../page/pageWait.ts";
import { makeSignIn } from "../../providers/registry.helpers.ts";
import os from "node:os";
import path from "node:path";
import { providerNeedsLogin } from "../tuning/channelSelection.ts";
import { readSignInPage } from "../signIn/signInState.ts";
import { recordDiscoveryOutcome } from "./lineup/outcome.ts";
import { serviceChannelsPath } from "../../routes/endpoints/services.shared.ts";
import { setupServicesEndpoint } from "../../routes/endpoints/services.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

// Mutable state the deps stubs read, so each test can shape the provider registry and browser behavior without re-registering stubs.
let mockGuideUrls: Record<string, string> = {};
let mockProviders: Record<string, ProviderModule> = {};
let windowSyncCalls = 0;
let stubBrowser: Browser;

// What the browser-connected check answers, and how many browser acquisitions the walks made. A row that takes the browser away sets the answer back when it ends,
// because every other row expects a browser.
let browserConnected = true;
let browserAcquisitions = 0;

// The overlay-handling options recorded by the injected startOverlayHandling stub (in call order), and an ordered log of the page operations the guarded session
// performs, so the withProviderGuidePage tests can assert the phase, the abort state, and the mute-before-navigation ordering without a live Chrome.
let overlayHandlingCalls: StartOverlayHandlingOptions[] = [];
let pageEvents: string[] = [];

// The options each newPage call received, in call order, so the guarded session's tests can assert how the guide page is created rather than only what is done to it.
let newPageOptions: unknown[] = [];

// The browser each discovery-page creation was handed, in call order. A row reads its length for how many walks opened a page at all, which is what the
// login-mode rows assert on: a deferred service creates none.
let discoveryPageCreations: Browser[] = [];

// The options each managed-page registration received, in call order, so the guarded session's rows can read how the discovery page is registered rather than
// only that it was.
let registrations: { inFlight?: boolean }[] = [];

// The lineup writes the discovery-outcome recorder issues, captured by the injected persistProviderLineup below so the port tests can assert what a completed walk
// hands the store without touching a real file.
const persistedLineups: { channels: PersistedLineupChannel[]; slug: string }[] = [];

// The busy gates the stubs answer: how many streams the registry holds, and the capture impairment the browser carries. Every row starts free, and a row that
// makes the browser busy sets these and puts them back.
let streamCount = 0;
let captureImpairment: Nullable<CaptureImpairment> = null;

// The impairment a row puts on the browser when it means to hold a pass back without a stream.
const IMPAIRED: CaptureImpairment = { reason: "The capture probe did not answer.", since: 0 };

// The stream-registration subscribers the stub records, which startStream tells exactly as registerStream tells its own.
const registrationListeners = new Set<() => void>();

// What a site's login check reads before it opens a page: the stream registry's entries, and the listed subjects with the channel each one's page is read as.
// Every row starts with neither, and a row that lists a site's channel sets its own.
let streamEntries: StreamRegistryEntry[] = [];
let listedSubjectChannels: ListedSubjectChannels = { signIns: new Map(), sites: new Map() };

// The reports the login check observer heard, in order, recorded once a describe installs the recorder through recordLoginChecks.
let checks: LoginCheck[] = [];

/**
 * Installs an observer of the login checks that records each report into checks, cleared. A describe that installs it puts a no-op observer back once each row
 * ends, so no recorder outlives its rows.
 */
function recordLoginChecks(): void {

  checks = [];
  setLoginCheckObserver((check) => {

    checks.push(check);
  });
}

/**
 * Registers a stream the way the registry does: the count includes it before any subscriber is told, so a subscriber reading the busy gate from its listener
 * finds the stream that started.
 */
function startStream(): void {

  streamCount++;

  for(const listener of Array.from(registrationListeners)) {

    listener();
  }
}

/* The injected precaching dependencies: the browser accessors, the discovery-page creator, the page bookkeeping, the layout-surface declaration, the
 * window-visibility sync, the provider-registry lookups and slugs, the busy gates and the registration subscription, and the discovery-phase overlay-poll
 * launcher, substituted at precaching's PrecachingDeps boundary so login checks and discovery run against stubs with no real Chrome. Each field reads the mutable
 * module state above at call time, so a test shapes the registry and browser behavior by reassigning those lets. createDiscoveryPage records the browser it was
 * handed and then delegates to that browser's own newPage, so every per-row browser double keeps handing back the page double its row wrote, and what the
 * creator itself asks the injected open for is asserted where the creator lives, in sharedWindow.test.ts. startOverlayHandling stands in for the real poll, recording
 * each call's options (phase and abort signal) into overlayHandlingCalls and logging its launch into pageEvents so the guide-page tests can assert the discovery phase
 * and its abort timing; emulateLayoutSurface logs itself into the same record and answers with a fixed surface, so the walk's declaration is observable in the
 * page-operation order. getCurrentBrowser counts each acquisition and isBrowserConnected answers what the row set, so a row reads whether a walk reached for a
 * browser at all. getProviderSlugs answers the providers the row registered, in the order it registered them, the sign-in record lookups answer those
 * providers' records, by id and by the domain of each one's guide, and onStreamRegistered records each listener for startStream to tell. getAllStreams and
 * readListedSubjectChannels answer what the row set for a site's login check. Typed as the production port so the doubles cannot drift. The health and login
 * modules stay real.
 *
 * The set is built by a factory rather than written as a literal because every describe rebuilds it around a fresh clock in its beforeEach: the scheduler's
 * timers and each walk's deadline arm on deps.clock, so a row that drives a schedule needs its own clock and a ledger no earlier row has written to.
 */
function makeDeps(rowClock: Clock): PrecachingDeps {

  return {

    clock: rowClock,
    createDiscoveryPage: async (browser: Browser): Promise<Page> => {

      discoveryPageCreations.push(browser);

      return browser.newPage();
    },
    emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => {

      pageEvents.push("layout");

      return { height: 1080, width: 1920 };
    },
    getAllStreams: (): StreamRegistryEntry[] => streamEntries,
    getCaptureImpairment: (): Nullable<CaptureImpairment> => captureImpairment,
    getCurrentBrowser: async (): Promise<Browser> => {

      browserAcquisitions++;

      return stubBrowser;
    },
    getPersistedLineup: (): null => null,
    getProviderBySlug: (slug: string): ProviderModule | undefined => mockProviders[slug],
    getProviderForSignIn: (id: string): ProviderModule | undefined => Object.values(mockProviders).find((provider) => provider.signIn.id === id),
    getProviderSlugs: (): string[] => Object.keys(mockProviders),
    getSignIn: (id: string): SignIn | undefined => Object.values(mockProviders).find((provider) => provider.signIn.id === id)?.signIn,
    getStreamCount: (): number => streamCount,
    isBrowserConnected: (): boolean => browserConnected,
    isGracefulShutdown: (): boolean => false,
    onStreamRegistered: (listener: () => void): (() => void) => {

      registrationListeners.add(listener);

      return (): void => {

        registrationListeners.delete(listener);
      };
    },
    persistProviderLineup: async (slug: string, channels: PersistedLineupChannel[]): Promise<void> => {

      persistedLineups.push({ channels, slug });
    },
    readListedSubjectChannels: (): ListedSubjectChannels => listedSubjectChannels,
    registerManagedPage: (_page: Page, options?: { inFlight?: boolean }): void => {

      registrations.push(options ?? {});
    },

    // An address on the domain of a mock provider's guide resolves to that provider's record, and any other to the site of its domain.
    resolveSignInSubject: (url: string): SignInSubject => {

      const domain = extractDomain(url);
      const slug = Object.entries(mockGuideUrls).find(([ , guideUrl ]) => extractDomain(guideUrl) === domain)?.[0];
      const signIn = (slug === undefined) ? undefined : mockProviders[slug]?.signIn;

      return signIn ? { id: signIn.id, kind: "signIn" } : { domain, kind: "site" };
    },
    startOverlayHandling: async (_page: Page, _profile: unknown, options: StartOverlayHandlingOptions): Promise<void> => {

      pageEvents.push("poll:" + options.phase);
      overlayHandlingCalls.push(options);
    },
    syncWindowVisibility: async (): Promise<void> => {

      windowSyncCalls++;
    },
    unregisterManagedPage: (): void => { /* Stub pages need no bookkeeping. */ }
  };
}

// The clock every timer the scheduler arms runs on, and the dependency set built around it. Each describe's beforeEach replaces both, so one row's ledger
// never colors the next.
let clock = new TestClock();
let deps: PrecachingDeps = makeDeps(clock);

// The teardown for the health store establishment each describe below holds, assigned by that describe's setup.
let disposeHealthStore: () => Promise<void>;

// What the stub page's sign-in read answers: a view at its own address, loaded and carrying no evidence, which a walk its validator rejects reads.
const STUB_VIEW: SignInPageView = { controls: [], host: "www.stub-check.test", loaded: true, marked: false, markedOut: false, path: "/guide" };

// Builds a stub Page satisfying the surface the guarded guide-page session touches. The evaluate stub answers the sign-in page function with the stub view and
// false to every other probe unless a row hands one of its own, and the embed-gate probe reads any answer other than null as a located gate, so an empty walk
// against this page classifies as a consent overlay and the session never retries it. The login checks' happy paths return non-empty discoveries and never
// reach classification. Every page operation pushes to pageEvents so the withProviderGuidePage tests can assert the order of the mute injection, the
// navigation, and the close. The shared load's page wait listens on the page for its life, and nothing here raises an event, so its registrations are answered
// and left unrecorded.
function makeStubPage(evaluate: (fn: unknown) => Promise<unknown> = async (fn: unknown): Promise<unknown> => ((fn === readSignInPage) ? STUB_VIEW : false)): Page {

  return {

    close: async (): Promise<void> => { pageEvents.push("close"); },
    evaluate,
    evaluateOnNewDocument: async (): Promise<void> => { pageEvents.push("mute"); },
    goto: async (): Promise<void> => { pageEvents.push("goto"); },
    isClosed: (): boolean => false,
    off: (): void => { /* No listener is recorded. */ },
    on: (): void => { /* No listener is recorded. */ },
    url: (): string => "https://www.stub-check.test/guide"
  } as unknown as Page;
}

/**
 * Builds a stub browser whose every page shows a declared signed-out marker to the sign-in read, at the stub page's own address, and answers false to every
 * other probe, so a walk its provider's validator rejects reads the service signed out.
 * @returns The browser.
 */
function signedOutBrowser(): Browser {

  const evaluate = async (fn: unknown): Promise<unknown> => ((fn === readSignInPage) ? { ...STUB_VIEW, markedOut: true } : false);

  return { newPage: async (): Promise<Page> => makeStubPage(evaluate) } as unknown as Browser;
}

/**
 * Answers a stand-in walk's channels as a walk that marks its draft does: complete when it found channels.
 * @param channels - The channels the walk read.
 * @returns The walk's answer.
 */
function lineupOf(channels: DiscoveredChannel[]): GuideLineup {

  return { channels, complete: channels.length > 0 };
}

/* Builds a stub ProviderModule for the login check's rows. handlesOwnNavigation skips page.goto (a stub page has nothing to navigate), and strategy is present
 * because the provider shape requires one. The double-cast documents that the flow touches this subset, not the full provider surface.
 */
function makeStubProvider(discoverChannels: (page: Page) => Promise<DiscoveredChannel[]>): ProviderModule {

  const stub = {

    discoverChannels: async (page: Page): Promise<GuideLineup> => lineupOf(await discoverChannels(page)),
    guideUrl: "https://www.stub-check.test/guide",
    handlesOwnNavigation: true,
    label: "Stub Check",
    slug: "stub-check",
    strategy: {}
  };

  return { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;
}

// The stand-in provider's sign-in record, the record its automatic login attempt's record is filed by.
const STUB_CHECK_SIGN_IN = makeStubProvider(async (): Promise<DiscoveredChannel[]> => []).signIn;

/**
 * Gives a stand-in provider the wall a row declares on its sign-in record, the record's other fields kept.
 * @param provider - The stand-in provider.
 * @param wall - The wall the row declares.
 * @returns The provider carrying the wall.
 */
function withWall(provider: ProviderModule, wall: AuthWallIndicators): ProviderModule {

  return { ...provider, signIn: { ...provider.signIn, wall } };
}

// One discovered channel - enough for recordDiscoveryOutcome's non-empty arm to mark its sign-in verified.
const ONE_CHANNEL = [{ channelSelector: "Stub", name: "Stub" }] as unknown as DiscoveredChannel[];

// Minimal login-page stub for driving the real startLoginMode in the login-mode-active tests, mirroring the loginMode.test.ts stub shape.
function makeLoginPageStub(): Page {

  return {

    close: async (): Promise<void> => { /* Nothing to close on a stub. */ },
    goto: async (): Promise<void> => { /* Nothing to navigate on a stub. */ },
    isClosed: (): boolean => false,
    off: (): void => { /* Listener removal is irrelevant here. */ },
    on: (): void => { /* Close-handler registration is irrelevant here. */ }
  } as unknown as Page;
}

// The scheduler's settle delay before a cycle, its busy re-check, its periodic tick and its deferred re-attempt delay, mirroring PRECACHE_DELAY in
// precacheSchedule.ts and PRECACHE_BUSY_RECHECK, PRECACHE_INTERVAL and PRECACHE_RETRY_DELAY in precaching.ts. The rows here name the same values and go red
// against a schedule that moves without them.
const PRECACHE_DELAY = 5000;
const PRECACHE_BUSY_RECHECK = 60000;
const PRECACHE_INTERVAL = 21600000;
const PRECACHE_RETRY_DELAY = 300000;

/* The ceiling the session holds a single discovery walk to, mirroring DISCOVERY_WALK_TIMEOUT in tuning/shared.ts. The rows name the value rather than importing
 * it, so they go red against a budget that moves without them.
 */
const WALK_BUDGET = 60000;

/* The login watch's cadence and hold, mirroring LOGIN_WATCH_INTERVAL_MS and LOGIN_WATCH_HOLD_MS in blockedPage.ts. The module keeps each to itself, so the rows
 * here name the same values and go red against a watch that moves without them.
 */
const LOGIN_WATCH_INTERVAL = 500;
const LOGIN_WATCH_HOLD = 2000;

/* The ledger values the scheduler and each walk's deadline arm. An empty walk's page classification arms its own read bounds on the same clock, so a row that
 * reads the schedule off the ledger reads it by these values among everything the clock was asked for.
 */
const SCHEDULE_TIMERS: ReadonlySet<number> = new Set([ PRECACHE_BUSY_RECHECK, PRECACHE_DELAY, PRECACHE_INTERVAL, PRECACHE_RETRY_DELAY, WALK_BUDGET ]);

/**
 * Reads the schedule off a clock's ledger: the timers the scheduler and the walks' deadlines asked it for, in the order they asked.
 * @param rowClock - The clock whose ledger to read.
 * @returns The schedule's requests, in call order.
 */
function scheduleOf(rowClock: TestClock): number[] {

  return rowClock.requested.filter((ms) => SCHEDULE_TIMERS.has(ms));
}

/* The macrotask boundaries a row crosses before it reads settled state, so every continuation the module queued has run rather than a schedule still
 * unwinding. setImmediate is untouched by every timer stand-in this file installs, so each turn is a real macrotask boundary taken after the microtask
 * queue has drained.
 */
const SETTLE_TURNS = 10;

// The running service list each row found, given back when the row ends.
let originalEnabled: string[] = [];

/* Every row starts with the browser free and no service list set, and gives the list back when it ends, so a pass a row drives reads only the busy state and
 * the services in use that row states.
 */
beforeEach(() => {

  streamCount = 0;
  captureImpairment = null;
  registrationListeners.clear();
  streamEntries = [];
  listedSubjectChannels = { signIns: new Map(), sites: new Map() };
  originalEnabled = getServiceOrder();
  setServiceOrder([]);
});

afterEach(() => {

  setServiceOrder(originalEnabled);
});

/* The check after a login window closes: the end of a login session requests a check of the service it was opened for, or of every provider on its page's
 * domain when it named none, and the requested run reads that provider's guide on the guard every read shares, telling the login check observer when the check
 * starts and then its verdict. The rows drive the stub provider's guide on this file's harness, and each reads the reports the observer heard. A login on a
 * site no provider owns runs the site's own check instead, whose rows here read it beside the run of the picks a session held and beside a login on screen.
 */
describe("requestLoginCheck", () => {

  // The session URL every row's login ends on, a page on the stub provider's domain.
  const LOGIN_URL = "https://www.stub-check.test/login";

  // The confirmed result's line, read off the info mock by its format.
  const CONFIRMED = "%s is logged in: its guide read after the login window closed found its channels.";

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);
    windowSyncCalls = 0;
    mockGuideUrls = { "stub-check": "https://www.stub-check.test/guide" };
    mockProviders = { "stub-check": makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL) };
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;

    clearLoginState();
    recordLoginChecks();

    // The health store's flush debounce arms on the clock this establishment supplies, so the one global timer these rows would otherwise leave to the platform
    // is virtual and nothing writes to a real data directory after the test ends. The clock is separate from the scheduler's so this arm never colors that ledger.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    stopPrecaching();
    clearLoginState();
    setLoginCheckObserver(() => { /* No observer between rows. */ });
    await disposeHealthStore();
  });

  test("checks a sign-in with no login state as well: the check reads its guide and confirms the login", async (t) => {

    /* Every end of a login checks its service, whatever the sign-in's state, so a login to a service PrismCast never recorded a state for is read too. The check
     * named no service here, so it falls back to the record the session page's address resolves to, as the end of a login by channel, by URL or of a profile
     * test does.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    requestLoginCheck({ service: null, url: "https://www.stub-check.test/somewhere" }, deps);

    await settle(SETTLE_TURNS);

    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "verified", "the check's read confirmed the login on a sign-in with no state");
    assert.deepEqual(checks, [ { service: "stub-check", state: "checking" }, { service: "stub-check", state: "confirmed" } ],
      "the observer heard the check start and then confirm");
    assert.ok(info.mock.calls.some((call) => (call.arguments[0] === CONFIRMED) && (call.arguments[1] === "Stub Check")), "and the result is logged");
  });

  test("a check requested while a login session is on screen waits in the queue, tells nothing, and reads once the session ends", async (t) => {

    /* A sequential sign-in flow starts the next login as the last one ends, and a walk's tab would appear in the tab strip the user is logging in through, so the
     * check holds in the queue. It has not started, so the observer hears nothing until its turn.
     */
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => ({ connected: true, newPage: async (): Promise<Page> => makeLoginPageStub() } as unknown as Browser),
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* Not measured here. */ }
    });

    markSignInNeedsLogin({ id: "stub-check", kind: "signIn" });

    await startLoginMode(LOGIN_URL);

    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "needsLogin", "the flag stays set while the session is on screen");
    assert.deepEqual(checks, [], "a check waiting its turn has not started, so the observer heard nothing");
    assert.ok(debug.mock.calls.some((call) => call.arguments[1] === "Holding the requested guide reads: a login session is on screen."), "the hold is logged");

    clearLoginState();
    resumeRequestedReads(deps);

    await settle(SETTLE_TURNS);

    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "verified", "the check read the guide once the session ended");
    assert.deepEqual(checks.map(({ state }) => state), [ "checking", "confirmed" ], "and started then");
  });

  test("a check requested while a cycle's walk runs waits for that walk, tells nothing until its turn, and reads at the cycle's release", async () => {

    /* The cycle holds the guard from the moment its fire takes it until its loop ends, so the check waits behind the walk in flight and runs at the cycle's
     * release. The cycle's walk comes back empty on a page the recorder reads as a consent overlay, which confirms nothing, so the check still reads the guide.
     */
    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    let walksSeen = 0;

    mockProviders = { "stub-check": makeStubProvider(async (): Promise<DiscoveredChannel[]> => ((++walksSeen === 1) ? gate.promise : ONE_CHANNEL)) };
    setServiceOrder(["stub-check"]);
    startPrecaching(deps);
    clock.advance(PRECACHE_DELAY);

    await settle(SETTLE_TURNS);

    markSignInNeedsLogin({ id: "stub-check", kind: "signIn" });
    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    assert.equal(walksSeen, 1, "the check walked nothing beside the cycle's walk in flight");
    assert.deepEqual(checks, [], "and had not started");
    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "needsLogin", "the flag is left for the check's read");

    gate.resolve([]);

    await settle(SETTLE_TURNS);

    assert.equal(walksSeen, 2, "the cycle's release ran the check, which walked the guide");
    assert.deepEqual(checks.map(({ state }) => state), [ "checking", "confirmed" ], "and confirmed the login");
    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "verified", "clearing the flag");
  });

  /**
   * Stands a login session up on a page of a site no provider owns, the stub login page the login module opens for it, so a row can hold picks behind it.
   * @param url - The address the session's page loads.
   */
  async function startSiteLogin(url: string): Promise<void> {

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => ({ connected: true, newPage: async (): Promise<Page> => makeLoginPageStub() } as unknown as Browser),
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* Not measured here. */ }
    });

    await startLoginMode(url);
  }

  test("a login with no provider to check queues nothing and tells nothing, its site check answers the page's domain's flag, and the run starts for the picks " +
    "the session held", async () => {

    // A flagged domain no registered provider's guide lives on has no guide to check, and no channel lists a source there, so the site check cannot tell and the
    // person's close clears the flag. The end of the session still runs the picks it held.
    mockGuideUrls = {};
    markSignInNeedsLogin({ domain: "orphan-flag.test", kind: "site" });

    await startSiteLogin("https://www.orphan-flag.test/login");

    requestServiceReads(new Set(["stub-check"]), deps);
    clearLoginState();
    requestLoginCheck({ service: null, url: "https://www.orphan-flag.test/login" }, deps);

    await settle(SETTLE_TURNS);

    assert.deepEqual(checks, [], "nothing was checked, so the observer heard nothing");
    assert.equal(getSignInState({ domain: "orphan-flag.test", kind: "site" }), null,
      "the site check could not tell with no channel listed on the domain, so the flag is cleared");
    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "verified", "and the pick the session held was read");
  });

  test("a site check reads the site's page beside the run of the picks the session held, which reads them while that page is open, and then confirms the site",
    async (t) => {

      // The site's page answers a channel website's linked provider to every read, and every other page reads as the stub's guide pages do.
      const linked: SignInPageView = { controls: [["providerIn"]], host: "www.orphan-flag.test", loaded: true, marked: false, markedOut: false, path: "/live" };

      t.mock.method(LOG, "info", () => { /* The pick's timing line is not under test here. */ });
      mockGuideUrls = {};
      listedSubjectChannels = { signIns: new Map(), sites: new Map([[ "orphan-flag.test", { name: "Orphan", url: "https://www.orphan-flag.test/live" } ]]) };
      stubBrowser = { newPage: async (): Promise<Page> => makeStubPage(async (fn: unknown): Promise<unknown> => ((fn === readSignInPage) ? linked : false)) } as
        unknown as Browser;
      markSignInNeedsLogin({ domain: "orphan-flag.test", kind: "site" });

      await startSiteLogin("https://www.orphan-flag.test/login");

      requestServiceReads(new Set(["stub-check"]), deps);
      clearLoginState();
      requestLoginCheck({ service: null, url: "https://www.orphan-flag.test/login" }, deps);

      await settle(SETTLE_TURNS);

      assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "verified", "the pick the session held was read");
      assert.equal(isBackgroundPageHeld("orphan-flag.test"), true, "while the site's page, held under its domain, was still being read");
      assert.equal(getSignInState({ domain: "orphan-flag.test", kind: "site" })?.status, "needsLogin", "and the site's flag stood");

      for(let second = 0; second < 6; second++) {

        clock.advance(1000);

        // eslint-disable-next-line no-await-in-loop -- Each second settles before the clock releases the next.
        await settle(SETTLE_TURNS);
      }

      assert.equal(getSignInState({ domain: "orphan-flag.test", kind: "site" })?.status, "verified", "the reading confirmed the site's login");
      assert.equal(isBackgroundPageHeld("orphan-flag.test"), false, "and closed its page");
      assert.deepEqual(checks, [], "a site check tells the login check observer nothing");
    });

  test("a site check while another login is on screen answers that it cannot tell at once, opening no page", async () => {

    // A login on screen is a start made after the one that ended, and a reading's tab would appear in the tab strip it is working in.
    listedSubjectChannels = { signIns: new Map(), sites: new Map([[ "orphan-flag.test", { name: "Orphan", url: "https://www.orphan-flag.test/live" } ]]) };
    markSignInNeedsLogin({ domain: "orphan-flag.test", kind: "site" });

    await startSiteLogin("https://www.another-site.test/login");

    const acquisitions = browserAcquisitions;
    const created = discoveryPageCreations.length;

    requestLoginCheck({ service: null, url: "https://www.orphan-flag.test/login" }, deps);

    assert.equal(getSignInState({ domain: "orphan-flag.test", kind: "site" }), null, "the flag is cleared in the request's own turn");

    await settle(SETTLE_TURNS);

    assert.equal(browserAcquisitions, acquisitions, "with no browser acquired");
    assert.equal(discoveryPageCreations.length, created, "and no page opened");
  });

  test("a check of a flagged sign-in reads its guide and clears the flag on a confirmed read, and a tag no record holds falls back to the page's address", async () => {

    /* The happy path: the end of a login by service checks the provider the tag names, and the recorder's accepted walk marks its sign-in verified through
     * recordSignInVerdict, the one writer, and confirms the check. A tag no sign-in record holds as its id, a service the service list knows only by domain,
     * checks the record the session page's address resolves to instead.
     */
    markSignInNeedsLogin({ id: "stub-check", kind: "signIn" });

    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "verified", "success evidence overwrites the flag to verified");
    assert.deepEqual(checks.map(({ state }) => state), [ "checking", "confirmed" ], "the observer heard the check start and confirm");

    requestLoginCheck({ service: "usa", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    assert.deepEqual(checks.slice(2), [ { service: "stub-check", state: "checking" }, { service: "stub-check", state: "confirmed" } ],
      "the tag no record holds checked the provider the session page's address resolves to");
  });

  test("a check holds the guard while it reads: a launch arms its cycle beside it, and the cycle that fires during it waits for the run's release and then walks",
    async (t) => {

      /* The run takes the guard in the same turn as the request that starts it. A launch arriving mid-check never reads that guard - it arms its cycle at once -
       * and the cycle's fire reads it: held, the fire takes its scope into the waiting slot and logs its already-in-progress line, so a second check queues
       * behind the first rather than walking beside it. Once the run's release frees the guard, the waiting scope is handed on as a fresh request whose cycle
       * walks.
       */
      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      let walksSeen = 0;

      mockProviders = { "stub-check": makeStubProvider(async (): Promise<DiscoveredChannel[]> => ((++walksSeen === 1) ? gate.promise : ONE_CHANNEL)) };

      setServiceOrder(["stub-check"]);
      markSignInNeedsLogin({ id: "stub-check", kind: "signIn" });

      requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

      await settle(SETTLE_TURNS);

      assert.equal(walksSeen, 1, "precondition: the check is reading the guide");

      startPrecaching(deps);

      assert.deepEqual(clock.requested.slice(-2), [ PRECACHE_DELAY, PRECACHE_INTERVAL ], "the launch armed its cycle and its tick at once, held guard or not");

      clock.advance(PRECACHE_DELAY);

      await settle(SETTLE_TURNS);

      assert.ok(debug.mock.calls.some((call) => call.arguments[1] === "Precache deferred: already in progress."), "the cycle's fire found the guard held");
      assert.equal(walksSeen, 1, "and walked nothing beside the check");

      requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

      await settle(SETTLE_TURNS);

      assert.equal(walksSeen, 1, "a second check queued behind the first one's guard, so the fire's exit freed nothing");

      // Release the walk; the check confirms, clears the flag, and the run's release hands the waiting scope on.
      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "verified", "the gated walk cleared the flag");
      assert.deepEqual(checks.map(({ state }) => state), [ "checking", "confirmed" ],
        "the first check's walk confirmed, its own answer withheld for the second check requested during it, which that read answered without a walk of its own");

      clock.advance(PRECACHE_DELAY);

      await settle(SETTLE_TURNS);

      assert.equal(walksSeen, 2, "the cycle the release handed on walked the service once");
    });

  test("a cycle that fires during a shutdown writes nothing, so a check holding the guard keeps it", async () => {

    /* Traced path: the cycle fire's shutdown exit, the one exit ahead of the run start and the guard check. The cycle is armed on dependencies whose shutdown
     * flag the row turns on before the fire, while a check on dependencies with no shutdown holds the guard; a fire that wrote the guard on its way out would let
     * a second check's run walk beside the first instead of queueing.
     */
    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    let shuttingDown = false;
    let walksSeen = 0;

    const cycleDeps: PrecachingDeps = { ...deps, isGracefulShutdown: (): boolean => shuttingDown };

    // Only the first walk pends, so a second walk that wrongly ran beside it would finish rather than hang the row.
    mockProviders = { "stub-check": makeStubProvider(async (): Promise<DiscoveredChannel[]> => ((++walksSeen === 1) ? gate.promise : ONE_CHANNEL)) };

    setServiceOrder(["stub-check"]);
    startPrecaching(cycleDeps);
    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    shuttingDown = true;
    clock.advance(PRECACHE_DELAY);

    await settle(SETTLE_TURNS);

    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    assert.equal(walksSeen, 1, "the second check queued behind the first, whose guard the shutdown fire left alone");

    gate.resolve(ONE_CHANNEL);

    await settle(SETTLE_TURNS);
  });

  test("a check whose walk fails answers unconfirmed, leaves the flag set, and earns the re-attempt marked as a check's", async (t) => {

    /* A provider still behind its wall commonly times out the guide navigation. The failure is contained at WARN with the cycle's own failure line, the flag
     * stays for the next evidence source, the check answers unconfirmed, and the read earns the deferred re-attempt.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    mockProviders = { "stub-check": makeStubProvider(async (): Promise<DiscoveredChannel[]> => {

      throw new Error("Navigation timeout of 30000 ms exceeded");
    }) };

    markSignInNeedsLogin({ id: "stub-check", kind: "signIn" });

    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "needsLogin", "the flag stays set when the wall is still up");
    assert.deepEqual(checks.map(({ state }) => state), [ "checking", "unconfirmed" ], "the check started and could not confirm the login");
    assert.ok(warn.mock.calls.some((call) => call.arguments[0] === "Failed to precache %s: %s."), "the failure is reported at WARN");
    assert.ok(info.mock.calls.some((call) => (call.arguments[0] === "PrismCast could not confirm the %s login after the login window closed.") &&
      (call.arguments[1] === "Stub Check")), "and the result is logged");
    assert.equal(clock.requested.filter((requested) => requested === PRECACHE_RETRY_DELAY).length, 1, "the unconfirmed check armed the deferred re-attempt");
  });

  test("a confirmed check lifts the record of an automatic login attempt on its sign-in", async (t) => {

    t.mock.method(LOG, "info", () => { /* The check's result line is not under test here. */ });

    assert.equal(await recordLoginAttempt(STUB_CHECK_SIGN_IN), true, "precondition: the record landed");

    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    assert.deepEqual(checks.map(({ state }) => state), [ "checking", "confirmed" ], "precondition: the check confirmed the login");
    assert.equal(await recordLoginAttempt(STUB_CHECK_SIGN_IN), true, "the confirmed check lifted the record, so a new attempt records one");
  });

  test("an unconfirmed check and a logged-out check each leave the record of an automatic login attempt on their sign-in standing", async (t) => {

    t.mock.method(LOG, "info", () => { /* The checks' result lines are not under test here. */ });
    t.mock.method(LOG, "warn", () => { /* The failure's and the recorder's lines are not under test here. */ });

    assert.equal(await recordLoginAttempt(STUB_CHECK_SIGN_IN), true, "precondition: the record landed");

    mockProviders = { "stub-check": makeStubProvider(async (): Promise<DiscoveredChannel[]> => {

      throw new Error("Navigation timeout of 30000 ms exceeded");
    }) };

    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    assert.deepEqual(checks.map(({ state }) => state), [ "checking", "unconfirmed" ], "precondition: the check could not confirm the login");
    assert.equal(await recordLoginAttempt(STUB_CHECK_SIGN_IN), false, "the unconfirmed check left the record standing");

    // The provider names the stub page's host as its login wall, as the wall rows below declare one, so its empty walk classifies as the wall.
    mockProviders = { "stub-check": withWall(makeStubProvider(async (): Promise<DiscoveredChannel[]> => []), { hosts: ["www.stub-check.test"] }) };

    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, deps);

    await settle(SETTLE_TURNS);

    assert.deepEqual(checks.slice(2).map(({ state }) => state), [ "checking", "loggedOut" ], "precondition: the check found the login wall");
    assert.equal(await recordLoginAttempt(STUB_CHECK_SIGN_IN), false, "the logged-out check left the record standing");
  });

  test("a check requested during a shutdown queues nothing, reads nothing and tells nothing", async () => {

    /* Traced path: the isGracefulShutdown() guard requestLoginCheck reads first. Discovery opens browser pages via getCurrentBrowser(), which would relaunch
     * Chrome after teardown closed it, so the guard returns before any provider or sign-in record lookup.
     */
    let registryLookups = 0;
    const shutdownDeps: PrecachingDeps = {

      ...deps,
      getProviderBySlug: (slug: string): ProviderModule | undefined => {

        registryLookups++;

        return deps.getProviderBySlug(slug);
      },
      getProviderForSignIn: (id: string): ProviderModule | undefined => {

        registryLookups++;

        return deps.getProviderForSignIn(id);
      },
      getSignIn: (id: string): SignIn | undefined => {

        registryLookups++;

        return deps.getSignIn(id);
      },
      isGracefulShutdown: (): boolean => true,
      resolveSignInSubject: (url: string): SignInSubject => {

        registryLookups++;

        return deps.resolveSignInSubject(url);
      }
    };

    markSignInNeedsLogin({ id: "stub-check", kind: "signIn" });

    requestLoginCheck({ service: "stub-check", url: LOGIN_URL }, shutdownDeps);

    await settle(SETTLE_TURNS);

    assert.equal(registryLookups, 0, "no provider or sign-in record lookup is reached during shutdown");
    assert.deepEqual(checks, [], "nothing is told");
    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "needsLogin", "the flag stays set when nothing is read");
  });
});

describe("precacheService - window sync after the discovery page opens and at its cleanup", () => {

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);
    windowSyncCalls = 0;
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;

    clearLoginState();

    // The health store's flush debounce arms on the clock this establishment supplies, so the one global timer these rows would otherwise leave to the platform
    // is virtual and nothing writes to a real data directory after the test ends. The clock is separate from the scheduler's so this arm never colors that ledger.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    clearLoginState();
    await disposeHealthStore();
  });

  /* Both login states are exercised at these call sites because each call is unconditional: precacheService decides nothing about the window, it asks the policy,
   * and the policy is what accounts for a login session. The login-active arm is the one that proves it - a login-mode guard at any of these sites would
   * suppress its call and this test would fail. What the window then ends up as is decideWindowVisibility's login arm, asserted in windowSync.test.ts, not here.
   */
  test("asks for the window syncs after the open and at cleanup even while login mode is active", async () => {

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => ({ connected: true, newPage: async (): Promise<Page> => makeLoginPageStub() } as unknown as Browser),
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* loginMode.ts's own sync path is not under test. */ }
    });

    await startLoginMode("https://www.stub-check.test/login");

    await precacheService(makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL), {}, deps);

    assert.equal(windowSyncCalls, 2, "the walk syncs the window once after the discovery page opens and once at its cleanup, regardless of login mode");
  });

  test("asks for the window syncs after the open and at cleanup when login mode is inactive", async () => {

    // The complementary arm.
    await precacheService(makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL), {}, deps);

    assert.equal(windowSyncCalls, 2, "the walk syncs the window once after the discovery page opens and once at its cleanup");
  });
});

describe("startPrecaching - graceful-shutdown guard", () => {

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;

    // Ensure no prior test left a cycle or a tick pending, so the positive-control schedule below is read on its own.
    stopPrecaching();
    clearLoginState();

    // The health store's flush debounce arms on the clock this establishment supplies, so the one global timer these rows would otherwise leave to the platform
    // is virtual and nothing writes to a real data directory after the test ends. The clock is separate from the scheduler's so this arm never colors that ledger.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    stopPrecaching();
    clearLoginState();
    await disposeHealthStore();
  });

  test("arms and logs nothing during graceful shutdown, and arms the cycle and the tick the moment shutdown clears", (t) => {

    /* Traced path: the isGracefulShutdown() guard startPrecaching checks first. A browser launch can be reached during teardown; without this guard the cycle and
     * the tick would fire after the browser is closed and relaunch Chrome. The row's own clock is the instrument: anything queued shows up on it directly, and the
     * guard is proven the sole gate by arming normally the moment it is lifted.
     */
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const shutdownDeps: PrecachingDeps = { ...deps, isGracefulShutdown: (): boolean => true };

    setServiceOrder(["stub-check"]);

    startPrecaching(shutdownDeps);

    assert.equal(clock.pending, 0, "nothing is scheduled while shutting down");
    assert.equal(debug.mock.callCount() + info.mock.callCount(), 0, "and nothing is logged");

    // Lift only the shutdown guard: the identical call now arms the cycle and the tick, proving the guard was the sole gate keeping them off the clock.
    startPrecaching(deps);

    assert.equal(clock.pending, 2, "the same launch arms a cycle and a tick once shutdown clears");
    assert.deepEqual(clock.requested, [ PRECACHE_DELAY, PRECACHE_INTERVAL ], "at the scheduler's own settle delay and interval");
  });
});

/* A service whose read fails gets one more pass, minutes later, once whatever startup contention may have starved it has cleared. The rows here drive the whole
 * schedule on the virtual clock: the cycle fires at its own delay, the re-attempt at the longer one, and cancellation is asserted by advancing past the delay and
 * finding that the walk never happened - not by inspecting a handle.
 *
 * The counter every row reads is attempts per provider, taken at the first discovery call on each page, since every attempt opens a page of its own and an
 * incomplete walk's retry calls discovery again on the same one. It counts attempts rather than guide walks, which keeps the assertions about the schedule rather
 * than about what the guarded session does with each walk. An attempt whose guide page never finishes loading never reaches discovery, so the rows that drive
 * one count the browser acquisitions each attempt makes instead. The describes nested last drive the same schedule from everything else that moves it: which
 * services a pass reads, the launch and the periodic tick, a busy browser and a stream that stops a walk, a paused pass's hand-off, another page of a service's
 * site, and the read order the re-attempt reads. The describe after those reads the background read each walk records for a channel browser request to join,
 * and the last drives the reads a user asks for through the same schedule.
 */
describe("the deferred discovery re-attempt", () => {

  // How many times precacheService was invoked for each slug, how many discovery walks each provider actually ran, and the channels those walks return. Reset
  // per row.
  let attempts: Record<string, number> = {};
  let walks: Record<string, number> = {};
  let walkResults: Record<string, DiscoveredChannel[]> = {};

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);
    attempts = {};
    browserAcquisitions = 0;
    discoveryPageCreations = [];
    pageEvents = [];
    registrations = [];
    walks = {};
    walkResults = {};
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;

    stopPrecaching();
    clearLoginState();

    // The health store's flush debounce arms on the clock this establishment supplies, so the one global timer these rows would otherwise leave to the platform
    // is virtual and nothing writes to a real data directory after the test ends. The clock is separate from the scheduler's so this arm never colors that ledger.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    browserConnected = true;
    stopPrecaching();
    clearLoginState();
    await disposeHealthStore();
  });

  // How many times the scheduler asked the row's clock for a delay, so a row counts the cycles, ticks, busy re-checks and re-attempts it armed apart from the
  // walk deadlines.
  const armed = (delayMs: number): number => clock.requested.filter((requested) => requested === delayMs).length;

  /**
   * Advances the row's clock by the given delay and drains, which fires whatever the scheduler had armed to come due there. The scheduler holds at most one
   * pending cycle, one tick and one pending re-attempt, each in its own slot, so a delay none was armed for fires nothing - exactly what a row asserting a
   * cancellation is looking for.
   * @param delayMs - The delay to advance the clock by.
   */
  async function fire(delayMs: number): Promise<void> {

    clock.advance(delayMs);

    await settle(SETTLE_TURNS);
  }

  /* Builds a provider whose discovery counts one attempt per page, at its first call on that page, and then runs the walk: by default one that counts itself in
   * walks and returns whatever walkResults holds for its slug, or the walk a row supplies in its place. Counting at the first call per page is what makes the
   * count attempts rather than walks, because an incomplete walk's retry runs on the same page and calls discovery again. handlesOwnNavigation keeps the stub page
   * free of navigation.
   */
  function deferredProvider(slug: string, walk?: (page: Page) => Promise<DiscoveredChannel[]>): ProviderModule {

    const attemptedPages = new WeakSet<Page>();

    const stub = {

      discoverChannels: async (page: Page): Promise<GuideLineup> => {

        if(!attemptedPages.has(page)) {

          attemptedPages.add(page);
          attempts[slug] = (attempts[slug] ?? 0) + 1;
        }

        if(walk) {

          return lineupOf(await walk(page));
        }

        walks[slug] = (walks[slug] ?? 0) + 1;

        return lineupOf(walkResults[slug] ?? []);
      },
      guideUrl: "https://www." + slug + ".test/guide",
      handlesOwnNavigation: true,
      label: slug,
      slug,
      strategy: {}
    };

    return { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;
  }

  /**
   * Builds a provider over deferredProvider whose every walk answers what it read short of the whole lineup, as a read its provider left unmarked does.
   * @param slug - The provider's slug.
   * @returns The provider.
   */
  function shortProvider(slug: string): ProviderModule {

    const provider = deferredProvider(slug);

    return { ...provider, discoverChannels: async (page: Page): Promise<GuideLineup> => ({ ...await provider.discoverChannels(page), complete: false }) };
  }

  /**
   * Builds a browser whose pages explain nothing to the blocked-page classifier, so a read short of the whole lineup gets its one more walk.
   * @returns The browser.
   */
  function unexplainedBrowser(): Browser {

    return { newPage: async (): Promise<Page> => Object.assign(makeStubPage(), {

      evaluate: async (_fn: unknown, arg?: unknown): Promise<unknown> => {

        if(Array.isArray(arg)) {

          return false;
        }

        return ((typeof arg === "object") && (arg !== null) && ("maxDepth" in arg)) ? [] : null;
      }
    }) } as unknown as Browser;
  }

  /**
   * Registers the row's providers in the order given, which is the order getProviderSlugs reports them in, and puts every one of them in use
   * through the running service list, so a pass reads exactly these.
   * @param providers - The row's providers.
   */
  function enable(...providers: ProviderModule[]): void {

    mockProviders = Object.fromEntries(providers.map((provider) => [ provider.slug, provider ]));
    setServiceOrder(providers.map((provider) => provider.slug));
  }

  /* Builds a browser whose guide pages never finish loading: each page's goto never settles and the page shows no progress, so the session's guide load gives up
   * once the stall window has passed on the row's clock. Everything else on the page is the file's stub, so a provider that leaves its navigation to the
   * session fails at the guide load and never begins its walk.
   */
  function stallingBrowser(): Browser {

    return {

      newPage: async (): Promise<Page> => Object.assign(makeStubPage(), { goto: async (): Promise<never> => new Promise<never>(() => { /* Never loads. */ }) })
    } as unknown as Browser;
  }

  /**
   * Builds a browser whose pages report their close, and a walk that pends until its page closes and then hands back what a walk on a closed page can: a partial
   * read, as a provider whose poll ends on a closed page returns one, or a rejection, as a Puppeteer call on a closed page throws. Every other page operation is
   * the file's stub, and the close is also logged into pageEvents.
   * @param settleAs - What the walk does once its page closes.
   * @returns The browser to install and the walk to give a provider.
   */
  function closingPages(settleAs: "partial" | "rejected"): { browser: Browser; walk: () => Promise<DiscoveredChannel[]> } {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const closed = Promise.withResolvers<void>();

    return {

      browser: { newPage: async (): Promise<Page> => Object.assign(makeStubPage(), { close: async (): Promise<void> => {

        pageEvents.push("close");
        closed.resolve();
      } }) } as unknown as Browser,
      walk: async (): Promise<DiscoveredChannel[]> => {

        await closed.promise;

        if(settleAs === "rejected") {

          throw new Error("Protocol error: Target closed.");
        }

        return ONE_CHANNEL;
      }
    };
  }

  /**
   * Counts the cycles a row's LOG.info mock saw start, read off the start line every cycle that walks anything logs.
   * @param calls - The calls the row's LOG.info mock recorded.
   * @returns How many of them were a cycle's start line.
   */
  function startLines(calls: readonly { arguments: readonly unknown[] }[]): number {

    return calls.filter((call) => String(call.arguments[0]).startsWith("Starting channel lineup precaching")).length;
  }

  /**
   * Finds the completion line a row's LOG.info mock recorded, joined into one string so a row reads its clauses.
   * @param calls - The calls the row's LOG.info mock recorded.
   * @returns The completion line's arguments joined by spaces, or null when no cycle completed.
   */
  function completionLine(calls: readonly { arguments: readonly unknown[] }[]): Nullable<string> {

    const call = calls.find((candidate) => String(candidate.arguments[0]).includes("Channel lineup precaching complete"));

    return call ? call.arguments.map((argument) => String(argument)).join(" ") : null;
  }

  /**
   * Starts a real login session against a stub browser, so the cycle, the re-attempt and the requested reads read the flag exactly as production does.
   * @returns A promise that resolves once login mode is active.
   */
  async function startStubLogin(): Promise<void> {

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => ({ connected: true, newPage: async (): Promise<Page> => makeLoginPageStub() } as unknown as Browser),
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* loginMode.ts's own sync path is not under test here. */ }
    });

    await startLoginMode("https://www.deferred-login.test/login");
  }

  /**
   * Opens a page of a provider's site through the shared page helper and holds it open until the row releases it.
   * @param provider - The provider whose site the page is on.
   * @returns The release, and the session's settlement.
   */
  function holdPage(provider: ProviderModule): { release: () => void; session: Promise<void> } {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const held = Promise.withResolvers<void>();
    const session = withBackgroundPage({ holder: provider.signIn.id, url: "https://www." + provider.slug + ".test/home", waitUntil: null,
      work: async (): Promise<void> => held.promise }, deps);

    return { release: (): void => held.resolve(), session };
  }

  /**
   * Reads a provider's guide the way an on-demand discovery does: through the shared walk, its outcome recorded by the recorder, which gives a read it accepts
   * its place in the read order.
   * @param provider - The provider whose guide to read.
   */
  async function readGuide(provider: ProviderModule): Promise<void> {

    await withProviderGuidePage(provider, {

      afterWalk: async (page, walk): Promise<void> => {

        await recordDiscoveryOutcome(provider, walk, page, deps);
      }
    }, deps);
  }

  test("a read's timing line logs the seconds the module's clock moved while the walk ran", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    enable(deferredProvider("read-timing", async (): Promise<DiscoveredChannel[]> => gate.promise));
    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    // The walk stands at its gate with the read's stopwatch running while the row's clock moves 1500 ms, and no real time is made to pass.
    await fire(1500);

    gate.resolve(ONE_CHANNEL);

    await settle(SETTLE_TURNS);

    const read = info.mock.calls.find((call) => String(call.arguments[0]).startsWith("Precached"));

    assert.ok(read, "the read logged its timing line");
    assert.equal(read.arguments[3], "1.5", "the read's line logs the seconds the module's clock moved");
  });

  test("a cycle's completion line logs the seconds the module's clock moved while the cycle ran", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    enable(deferredProvider("cycle-timing", async (): Promise<DiscoveredChannel[]> => gate.promise));
    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    // The cycle stands at its one walk with the cycle's stopwatch running while the row's clock moves 1500 ms, and no real time is made to pass.
    await fire(1500);

    gate.resolve(ONE_CHANNEL);

    await settle(SETTLE_TURNS);

    const done = info.mock.calls.find((call) => String(call.arguments[0]).includes("Channel lineup precaching complete"));

    assert.ok(done, "the cycle logged its completion line");
    assert.equal(done.arguments[5], "1.5", "the cycle's line logs the seconds the module's clock moved");
  });

  test("re-attempts only the services the cycle left empty, armed the moment each read failed", async () => {

    /* The feature in one row: a boot where one provider's lazy content never appeared inside its walk. The service that came back with a lineup is not touched
     * again - re-walking it would cost a heavy SPA load for an answer already in hand - and the empty one gets exactly one more attempt.
     */
    enable(deferredProvider("deferred-empty"), deferredProvider("deferred-full"));
    walkResults = { "deferred-full": ONE_CHANNEL };

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 1, "deferred-full": 1 }, "the cycle attempted both services once");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "the empty service earned a re-attempt, armed on the injected clock");
    assert.deepEqual(scheduleOf(clock), [ PRECACHE_DELAY, PRECACHE_INTERVAL, WALK_BUDGET, PRECACHE_RETRY_DELAY, WALK_BUDGET ],
      "the settle delay and the tick, then a walk deadline per service, with the re-attempt armed at the empty service's failure, before the next walk");

    // The empty service's lineup shows up on the re-attempt, which is the outcome the delay is betting on.
    walkResults = { "deferred-empty": ONE_CHANNEL, "deferred-full": ONE_CHANNEL };

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 2, "deferred-full": 1 }, "only the empty service was re-attempted");
  });

  test("skips a service read successfully since its failure", async (t) => {

    // Five minutes is long enough for a full cycle after a browser relaunch, or for a user to open the channel browser. Either reads the guide, and the pass has
    // nothing left to do for that service.
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const provider = deferredProvider("deferred-empty");

    enable(provider);
    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 1 }, "the cycle attempted the service once");

    // An on-demand discovery reads the service in the interval and finds its lineup.
    walkResults = { "deferred-empty": ONE_CHANNEL };

    await readGuide(provider);

    assert.deepEqual(attempts, { "deferred-empty": 2 }, "precondition: the discovery read the guide");

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 2 }, "a service read successfully since its failure is not walked again");
    assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Skipping the deferred re-attempt for %s: a read has succeeded since it failed.") &&
      (call.arguments[2] === "deferred-empty")), "and the skip is logged naming the service");
  });

  test("stopPrecaching cancels the pending pass, and the deferred walk never executes", async () => {

    // The shutdown guarantee, asserted by outcome: advance well past the delay and find that nothing ran. A cancellation that only dropped a reference would let
    // the timer fire into a closed browser and relaunch Chrome after teardown.
    enable(deferredProvider("deferred-empty"));

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    stopPrecaching();

    assert.equal(clock.pending, 0, "the stop drained the pending pass and the tick off the clock");

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 1 }, "the cancelled pass never walked");
  });

  test("a fresh cycle supersedes the pending pass", async () => {

    // A launch requests a cycle over every service in use, the empty ones included. Letting the deferred pass survive alongside it would set that pass against
    // the cycle over the same guides, in contention for one browser.
    enable(deferredProvider("deferred-empty"));

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 1 }, "the first cycle ran");

    walkResults = { "deferred-empty": ONE_CHANNEL };

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 2 }, "the fresh cycle ran its own attempt");

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 2 }, "the superseded pass never fired afterwards");
  });

  test("runs nothing once a graceful shutdown has begun", async () => {

    // The per-service check inside the pass, and the one at its entry. Both exist because the pass opens discovery pages, and getCurrentBrowser relaunches the
    // Chrome that teardown just closed.
    let shuttingDown = false;

    const shutdownDeps: PrecachingDeps = { ...deps, isGracefulShutdown: (): boolean => shuttingDown };

    enable(deferredProvider("deferred-empty"));

    startPrecaching(shutdownDeps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 1 }, "the cycle ran before shutdown began");

    shuttingDown = true;

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "deferred-empty": 1 }, "the pass opened no discovery page during teardown");
  });

  test("a launch while a cycle walks arms its own cycle at once, which walks once the first has finished", async () => {

    /* The relaunch's request. A launch requests a cycle over every service while a cycle still walks guides for a browser whose caches the launch just cleared, so
     * its result is worth little and the request must not be discarded. The request never reads the guard, so it arms at once; the first cycle finishes inside
     * the settle delay here, and the launch's cycle walks after it.
     */
    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    enable(deferredProvider("deferred-full", async (): Promise<DiscoveredChannel[]> => gate.promise));

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-full": 1 }, "the first cycle is in flight");

    // The relaunch's request, arriving while the first cycle walks.
    startPrecaching(deps);

    assert.equal(armed(PRECACHE_DELAY), 2, "the relaunch armed its cycle while the first still walked");

    // Release the gated walk so the first cycle finishes before the relaunch's cycle fires.
    mockProviders = { "deferred-full": deferredProvider("deferred-full") };
    walkResults = { "deferred-full": ONE_CHANNEL };

    gate.resolve(ONE_CHANNEL);

    await settle(SETTLE_TURNS);
    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-full": 2 }, "the relaunch's cycle ran after the first had finished");
  });

  test("a walk stopped at its budget is queued for the re-attempt and counted on the completion line", async (t) => {

    /* A ceiling that ended a walk still in progress says nothing about whether the guide would have answered on a quieter system, so the service goes to the
     * same deferred pass an empty walk goes to. The row drives the lapse through the file's own timer capture: the deadline is scheduled at the budget like any
     * other timer, so firing that delay is what stops the walk.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const hang = Promise.withResolvers<DiscoveredChannel[]>();

    enable(deferredProvider("deferred-wedged", async (): Promise<DiscoveredChannel[]> => hang.promise));

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-wedged": 1 }, "the cycle attempted the service and its walk is still running");

    await fire(WALK_BUDGET);

    const lapseCall = warn.mock.calls.find((call) => String(call.arguments[0]).includes("discovery walk exceeded"));

    assert.ok(lapseCall, "the lapse is reported as its own line rather than as a general precache failure");
    assert.deepEqual(lapseCall.arguments.slice(1), [ "deferred-wedged", formatProseDuration(WALK_BUDGET, { beforeNoun: true }) ],
      "and names the service and the budget");
    assert.ok(completionLine(info.mock.calls)?.includes("1 failed and will be re-attempted"),
      "the completion line counts the stopped walk among the services the re-attempt will read");

    // The service was queued, so the pass minutes later walks it again - which is the whole reason a lapse is not treated as a general failure.
    mockProviders = { "deferred-wedged": deferredProvider("deferred-wedged") };
    walkResults = { "deferred-wedged": ONE_CHANNEL };

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "deferred-wedged": 2 }, "the stopped service was re-attempted");

    hang.resolve([]);
  });

  test("a walk stopped at its budget in the deferred pass is reported and not re-armed", async (t) => {

    /* This is the one pass a failure earns. Re-arming on a lapse would put a wedged walk on an unbounded loop, waking the browser for it every few minutes for
     * the life of the process, so the pass reports it and stops there.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const hang = Promise.withResolvers<DiscoveredChannel[]>();

    enable(deferredProvider("deferred-wedged"));

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-wedged": 1 }, "the cycle walked the service and found nothing, so the pass is armed");

    // The pass meets a walk that never answers.
    mockProviders = { "deferred-wedged": deferredProvider("deferred-wedged", async (): Promise<DiscoveredChannel[]> => hang.promise) };

    await fire(PRECACHE_RETRY_DELAY);
    await fire(WALK_BUDGET);

    const lapseCall = warn.mock.calls.find((call) => String(call.arguments[0]).includes("discovery walk exceeded"));

    assert.ok(lapseCall, "the pass reports the lapse");
    assert.ok(!String(lapseCall.arguments[0]).includes("re-attempted"), "and does not promise another attempt it will never make");

    // Nothing was re-armed, so advancing another full delay walks nothing at all.
    mockProviders = { "deferred-wedged": deferredProvider("deferred-wedged") };
    walkResults = { "deferred-wedged": ONE_CHANNEL };

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "deferred-wedged": 2 }, "the lapse ended the schedule rather than restarting it");

    hang.resolve([]);
  });

  test("a guide load that gives up is queued for the re-attempt and counted on the completion line", async (t) => {

    /* A guide page still not ready when its load gave up says no more about the guide than a walk stopped at its budget does, so the service goes to the same
     * deferred pass. The row drives the session's own guide load: the provider leaves its navigation to the session, and the page never loads and shows no
     * progress, so the load gives up at the stall window on the row's clock. A background cycle's give-up usually heals at that pass, so its line is debug under
     * precache, naming the seconds the load waited.
     */
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    enable({ ...deferredProvider("deferred-slow"), handlesOwnNavigation: false });
    stubBrowser = stallingBrowser();

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);
    await fire(CONFIG.streaming.videoTimeout);

    assert.equal(browserAcquisitions, 1, "the cycle attempted the service, acquiring a browser for its page");
    assert.deepEqual(walks, {}, "and its walk never began, because the guide page never finished loading");

    const naming = debug.mock.calls.filter((call) => (call.arguments[0] === "precache") &&
      call.arguments.map((argument) => String(argument)).includes("deferred-slow") && String(call.arguments[1]).includes("was still not ready"));

    assert.equal(naming.length, 1, "one debug line under precache names the service's give-up");

    const timeoutCall = naming[0];

    assert.ok(timeoutCall, "the cycle reported the give-up");
    assert.equal(timeoutCall.arguments[1], "%s's guide page was still not ready after %s; the service will be re-attempted.",
      "in the guide give-up's own line, promising the re-attempt the service is queued for");
    assert.deepEqual(timeoutCall.arguments.slice(2), [ "deferred-slow", formatProseDuration(CONFIG.streaming.videoTimeout) ],
      "and names the service and the seconds the load waited");
    assert.equal(warn.mock.calls.filter((call) => call.arguments.map((argument) => String(argument)).includes("deferred-slow")).length, 0,
      "and no warning names the service, the general precache failure's included");
    assert.ok(completionLine(info.mock.calls)?.includes("1 failed and will be re-attempted"),
      "the completion line counts the walk that gave up among the services the re-attempt will read");

    // The service was queued, so the pass minutes later walks it again, and this time its guide loads.
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;
    walkResults = { "deferred-slow": ONE_CHANNEL };

    await fire(PRECACHE_RETRY_DELAY);

    assert.equal(browserAcquisitions, 2, "the service whose load gave up was re-attempted");
    assert.deepEqual(walks, { "deferred-slow": 1 }, "and walked once its guide loaded");
  });

  test("a guide load that gives up again in the deferred pass is reported and not re-armed", async (t) => {

    /* The pass is the one more attempt the give-up earned. A guide that still does not load on a settled system has a standing problem another walk will not
     * solve, so the pass reports it in a line of its own and stops there rather than queuing it again. The cycle's own give-up line is debug, so the pass's
     * warning is the one warning the service's give-ups write.
     */
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    enable({ ...deferredProvider("deferred-slow"), handlesOwnNavigation: false });
    stubBrowser = stallingBrowser();

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);
    await fire(CONFIG.streaming.videoTimeout);

    assert.equal(browserAcquisitions, 1, "the cycle attempted the service and queued it");

    // The pass meets the same give-up.
    await fire(PRECACHE_RETRY_DELAY);
    await fire(CONFIG.streaming.videoTimeout);

    assert.equal(browserAcquisitions, 2, "the pass attempted the service once more");

    const cycleLines = debug.mock.calls.filter((call) => (call.arguments[0] === "precache") &&
      call.arguments.map((argument) => String(argument)).includes("deferred-slow") && String(call.arguments[1]).includes("was still not ready"));

    assert.equal(cycleLines.length, 1, "the cycle names the service's give-up once at debug");

    const naming = warn.mock.calls.filter((call) => call.arguments.map((argument) => String(argument)).includes("deferred-slow"));

    assert.equal(naming.length, 1, "and the pass names the service once at warn");

    const passCall = naming[0];

    assert.ok(passCall, "the pass reports the give-up");
    assert.equal(passCall.arguments[0], "%s's guide page was still not ready after %s on the re-attempt.",
      "in the re-attempt's own give-up line rather than the general re-attempt failure line, promising no attempt it will never make");
    assert.deepEqual(passCall.arguments.slice(1), [ "deferred-slow", formatProseDuration(CONFIG.streaming.videoTimeout) ],
      "naming the service and the seconds the load waited");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "the pass armed nothing past the cycle's one re-attempt");

    // Nothing was re-armed, so advancing another full delay walks nothing at all, even with a guide that loads.
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;
    walkResults = { "deferred-slow": ONE_CHANNEL };

    await fire(PRECACHE_RETRY_DELAY);

    assert.equal(browserAcquisitions, 2, "the give-up ended the schedule rather than restarting it");
  });

  test("a walk that throws is reported once and queued for the re-attempt, and the cycle goes on to walk the next service", async (t) => {

    /* Every failed read earns the one re-attempt, a walk that throws a plain error among them: the guide may answer on a settled system, and the re-attempt is
     * the one more pass that finds out. The failing service is walked first, so the row also proves the containment: the service after it is still walked.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    enable(deferredProvider("deferred-throws", async (): Promise<DiscoveredChannel[]> => {

      throw new Error("The guide failed to render.");
    }), deferredProvider("deferred-full"));

    walkResults = { "deferred-full": ONE_CHANNEL };

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "deferred-full": 1, "deferred-throws": 1 }, "the cycle attempted each service once");
    assert.equal(walks["deferred-full"], 1, "the service after the failing one was walked");

    const naming = warn.mock.calls.filter((call) => call.arguments.map((argument) => String(argument)).includes("deferred-throws"));

    assert.equal(naming.length, 1, "one warning names the failing service");
    assert.ok(String(naming[0]?.arguments[0]).startsWith("Failed to precache"), "and it is the general failure line rather than the lapse line");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "the failing service earned the re-attempt");
    assert.ok(completionLine(info.mock.calls)?.includes("1 failed and will be re-attempted"), "and the completion line counts it");

    // The pass reads the service again, this time against a guide that answers.
    mockProviders = { ...mockProviders, "deferred-throws": deferredProvider("deferred-throws") };
    walkResults = { "deferred-full": ONE_CHANNEL, "deferred-throws": ONE_CHANNEL };

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "deferred-full": 1, "deferred-throws": 2 }, "the re-attempt read only the service that threw");
  });

  test("a re-attempt whose read comes back empty again arms no further pass", async () => {

    // The one pass a failure earns is the last: a service that finds nothing on a settled system as well has a standing problem, and a further pass would wake
    // the browser for it every few minutes for the life of the process.
    enable(deferredProvider("again-empty"));

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);
    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "again-empty": 2 }, "the re-attempt read the service, and found nothing again");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "the failed re-attempt armed no further pass");

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "again-empty": 2 }, "and nothing read the service again");
  });

  test("a read that found nothing on a service its own outcome flagged as needing login earns no re-attempt", async (t) => {

    /* The login wall. The walled provider's page lands on its own wall host, so its empty read classifies as an authentication wall and the recorder flags the
     * domain; another walk cannot get past that wall until the user logs in, and that login's check reads the service then. The provider beside it comes
     * back empty with nothing to explain it, which is the case the re-attempt exists for, so the row reads both arms of the rule in one cycle.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    t.mock.method(LOG, "warn", () => { /* The wall's warning is not under test here. */ });

    enable(withWall(deferredProvider("wall-flagged"), { hosts: ["stub-check.test"] }), deferredProvider("wall-unexplained"));

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.equal(getSignInState({ id: "wall-flagged", kind: "signIn" })?.status, "needsLogin", "precondition: the walled read flagged its sign-in");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "only the unexplained empty read armed the re-attempt");
    assert.ok(completionLine(info.mock.calls)?.includes("1 failed and will be re-attempted"), "and only it is counted as one the re-attempt will read");

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "wall-flagged": 1, "wall-unexplained": 2 }, "the re-attempt read the unexplained service alone");
  });

  test("a read still short of the whole lineup after its one more walk earns one re-attempt from the cycle, and the re-attempt's short read arms nothing", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    t.mock.method(LOG, "warn", () => { /* The recorder's line is not under test here. */ });

    enable(shortProvider("cycle-short"));
    walkResults = { "cycle-short": ONE_CHANNEL };
    stubBrowser = unexplainedBrowser();

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "cycle-short": 1 }, "the cycle attempted the service once");
    assert.deepEqual(walks, { "cycle-short": 2 }, "and the read got its one more walk");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "the read still short armed the re-attempt");
    assert.ok(completionLine(info.mock.calls)?.includes("1 failed and will be re-attempted"), "and the cycle counts it as one the re-attempt will read");

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "cycle-short": 2 }, "the re-attempt read the service, the first short read having settled nothing");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and its own short read armed no further pass");
    assert.ok(info.mock.calls.some((call) => (call.arguments[0] === "Deferred channel discovery re-attempt complete: %d of %d service%s now have a lineup.") &&
      (call.arguments[1] === 0) && (call.arguments[2] === 1)), "reading as no service with a lineup");
  });

  test("a read short of the whole lineup on a provider that defers its retry takes no second walk, and the re-attempt's whole read settles it", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The recorder's line is not under test here. */ });

    const provider = deferredProvider("cycle-deferred");

    enable({ ...provider, deferShortReadRetry: true, discoverChannels: async (page: Page): Promise<GuideLineup> => {

      const read = await provider.discoverChannels(page);

      return { ...read, complete: walks["cycle-deferred"] === 2 };
    } });
    walkResults = { "cycle-deferred": ONE_CHANNEL };
    stubBrowser = unexplainedBrowser();

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(walks, { "cycle-deferred": 1 }, "the short read took no second walk");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and armed the re-attempt");

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(walks, { "cycle-deferred": 2 }, "the re-attempt walked the guide");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and its whole read armed no further pass");
  });

  test("a read short of the whole lineup on a service left flagged as needing login earns no re-attempt", async (t) => {

    // The validator rejects the read and its page decides nothing, so the flag stands, and that login's own check reads the service once the user logs in.
    t.mock.method(LOG, "warn", () => { /* The classifier's line is not under test here. */ });

    enable({ ...shortProvider("short-flagged"), validatePrecache: (): boolean => false });
    markSignInNeedsLogin({ id: "short-flagged", kind: "signIn" });
    walkResults = { "short-flagged": ONE_CHANNEL };

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.deepEqual(attempts, { "short-flagged": 1 }, "the cycle attempted the service");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 0, "and armed no re-attempt for it");
  });

  /* A walk's tab would appear in the tab strip of the shared window the user is logging in through, and a walk of the service being logged into would meet its
   * login wall and flag the service mid-login. So the automatic walks stand aside while a session is on screen and come back for the services afterwards, on the
   * same deferred schedule the rows above drive. The user-initiated browse endpoint is deliberately not gated: the user asked for that walk.
   *
   * These rows drive the real login module through startLoginMode and clearLoginState, because the guard production reads is that module's own flag. The stub
   * login dependencies supply no clock, so the session's fifteen-minute timeout arms on the system clock rather than on the row's TestClock, which the scheduler
   * and the walk deadlines run on. It never fires within a row: clearLoginState, called in each row and again in the afterEach, disposes it.
   */
  describe("standing aside for a login session", () => {

    test("the cycle defers a service rather than walking it, and the re-attempt walks it once the session ends", async (t) => {

      /* The guard's whole shape in one row. The cycle opens no discovery page and runs no walk while the session is up, says so on its completion line, and
       * hands the service to the same re-attempt an empty walk would have gone to - and the re-attempt, firing after the session ends, does the walk. The
       * completion line is also read for what it must NOT say: a deferred service never walked, so counting it as one whose read failed would be a different
       * claim about the same slug.
       */
      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      enable(deferredProvider("deferred-login"));

      await startStubLogin();

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(discoveryPageCreations, [], "the cycle opened no discovery tab while the session was on screen");
      assert.deepEqual(walks, {}, "and ran no discovery walk");

      const completion = completionLine(info.mock.calls);

      assert.ok(completion, "the cycle still reported its completion");
      assert.ok(completion.includes("1 deferred for a login session"), "the completion line names what the session deferred");
      assert.ok(!completion.includes("failed"), "a deferred service is not counted as one whose read failed");

      // The session ends and the re-attempt fires: the walk it was owed happens now.
      walkResults = { "deferred-login": ONE_CHANNEL };

      clearLoginState();

      await fire(PRECACHE_RETRY_DELAY);

      assert.equal(discoveryPageCreations.length, 1, "the re-attempt opened the discovery tab it deferred");
      assert.deepEqual(walks, { "deferred-login": 1 }, "and walked the service exactly once");
    });

    test("a re-attempt that meets a login session re-arms every service it still owes, not just the one it stopped on", async () => {

      /* The re-arm has to carry the whole remainder. A pass that armed only the slug it collided with would drop every service behind it in the queue, and
       * those services would never be walked at all - so the row queues two, collides on the first, and counts the walks after the session ends.
       */
      enable(deferredProvider("deferred-first"), deferredProvider("deferred-second"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      // Counted as precacheService invocations, exactly as the rows above count them, because the attempt is the unit the scheduler owes. The stub page classifies
      // an empty walk as a consent overlay, so no incomplete-walk retry runs here.
      assert.deepEqual(attempts, { "deferred-first": 1, "deferred-second": 1 }, "the cycle attempted both services, and both came back empty");

      // The session opens inside the re-attempt's delay, so the pass meets it on its first service.
      await startStubLogin();

      discoveryPageCreations = [];
      walks = {};
      walkResults = { "deferred-first": ONE_CHANNEL, "deferred-second": ONE_CHANNEL };

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(discoveryPageCreations, [], "the pass opened no discovery tab while the session was on screen");
      assert.deepEqual(walks, {}, "and walked nothing");

      clearLoginState();

      await fire(PRECACHE_RETRY_DELAY);

      assert.equal(discoveryPageCreations.length, 2, "the re-armed pass opened one tab per service it still owed");
      assert.deepEqual(walks, { "deferred-first": 1, "deferred-second": 1 }, "both services were walked, not only the one the pass stopped on");
    });

    test("the cycle walks the service normally when no login session is on screen", async () => {

      // The guard's other side, so the row above cannot pass by the cycle being broken for every service rather than deferring for this one.
      enable(deferredProvider("deferred-login"));
      walkResults = { "deferred-login": ONE_CHANNEL };

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.equal(discoveryPageCreations.length, 1, "the cycle opened the discovery tab");
      assert.deepEqual(walks, { "deferred-login": 1 }, "and walked the service");
    });

    test("a service not in use is neither read nor deferred, even with a login session on screen", async (t) => {

      /* A service the pass does not read is not one it owes a read at all, so it must never be deferred - deferring it would put a service the user switched
       * off onto a schedule that walks it minutes later. The row runs both sides in one cycle: the service the list leaves out and, beside it, one the session
       * really does defer.
       */
      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      mockProviders = { "login-kept": deferredProvider("login-kept"), "login-outside": deferredProvider("login-outside") };
      setServiceOrder(["login-kept"]);

      await startStubLogin();

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(discoveryPageCreations, [], "neither service opened a discovery tab");
      assert.ok(info.mock.calls.some((call) => (String(call.arguments[0]).startsWith("Starting channel lineup precaching")) && (call.arguments[1] === 1)),
        "the cycle counted only the service in use as one to read");
      assert.ok(completionLine(info.mock.calls)?.includes("1 deferred for a login session"), "and only it is counted as deferred");

      // The re-attempt is the proof the outside service was never queued: once the session ends, the pass walks the kept service and nothing else.
      walkResults = { "login-kept": ONE_CHANNEL, "login-outside": ONE_CHANNEL };

      clearLoginState();

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(walks, { "login-kept": 1 }, "the re-attempt walked only the service in use");
    });

    test("a re-attempt skips a service read successfully since its failure and re-arms only what the session interrupted", async (t) => {

      /* A successful read since the failure and a session that opens partway through both leave a service unwalked, and they are read in that order. A read that
       * succeeded - from a later cycle, or from a user opening the channel browser - makes the walk pointless, so that service is skipped with its debug line and
       * is never re-armed; a session stops the pass where it stands and re-arms the remainder. Reading the success first only shows when the two meet: the queue
       * here holds a settled service before the session opens and another after it, and the second is the one a pass that asked about the session first would
       * re-arm.
       */
      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      const settled = deferredProvider("pass-settled");
      const lateSettled = deferredProvider("pass-late-settled");

      enable(settled, deferredProvider("pass-walks"), lateSettled, deferredProvider("pass-collides"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "pass-collides": 1, "pass-late-settled": 1, "pass-settled": 1, "pass-walks": 1 },
        "the cycle attempted all four and every one came back empty, so all four are owed a second pass");

      // The interval does its work: two services are read successfully by another path, and the service between them opens a login session from inside its own
      // walk, so the pass meets the session with one settled service already behind it and one still ahead.
      walkResults = { "pass-late-settled": ONE_CHANNEL, "pass-settled": ONE_CHANNEL };

      await readGuide(settled);
      await readGuide(lateSettled);

      walks = {};

      mockProviders = { ...mockProviders, "pass-walks": deferredProvider("pass-walks", async (): Promise<DiscoveredChannel[]> => {

        walks["pass-walks"] = (walks["pass-walks"] ?? 0) + 1;

        await startStubLogin();

        return ONE_CHANNEL;
      }) };

      await fire(PRECACHE_RETRY_DELAY);

      const skipped = debug.mock.calls.filter((call) => String(call.arguments[1]).includes("a read has succeeded since it failed"))
        .map((call) => String(call.arguments[2]));

      assert.deepEqual(skipped, [ "pass-settled", "pass-late-settled" ],
        "both services read since their failures are skipped with their own line, including the one the session was already up for");

      assert.deepEqual(walks, { "pass-walks": 1 }, "only the service that was neither settled nor behind the session was walked");

      // What the session interrupted is re-armed and nothing else is: the next pass walks exactly the remainder.
      walkResults = { "pass-collides": ONE_CHANNEL, "pass-late-settled": ONE_CHANNEL, "pass-settled": ONE_CHANNEL, "pass-walks": ONE_CHANNEL };
      walks = {};

      clearLoginState();

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(walks, { "pass-collides": 1 }, "the re-armed pass walked exactly the remainder the session stopped it on");
    });

    test("a completion line carrying both a failed read and a login deferral names them in that order", async (t) => {

      /* The line composes its clauses in a fixed order - what failed and will be re-attempted, then what the cycle stood aside from - so a row that produces
       * both at once is what holds that order in place. A line that reordered them would still be true and would read as a different sentence every time the
       * mix changed.
       */
      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      let sessionStarted = false;

      enable(deferredProvider("cycle-unsettled", async (): Promise<DiscoveredChannel[]> => {

        walks["cycle-unsettled"] = (walks["cycle-unsettled"] ?? 0) + 1;

        // The session opens from inside the first walk, so the service behind this one meets it on the next turn of the cycle's loop.
        if(!sessionStarted) {

          sessionStarted = true;

          await startStubLogin();
        }

        return [];
      }), deferredProvider("cycle-deferred"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      const completion = completionLine(info.mock.calls);

      assert.ok(completion, "the cycle reported its completion");

      const failedAt = completion.indexOf("failed and will be re-attempted");
      const deferredAt = completion.indexOf("deferred for a login session");

      assert.notEqual(failedAt, -1, "the line names the read that failed");
      assert.notEqual(deferredAt, -1, "and the service the session deferred");
      assert.ok(failedAt < deferredAt, "the failed clause comes before the login-deferral clause");
    });
  });

  /* Which services a pass reads is isSignInInUse's answer over each provider's sign-in record, in the registry's order: with a service list set, the providers it
   * names, and with none, the providers whose guide domain has a recorded login state. The rows read the order the walks ran in and the skips the in-use rule
   * produces at fire time, at a service's turn and at a re-attempt's.
   */
  describe("which services a pass reads", () => {

    test("with a service list set, a pass reads the providers it names, in the provider registry's order rather than the list's", async () => {

      const order: string[] = [];
      const ordered = (slug: string): ProviderModule => deferredProvider(slug, async (): Promise<DiscoveredChannel[]> => {

        order.push(slug);

        return ONE_CHANNEL;
      });

      // The registry's order is the order the row registers the providers in, which is neither the list's nor the alphabet's.
      mockProviders = Object.fromEntries([ "set-third", "set-first", "set-left-out", "set-second" ].map((slug) => [ slug, ordered(slug) ]));
      setServiceOrder([ "set-first", "set-second", "set-third" ]);

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(order, [ "set-third", "set-first", "set-second" ], "the registry's order, and the provider the list leaves out is not read");
    });

    test("with no list set, a pass reads the providers verified or flagged as needing login, and leaves out one with no login state", async () => {

      mockProviders = { "set-flagged": deferredProvider("set-flagged"), "set-unknown": deferredProvider("set-unknown"),
        "set-verified": deferredProvider("set-verified") };
      walkResults = { "set-flagged": ONE_CHANNEL, "set-unknown": ONE_CHANNEL, "set-verified": ONE_CHANNEL };

      markSignInVerified({ id: "set-verified", kind: "signIn" });
      markSignInNeedsLogin({ id: "set-flagged", kind: "signIn" });

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "set-flagged": 1, "set-verified": 1 }, "the verified and the flagged provider were read, and the unknown one was not");
    });

    test("a service that falls out of use while the cycle walks an earlier one is skipped at its turn, and the service after it is walked", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      enable(deferredProvider("turn-first", async (): Promise<DiscoveredChannel[]> => {

        // A list save lands while this walk runs.
        setServiceOrder([ "turn-first", "turn-third" ]);

        return ONE_CHANNEL;
      }), deferredProvider("turn-second"), deferredProvider("turn-third"));

      walkResults = { "turn-second": ONE_CHANNEL, "turn-third": ONE_CHANNEL };

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "turn-first": 1, "turn-third": 1 }, "the service that left was skipped at its turn and the one after it was walked");

      const skipLine = debug.mock.calls.find((call) => (call.arguments[0] === "precache") &&
        (call.arguments[1] === "Skipping precache for %s: PrismCast no longer counts it as in use."));

      assert.ok(skipLine, "the skip is logged in the precache category");
      assert.equal(skipLine.arguments[2], "turn-second", "and names the service that left");
    });

    test("a scope that admits no service in use fires without a start line, and a later request arms a cycle", async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      enable(deferredProvider("empty-listed"));
      walkResults = { "empty-listed": ONE_CHANNEL };

      startPrecaching(deps);

      // The list comes to name only a service with no guide inside the settle delay, which leaves no service in use.
      setServiceOrder(["disneyplus"]);

      await fire(PRECACHE_DELAY);

      assert.equal(startLines(info.mock.calls), 0, "the cycle that admitted no service in use logged no start line");
      assert.deepEqual(attempts, {}, "and walked nothing");

      // A later request arms. Its cycle is the positive control: the harness captures the start line a walking cycle logs.
      setServiceOrder(["empty-listed"]);

      startPrecaching(deps);

      assert.equal(armed(PRECACHE_DELAY), 2, "the later request armed a cycle");

      await fire(PRECACHE_DELAY);

      assert.equal(startLines(info.mock.calls), 1, "the later cycle logged its start line");
      assert.deepEqual(attempts, { "empty-listed": 1 }, "and walked the service in use");
    });

    test("a deferred pass skips a service that fell out of use, and stops when no browser is connected", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      enable(deferredProvider("pass-removed"), deferredProvider("pass-kept"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "pass-kept": 1, "pass-removed": 1 }, "the cycle left each service unread, so the re-attempt owes each one");

      // In the interval the list comes to leave one service out.
      setServiceOrder(["pass-kept"]);

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "pass-kept": 2, "pass-removed": 1 }, "the pass walked only the service still in use");

      const skipLines = debug.mock.calls.filter((call) => (call.arguments[0] === "precache") &&
        String(call.arguments[1]).startsWith("Skipping the deferred re-attempt for %s")).map((call) => [ call.arguments[1], call.arguments[2] ]);

      assert.deepEqual(skipLines, [[ "Skipping the deferred re-attempt for %s: PrismCast no longer counts it as in use.", "pass-removed" ]],
        "the skip is logged in the precache category and names its service");

      // A launch's cycle leaves the kept service unread again, and the browser is gone by the time its re-attempt fires.
      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "pass-kept": 3, "pass-removed": 1 }, "the launch's cycle walked the kept service, which came back empty");

      const retriesArmed = armed(PRECACHE_RETRY_DELAY);

      browserConnected = false;
      browserAcquisitions = 0;

      await fire(PRECACHE_RETRY_DELAY);

      assert.equal(browserAcquisitions, 0, "the pass reached for no browser");
      assert.deepEqual(attempts, { "pass-kept": 3, "pass-removed": 1 }, "and walked nothing");
      assert.equal(armed(PRECACHE_RETRY_DELAY), retriesArmed, "and re-armed nothing");
    });
  });

  /* A launch requests a pass over every service in use and restarts the periodic tick, and the tick makes the launch's request again on its own. The rows read
   * the passes the schedule runs against the virtual clock, so the interval each pass waits is the one the module declares.
   */
  describe("the launch and the periodic tick", () => {

    test("the tick requests a full pass again and re-arms itself, and a launch restarts it from its own pass", async () => {

      enable(deferredProvider("tick-svc"));
      walkResults = { "tick-svc": ONE_CHANNEL };

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "tick-svc": 1 }, "the launch's pass read the service");

      // The tick fires an interval after the launch, requesting the same pass and arming the next tick.
      await fire(PRECACHE_INTERVAL - PRECACHE_DELAY);

      assert.equal(armed(PRECACHE_INTERVAL), 2, "the tick re-armed itself");

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "tick-svc": 2 }, "and its pass read the service a settle delay later");

      // A launch halfway into the next interval restarts it: the tick armed before the launch never fires.
      await fire((PRECACHE_INTERVAL / 2) - PRECACHE_DELAY);

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "tick-svc": 3 }, "the launch's own pass read the service");

      await fire(PRECACHE_INTERVAL / 2);

      assert.deepEqual(attempts, { "tick-svc": 3 }, "the tick the launch replaced fired nothing at its old deadline");

      await fire((PRECACHE_INTERVAL / 2) - PRECACHE_DELAY);
      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "tick-svc": 4 }, "and the launch's tick fired an interval after the launch");
    });
  });

  /* A pass reads a guide only while the browser is free: no stream registered, pending or established, and no capture impairment. A pass that fires busy waits,
   * re-checking each minute with the guard free, and a stream that registers while a walk runs stops that walk through its controller. The rows fire stream
   * registrations through the stub's recorded listeners, the way registerStream tells its own, and read the page each stopped walk had open.
   */
  describe("a busy browser and a stream that stops a walk", () => {

    test("a cycle that fires while a stream is registered waits, re-checking each minute with the guard free, and walks once the stream ends", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      t.mock.method(LOG, "info", () => { /* The check's lines are not under test here. */ });

      enable(deferredProvider("busy-svc"));
      walkResults = { "busy-svc": ONE_CHANNEL };
      streamCount = 1;

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, {}, "the cycle read nothing while the stream ran");
      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Deferring the precache cycle: %s. Re-checking in %ds.") &&
        (call.arguments[2] === "a stream is active") && (call.arguments[3] === PRECACHE_BUSY_RECHECK / 1000)), "and said why and when it looks again");

      // The waiting cycle holds no guard, so a login that ends meanwhile has its check read at once, whatever is streaming.
      markSignInNeedsLogin({ id: "busy-svc", kind: "signIn" });

      requestLoginCheck({ service: "busy-svc", url: "https://www.busy-svc.test/login" }, deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "busy-svc": 1 }, "the check read the service while the cycle waited");
      assert.equal(getSignInState({ id: "busy-svc", kind: "signIn" })?.status, "verified", "and confirmed the login");

      await fire(PRECACHE_BUSY_RECHECK);

      assert.deepEqual(attempts, { "busy-svc": 1 }, "the cycle waited another minute while the stream still ran");

      streamCount = 0;

      await fire(PRECACHE_BUSY_RECHECK);

      assert.deepEqual(attempts, { "busy-svc": 2 }, "and read the service within a minute of the stream's end");
      // The busy re-check shares its length with a walk's deadline, so the waits are counted off their lines rather than off the clock's ledger.
      assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === "Deferring the precache cycle: %s. Re-checking in %ds.").length, 2,
        "having re-checked once a minute");
    });

    test("an impaired browser holds a cycle back the same way, and a re-attempt that fires busy re-arms on its own delay", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      enable(deferredProvider("impaired-svc"));
      captureImpairment = IMPAIRED;

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, {}, "the cycle read nothing on an impaired browser");
      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Deferring the precache cycle: %s. Re-checking in %ds.") &&
        (call.arguments[2] === "the browser is impaired")), "and named the impairment as its reason");

      captureImpairment = null;

      await fire(PRECACHE_BUSY_RECHECK);

      assert.deepEqual(attempts, { "impaired-svc": 1 }, "the cycle read the service once the impairment cleared, and found nothing");

      captureImpairment = IMPAIRED;

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "impaired-svc": 1 }, "the re-attempt read nothing on the impaired browser");
      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Deferring the discovery re-attempt: %s.") &&
        (call.arguments[2] === "the browser is impaired")), "and named the impairment as its reason");
      assert.equal(armed(PRECACHE_RETRY_DELAY), 2, "and re-armed on its own delay");

      captureImpairment = null;
      walkResults = { "impaired-svc": ONE_CHANNEL };

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "impaired-svc": 2 }, "the re-armed re-attempt read the service once the browser was free");
    });

    test("a stream registering mid-walk stops the walk, which records and owes nothing, and the rest of the pass walks within a minute of its end", async (t) => {

      /* The stopped walk hands back a partial read after its page closes, the shape a provider whose poll ends on a closed page returns, so the row reads that
       * a returned read is still a stop: no timing line, no outcome recorded, nothing owed. The pass hands both services on, the stopped one included, and the
       * cycle that takes them waits for the stream to end.
       */
      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const closing = closingPages("partial");

      stubBrowser = closing.browser;
      enable(deferredProvider("stop-first", closing.walk), deferredProvider("stop-second"));
      walkResults = { "stop-second": ONE_CHANNEL };

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "stop-first": 1 }, "precondition: the cycle is walking the first service");

      startStream();

      await settle(SETTLE_TURNS);

      assert.ok(pageEvents.includes("close"), "the stream's registration closed the walk's page");
      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Stopped the precache walk for %s: a stream started.") &&
        (call.arguments[2] === "stop-first")), "the stop is logged naming the service");
      assert.deepEqual(info.mock.calls.find((call) => String(call.arguments[0]).startsWith("Channel lineup precaching paused"))?.arguments,
        [ "Channel lineup precaching paused because %s: %d service%s cached and %d still to read.", "a stream started", 0, "s", 2 ],
        "the pause line takes the completion line's place, counting both services still to read");
      assert.equal(completionLine(info.mock.calls), null, "and no completion line is logged");
      assert.ok(!info.mock.calls.some((call) => String(call.arguments[0]).startsWith("Precached")), "the stopped walk logged no timing line");
      assert.equal(getSignInState({ id: "stop-first", kind: "signIn" }), null, "recorded no outcome");
      assert.equal(armed(PRECACHE_RETRY_DELAY), 0, "and owes no re-attempt");

      // The hand-off's cycle finds the stream still running and waits.
      stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;
      mockProviders = { ...mockProviders, "stop-first": deferredProvider("stop-first") };
      walkResults = { "stop-first": ONE_CHANNEL, "stop-second": ONE_CHANNEL };

      await fire(PRECACHE_DELAY);
      await fire(PRECACHE_BUSY_RECHECK);

      assert.deepEqual(attempts, { "stop-first": 1 }, "nothing was read while the stream ran");

      streamCount = 0;

      await fire(PRECACHE_BUSY_RECHECK);

      assert.deepEqual(attempts, { "stop-first": 2, "stop-second": 1 }, "both services were read within a minute of the stream's end");
    });

    test("a stream registering at the walk's first await stops the walk before its page opens", async (t) => {

      /* The subscription is taken before the busy read, and nothing awaits between them and the browser acquisition, so a stream registering while the walk
       * acquires its browser is heard: the controller aborts before the page exists, and the page session reads the abort once the acquisition answers and opens
       * no page.
       */
      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const registeringDeps: PrecachingDeps = {

        ...deps,
        getCurrentBrowser: async (): Promise<Browser> => {

          browserAcquisitions++;
          startStream();

          return stubBrowser;
        }
      };

      enable(deferredProvider("first-await"));
      walkResults = { "first-await": ONE_CHANNEL };

      startPrecaching(registeringDeps);

      await fire(PRECACHE_DELAY);

      assert.equal(browserAcquisitions, 1, "the walk reached its first await");
      assert.deepEqual(walks, {}, "and read nothing");
      assert.deepEqual(discoveryPageCreations, [], "no page was opened");
      assert.deepEqual(pageEvents.filter((event) => [ "close", "goto", "mute" ].includes(event)), [], "and nothing was prepared or loaded");
      assert.deepEqual(info.mock.calls.find((call) => String(call.arguments[0]).startsWith("Channel lineup precaching paused"))?.arguments.slice(1),
        [ "a stream started", 0, "s", 1 ], "and the pass paused with the service still to read");
    });

    test("the shutdown's stop ends a walk in flight, which records, owes and hands on nothing and logs no line", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const closing = closingPages("partial");

      let shuttingDown = false;

      const shutdownDeps: PrecachingDeps = { ...deps, isGracefulShutdown: (): boolean => shuttingDown };

      stubBrowser = closing.browser;
      enable(deferredProvider("shut-first", closing.walk), deferredProvider("shut-second"));

      startPrecaching(shutdownDeps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "shut-first": 1 }, "precondition: the cycle is walking the first service");

      const linesBefore = debug.mock.callCount() + info.mock.callCount();

      shuttingDown = true;
      stopPrecaching();

      await settle(SETTLE_TURNS);

      assert.ok(pageEvents.includes("close"), "the stop closed the walk's page");
      assert.equal(debug.mock.callCount() + info.mock.callCount(), linesBefore, "and the pass logged nothing after it");
      assert.equal(getSignInState({ id: "shut-first", kind: "signIn" }), null, "the stopped walk recorded no outcome");
      assert.equal(clock.pending, 0, "and nothing - no re-attempt, no hand-off, no tick - is left on the clock");
      assert.deepEqual(attempts, { "shut-first": 1 }, "the service behind it was never walked");
    });

    test("a stream that stops a re-attempt's walk re-arms everything the pass still owes", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      enable(deferredProvider("re-first"), deferredProvider("re-second"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "re-first": 1, "re-second": 1 }, "the cycle left both services owed");

      const closing = closingPages("rejected");

      stubBrowser = closing.browser;
      mockProviders = { ...mockProviders, "re-first": deferredProvider("re-first", closing.walk) };

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "re-first": 2, "re-second": 1 }, "precondition: the re-attempt is walking the first service");

      startStream();

      await settle(SETTLE_TURNS);

      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Deferring %d service%s from the discovery re-attempt: %s.") &&
        (call.arguments[2] === 2) && (call.arguments[4] === "a stream started")), "the pass re-armed both services it still owed");
      assert.equal(armed(PRECACHE_RETRY_DELAY), 3, "on its own delay, after the arm each of the cycle's two failures made");

      streamCount = 0;
      stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;
      mockProviders = { ...mockProviders, "re-first": deferredProvider("re-first") };
      walkResults = { "re-first": ONE_CHANNEL, "re-second": ONE_CHANNEL };

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "re-first": 3, "re-second": 2 }, "and the re-armed pass read both");
    });
  });

  /* A cycle that cannot take on a scope hands it on rather than dropping it: a cycle that fires while a read holds the guard waits in requestedScope for that
   * read's release, and a paused cycle hands the services it had not finished on the same way. The rows read what the hand-off arms and what the pass after it
   * reads.
   */
  describe("a cycle's hand-off", () => {

    test("a cycle that fires while another walks waits for that walk's release, and then walks once", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      enable(deferredProvider("hand-svc", async (): Promise<DiscoveredChannel[]> => gate.promise));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      // A relaunch while the first cycle walks arms its own, and that one fires while the first still walks.
      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "hand-svc": 1 }, "the second cycle walked nothing beside the first");
      assert.ok(debug.mock.calls.some((call) => call.arguments[1] === "Precache deferred: already in progress."), "and recorded its scope for the release");

      mockProviders = { "hand-svc": deferredProvider("hand-svc") };
      walkResults = { "hand-svc": ONE_CHANNEL };

      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.equal(armed(PRECACHE_DELAY), 3, "the first cycle's release handed the recorded scope on as a fresh request");

      await fire(PRECACHE_DELAY);
      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "hand-svc": 2 }, "which walked the service once");
      assert.equal(startLines(info.mock.calls), 2, "and two cycles ran in all");
    });

    test("a paused cycle's hand-off joins a pending cycle on that cycle's timer, and one cycle reads the merge", async () => {

      // A launch's cycle is pending when the first cycle pauses, so the hand-off merges into it rather than arming a cycle of its own.
      const closing = closingPages("rejected");

      stubBrowser = closing.browser;
      enable(deferredProvider("merge-first", closing.walk), deferredProvider("merge-second"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      startPrecaching(deps);
      startStream();

      await settle(SETTLE_TURNS);

      assert.equal(armed(PRECACHE_DELAY), 2, "the hand-off armed no cycle of its own beside the relaunch's");

      stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;
      mockProviders = { "merge-first": deferredProvider("merge-first"), "merge-second": deferredProvider("merge-second") };
      walkResults = { "merge-first": ONE_CHANNEL, "merge-second": ONE_CHANNEL };
      streamCount = 0;

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "merge-first": 2, "merge-second": 1 }, "the one pending cycle read every service");
    });

    test("a busy pause at a service's turn hands the rest on, and a cycle waiting for quiet leaves a pending re-attempt on its own delay", async () => {

      /* The first service's walk finds nothing and arms the re-attempt, and the browser is marked impaired while that walk runs, so the next turn finds it busy
       * before it opens a page. The hand-off's cycle then waits out the impairment, and its minute re-checks leave the re-attempt where it was armed.
       */
      enable(deferredProvider("owed-first", async (): Promise<DiscoveredChannel[]> => {

        captureImpairment = IMPAIRED;

        return [];
      }), deferredProvider("owed-second"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "owed-first": 1 }, "the busy turn opened no page for the second service");
      assert.equal(clock.pending, 3, "the tick, the re-attempt and the hand-off's cycle are pending together");

      await fire(PRECACHE_DELAY);
      await fire(PRECACHE_BUSY_RECHECK);

      captureImpairment = null;
      mockProviders = { "owed-first": deferredProvider("owed-first"), "owed-second": deferredProvider("owed-second") };
      walkResults = { "owed-first": ONE_CHANNEL, "owed-second": ONE_CHANNEL };

      await fire(PRECACHE_BUSY_RECHECK);

      assert.deepEqual(attempts, { "owed-first": 1, "owed-second": 1 }, "the hand-off's cycle read only the service it was handed");
      assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and the waits armed no second re-attempt");

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "owed-first": 2, "owed-second": 1 }, "the re-attempt fired on its own delay and read the service it owed");
    });

    test("stopPrecaching disposes a pending cycle, the tick and a pending re-attempt alike, leaving no timer on the clock", async () => {

      enable(deferredProvider("stop-owed", async (): Promise<DiscoveredChannel[]> => {

        captureImpairment = IMPAIRED;

        return [];
      }), deferredProvider("stop-handed"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.equal(clock.pending, 3, "the hand-off's cycle is pending beside the tick and the re-attempt");

      stopPrecaching();

      assert.equal(clock.pending, 0, "the stop disposed every pending timer");
    });
  });

  // Another page of a service's site open through the shared page helper - an on-demand discovery, or a session renewal - holds a background read of that
  // service back, so two pages of one site never load side by side.
  describe("another page of a service's site", () => {

    test("a cycle defers such a service to the re-attempt and reads the rest", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const heldProvider = deferredProvider("held-svc");

      enable(heldProvider, deferredProvider("held-other"));
      walkResults = { "held-other": ONE_CHANNEL, "held-svc": ONE_CHANNEL };

      const holding = holdPage(heldProvider);

      await settle(SETTLE_TURNS);

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "held-other": 1 }, "the cycle read the other service and not the one whose site had a page open");
      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Deferring the precache for %s: another page of its site is open.") &&
        (call.arguments[2] === "held-svc")), "and logged the deferral naming it");
      assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "which it handed to the re-attempt");

      holding.release();
      await holding.session;
      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "held-other": 1, "held-svc": 1 }, "the re-attempt read the service once its page had closed");
    });

    test("a re-attempt defers such a service alone and reads the services behind it", async () => {

      const heldProvider = deferredProvider("rheld-svc");

      enable(heldProvider, deferredProvider("rheld-other"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "rheld-other": 1, "rheld-svc": 1 }, "the cycle left both services owed");

      walkResults = { "rheld-other": ONE_CHANNEL, "rheld-svc": ONE_CHANNEL };

      const holding = holdPage(heldProvider);

      await settle(SETTLE_TURNS);
      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "rheld-other": 2, "rheld-svc": 1 }, "the pass read the service behind the deferred one");
      assert.equal(armed(PRECACHE_RETRY_DELAY), 3, "and re-armed the deferred one alone, after the arm each of the cycle's two failures made");

      holding.release();
      await holding.session;
      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "rheld-other": 2, "rheld-svc": 2 }, "which the next pass read");
    });
  });

  /* A failure takes its place in one read order with every successful read, and the re-attempt reads a service only when its latest failure is ordered after its
   * last successful read. The rows place a success before the pass, during it and between two failures, and read a walk a refresh aborted, which the route's own
   * guard keeps from the recorder, so it marks nothing and writes no lineup.
   */
  describe("the read order the re-attempt reads", () => {

    test("a service read successfully during the pass, before its turn, is skipped", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const laterProvider = deferredProvider("order-later");

      enable(deferredProvider("order-first"), laterProvider);

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      // The first owed service's read is where a user opens the channel browser on the second, which reads its guide successfully.
      mockProviders = { ...mockProviders, "order-first": deferredProvider("order-first", async (): Promise<DiscoveredChannel[]> => {

        walkResults = { "order-later": ONE_CHANNEL };

        await readGuide(laterProvider);

        return ONE_CHANNEL;
      }) };

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "order-first": 2, "order-later": 2 }, "the later service was read once by the discovery and not again by the pass");
      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Skipping the deferred re-attempt for %s: a read has succeeded since it failed.") &&
        (call.arguments[2] === "order-later")), "which skipped it with its line");
    });

    test("a failure after a success is still owed: failure, success, failure, and the re-attempt reads the service", async () => {

      const provider = deferredProvider("order-again");

      enable(provider);

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      walkResults = { "order-again": ONE_CHANNEL };

      await readGuide(provider);

      walkResults = {};

      assert.equal(armDeferredRetry(provider, "rejected", deps), true, "a later failed read arms the re-attempt again");

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "order-again": 3 }, "the re-attempt read the service its latest failure owed");
    });

    test("a walk a refresh aborts records nothing, though it hands back a partial read: its sign-in stays unverified and no lineup is written", async (t) => {

      /* The route's afterWalk skips the recorder once its walk's signal has aborted, and that guard alone keeps a refresh-aborted walk out of the read order, the
       * sign-in's mark and the lineup store. The row stands the route up on this file's stubs, starts a read whose walk hands back a partial read once its page
       * closes, and aborts it with a refresh, whose own walk comes back empty and so marks nothing and writes nothing. With no saved lineup on file, an aborted
       * walk the recorder took would mark its sign-in verified and write its lineup.
       */
      t.mock.method(LOG, "warn", () => { /* The replacement's empty read is not under test here. */ });

      const closing = closingPages("partial");
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const listening = Promise.withResolvers<void>();
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const walking = Promise.withResolvers<void>();

      let walksSeen = 0;

      // The first walk is the read the refresh aborts, and the second is the refresh's own.
      const provider = Object.assign(deferredProvider("order-aborted", async (): Promise<DiscoveredChannel[]> => {

        if(++walksSeen > 1) {

          return [];
        }

        walking.resolve();

        return closing.walk();
      }), { getCachedChannels: (): null => null });

      const app = express();

      stubBrowser = closing.browser;
      mockProviders = { "order-aborted": provider };
      setupServicesEndpoint(app, {

        armDeferredRetry,
        awaitBackgroundPageNotice,
        getProviderBySlug: (slug: string): ProviderModule | undefined => mockProviders[slug],
        isBackgroundPageHeld,
        joinBackgroundRead,
        precachingDeps: deps,
        providerNeedsLogin,
        recordDiscoveryOutcome,
        withProviderGuidePage: (walked, options): Promise<DiscoveredChannel[]> => withProviderGuidePage(walked, options, deps)
      });

      const server = app.listen(0, "127.0.0.1", () => listening.resolve());

      server.on("error", listening.reject);

      await listening.promise;

      const url = "http://127.0.0.1:" + String((server.address() as AddressInfo).port) + serviceChannelsPath("order-aborted");

      try {

        const browse = fetch(url);

        await walking.promise;

        const refresh = fetch(url + "?refresh=true");
        const responses = await Promise.all([ browse, refresh ]);

        await Promise.all(responses.map(async (response): Promise<string> => response.text()));
        await settle(SETTLE_TURNS);

        assert.equal(walksSeen, 2, "precondition: the refresh aborted the first walk and walked the guide in its place");
        assert.notEqual(getSignInState({ id: "order-aborted", kind: "signIn" })?.status, "verified", "the aborted walk's partial read marked nothing");
        assert.deepEqual(persistedLineups.filter(({ slug }) => slug === "order-aborted"), [], "and wrote no lineup");
      } finally {

        // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
        const closed = Promise.withResolvers<void>();

        server.closeAllConnections();
        server.close(() => closed.resolve());

        await closed.promise;
      }
    });
  });

  /* Every walk precacheService runs is the background read joinBackgroundRead answers for its service while the walk runs, with the walk's own settlement, so a
   * channel browser request joining it meets what the walk's caller meets. The rows read the record during a walk and after each way a walk ends.
   */
  describe("the background read a channel browser request joins", () => {

    test("a cycle's walk is its service's background read while it runs, and the record clears once the read lands", async () => {

      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      enable(deferredProvider("join-svc", async (): Promise<DiscoveredChannel[]> => gate.promise));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      const joined = joinBackgroundRead("join-svc");

      assert.ok(joined, "the walk in flight is the service's background read");
      assert.equal(joinBackgroundRead("join-another"), null, "and no other service's");

      gate.resolve(ONE_CHANNEL);

      assert.deepEqual(await joined, { channels: ONE_CHANNEL, complete: true, verdict: "confirmed" },
        "a joiner meets the read's own channels beside the verdict the recorder gave them");

      await settle(SETTLE_TURNS);

      assert.equal(joinBackgroundRead("join-svc"), null, "the record cleared once the read landed");
    });

    test("a walk that rejects rejects its joiners with the same error, and the record clears", async (t) => {

      t.mock.method(LOG, "warn", () => { /* The cycle's failure line is not under test here. */ });

      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      enable(deferredProvider("join-failed", async (): Promise<DiscoveredChannel[]> => gate.promise));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      const joined = joinBackgroundRead("join-failed");

      assert.ok(joined, "precondition: the walk is the service's background read");

      gate.reject(new Error("The guide failed to render."));

      await assert.rejects(joined, /The guide failed to render/, "a joiner meets the walk's own rejection");
      await settle(SETTLE_TURNS);

      assert.equal(joinBackgroundRead("join-failed"), null, "the record cleared once the walk failed");
    });

    test("a stream stopping the walk rejects its joiners with DiscoveryWalkStoppedError despite a partial read, and the record clears", async (t) => {

      t.mock.method(LOG, "info", () => { /* The pause line is not under test here. */ });

      const closing = closingPages("partial");

      stubBrowser = closing.browser;
      enable(deferredProvider("join-stopped", closing.walk));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      const joined = joinBackgroundRead("join-stopped");

      assert.ok(joined, "precondition: the walk is the service's background read");

      startStream();

      await assert.rejects(joined, DiscoveryWalkStoppedError, "the walk handed back a partial read after its page closed, and a joiner still meets the stop");
      await settle(SETTLE_TURNS);

      assert.equal(joinBackgroundRead("join-stopped"), null, "the record cleared once the stopped walk settled");
    });

    test("a walk begun while another's record stands takes the record, and the earlier walk's settlement leaves it standing", async () => {

      const firstGate = Promise.withResolvers<DiscoveredChannel[]>();
      const secondGate = Promise.withResolvers<DiscoveredChannel[]>();
      const firstRead = precacheService(deferredProvider("join-first", async (): Promise<DiscoveredChannel[]> => firstGate.promise), {}, deps);

      await settle(SETTLE_TURNS);

      const secondRead = precacheService(deferredProvider("join-second", async (): Promise<DiscoveredChannel[]> => secondGate.promise), {}, deps);

      await settle(SETTLE_TURNS);

      assert.equal(joinBackgroundRead("join-first"), null, "the later walk took the record");

      firstGate.resolve(ONE_CHANNEL);
      await firstRead;

      assert.ok(joinBackgroundRead("join-second"), "the earlier walk's settlement left the later walk's record standing");

      secondGate.resolve(ONE_CHANNEL);
      await secondRead;

      assert.equal(joinBackgroundRead("join-second"), null, "and the later walk cleared its own");
    });
  });

  /* A read the user asks for - a service a list change adds, in Service Setup or from the Channels tab - runs as soon as no other read holds the guard,
   * whatever is streaming, and holds for a login session, a lost browser or an impaired one. The rows queue reads directly through requestServiceReads and drive
   * each line of the queue's lifecycle: the run, the hand-off from a background read's release, a background pass yielding, the resume at a login's end and at
   * the first cycle's fire after a launch, a withdrawal, a shutdown, and the service list's observer saving the list. Each requested service is registered as
   * a provider not in use unless the row says otherwise, so no cycle reads it.
   */
  describe("reads a user asks for", () => {

    // An empty configuration file held in memory. Initializing from it resets CONFIG, the persisted service list among it, to the defaults and writes nothing
    // anywhere, so a row that saves the list through the real port starts from no list.
    const EMPTY_STORE: ConfigStore = {

      mutateConfigThen: async (fn) => fn({})(),
      readConfig: async () => ({ config: {}, parseError: false, readError: false })
    };

    // The line a requested read logs when a login session on screen holds the queue.
    const HOLDING = "Holding the requested guide reads: a login session is on screen.";

    /* The directory each row's own data directory is made in, made before the rows and removed after them. The health store flushes at a row's end into the
     * data directory current then, so a row's directory stays until this one is removed, and that flush lands inside it.
     */
    let rowsDir: string;

    before(async () => {

      rowsDir = await mkdtemp(path.join(os.tmpdir(), TMPDIR_PREFIX));
    });

    after(async () => {

      await rm(rowsDir, { force: true, recursive: true });
    });

    /**
     * Runs a row's saves of the service list in a data directory of its own, so the process write reaches a real file store, and leaves the data directory there
     * once the row ends.
     * @param row - The row's saves.
     */
    async function inDataDir(row: () => Promise<void>): Promise<void> {

      initializeDataDir(await mkdtemp(path.join(rowsDir, "row-")));

      await row();
    }

    /**
     * Reads whether a row's LOG.debug mock recorded a line, matched on its format and, when given, its first argument.
     * @param calls - The calls the row's LOG.debug mock recorded.
     * @param format - The line's format string.
     * @param label - The line's first argument, when the row reads it.
     * @returns True when the line was logged.
     */
    function debugLogged(calls: readonly { arguments: readonly unknown[] }[], format: string, label?: string): boolean {

      return calls.some((call) => (call.arguments[1] === format) && ((label === undefined) || (call.arguments[2] === label)));
    }

    test("a request with no browser connected queues nothing, since the next launch reads every service in use", async () => {

      mockProviders = { "req-none": deferredProvider("req-none") };
      walkResults = { "req-none": ONE_CHANNEL };
      browserConnected = false;

      requestServiceReads(new Set(["req-none"]), deps);

      browserConnected = true;
      resumeRequestedReads(deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, {}, "nothing was queued for the resume to run");
    });

    test("a requested read runs at once while a stream is registered", async () => {

      mockProviders = { "req-busy": deferredProvider("req-busy") };
      walkResults = { "req-busy": ONE_CHANNEL };
      streamCount = 1;

      requestServiceReads(new Set(["req-busy"]), deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "req-busy": 1 }, "the read ran beside the registered stream");
      assert.equal(getSignInState({ id: "req-busy", kind: "signIn" })?.status, "verified", "and recorded its outcome");
    });

    test("a stream that starts during a requested walk never stops it, and the walk records its outcome", async () => {

      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      mockProviders = { "req-stream": deferredProvider("req-stream", async (): Promise<DiscoveredChannel[]> => gate.promise) };

      requestServiceReads(new Set(["req-stream"]), deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "req-stream": 1 }, "precondition: the requested walk is running");
      assert.equal(registrationListeners.size, 0, "the walk listens for no stream registration");

      startStream();

      await settle(SETTLE_TURNS);

      assert.ok(!pageEvents.includes("close"), "the stream's registration closed nothing");

      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.equal(getSignInState({ id: "req-stream", kind: "signIn" })?.status, "verified", "the walk read to its end and recorded its outcome");
    });

    test("a requested read runs outside the stream context it was requested in", async () => {

      const observed: (string | undefined)[] = [];
      const contextDeps: PrecachingDeps = {

        ...deps,
        getCurrentBrowser: async (): Promise<Browser> => {

          observed.push(getStreamId());

          return stubBrowser;
        }
      };

      mockProviders = { "req-context": deferredProvider("req-context") };
      walkResults = { "req-context": ONE_CHANNEL };

      await runWithStreamContext({ streamId: "tune-pick" }, async () => {

        requestServiceReads(new Set(["req-context"]), contextDeps);

        await settle(SETTLE_TURNS);
      });

      assert.deepEqual(observed, [undefined], "the walk's browser acquisition read no stream context");
    });

    test("a requested read waits for the background walk in flight, runs at its release ahead of the pass's hand-off, and the pass resumes after it",
      async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
        const backgroundGate = Promise.withResolvers<DiscoveredChannel[]>();
        const requestedGate = Promise.withResolvers<DiscoveredChannel[]>();
        const sequence: string[] = [];

        enable(deferredProvider("bg-first", async (): Promise<DiscoveredChannel[]> => {

          sequence.push("bg-first");

          return backgroundGate.promise;
        }), deferredProvider("bg-second", async (): Promise<DiscoveredChannel[]> => {

          sequence.push("bg-second");

          return ONE_CHANNEL;
        }));

        mockProviders = { ...mockProviders, "req-wait": deferredProvider("req-wait", async (): Promise<DiscoveredChannel[]> => {

          sequence.push("req-wait");

          return requestedGate.promise;
        }) };

        startPrecaching(deps);

        await fire(PRECACHE_DELAY);

        requestServiceReads(new Set(["req-wait"]), deps);

        assert.deepEqual(sequence, ["bg-first"], "the requested read waited behind the walk in flight");
        assert.ok(debugLogged(debug.mock.calls, "Queued a requested guide read for %s behind the read in progress.", "req-wait"), "and said so");

        backgroundGate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(sequence, [ "bg-first", "req-wait" ], "the pass yielded at its next turn and its release ran the requested read");
        assert.deepEqual(info.mock.calls.find((call) => String(call.arguments[0]).startsWith("Channel lineup precaching paused"))?.arguments.slice(1),
          [ "a requested read is waiting", 1, "", 1 ], "the pause line names the wait and the service still to read");

        // The requested walk outlasts the settle delay a hand-off's cycle waits, and no cycle fires inside it: the pass's services wait for the run's release.
        await fire(PRECACHE_DELAY);

        assert.ok(!debugLogged(debug.mock.calls, "Precache deferred: already in progress."), "no cycle fired while the requested read ran");

        requestedGate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);
        await fire(PRECACHE_DELAY);

        assert.deepEqual(sequence, [ "bg-first", "req-wait", "bg-second" ], "the run's release handed the pass's service on, and the pass resumed with it");
      });

    test("a deferred re-attempt yields to a requested read waiting, re-arming what it still owes, and the requested read runs at its release", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const gate = Promise.withResolvers<DiscoveredChannel[]>();
      const firstOwed = deferredProvider("re-first", async (): Promise<DiscoveredChannel[]> => gate.promise);
      const secondOwed = deferredProvider("re-second");

      enable(firstOwed, secondOwed);
      mockProviders = { ...mockProviders, "req-re": deferredProvider("req-re") };
      walkResults = { "re-second": ONE_CHANNEL, "req-re": ONE_CHANNEL };

      armDeferredRetry(firstOwed, "rejected", deps);
      armDeferredRetry(secondOwed, "rejected", deps);

      await fire(PRECACHE_RETRY_DELAY);

      requestServiceReads(new Set(["req-re"]), deps);
      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "re-first": 1, "req-re": 1 }, "the pass yielded at its next turn and its release ran the requested read");
      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Deferring %d service%s from the discovery re-attempt: %s.") && (call.arguments[2] === 1) &&
        (call.arguments[4] === "a requested read is waiting")), "re-arming the service it still owes, with the wait as its reason");

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "re-first": 1, "re-second": 1, "req-re": 1 }, "and the re-armed pass read it");
    });

    /**
     * Drives a launch the way the browser layer orders it: the ready observer calls startPrecaching before the supervisor publishes the browser, so the browser
     * reads as gone there, and the supervisor publishes it well inside the settle delay. A stream stays registered throughout, so the launch's cycle meets its
     * busy gate and walks nothing, and no cycle that walks yields to the queue in the resume's place.
     */
    async function launchBehindStream(): Promise<void> {

      browserConnected = false;
      streamCount = 1;

      startPrecaching(deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, {}, "nothing ran before the supervisor published the launched browser");

      browserConnected = true;

      await fire(PRECACHE_DELAY);
    }

    test("a run that finds no browser ends once with the rest queued, and the first cycle's fire after the next launch runs them, whatever is streaming",
      async () => {

        // The request's check finds a browser and the run's turn finds none, so the read is queued and then held.
        const answers = [ true, false ];

        let browserChecks = 0;

        const droppingDeps: PrecachingDeps = {

          ...deps,
          isBrowserConnected: (): boolean => {

            browserChecks++;

            return answers.shift() ?? false;
          }
        };

        mockProviders = { "req-gone": deferredProvider("req-gone") };
        walkResults = { "req-gone": ONE_CHANNEL };

        requestServiceReads(new Set(["req-gone"]), droppingDeps);

        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, {}, "the run read nothing without a browser");
        assert.equal(browserChecks, 2, "the request's check and the run's one turn, so the run ended rather than starting itself again");

        await launchBehindStream();

        assert.deepEqual(attempts, { "req-gone": 1 }, "the cycle's fire, once the browser was published, ran the read the run left queued");
      });

    test("a run that finds the browser impaired ends once with the rest queued, and the first cycle's fire after the relaunch runs them", async () => {

      let impairmentReads = 0;

      const impairedDeps: PrecachingDeps = {

        ...deps,
        getCaptureImpairment: (): Nullable<CaptureImpairment> => {

          impairmentReads++;

          return captureImpairment;
        }
      };

      mockProviders = { "req-impaired": deferredProvider("req-impaired") };
      walkResults = { "req-impaired": ONE_CHANNEL };
      captureImpairment = IMPAIRED;

      requestServiceReads(new Set(["req-impaired"]), impairedDeps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, {}, "the run read nothing on an impaired browser, whose repair a requested walk would hold off");
      assert.equal(impairmentReads, 1, "one turn read the impairment, so the run ended rather than starting itself again");

      // The relaunch replaces the impaired browser with one that carries no mark.
      captureImpairment = null;

      await launchBehindStream();

      assert.deepEqual(attempts, { "req-impaired": 1 }, "the cycle's fire, once the relaunched browser was published, ran the read the run left queued");
    });

    test("a requested run holds the guard and reads its queue live: a second pick is read in the same run, and a cycle that fires waits for the run's release",
      async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const gate = Promise.withResolvers<DiscoveredChannel[]>();
        const sequence: string[] = [];

        enable(deferredProvider("run-cycle", async (): Promise<DiscoveredChannel[]> => {

          sequence.push("run-cycle");

          return ONE_CHANNEL;
        }));

        mockProviders = {

          ...mockProviders,
          "run-first": deferredProvider("run-first", async (): Promise<DiscoveredChannel[]> => {

            sequence.push("run-first");

            return gate.promise;
          }),
          "run-second": deferredProvider("run-second", async (): Promise<DiscoveredChannel[]> => {

            sequence.push("run-second");

            return ONE_CHANNEL;
          })
        };

        requestServiceReads(new Set(["run-first"]), deps);

        await settle(SETTLE_TURNS);

        requestServiceReads(new Set(["run-second"]), deps);
        startPrecaching(deps);

        await fire(PRECACHE_DELAY);

        assert.deepEqual(sequence, ["run-first"], "neither the second pick nor the cycle walked beside the requested walk in flight");
        assert.ok(debugLogged(debug.mock.calls, "Queued a requested guide read for %s behind the read in progress.", "run-second"), "the pick queued behind it");
        assert.ok(debugLogged(debug.mock.calls, "Precache deferred: already in progress."), "and the cycle found the guard held");

        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(sequence, [ "run-first", "run-second" ], "the run read the second pick once the first walk landed, with no settle delay passed");

        await fire(PRECACHE_DELAY);

        assert.deepEqual(sequence, [ "run-first", "run-second", "run-cycle" ], "and the run's release handed the cycle's scope on, which walked");
      });

    test("a cycle that fires while a login session holds the queue stands aside for the session and re-arms no cycle", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      enable(deferredProvider("cyc-login"));
      mockProviders = { ...mockProviders, "req-login": deferredProvider("req-login") };
      walkResults = { "req-login": ONE_CHANNEL };

      await startStubLogin();

      requestServiceReads(new Set(["req-login"]), deps);
      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, {}, "the session held the requested read, and the cycle walked nothing");
      assert.ok(debugLogged(debug.mock.calls, HOLDING), "the hold is logged");
      assert.ok(completionLine(info.mock.calls)?.includes("1 deferred for a login session"), "the cycle stood aside for the session at its turn");
      assert.equal(armed(PRECACHE_DELAY), 1, "and its release re-armed no cycle: one pass, the launch's");

      clearLoginState();
      resumeRequestedReads(deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "req-login": 1 }, "the resume at the login's end ran the held read");
    });

    test("a login session that comes on screen during a run holds the rest of the queue for the login's end", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      mockProviders = {

        "hold-first": deferredProvider("hold-first", async (): Promise<DiscoveredChannel[]> => gate.promise),
        "hold-second": deferredProvider("hold-second")
      };
      walkResults = { "hold-second": ONE_CHANNEL };

      requestServiceReads(new Set([ "hold-first", "hold-second" ]), deps);

      await settle(SETTLE_TURNS);
      await startStubLogin();

      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "hold-first": 1 }, "the run stopped at the turn the session met");
      assert.ok(debugLogged(debug.mock.calls, HOLDING), "and logged the hold");

      clearLoginState();
      resumeRequestedReads(deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "hold-first": 1, "hold-second": 1 }, "the login's end ran the rest");
    });

    test("the end of a login queues its check ahead of the picks the session held, and the run reads the check first and the picks after it", async () => {

      const gate = Promise.withResolvers<DiscoveredChannel[]>();
      const sequence: string[] = [];

      mockProviders = {

        "check-first": deferredProvider("check-first", async (): Promise<DiscoveredChannel[]> => {

          sequence.push("check-first");

          return gate.promise;
        }),
        "req-after": deferredProvider("req-after", async (): Promise<DiscoveredChannel[]> => {

          sequence.push("req-after");

          return ONE_CHANNEL;
        })
      };

      markSignInNeedsLogin({ id: "check-first", kind: "signIn" });

      await startStubLogin();

      requestServiceReads(new Set(["req-after"]), deps);
      clearLoginState();

      // The login-end observer's request: the check is queued behind the held pick and taken ahead of it, and the request starts the run.
      requestLoginCheck({ service: "check-first", url: "https://www.check-first.test/login" }, deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(sequence, ["check-first"], "the run took the check first, the held pick waiting behind it");

      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.deepEqual(sequence, [ "check-first", "req-after" ], "the same run read the held pick after the check");
      assert.equal(getSignInState({ id: "check-first", kind: "signIn" })?.status, "verified", "and the read that confirmed the login cleared the flag");
    });

    test("a background read released during a shutdown, before the scheduler's stop, runs no requested read, and the stop clears the queue", async () => {

      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      let shuttingDown = false;

      const shutdownDeps: PrecachingDeps = { ...deps, isGracefulShutdown: (): boolean => shuttingDown };

      enable(deferredProvider("bg-shut", async (): Promise<DiscoveredChannel[]> => gate.promise));
      mockProviders = { ...mockProviders, "req-shut": deferredProvider("req-shut") };
      walkResults = { "req-shut": ONE_CHANNEL };

      startPrecaching(shutdownDeps);

      await fire(PRECACHE_DELAY);

      requestServiceReads(new Set(["req-shut"]), shutdownDeps);

      // The exit sequence raises the flag first and runs the scheduler's stop later, so the walk in flight can land in between.
      shuttingDown = true;
      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "bg-shut": 1 }, "the release inside the shutdown ran no requested read");

      stopPrecaching();
      resumeRequestedReads(deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "bg-shut": 1 }, "the stop cleared the queue, so a later resume found nothing to read");
    });

    test("a requested run that reaches a turn during a shutdown clears the queue", async () => {

      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      let shuttingDown = false;

      const shutdownDeps: PrecachingDeps = { ...deps, isGracefulShutdown: (): boolean => shuttingDown };

      mockProviders = {

        "shut-first": deferredProvider("shut-first", async (): Promise<DiscoveredChannel[]> => gate.promise),
        "shut-second": deferredProvider("shut-second")
      };
      walkResults = { "shut-second": ONE_CHANNEL };

      requestServiceReads(new Set([ "shut-first", "shut-second" ]), shutdownDeps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "shut-first": 1 }, "precondition: the run is walking its first service");

      shuttingDown = true;
      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "shut-first": 1 }, "the run's next turn read the shutdown and walked nothing more");

      // The shutdown's flag never falls in production. The resume runs on dependencies with no shutdown only to read what the queue kept.
      resumeRequestedReads(deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "shut-first": 1 }, "the turn cleared the queue, so a later run found nothing to read");
    });

    test("a requested read whose site has another page open is handed to the deferred re-attempt, and the run reads the rest", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const heldProvider = deferredProvider("req-held");

      enable(heldProvider, deferredProvider("req-next"));
      walkResults = { "req-held": ONE_CHANNEL, "req-next": ONE_CHANNEL };

      const holding = holdPage(heldProvider);

      await settle(SETTLE_TURNS);

      requestServiceReads(new Set([ "req-held", "req-next" ]), deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "req-next": 1 }, "the run read the service behind and not the one whose site had a page open");
      assert.ok(debugLogged(debug.mock.calls, "Deferring the precache for %s: another page of its site is open.", "req-held"), "and logged the deferral naming it");
      assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "which it handed to the re-attempt");

      holding.release();
      await holding.session;
      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "req-held": 1, "req-next": 1 }, "the re-attempt read the service once its page had closed");
    });

    test("a requested read still short of the whole lineup after its one more walk earns one re-attempt", async (t) => {

      t.mock.method(LOG, "warn", () => { /* The recorder's line is not under test here. */ });

      mockProviders = { "req-short": shortProvider("req-short") };
      walkResults = { "req-short": ONE_CHANNEL };
      stubBrowser = unexplainedBrowser();

      requestServiceReads(new Set(["req-short"]), deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(walks, { "req-short": 2 }, "the read got its one more walk");
      assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and the read still short armed the re-attempt");
    });

    test("a requested read that fails logs the cycle's failure line and earns the re-attempt, as one that finds nothing does", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

      mockProviders = {

        "req-empty": deferredProvider("req-empty"),
        "req-fail": deferredProvider("req-fail", async (): Promise<DiscoveredChannel[]> => {

          throw new Error("The guide failed to render.");
        })
      };

      requestServiceReads(new Set([ "req-fail", "req-empty" ]), deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(warn.mock.calls.filter((call) => call.arguments[0] === "Failed to precache %s: %s.").map((call) => call.arguments),
        [[ "Failed to precache %s: %s.", "req-fail", "The guide failed to render" ]], "the failure logged the cycle's own line");
      assert.deepEqual(attempts, { "req-empty": 1, "req-fail": 1 }, "and the run read on past it");
      assert.equal(armed(PRECACHE_RETRY_DELAY), 2, "each failed read armed the re-attempt");
    });

    test("a requested read whose guide load gives up warns with the service and the seconds it waited, writes no debug copy, and earns the re-attempt",
      async (t) => {

        // A read the user started is one the user is waiting on, so its guide give-up warns where a background cycle's is debug. The provider leaves its
        // navigation to the session, whose guide load gives up at the stall window on a page that never loads.
        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

        mockProviders = { "req-slow": { ...deferredProvider("req-slow"), handlesOwnNavigation: false } };
        stubBrowser = stallingBrowser();

        requestServiceReads(new Set(["req-slow"]), deps);

        await settle(SETTLE_TURNS);
        await fire(CONFIG.streaming.videoTimeout);

        const timeouts = warn.mock.calls.filter((call) => String(call.arguments[0]).includes("was still not ready"));

        assert.equal(timeouts.length, 1, "one warning reports the give-up");
        assert.ok(String(timeouts[0]?.arguments[0]).includes("will be re-attempted"), "promising the re-attempt the service is queued for");
        assert.deepEqual(timeouts[0]?.arguments.slice(1), [ "req-slow", formatProseDuration(CONFIG.streaming.videoTimeout) ],
          "naming the service and the seconds the load waited");
        assert.equal(debug.mock.calls.filter((call) => String(call.arguments[1]).includes("was still not ready")).length, 0, "with no debug copy of the line");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and the failed read armed the re-attempt");
      });

    test("a service unpicked before its turn is not read, and one whose walk has begun finishes it", async () => {

      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      mockProviders = {

        "pick-first": deferredProvider("pick-first", async (): Promise<DiscoveredChannel[]> => gate.promise),
        "pick-second": deferredProvider("pick-second"),
        "pick-third": deferredProvider("pick-third")
      };
      walkResults = { "pick-second": ONE_CHANNEL, "pick-third": ONE_CHANNEL };

      requestServiceReads(new Set([ "pick-first", "pick-second", "pick-third" ]), deps);

      await settle(SETTLE_TURNS);

      withdrawServiceReads(new Set([ "pick-first", "pick-second" ]), deps);
      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "pick-first": 1, "pick-third": 1 }, "the unpicked service behind the walk was never read");
      assert.equal(getSignInState({ id: "pick-first", kind: "signIn" })?.status, "verified", "and the walk already under way finished and recorded its outcome");
    });

    test("a requested read whose service a read answered after the request is skipped", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      enable(deferredProvider("skip-svc", async (): Promise<DiscoveredChannel[]> => gate.promise));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      requestServiceReads(new Set(["skip-svc"]), deps);
      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "skip-svc": 1 }, "the cycle's read, landing after the request, answered it");
      assert.ok(debugLogged(debug.mock.calls, "Skipping the requested guide read for %s: a read has succeeded since it was requested.", "skip-svc"),
        "and the run skipped it with its line");
    });

    test("a tag that names no provider is never queued, so a background pass does not yield to it", async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const gate = Promise.withResolvers<DiscoveredChannel[]>();

      enable(deferredProvider("np-first", async (): Promise<DiscoveredChannel[]> => gate.promise), deferredProvider("np-second"));
      walkResults = { "np-second": ONE_CHANNEL };

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      requestServiceReads(new Set(["np-none"]), deps);
      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "np-first": 1, "np-second": 1 }, "the pass walked on to its second service");
      assert.ok(!info.mock.calls.some((call) => String(call.arguments[0]).startsWith("Channel lineup precaching paused")), "without yielding to the tag");
    });

    test("a refresh arriving while a channel browser request is joined to a requested read joins that read in the entry it aborted, which answers each",
      async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
        const gate = Promise.withResolvers<DiscoveredChannel[]>();
        // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
        const joined = Promise.withResolvers<void>();
        // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
        const listening = Promise.withResolvers<void>();
        // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
        const refreshLooked = Promise.withResolvers<void>();
        const read = [ { channelSelector: "Zeta", name: "Zeta" }, { channelSelector: "Alpha", name: "Alpha" } ] as unknown as DiscoveredChannel[];

        let lookups = 0;
        let walksSeen = 0;

        // The provider's cached-check marks the moment a non-refresh request reaches its join, and its first walk is the requested read's. A second walk would be
        // one of the route's own, which answers at once, so a route that walked where it should join answers the row's assertions rather than waiting.
        const provider = Object.assign(deferredProvider("req-route", async (): Promise<DiscoveredChannel[]> => ((++walksSeen === 1) ? gate.promise : ONE_CHANNEL)), {

          getCachedChannels: (): null => {

            joined.resolve();

            return null;
          }
        });

        const app = express();

        mockProviders = { "req-route": provider };
        setupServicesEndpoint(app, {

          armDeferredRetry,
          awaitBackgroundPageNotice,

          // The second lookup is the refresh's, and the refresh's handler joins the read in the same turn as its lookup.
          getProviderBySlug: (slug: string): ProviderModule | undefined => {

            if(++lookups === 2) {

              refreshLooked.resolve();
            }

            return mockProviders[slug];
          },
          isBackgroundPageHeld,
          joinBackgroundRead,
          precachingDeps: deps,
          providerNeedsLogin,
          recordDiscoveryOutcome,
          withProviderGuidePage: (walked, options): Promise<DiscoveredChannel[]> => withProviderGuidePage(walked, options, deps)
        });

        const server = app.listen(0, "127.0.0.1", () => listening.resolve());

        server.on("error", listening.reject);

        await listening.promise;

        const url = "http://127.0.0.1:" + String((server.address() as AddressInfo).port) + serviceChannelsPath("req-route");

        try {

          requestServiceReads(new Set(["req-route"]), deps);

          await settle(SETTLE_TURNS);

          assert.equal(walksSeen, 1, "precondition: the requested walk is running");

          const browse = fetch(url);

          await joined.promise;

          const refresh = fetch(url + "?refresh=true");

          await refreshLooked.promise;

          assert.equal(walksSeen, 1, "the refresh joined the requested read rather than walking beside it");

          gate.resolve(read);

          const [ browseRes, refreshRes ] = await Promise.all([ browse, refresh ]);
          const [ browseBody, refreshBody ] = await Promise.all([ browseRes.json() as Promise<DiscoveredChannel[]>,
            refreshRes.json() as Promise<DiscoveredChannel[]> ]);

          assert.equal(browseRes.status, 200, "the joined request succeeds");
          assert.deepEqual(browseBody.map((channel) => channel.name), [ "Alpha", "Zeta" ], "answered from the requested read the refresh joined in its entry's place");
          assert.deepEqual(refreshBody.map((channel) => channel.name), [ "Alpha", "Zeta" ], "as the refresh is");
          assert.equal(walksSeen, 1, "the requested read's walk is the only walk");

          await settle(SETTLE_TURNS);

          assert.ok(info.mock.calls.some((call) => String(call.arguments[0]).startsWith("Precached") && (call.arguments[1] === "req-route")),
            "the refresh never stopped the requested walk, which read to its end and logged its read");
          assert.equal(armed(PRECACHE_RETRY_DELAY), 0, "and the abort of the joined request's entry armed no re-attempt");
        } finally {

          // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
          const closed = Promise.withResolvers<void>();

          server.closeAllConnections();
          server.close(() => closed.resolve());

          await closed.promise;
        }
      });

    test("a save that picks a service out of the no-list state reads that service's guide through the list's observer", async () => {

      mockProviders = { hulu: deferredProvider("hulu"), sling: deferredProvider("sling") };
      walkResults = { hulu: ONE_CHANNEL, sling: ONE_CHANNEL };

      await initializeConfiguration(undefined, EMPTY_STORE);

      setServiceOrder([]);
      setServiceOrderObserver((change): void => { applyServiceOrderPicks(change, deps); });

      try {

        await inDataDir(async () => {

          await mutateServiceOrder(["hulu"]);
        });

        await settle(SETTLE_TURNS);
      } finally {

        setServiceOrderObserver(() => { /* No observer between rows. */ });
      }

      assert.deepEqual(attempts, { hulu: 1 }, "the change the list reported requested Hulu's read, and no other service's");
    });

    test("a save that clears every pick withdraws the read the pick queued and requests none", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      mockProviders = { hulu: deferredProvider("hulu"), sling: deferredProvider("sling") };
      walkResults = { hulu: ONE_CHANNEL, sling: ONE_CHANNEL };

      // Sling has a recorded login, so the no-list set the cleared list falls back to admits it.
      markSignInVerified({ id: "sling", kind: "signIn" });

      await initializeConfiguration(undefined, EMPTY_STORE);

      setServiceOrder([]);
      setServiceOrderObserver((change): void => { applyServiceOrderPicks(change, deps); });

      await startStubLogin();

      try {

        await inDataDir(async () => {

          await mutateServiceOrder(["hulu"]);
          await mutateServiceOrder([]);
        });
      } finally {

        setServiceOrderObserver(() => { /* No observer between rows. */ });
      }

      assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === HOLDING).length, 1,
        "the pick's request met the session once, and the clearing save requested nothing");

      clearLoginState();
      resumeRequestedReads(deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, {}, "the withdrawn read never ran, and no service the cleared list admits was requested");
    });

    /* The check after a login window closes runs on the requested-read queue: ahead of the picks waiting there and behind any read holding the guard, waiting
     * for another page of its service to close rather than standing aside, and telling the login check observer when it starts and then its verdict. A check
     * stays queued until its walk starts or it answers, so the rows end a run at every gate a check can meet and read the check answered once, by the run that
     * reads it, and started once, at the turn it first got past its gates.
     */
    describe("the check after a login window closes", () => {

      beforeEach(() => {

        recordLoginChecks();
      });

      afterEach(() => {

        setLoginCheckObserver(() => { /* No observer between rows. */ });
        setLoginModeEndObserver(() => { /* No observer between rows. */ });
      });

      /**
       * Builds the URL a row's login ends on, a page on the service's domain.
       * @param slug - The service's slug.
       * @returns The login URL.
       */
      function loginUrl(slug: string): string {

        return "https://www." + slug + ".test/login";
      }

      /**
       * Reads the states the login check observer heard for one service, in order.
       * @param slug - The service's slug.
       * @returns The states.
       */
      function statesOf(slug: string): string[] {

        return checks.filter(({ service }) => service === slug).map(({ state }) => state);
      }

      // A person's logged-out line for a check its page answered, a format whose every %s is the service's name.
      const PAGE_LOGGED_OUT = "%s still needs you to log in: its page, read after the login window closed, showed it signed out. Log in to %s from the alert " +
        "at the top of PrismCast's web page, or from any %s channel's login icon in the channel table.";

      /**
       * Requests the check a login on the service's domain ends with, naming the service as a login by service does.
       * @param slug - The service's slug.
       */
      function checkLogin(slug: string): void {

        requestLoginCheck({ service: slug, url: loginUrl(slug) }, deps);
      }

      /**
       * Builds a provider whose first walk fails, so the check's own walk answers unconfirmed and earns the check's re-attempt, and whose every later walk finds
       * what the row gives.
       * @param slug - The service's slug.
       * @param later - What every walk after the first finds.
       * @returns The provider.
       */
      function failingOnce(slug: string, later: DiscoveredChannel[]): ProviderModule {

        let walksSeen = 0;

        return deferredProvider(slug, async (): Promise<DiscoveredChannel[]> => {

          if(++walksSeen === 1) {

            throw new Error("The guide failed to render.");
          }

          return later;
        });
      }

      test("a check answered on a read short of the whole lineup confirms its login and arms one re-attempt, which reads the lineup it did not deliver", async (t) => {

        t.mock.method(LOG, "info", () => { /* The check's result line is not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The recorder's line is not under test here. */ });

        enable(shortProvider("check-short"));
        walkResults = { "check-short": ONE_CHANNEL };
        stubBrowser = unexplainedBrowser();

        checkLogin("check-short");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("check-short"), [ "checking", "confirmed" ], "channels came back, so the check answered its login");
        assert.deepEqual(walks, { "check-short": 2 }, "after the read's one more walk");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and the read short of the whole lineup armed one re-attempt");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "check-short": 2 }, "which read the service");
        assert.deepEqual(statesOf("check-short"), [ "checking", "confirmed" ], "and answered no check, since the check has its answer");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and armed nothing further");
      });

      test("a check requested while a requested walk runs is read after it in that run, and starts only at its turn", async () => {

        const gate = Promise.withResolvers<DiscoveredChannel[]>();
        const sequence: string[] = [];

        mockProviders = {

          "run-check": deferredProvider("run-check", async (): Promise<DiscoveredChannel[]> => {

            sequence.push("run-check");

            return ONE_CHANNEL;
          }),
          "run-pick": deferredProvider("run-pick", async (): Promise<DiscoveredChannel[]> => {

            sequence.push("run-pick");

            return gate.promise;
          })
        };

        requestServiceReads(new Set(["run-pick"]), deps);

        await settle(SETTLE_TURNS);

        checkLogin("run-check");

        await settle(SETTLE_TURNS);

        assert.deepEqual(sequence, ["run-pick"], "the check waited behind the requested walk in flight");
        assert.deepEqual(checks, [], "and told nothing while it waited its turn");

        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(sequence, [ "run-pick", "run-check" ], "the same run read the check once the walk landed");
        assert.deepEqual(statesOf("run-check"), [ "checking", "confirmed" ], "starting it at its turn and answering it");
      });

      test("a read started inside the login end's await window reads the check the end then requests, in the same run", async () => {

        /* The end of a login leaves the active state before it closes the tab and settles the window, and tells its observer only once its closing state has
         * given way, to idle or to a state set meanwhile, so a pick saved in between starts a run, which holds the guard. The row holds the login tab's close to
         * open that window, wires the observer to the check as the composition root does, and reads the check the end requests walked in the run the pick started.
         */
        const closeGate = Promise.withResolvers<undefined>();
        const pickGate = Promise.withResolvers<DiscoveredChannel[]>();
        const sequence: string[] = [];
        const loginPage = Object.assign(makeLoginPageStub(), { close: async (): Promise<void> => {

          await closeGate.promise;
        } });

        mockProviders = {

          "window-check": deferredProvider("window-check", async (): Promise<DiscoveredChannel[]> => {

            sequence.push("window-check");

            return ONE_CHANNEL;
          }),
          "window-pick": deferredProvider("window-pick", async (): Promise<DiscoveredChannel[]> => {

            sequence.push("window-pick");

            return pickGate.promise;
          })
        };

        setLoginDeps({

          clock,
          getBrowserInstance: (): Nullable<Browser> => ({ connected: true, newPage: async (): Promise<Page> => loginPage } as unknown as Browser),
          openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
          prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
          restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
          syncWindowVisibility: async (): Promise<void> => { /* loginMode.ts's own sync path is not under test here. */ }
        });
        setLoginModeEndObserver((session): void => {

          requestLoginCheck(session, deps);
        });

        await startLoginMode(loginUrl("window-check"), "window-check");

        const ending = endLoginMode();

        requestServiceReads(new Set(["window-pick"]), deps);

        await settle(SETTLE_TURNS);

        assert.deepEqual(sequence, ["window-pick"], "precondition: the pick saved inside the window started a run, which walks with the guard held");

        closeGate.resolve(undefined);

        await ending;
        await settle(SETTLE_TURNS);

        assert.deepEqual(checks, [], "the check the end requested waits behind that walk, not yet started");

        pickGate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(sequence, [ "window-pick", "window-check" ], "the run the pick started read the check");
        assert.deepEqual(statesOf("window-check"), [ "checking", "confirmed" ], "and the check answered");
      });

      test("a check goes ahead of the picks waiting, behind the walk in flight", async () => {

        const gate = Promise.withResolvers<DiscoveredChannel[]>();
        const sequence: string[] = [];
        const reader = (slug: string, answer: () => Promise<DiscoveredChannel[]> = async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL): ProviderModule => {

          return deferredProvider(slug, async (): Promise<DiscoveredChannel[]> => {

            sequence.push(slug);

            return answer();
          });
        };

        mockProviders = {

          "ahead-a": reader("ahead-a"),
          "ahead-b": reader("ahead-b"),
          "ahead-check": reader("ahead-check"),
          "ahead-first": reader("ahead-first", async (): Promise<DiscoveredChannel[]> => gate.promise)
        };

        requestServiceReads(new Set(["ahead-first"]), deps);

        await settle(SETTLE_TURNS);

        requestServiceReads(new Set([ "ahead-a", "ahead-b" ]), deps);
        checkLogin("ahead-check");
        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(sequence, [ "ahead-first", "ahead-check", "ahead-a", "ahead-b" ], "the check was read ahead of the picks queued before it");
      });

      test("a check whose service has another page open waits for that page to close and then walks once, its wait logged and nothing handed on", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const provider = deferredProvider("wait-close");

        mockProviders = { "wait-close": provider };
        walkResults = { "wait-close": ONE_CHANNEL };

        const holding = holdPage(provider);

        await settle(SETTLE_TURNS);

        checkLogin("wait-close");

        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, {}, "the check opened no page beside the one open");
        assert.deepEqual(statesOf("wait-close"), ["checking"], "it started, past its gates, and waits");
        assert.ok(debugLogged(debug.mock.calls, "The %s login check is waiting for another page of its site to close.", "wait-close"), "and the wait is logged");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 0, "nothing was handed to the re-attempt");

        holding.release();
        await holding.session;
        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "wait-close": 1 }, "the page's close woke the check, which walked once");
        assert.deepEqual(statesOf("wait-close"), [ "checking", "confirmed" ], "and answered");
      });

      test("a service whose sign-in record's id differs from its slug is picked, withdrawn, held and checked under the record's id", async () => {

        /* A pick and a withdrawal name the service by its slug, a login by service names it by its record's id, and every record the scheduler keeps for the
         * service is keyed by that id, so a stub whose record's id differs from its slug reads apart a site that keys or resolves by the slug. The login ends off
         * the service's domain, so a check whose service resolved by slug would find no provider on the page's domain rather than reach the service by its domain.
         */
        const gate = Promise.withResolvers<DiscoveredChannel[]>();
        const stub = deferredProvider("apart-svc");
        const provider = { ...stub, signIn: makeSignIn(stub, { id: "apart-record" }) };

        mockProviders = { "apart-first": deferredProvider("apart-first", async (): Promise<DiscoveredChannel[]> => gate.promise), "apart-svc": provider };
        walkResults = { "apart-svc": ONE_CHANNEL };

        requestServiceReads(new Set(["apart-first"]), deps);

        await settle(SETTLE_TURNS);

        requestServiceReads(new Set(["apart-svc"]), deps);
        withdrawServiceReads(new Set(["apart-svc"]), deps);
        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "apart-first": 1 }, "the pick withdrawn before its turn was never read");

        requestServiceReads(new Set(["apart-svc"]), deps);

        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "apart-first": 1, "apart-svc": 1 }, "the pick kept read the service's guide");

        const holding = holdPage(provider);

        await settle(SETTLE_TURNS);

        requestLoginCheck({ service: "apart-record", url: "https://www.apart-login.test/login" }, deps);

        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "apart-first": 1, "apart-svc": 1 }, "the check opened no page beside the one held");
        assert.deepEqual(checks, [{ service: "apart-record", state: "checking" }], "it started under the record's id and waits");

        holding.release();
        await holding.session;
        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "apart-first": 1, "apart-svc": 2 }, "the page's close woke the check, which walked once");
        assert.deepEqual(checks, [ { service: "apart-record", state: "checking" }, { service: "apart-record", state: "confirmed" } ],
          "and answered under the record's id");
      });

      test("a wait that runs out answers unconfirmed and earns a check's re-attempt", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
        const provider = deferredProvider("wait-lapse");

        mockProviders = { "wait-lapse": provider };

        const holding = holdPage(provider);

        await settle(SETTLE_TURNS);

        checkLogin("wait-lapse");

        await settle(SETTLE_TURNS);

        clock.advance(heldPageWaitMs());

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("wait-lapse"), [ "checking", "unconfirmed" ], "the bound ran out with the page still open, and the check could not confirm");
        assert.deepEqual(attempts, {}, "having walked nothing");
        assert.ok(info.mock.calls.some((call) => (call.arguments[0] === "PrismCast could not confirm the %s login after the login window closed.") &&
          (call.arguments[1] === "wait-lapse")), "the result is logged");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and the check earned its re-attempt");

        holding.release();
        await holding.session;
      });

      test("an older wait's lapse answers nothing for a check queued after the waited one was answered, which starts at its own turn and waits its own bound",
        async () => {

          /* A login end that finds the browser impaired answers the waiting check unconfirmed outside the run, which stays in that check's wait, and a later login
           * end once the impairment clears queues a fresh check of the service with no mark. The waited check's lapse answers only an entry still marked, so the
           * fresh check is left for its own turn, where it is announced and waits its own bound.
           */
          const provider = deferredProvider("lapse-fresh");

          mockProviders = { "lapse-fresh": provider };
          walkResults = { "lapse-fresh": ONE_CHANNEL };

          const holding = holdPage(provider);

          await settle(SETTLE_TURNS);

          checkLogin("lapse-fresh");

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("lapse-fresh"), ["checking"], "precondition: the first check started and waits for the other page");

          captureImpairment = IMPAIRED;
          checkLogin("lapse-fresh");

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("lapse-fresh"), [ "checking", "unconfirmed" ], "precondition: a login end with the browser impaired answered the first check");

          captureImpairment = null;
          clock.advance(heldPageWaitMs() / 2);

          await settle(SETTLE_TURNS);

          checkLogin("lapse-fresh");

          await settle(SETTLE_TURNS);

          clock.advance(heldPageWaitMs() / 2);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("lapse-fresh"), [ "checking", "unconfirmed", "checking" ],
            "the first wait's lapse answered nothing, and the fresh check started at its own turn");

          clock.advance(heldPageWaitMs() - 1);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("lapse-fresh"), [ "checking", "unconfirmed", "checking" ], "the fresh check waits out its own bound");

          clock.advance(1);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("lapse-fresh"), [ "checking", "unconfirmed", "checking", "unconfirmed" ], "and its own lapse answers it");

          holding.release();
          await holding.session;
          await settle(SETTLE_TURNS);
        });

      test("a check announced after another check of its service was answered outside the run waits its own bound, never what is left of the other's", async () => {

        /* The first check's wait ends at the close of its service's other page, and its deadline stays in the run, while a login end with the browser impaired has
         * answered it. A gated check of another service, queued ahead of the fresh check of the first service, walks next, and while it walks the first service's
         * page is held again and the first deadline passes. The fresh check's turn then meets the held page with a deadline of its own.
         */
        const gate = Promise.withResolvers<DiscoveredChannel[]>();
        const provider = deferredProvider("bound-own");

        mockProviders = { "bound-other": deferredProvider("bound-other", async (): Promise<DiscoveredChannel[]> => gate.promise), "bound-own": provider };
        walkResults = { "bound-own": ONE_CHANNEL };

        const first = holdPage(provider);

        await settle(SETTLE_TURNS);

        checkLogin("bound-own");

        await settle(SETTLE_TURNS);

        captureImpairment = IMPAIRED;
        checkLogin("bound-own");
        captureImpairment = null;

        assert.deepEqual(statesOf("bound-own"), [ "checking", "unconfirmed" ], "precondition: the first check started and a login end answered it outside the run");

        clock.advance(heldPageWaitMs() / 2);
        checkLogin("bound-other");
        checkLogin("bound-own");

        first.release();
        await first.session;
        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("bound-other"), ["checking"], "precondition: the other service's check, queued first, walks after the page's close");

        const second = holdPage(provider);

        await settle(SETTLE_TURNS);

        clock.advance((heldPageWaitMs() / 2) + 1);
        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("bound-own"), [ "checking", "unconfirmed", "checking" ], "precondition: the fresh check started past the first check's deadline");

        clock.advance(heldPageWaitMs() - 1);

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("bound-own"), [ "checking", "unconfirmed", "checking" ], "the fresh check waits on the held page for its own bound");

        clock.advance(1);

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("bound-own"), [ "checking", "unconfirmed", "checking", "unconfirmed" ], "and answers once that bound runs out");

        second.release();
        await second.session;
        await settle(SETTLE_TURNS);
      });

      test("a pick and an unpick of the service leave a queued check as it stands", async () => {

        const gate = Promise.withResolvers<DiscoveredChannel[]>();
        const sequence: string[] = [];

        mockProviders = {

          "pu-check": deferredProvider("pu-check", async (): Promise<DiscoveredChannel[]> => {

            sequence.push("pu-check");

            return ONE_CHANNEL;
          }),
          "pu-first": deferredProvider("pu-first", async (): Promise<DiscoveredChannel[]> => {

            sequence.push("pu-first");

            return gate.promise;
          })
        };

        requestServiceReads(new Set(["pu-first"]), deps);

        await settle(SETTLE_TURNS);

        checkLogin("pu-check");
        requestServiceReads(new Set(["pu-check"]), deps);
        withdrawServiceReads(new Set(["pu-check"]), deps);
        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(sequence, [ "pu-first", "pu-check" ], "the unpick left the check queued, and the run read it");
        assert.deepEqual(statesOf("pu-check"), [ "checking", "confirmed" ], "as a check, its mark kept through the pick");
      });

      test("a login that ends the run during a check's wait leaves the check queued and started, its end's check merges into it, and the next run walks it " +
        "without starting it again", async () => {

        /* The login is one by the service, ended through endLoginMode with the observer wired to the check as the composition root wires it, so the end's request
         * meets the check still queued and announced and merges into it, keeping its announcement, rather than queueing a check that would start again.
         */
        const provider = deferredProvider("wait-login");

        mockProviders = { "wait-login": provider };
        walkResults = { "wait-login": ONE_CHANNEL };

        const holding = holdPage(provider);

        await settle(SETTLE_TURNS);

        checkLogin("wait-login");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("wait-login"), ["checking"], "precondition: the check started and waits for the other page");

        setLoginDeps({

          clock,
          getBrowserInstance: (): Nullable<Browser> => ({ connected: true, newPage: async (): Promise<Page> => makeLoginPageStub() } as unknown as Browser),
          openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
          prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
          restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
          syncWindowVisibility: async (): Promise<void> => { /* loginMode.ts's own sync path is not under test here. */ }
        });
        setLoginModeEndObserver((session): void => {

          requestLoginCheck(session, deps);
        });

        await startLoginMode(loginUrl("wait-login"), "wait-login");

        holding.release();
        await holding.session;
        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, {}, "the turn the notice ran again met the session and walked nothing");
        assert.deepEqual(statesOf("wait-login"), ["checking"], "and the check, still queued, answered nothing");

        await endLoginMode();
        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "wait-login": 1 }, "the run the login's end started walked the check");
        assert.deepEqual(statesOf("wait-login"), [ "checking", "confirmed" ], "starting it once and answering it");
      });

      test("a check observer that throws is contained at warn, and the run goes on to the check's verdict", async (t) => {

        const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

        mockProviders = { "throw-check": deferredProvider("throw-check") };
        walkResults = { "throw-check": ONE_CHANNEL };

        // The observer records each report before it throws, so the row reads every report the run made whether or not the throw was contained.
        setLoginCheckObserver((check): void => {

          checks.push(check);

          throw new Error("The observer failed.");
        });

        checkLogin("throw-check");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("throw-check"), [ "checking", "confirmed" ], "the throw at the check's start ended nothing, and the check answered");
        assert.equal(warn.mock.calls.filter((call) => (call.arguments[0] === "The %s observer failed: %s.") && (call.arguments[1] === "login check")).length, 2,
          "each throw is contained at warn, naming the login check observer");
      });

      test("a browser lost during a check's wait answers the check unconfirmed at the turn the page's close runs again", async () => {

        const provider = deferredProvider("wait-lost");

        mockProviders = { "wait-lost": provider };

        const holding = holdPage(provider);

        await settle(SETTLE_TURNS);

        checkLogin("wait-lost");

        await settle(SETTLE_TURNS);

        browserConnected = false;

        holding.release();
        await holding.session;
        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("wait-lost"), [ "checking", "unconfirmed" ],
          "the check stayed queued through its wait, and the turn that found no browser answered it");
        assert.deepEqual(attempts, {}, "with no walk");
      });

      test("an impairment during a check's wait answers the check unconfirmed at the turn the page's close runs again", async () => {

        const provider = deferredProvider("wait-impaired");

        mockProviders = { "wait-impaired": provider };

        const holding = holdPage(provider);

        await settle(SETTLE_TURNS);

        checkLogin("wait-impaired");

        await settle(SETTLE_TURNS);

        captureImpairment = IMPAIRED;

        holding.release();
        await holding.session;
        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("wait-impaired"), [ "checking", "unconfirmed" ], "the turn that found the browser impaired answered the check");
        assert.deepEqual(attempts, {}, "with no walk");
      });

      test("a check requested with no browser answers unconfirmed at once, and an impairment at a check's turn answers it while the picks stay queued", async () => {

        const gate = Promise.withResolvers<DiscoveredChannel[]>();

        mockProviders = {

          "imp-check": deferredProvider("imp-check"),
          "imp-first": deferredProvider("imp-first", async (): Promise<DiscoveredChannel[]> => gate.promise),
          "imp-later": deferredProvider("imp-later"),
          "nb-check": deferredProvider("nb-check")
        };
        walkResults = { "imp-check": ONE_CHANNEL, "imp-later": ONE_CHANNEL };
        browserConnected = false;

        checkLogin("nb-check");

        assert.deepEqual(statesOf("nb-check"), ["unconfirmed"], "a request with no browser answered at once, never started");

        browserConnected = true;

        requestServiceReads(new Set(["imp-first"]), deps);

        await settle(SETTLE_TURNS);

        checkLogin("imp-check");
        requestServiceReads(new Set(["imp-later"]), deps);
        captureImpairment = IMPAIRED;
        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("imp-check"), ["unconfirmed"], "the turn that found the browser impaired answered the check");
        assert.deepEqual(attempts, { "imp-first": 1 }, "and walked nothing more");

        captureImpairment = null;
        resumeRequestedReads(deps);

        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "imp-first": 1, "imp-later": 1 }, "the pick stayed queued for the next run");
        assert.deepEqual(statesOf("imp-check"), ["unconfirmed"], "and the answered check was not read again");
      });

      test("a check a confirmed read answered since its request answers confirmed without a walk and without starting", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const gate = Promise.withResolvers<DiscoveredChannel[]>();

        enable(deferredProvider("ans-svc", async (): Promise<DiscoveredChannel[]> => gate.promise));

        startPrecaching(deps);

        await fire(PRECACHE_DELAY);

        checkLogin("ans-svc");
        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "ans-svc": 1 }, "the cycle's read, landing after the request, answered the check");
        assert.deepEqual(statesOf("ans-svc"), ["confirmed"], "which answered confirmed and never started");
        assert.ok(debugLogged(debug.mock.calls, "The %s login check was answered by a guide read made after the login window closed.", "ans-svc"),
          "and the answer is logged");
      });

      test("a check whose wait ends at the close of a page that confirmed the login answers confirmed without a walk of its own", async () => {

        // An on-demand discovery of the service holds the page the check waits on, and its read confirms the login before the page closes.
        const gate = Promise.withResolvers<DiscoveredChannel[]>();
        const provider = deferredProvider("notice-ans", async (): Promise<DiscoveredChannel[]> => gate.promise);

        mockProviders = { "notice-ans": provider };

        const reading = readGuide(provider);

        await settle(SETTLE_TURNS);

        checkLogin("notice-ans");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("notice-ans"), ["checking"], "precondition: the check started and waits for the discovery's page");

        gate.resolve(ONE_CHANNEL);

        await reading;
        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "notice-ans": 1 }, "the turn the close ran again read the discovery's confirmed read, and walked nothing");
        assert.deepEqual(statesOf("notice-ans"), [ "checking", "confirmed" ], "answering the check confirmed");
      });

      test("a walk the validator rejects after the request leaves the check to walk for itself", async () => {

        const gate = Promise.withResolvers<DiscoveredChannel[]>();

        let walksSeen = 0;

        enable(Object.assign(deferredProvider("rej-svc", async (): Promise<DiscoveredChannel[]> => ((++walksSeen === 1) ? gate.promise : ONE_CHANNEL)),
          { validatePrecache: (): boolean => false }));

        startPrecaching(deps);

        await fire(PRECACHE_DELAY);

        checkLogin("rej-svc");
        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "rej-svc": 2 }, "the rejected read settled nothing, so the check walked the guide");
        assert.deepEqual(statesOf("rej-svc"), [ "checking", "unconfirmed" ], "and its own rejected read could not confirm the login");
      });

      test("a check answers logged out at the login wall, earning no re-attempt, and unconfirmed at a consent overlay, earning one", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
        const loggedOutLine = "%s still needs you to log in: its guide read after the login window closed reached its login page. Log in to %s from the alert at " +
          "the top of PrismCast's web page, or from any %s channel's login icon in the channel table.";

        t.mock.method(LOG, "warn", () => { /* The recorder's lines are not under test here. */ });

        // The wall provider names the stub page's host as its login wall, so its empty walk classifies as the wall; the other's empty walk reads as an overlay.
        mockProviders = {

          "consent-svc": deferredProvider("consent-svc"),
          "wall-svc": withWall(deferredProvider("wall-svc"), { hosts: ["www.stub-check.test"] })
        };

        checkLogin("wall-svc");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("wall-svc"), [ "checking", "loggedOut" ], "the wall answers logged out");
        assert.equal(getSignInState({ id: "wall-svc", kind: "signIn" })?.status, "needsLogin", "and flags the sign-in");
        assert.ok(info.mock.calls.some((call) => (call.arguments[0] === loggedOutLine) && (call.arguments.slice(1).join(",") === "wall-svc,wall-svc,wall-svc")),
          "the result is logged whole, naming the service");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 0, "and no re-attempt is armed for the wall");

        checkLogin("consent-svc");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("consent-svc"), [ "checking", "unconfirmed" ], "an overlay answers unconfirmed");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and earns the check's re-attempt");
      });

      test("a check whose rejected walk's page shows a declared signed-out marker over a flag answers logged out in the page's line, whole, earning no " +
        "re-attempt", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        t.mock.method(LOG, "warn", () => { /* The recorder's lines are not under test here. */ });
        mockProviders = { "page-lapsed": Object.assign(deferredProvider("page-lapsed", async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL),
          { validatePrecache: (): boolean => false }) };
        stubBrowser = signedOutBrowser();
        markSignInNeedsLogin({ id: "page-lapsed", kind: "signIn" });

        checkLogin("page-lapsed");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("page-lapsed"), [ "checking", "loggedOut" ], "the page answers logged out");
        assert.ok(info.mock.calls.some((call) => (call.arguments[0] === PAGE_LOGGED_OUT) &&
          (call.arguments.slice(1).join(",") === "page-lapsed,page-lapsed,page-lapsed")), "the result is logged whole in the page's line, naming the service");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 0, "and no re-attempt is armed");
      });

      test("a check answered by its re-attempt's rejected walk, whose page shows a declared signed-out marker over a flag, answers logged out in the page's " +
        "line, whole", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        t.mock.method(LOG, "warn", () => { /* The failure's and the recorder's lines are not under test here. */ });
        mockProviders = { "page-retried": Object.assign(failingOnce("page-retried", ONE_CHANNEL), { validatePrecache: (): boolean => false }) };
        stubBrowser = signedOutBrowser();
        markSignInNeedsLogin({ id: "page-retried", kind: "signIn" });

        checkLogin("page-retried");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("page-retried"), [ "checking", "unconfirmed" ], "precondition: the check's failed walk earned its re-attempt");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(statesOf("page-retried"), [ "checking", "unconfirmed", "loggedOut" ], "the re-attempt's page answers logged out");
        assert.ok(info.mock.calls.some((call) => (call.arguments[0] === PAGE_LOGGED_OUT) &&
          (call.arguments.slice(1).join(",") === "page-retried,page-retried,page-retried")), "the result is logged whole in the page's line, naming the service");
      });

      test("a check that lands on a provider page asking for something besides a login answers logged out in the unfinished login's words, earning no re-attempt",
        async (t) => {

          const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
          const askLine = "%s still needs you to finish logging in: its guide read after the login window closed reached a page asking for something PrismCast " +
            "can't complete on its own. Finish logging in to %s from the alert at the top of PrismCast's web page, or from any %s channel's login icon in the " +
            "channel table.";

          t.mock.method(LOG, "warn", () => { /* The recorder's line is not under test here. */ });

          // The provider declares the stub page as a page asking a person for something besides a login, so its empty walk lands on that page.
          mockProviders = {

            "ask-svc": withWall(deferredProvider("ask-svc"), { askPages: [{ ask: "zipCode", page: "www.stub-check.test/guide" }] })
          };

          checkLogin("ask-svc");

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("ask-svc"), [ "checking", "loggedOut" ], "the page answers logged out");
          assert.equal(armed(PRECACHE_RETRY_DELAY), 0, "and no re-attempt is armed, since no read passes the page until a person answers it");

          const entry = getSignInState({ id: "ask-svc", kind: "signIn" });

          assert.equal(entry?.status, "needsLogin", "the domain is flagged");
          assert.equal(entry.ask, "zipCode", "carrying the page's ask");
          assert.ok(info.mock.calls.some((call) => (call.arguments[0] === askLine) && (call.arguments.slice(1).join(",") === "ask-svc,ask-svc,ask-svc")),
            "the result is logged in the unfinished login's words, naming the service");
        });

      test("a check whose guide load gives up warns the give-up's line once, writes no debug copy of it, and answers unconfirmed with its re-attempt armed",
        async (t) => {

          /* A login check is a read the user is waiting on, so its guide page's give-up is reported in the give-up's own line at warn, and the check answers
           * unconfirmed, which earns its re-attempt. The provider leaves its navigation to the session, and the page never loads, so its load gives up at the
           * stall window and the walk never begins.
           */
          const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
          const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
          const TIMEOUT_LINE = "%s's guide page was still not ready after %s; the service will be re-attempted.";
          const timeoutCalls = (calls: readonly { readonly arguments: readonly unknown[] }[]): (readonly unknown[])[] => {

            return calls.filter((call) => call.arguments.includes(TIMEOUT_LINE)).map((call) => call.arguments);
          };

          t.mock.method(LOG, "info", () => { /* The check's result line is not under test here. */ });
          mockProviders = { "slow-check": { ...deferredProvider("slow-check"), handlesOwnNavigation: false } };
          stubBrowser = stallingBrowser();

          checkLogin("slow-check");

          await settle(SETTLE_TURNS);
          await fire(CONFIG.streaming.videoTimeout);

          assert.deepEqual(timeoutCalls(warn.mock.calls), [[ TIMEOUT_LINE, "slow-check", formatProseDuration(CONFIG.streaming.videoTimeout) ]],
            "the give-up warns once in its own line, naming the service and the seconds the load waited");
          assert.deepEqual(timeoutCalls(debug.mock.calls), [], "and writes no debug copy of it");
          assert.deepEqual(attempts, {}, "the walk never began");
          assert.deepEqual(statesOf("slow-check"), [ "checking", "unconfirmed" ], "the check could not confirm the login");
          assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and earned its re-attempt");
        });

      test("a check whose walk or wait the shutdown's stop ends answers nothing", async () => {

        const closing = closingPages("partial");
        const waited = deferredProvider("stop-wait");

        stubBrowser = closing.browser;
        mockProviders = { "stop-wait": waited, "stop-walk": deferredProvider("stop-walk", closing.walk) };

        checkLogin("stop-walk");

        await settle(SETTLE_TURNS);

        stopPrecaching();

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("stop-walk"), ["checking"], "the stopped walk answered nothing");

        stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;

        const holding = holdPage(waited);

        await settle(SETTLE_TURNS);

        checkLogin("stop-wait");

        await settle(SETTLE_TURNS);

        stopPrecaching();

        await settle(SETTLE_TURNS);

        holding.release();
        await holding.session;
        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("stop-wait"), ["checking"], "and neither did the stopped wait");
        assert.deepEqual(attempts, { "stop-walk": 1 }, "nor did the stopped wait walk once the page closed");
      });

      test("a check's re-attempt reads its service though the service is not in use", async (t) => {

        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        // No list names the service and no login state is recorded for it, so it is not in use.
        mockProviders = { "re-check": failingOnce("re-check", ONE_CHANNEL) };

        checkLogin("re-check");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("re-check"), [ "checking", "unconfirmed" ], "precondition: the failed walk answered unconfirmed");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "re-check": 2 }, "the check's re-attempt read the service out of use");
      });

      test("a launch leaves a check's re-attempt in place, which reads its service on its own timer", async (t) => {

        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        mockProviders = { "re-launch": failingOnce("re-launch", ONE_CHANNEL) };

        checkLogin("re-launch");

        await settle(SETTLE_TURNS);

        startPrecaching(deps);

        await fire(PRECACHE_DELAY);

        assert.deepEqual(attempts, { "re-launch": 1 }, "the launch's cycle read nothing, the service being out of use");

        await fire(PRECACHE_RETRY_DELAY - PRECACHE_DELAY);

        assert.deepEqual(attempts, { "re-launch": 2 }, "and the check's re-attempt, kept through the launch, read it");
      });

      test("a pause re-arms a check's re-attempt with its mark, so the next pass reads the service out of use", async (t) => {

        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        mockProviders = { "re-pause": failingOnce("re-pause", ONE_CHANNEL) };

        checkLogin("re-pause");

        await settle(SETTLE_TURNS);
        await startStubLogin();
        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "re-pause": 1 }, "the session paused the pass, which re-armed what it owed");

        clearLoginState();

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "re-pause": 2 }, "and the re-armed pass read the service out of use");
      });

      test("a check's re-attempt that fires with no browser is kept with no timer, and the next launch arms it on a fresh delay", async (t) => {

        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        // No list names the service and no login state is recorded for it, so it is not in use, and the launch's cycle does not read it.
        mockProviders = { "re-kept": failingOnce("re-kept", ONE_CHANNEL) };

        checkLogin("re-kept");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("re-kept"), [ "checking", "unconfirmed" ], "precondition: the failed walk answered unconfirmed");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "precondition: and earned the check's re-attempt");

        browserConnected = false;

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "re-kept": 1 }, "the re-attempt's fire found no browser and walked nothing");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and armed nothing, the check's entry kept with no timer");

        // The launch makes its request before its browser is published, as the ready observer does, so the arm must not lean on a connected browser.
        startPrecaching(deps);
        browserConnected = true;

        assert.equal(armed(PRECACHE_RETRY_DELAY), 2, "the launch's request armed the kept entry on a fresh delay");

        await fire(PRECACHE_DELAY);

        assert.deepEqual(attempts, { "re-kept": 1 }, "the launch's cycle read nothing, the service being out of use");

        await fire(PRECACHE_RETRY_DELAY - PRECACHE_DELAY);

        assert.deepEqual(attempts, { "re-kept": 2 }, "and the kept re-attempt read the service once, a full delay after the launch");
      });

      test("a re-attempt whose browser goes between its services keeps the check's entry it had not reached for the next launch", async (t) => {

        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        let firstWalks = 0;

        // The first service is in use and owed first, and its walk in the pass takes the browser away; the check's service, out of use, is owed second.
        const first = deferredProvider("mid-first", async (): Promise<DiscoveredChannel[]> => {

          if(++firstWalks === 1) {

            browserConnected = false;
          }

          return ONE_CHANNEL;
        });

        enable(first);
        mockProviders = { ...mockProviders, "mid-check": failingOnce("mid-check", ONE_CHANNEL) };

        armDeferredRetry(first, "rejected", deps);
        checkLogin("mid-check");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("mid-check"), [ "checking", "unconfirmed" ], "precondition: the check's failed walk earned its re-attempt behind the failure");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "mid-check": 1, "mid-first": 1 }, "the pass walked the first service, and its browser went before the check's turn");

        // The launch makes its request before its browser is published, as the ready observer does, so the arm must not lean on a connected browser.
        startPrecaching(deps);
        browserConnected = true;

        await fire(PRECACHE_DELAY);

        assert.deepEqual(attempts, { "mid-check": 1, "mid-first": 2 }, "the launch's cycle read the service in use alone");

        await fire(PRECACHE_RETRY_DELAY - PRECACHE_DELAY);

        assert.deepEqual(attempts, { "mid-check": 2, "mid-first": 2 }, "and the check's entry, kept at the break, was read a full delay after the launch");
      });

      test("a pick's re-attempt that fires with no browser is dropped, so a later failure's pass leaves its service unread", async (t) => {

        t.mock.method(LOG, "warn", () => { /* The empty read's line is not under test here. */ });

        const other = deferredProvider("drop-other");

        // Each service is in use, so a pass that carried the pick's entry would read its service.
        enable(other, deferredProvider("drop-pick"));
        requestServiceReads(new Set(["drop-pick"]), deps);

        await settle(SETTLE_TURNS);

        assert.deepEqual(attempts, { "drop-pick": 1 }, "precondition: the pick's read found nothing");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "precondition: and earned its re-attempt");

        browserConnected = false;

        await fire(PRECACHE_RETRY_DELAY);

        browserConnected = true;

        assert.equal(armDeferredRetry(other, "rejected", deps), true, "a later failure arms a pass of its own");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "drop-other": 1, "drop-pick": 1 }, "the later pass read the failure's service alone, the pick's entry gone with the fire");
      });

      test("a failure armed while a check's entry is held with no timer carries the entry on its pass", async (t) => {

        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        const other = deferredProvider("carry-other");

        // The failure's service is in use and the check's is not.
        enable(other);
        mockProviders = { ...mockProviders, "carry-check": failingOnce("carry-check", ONE_CHANNEL) };

        checkLogin("carry-check");

        await settle(SETTLE_TURNS);

        browserConnected = false;

        await fire(PRECACHE_RETRY_DELAY);

        browserConnected = true;

        assert.deepEqual(attempts, { "carry-check": 1 }, "precondition: the check's re-attempt fired with no browser and walked nothing");

        armDeferredRetry(other, "rejected", deps);

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "carry-check": 2, "carry-other": 1 }, "the failure's pass read the check's service beside its own");
      });

      test("a check's re-attempt answers the check with the recorder's verdict: confirmed, logged out at the login wall, and unconfirmed for channels the " +
        "validator rejects on a page that decides nothing", async (t) => {

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        // The wall provider names the stub page's host as its login wall, so its empty walk classifies as the wall, and the rejecting provider's validator turns
        // away the channels its walk finds, so only the recorder's verdict tells that walk apart from a confirmed one.
        mockProviders = {

          "ans-confirmed": failingOnce("ans-confirmed", ONE_CHANNEL),
          "ans-rejected": Object.assign(failingOnce("ans-rejected", ONE_CHANNEL), { validatePrecache: (): boolean => false }),
          "ans-wall": withWall(failingOnce("ans-wall", []), { hosts: ["www.stub-check.test"] })
        };

        checkLogin("ans-confirmed");
        checkLogin("ans-rejected");
        checkLogin("ans-wall");

        await settle(SETTLE_TURNS);

        assert.deepEqual([ "ans-confirmed", "ans-rejected", "ans-wall" ].map(statesOf), [ [ "checking", "unconfirmed" ], [ "checking", "unconfirmed" ],
          [ "checking", "unconfirmed" ] ], "precondition: each check's failed walk answered unconfirmed and earned the check's re-attempt");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "ans-confirmed": 2, "ans-rejected": 2, "ans-wall": 2 }, "the re-attempt read each service once more");
        assert.deepEqual(statesOf("ans-confirmed"), [ "checking", "unconfirmed", "confirmed" ], "a read that confirms the login answers confirmed");
        assert.deepEqual(statesOf("ans-wall"), [ "checking", "unconfirmed", "loggedOut" ], "a read at the login wall answers logged out");
        assert.deepEqual(statesOf("ans-rejected"), [ "checking", "unconfirmed", "unconfirmed" ],
          "and a read whose channels the validator rejects, on a page that decides nothing, answers unconfirmed");
      });

      test("a check's re-attempt that answers unconfirmed, for a failed walk or for channels the validator rejects, arms nothing, so no later pass reads the " +
        "service", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        t.mock.method(LOG, "warn", () => { /* The failures' lines are not under test here. */ });
        mockProviders = {

          "none-failed": deferredProvider("none-failed", async (): Promise<DiscoveredChannel[]> => {

            throw new Error("The guide failed to render.");
          }),
          "none-rejected": Object.assign(failingOnce("none-rejected", ONE_CHANNEL), { validatePrecache: (): boolean => false })
        };

        checkLogin("none-failed");
        checkLogin("none-rejected");

        await settle(SETTLE_TURNS);

        assert.equal(armed(PRECACHE_RETRY_DELAY), 2, "precondition: each check's failed walk earned its re-attempt");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(statesOf("none-failed"), [ "checking", "unconfirmed", "unconfirmed" ], "the re-attempt's failed walk answered unconfirmed");
        assert.deepEqual(statesOf("none-rejected"), [ "checking", "unconfirmed", "unconfirmed" ], "and so did its read the validator rejected");
        assert.equal(info.mock.calls.filter((call) => call.arguments[0] === "PrismCast could not confirm the %s login after the login window closed.").length, 4,
          "each answer is logged");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 2, "and neither answer armed a pass of its own");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "none-failed": 2, "none-rejected": 2 }, "so no later pass read the services");
      });

      test("a check's re-attempt answers nothing while the browser is busy, and re-arms with the check's mark for the pass that answers", async (t) => {

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        // No list names the service, so only the check's mark has the re-armed pass read it.
        mockProviders = { "re-busy": failingOnce("re-busy", ONE_CHANNEL) };

        checkLogin("re-busy");

        await settle(SETTLE_TURNS);

        streamCount = 1;

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "re-busy": 1 }, "the busy browser held the pass back");
        assert.deepEqual(statesOf("re-busy"), [ "checking", "unconfirmed" ], "and the held pass answered nothing");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 2, "re-arming itself instead");

        streamCount = 0;

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "re-busy": 2 }, "the re-armed pass read the service out of use, its mark kept");
        assert.deepEqual(statesOf("re-busy"), [ "checking", "unconfirmed", "confirmed" ], "and answered the check");
      });

      test("a check's re-attempt that a confirmed read settled answers confirmed as it is skipped, walking nothing", async (t) => {

        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
        const provider = failingOnce("re-settled", ONE_CHANNEL);

        mockProviders = { "re-settled": provider };

        checkLogin("re-settled");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("re-settled"), [ "checking", "unconfirmed" ], "precondition: the check's failed walk answered unconfirmed");

        // An on-demand discovery of the service confirms the login before the re-attempt fires.
        await readGuide(provider);
        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "re-settled": 2 }, "the re-attempt walked nothing beside the check's walk and the discovery's");
        assert.deepEqual(statesOf("re-settled"), [ "checking", "unconfirmed", "confirmed" ], "and the skip answered the check with the discovery's confirmed read");
        assert.ok(info.mock.calls.some((call) => (call.arguments[0] === "%s is logged in: its guide read after the login window closed found its channels.") &&
          (call.arguments[1] === "re-settled")), "the answer is logged");
      });

      test("a check answered unconfirmed for want of a browser earns the check's re-attempt, which reads its service and answers once a browser runs", async (t) => {

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });

        // No list names the service, so only the check's mark has the pass read it.
        mockProviders = { "nb-arm": deferredProvider("nb-arm") };
        walkResults = { "nb-arm": ONE_CHANNEL };
        browserConnected = false;

        checkLogin("nb-arm");

        assert.deepEqual(statesOf("nb-arm"), ["unconfirmed"], "precondition: the request found no browser and answered at once");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and that answer earned the check's re-attempt");

        browserConnected = true;

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "nb-arm": 1 }, "the re-attempt read the service out of use");
        assert.deepEqual(statesOf("nb-arm"), [ "unconfirmed", "confirmed" ], "and answered the check");
      });

      /* Only a service's newest check answers: once a newer check of the service is requested, an older one answers nothing more, its first answer and its
       * re-attempt's alike, and arms no re-attempt. The rows request the newer check at each point the older one could still answer and read the observer's
       * notices in order, so a silenced check's Checking stays held until the newer check's own notices follow it.
       */
      test("an older check's settled re-attempt that fires while a newer check of the service waits out a login session answers nothing, and the newer check " +
        "answers once the session ends", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        // The older check's walk fails and earns its re-attempt, which an on-demand discovery's confirmed read then settles. That read verifies the domain, so the
        // service counts as in use and the pass reaches its skip rather than the in-use exception.
        const provider = failingOnce("sup-race", ONE_CHANNEL);

        mockProviders = { "sup-race": provider };

        checkLogin("sup-race");

        await settle(SETTLE_TURNS);
        await readGuide(provider);

        const held = holdPage(provider);

        await settle(SETTLE_TURNS);

        checkLogin("sup-race");

        await settle(SETTLE_TURNS);
        await startStubLogin();

        held.release();
        await held.session;
        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("sup-race"), [ "checking", "unconfirmed", "checking" ], "precondition: the newer check started, and the login session holds it");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(statesOf("sup-race"), [ "checking", "unconfirmed", "checking" ],
          "the older check's settled re-attempt answered nothing, leaving the newer check's Checking held");
        assert.ok(debugLogged(debug.mock.calls, "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", "sup-race"),
          "and the withheld answer is logged");

        clearLoginState();
        resumeRequestedReads(deps);

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("sup-race"), [ "checking", "unconfirmed", "checking", "confirmed" ], "the newer check walked once the session ended and answered");
        assert.deepEqual(attempts, { "sup-race": 3 }, "the skip walked nothing beside the older check's walk, the discovery's and the newer check's");
      });

      test("an older check's settled re-attempt answers nothing once a newer check of the service confirmed the login", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        // The newer check's confirmed read settles the older check's re-attempt and verifies the domain, so the service counts as in use and the pass reaches
        // its skip.
        mockProviders = { "sup-dup": failingOnce("sup-dup", ONE_CHANNEL) };

        checkLogin("sup-dup");

        await settle(SETTLE_TURNS);

        checkLogin("sup-dup");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("sup-dup"), [ "checking", "unconfirmed", "checking", "confirmed" ],
          "precondition: the older check could not confirm the login, and the newer check confirmed it");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(statesOf("sup-dup"), [ "checking", "unconfirmed", "checking", "confirmed" ], "the older check's settled re-attempt answered nothing");
        assert.ok(debugLogged(debug.mock.calls, "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", "sup-dup"),
          "and the withheld answer is logged");
        assert.deepEqual(attempts, { "sup-dup": 2 }, "with no walk of its own");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and nothing armed beside the older check's own re-attempt");
      });

      for(const { ending, rejected, slug } of [ { ending: "fails", rejected: false, slug: "mid-failed" },
        { ending: "is rejected by the validator", rejected: true, slug: "mid-rejected" } ]) {

        test("a check requested while an earlier check of its service walks silences that walk when its read " + ending + ", arming nothing, and the newer " +
          "check that fails earns the re-attempt that answers it", async (t) => {

          const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
          const gate = Promise.withResolvers<undefined>();

          t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
          t.mock.method(LOG, "warn", () => { /* The failures' lines are not under test here. */ });

          // The older check's walk waits on the gate and then ends unconfirmed, by a failure or by channels the validator turns away; the newer check's walk
          // fails; and the re-attempt's walk finds channels the validator accepts.
          let walksSeen = 0;

          mockProviders = {

            [slug]: Object.assign(deferredProvider(slug, async (): Promise<DiscoveredChannel[]> => {

              walksSeen++;

              if(walksSeen === 1) {

                await gate.promise;

                if(rejected) {

                  return ONE_CHANNEL;
                }
              }

              if(walksSeen <= 2) {

                throw new Error("The guide failed to render.");
              }

              return ONE_CHANNEL;
            }), { validatePrecache: (): boolean => walksSeen !== 1 })
          };

          checkLogin(slug);

          await settle(SETTLE_TURNS);

          checkLogin(slug);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf(slug), ["checking"], "precondition: the older check walks, and the newer check waits its turn");

          gate.resolve(undefined);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf(slug), [ "checking", "checking", "unconfirmed" ],
            "the older walk answered nothing, leaving its Checking held until the newer check started and could not confirm the login");
          assert.ok(debugLogged(debug.mock.calls, "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", slug),
            "the withheld answer is logged");
          assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and only the newer check's answer armed a re-attempt");

          await fire(PRECACHE_RETRY_DELAY);

          assert.deepEqual(attempts, { [slug]: 3 }, "the re-attempt read the service out of use");
          assert.deepEqual(statesOf(slug), [ "checking", "checking", "unconfirmed", "confirmed" ], "and answered the newer check");
          assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "arming nothing further");
        });
      }

      test("a check requested while an earlier check of its service walks answers confirmed from that walk's confirmed read with no walk of its own, the earlier " +
        "check's answer withheld", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const gate = Promise.withResolvers<DiscoveredChannel[]>();

        let walksSeen = 0;

        mockProviders = {

          "mid-confirmed": deferredProvider("mid-confirmed", async (): Promise<DiscoveredChannel[]> => ((++walksSeen === 1) ? gate.promise : ONE_CHANNEL))
        };

        checkLogin("mid-confirmed");

        await settle(SETTLE_TURNS);

        checkLogin("mid-confirmed");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("mid-confirmed"), ["checking"], "precondition: the older check walks, and the newer check waits its turn");

        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("mid-confirmed"), [ "checking", "confirmed" ], "the newer check answered confirmed from the older walk's read, which answered nothing");
        assert.ok(debugLogged(debug.mock.calls, "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", "mid-confirmed"),
          "the withheld answer is logged");
        assert.ok(debugLogged(debug.mock.calls, "The %s login check was answered by a guide read made after the login window closed.", "mid-confirmed"),
          "and so is the newer check's answer from that read");
        assert.deepEqual(attempts, { "mid-confirmed": 1 }, "with no second walk");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 0, "and no re-attempt armed");
      });

      test("an overtaken check's read short of the whole lineup arms nothing, and the newer check's own walk answers", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const gate = Promise.withResolvers<DiscoveredChannel[]>();

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The recorder's line is not under test here. */ });

        let walksSeen = 0;

        const provider = deferredProvider("mid-short", async (): Promise<DiscoveredChannel[]> => ((++walksSeen === 1) ? gate.promise : ONE_CHANNEL));

        // The older check's walk waits on the gate and reads short, and a declaring provider gives that read no second walk, so the newer check's walk is the next.
        mockProviders = { "mid-short": { ...provider, deferShortReadRetry: true,
          discoverChannels: async (page: Page): Promise<GuideLineup> => ({ ...await provider.discoverChannels(page), complete: walksSeen > 1 }) } };

        checkLogin("mid-short");

        await settle(SETTLE_TURNS);

        checkLogin("mid-short");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("mid-short"), ["checking"], "precondition: the older check walks, and the newer check waits its turn");

        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.ok(debugLogged(debug.mock.calls, "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", "mid-short"),
          "the short read answered nothing");
        assert.deepEqual(attempts, { "mid-short": 2 }, "and a short read answers no later check, so the newer check walked");
        assert.deepEqual(statesOf("mid-short"), [ "checking", "checking", "confirmed" ], "which answered it");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 0, "and neither read armed a re-attempt");
      });

      test("a superseded check's re-attempt for a service out of use is skipped without a walk", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        /* The list names another service, so this one is out of use whatever its login state. Its first walk fails and earns the older check's re-attempt,
         * and the newer check meets the login wall, which answers logged out and arms nothing, so the older entry stays unsettled and keeps its own mark.
         */
        enable(deferredProvider("sup-other"));
        mockProviders = { ...mockProviders, "sup-wall": withWall(failingOnce("sup-wall", []), { hosts: ["www.stub-check.test"] }) };

        checkLogin("sup-wall");

        await settle(SETTLE_TURNS);

        checkLogin("sup-wall");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("sup-wall"), [ "checking", "unconfirmed", "checking", "loggedOut" ],
          "precondition: the older check could not confirm the login, and the newer check met the login wall");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "precondition: and only the older check's answer armed a re-attempt");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "sup-wall": 2 }, "the superseded entry was skipped without a walk");
        assert.ok(debugLogged(debug.mock.calls, "Skipping the deferred re-attempt for %s: PrismCast no longer counts it as in use.", "sup-wall"),
          "as a plain re-attempt for a service out of use is");
        assert.deepEqual(statesOf("sup-wall"), [ "checking", "unconfirmed", "checking", "loggedOut" ], "and answered nothing");
      });

      test("a service's checks that each could not confirm the login earn one re-attempt between them, which answers the newest check alone", async (t) => {

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failures' lines are not under test here. */ });

        let walksSeen = 0;

        // The checks' walks fail and the re-attempt's finds channels, and no list names the service, so only a mark that is still the newest reads it.
        mockProviders = { "merge-marks": deferredProvider("merge-marks", async (): Promise<DiscoveredChannel[]> => {

          if(++walksSeen <= 2) {

            throw new Error("The guide failed to render.");
          }

          return ONE_CHANNEL;
        }) };

        checkLogin("merge-marks");

        await settle(SETTLE_TURNS);

        checkLogin("merge-marks");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("merge-marks"), [ "checking", "unconfirmed", "checking", "unconfirmed" ], "precondition: neither check could confirm the login");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 2, "precondition: each answer armed the re-attempt, the second merging into the first's entry");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "merge-marks": 3 }, "the merged entry read the service once, out of use, under the newest check's mark");
        assert.deepEqual(statesOf("merge-marks"), [ "checking", "unconfirmed", "checking", "unconfirmed", "confirmed" ], "and answered once, for the newest check");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "merge-marks": 3 }, "and no later pass read the service");
      });

      test("the newest check's re-attempt answers its verdict though an earlier check of the service answered before it", async (t) => {

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        let walksSeen = 0;

        // The earlier check's walk confirms, the newest check's fails, and its re-attempt's walk confirms again.
        mockProviders = { "newest-re": deferredProvider("newest-re", async (): Promise<DiscoveredChannel[]> => {

          if(++walksSeen === 2) {

            throw new Error("The guide failed to render.");
          }

          return ONE_CHANNEL;
        }) };

        checkLogin("newest-re");

        await settle(SETTLE_TURNS);

        checkLogin("newest-re");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("newest-re"), [ "checking", "confirmed", "checking", "unconfirmed" ],
          "precondition: the earlier check confirmed the login, and the newest check could not");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "newest-re": 3 }, "the newest check's re-attempt read the service");
        assert.deepEqual(statesOf("newest-re"), [ "checking", "confirmed", "checking", "unconfirmed", "confirmed" ], "and answered it with the read's verdict");
      });

      test("a login end merged into a check waiting for another page of its service is the check the lapse answers unconfirmed, and that check's re-attempt " +
        "answers it", async (t) => {

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });

        // The merge gives the waited check a newer identity than the one the waiting turn read, so the lapse answers the queue's live entry.
        const provider = deferredProvider("merge-lapse");

        mockProviders = { "merge-lapse": provider };
        walkResults = { "merge-lapse": ONE_CHANNEL };

        const holding = holdPage(provider);

        await settle(SETTLE_TURNS);

        checkLogin("merge-lapse");

        await settle(SETTLE_TURNS);

        checkLogin("merge-lapse");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("merge-lapse"), ["checking"], "precondition: the check started and waits, the merged request keeping its announcement");

        clock.advance(heldPageWaitMs());

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("merge-lapse"), [ "checking", "unconfirmed" ], "the lapse answered the merged check unconfirmed");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and that answer earned the check's re-attempt");

        holding.release();
        await holding.session;
        await settle(SETTLE_TURNS);
        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "merge-lapse": 1 }, "the re-attempt read the service out of use");
        assert.deepEqual(statesOf("merge-lapse"), [ "checking", "unconfirmed", "confirmed" ], "and answered the merged check");
      });

      test("a check requested while an earlier check's re-attempt walks silences that walk's confirmed answer and answers confirmed from the walk's read, with " +
        "no walk of its own", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const gate = Promise.withResolvers<DiscoveredChannel[]>();

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        // The older check's walk fails and earns its re-attempt, whose walk waits on the gate and then confirms the login. No list names the service, so only
        // the older check's mark has the pass read it.
        let walksSeen = 0;

        mockProviders = { "retry-read": deferredProvider("retry-read", async (): Promise<DiscoveredChannel[]> => {

          if(++walksSeen === 1) {

            throw new Error("The guide failed to render.");
          }

          return gate.promise;
        }) };

        checkLogin("retry-read");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("retry-read"), [ "checking", "unconfirmed" ], "precondition: the older check could not confirm the login");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "retry-read": 2 }, "precondition: the older check's re-attempt walks");

        checkLogin("retry-read");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("retry-read"), [ "checking", "unconfirmed" ], "precondition: the newer check waits its turn");

        gate.resolve(ONE_CHANNEL);

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("retry-read"), [ "checking", "unconfirmed", "confirmed" ],
          "the re-attempt's read answered nothing, and the newer check answered confirmed from it");
        assert.ok(debugLogged(debug.mock.calls, "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", "retry-read"),
          "the withheld answer is logged");
        assert.ok(debugLogged(debug.mock.calls, "The %s login check was answered by a guide read made after the login window closed.", "retry-read"),
          "and so is the newer check's answer from that read");
        assert.deepEqual(attempts, { "retry-read": 2 }, "with no walk of the newer check's own");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and nothing armed beside the older check's own re-attempt");
      });

      test("a check requested while an earlier check's re-attempt walks silences that walk's failure answer, and confirms the login with a walk of its own at " +
        "its turn", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const gate = Promise.withResolvers<undefined>();

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failures' lines are not under test here. */ });

        // The older check's walk fails and earns its re-attempt, whose walk waits on the gate and then fails as well, and the newer check's walk confirms the
        // login. No list names the service, so only the older check's mark has the pass read it.
        let walksSeen = 0;

        mockProviders = { "retry-failed": deferredProvider("retry-failed", async (): Promise<DiscoveredChannel[]> => {

          walksSeen++;

          if(walksSeen === 2) {

            await gate.promise;
          }

          if(walksSeen <= 2) {

            throw new Error("The guide failed to render.");
          }

          return ONE_CHANNEL;
        }) };

        checkLogin("retry-failed");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("retry-failed"), [ "checking", "unconfirmed" ], "precondition: the older check could not confirm the login");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "retry-failed": 2 }, "precondition: the older check's re-attempt walks");

        checkLogin("retry-failed");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("retry-failed"), [ "checking", "unconfirmed" ], "precondition: the newer check waits its turn");

        gate.resolve(undefined);

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("retry-failed"), [ "checking", "unconfirmed", "checking", "confirmed" ],
          "the re-attempt's failure answered nothing, and the newer check started at its turn and confirmed the login");
        assert.ok(debugLogged(debug.mock.calls, "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", "retry-failed"),
          "the withheld answer is logged");
        assert.deepEqual(attempts, { "retry-failed": 3 }, "the newer check walked once");
        assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and nothing armed beside the older check's own re-attempt");
      });

      test("a plain failure merged into a check's re-attempt entry keeps the check's mark, and the re-attempt answers the check", async (t) => {

        t.mock.method(LOG, "info", () => { /* The check's result lines are not under test here. */ });
        t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

        // The plain failure is the arm an on-demand discovery's failed read makes while the check's re-attempt waits, and it merges into the check's entry. No
        // list names the service, so only the check's mark has the pass read it.
        const provider = failingOnce("merge-plain", ONE_CHANNEL);

        mockProviders = { "merge-plain": provider };

        checkLogin("merge-plain");

        await settle(SETTLE_TURNS);

        assert.deepEqual(statesOf("merge-plain"), [ "checking", "unconfirmed" ], "precondition: the check could not confirm the login");

        armDeferredRetry(provider, "rejected", deps);

        assert.equal(armed(PRECACHE_RETRY_DELAY), 2, "precondition: the failure merged into the check's entry and re-armed its pass");

        await fire(PRECACHE_RETRY_DELAY);

        assert.deepEqual(attempts, { "merge-plain": 2 }, "the merged entry read the service out of use");
        assert.deepEqual(statesOf("merge-plain"), [ "checking", "unconfirmed", "confirmed" ], "and answered the check");
      });

      /* The check an automatic login asks for runs on the same queue as a person's, and its kind decides who hears it: the automatic login check observer, which
       * each row here records beside the page's, and the automatic lines in the log. A person's check that still owes them an answer takes an automatic request as
       * theirs, so each row reads the page's observer beside the automatic one.
       */
      describe("the check an automatic login asks for", () => {

        // The lines a check's answer logs, read off the info and debug mocks by their formats.
        const AUTOMATIC_CONFIRMED = "PrismCast logged in to %s automatically: its guide read found its channels.";
        const AUTOMATIC_LOGGED_OUT = "The automatic %s login check found the service still logged out.";
        const AUTOMATIC_UNCONFIRMED = "The automatic %s login check could not confirm the login.";
        const PERSON_CONFIRMED = "%s is logged in: its guide read after the login window closed found its channels.";
        const PERSON_UNCONFIRMED = "PrismCast could not confirm the %s login after the login window closed.";

        // The reports the automatic login check observer heard, in order.
        let automaticChecks: LoginCheck[] = [];

        beforeEach(() => {

          automaticChecks = [];
          setAutomaticLoginCheckObserver((check) => {

            automaticChecks.push(check);
          });
        });

        afterEach(() => {

          setAutomaticLoginCheckObserver(() => { /* No observer between rows. */ });
        });

        /**
         * Reads the states the automatic login check observer heard for one service, in order.
         * @param slug - The service's slug.
         * @returns The states.
         */
        function automaticStatesOf(slug: string): string[] {

          return automaticChecks.filter(({ service }) => service === slug).map(({ state }) => state);
        }

        test("an automatic check tells the automatic observer alone, logs the automatic line for its confirmed answer, and that answer lifts the ended record",
          async (t) => {

            const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
            const provider = deferredProvider("auto-confirm");

            mockProviders = { "auto-confirm": provider };
            walkResults = { "auto-confirm": ONE_CHANNEL };

            assert.equal(await recordLoginAttempt(provider.signIn), true, "precondition: the record landed");
            assert.equal(endLoginAttempt(provider.signIn, "unrecognized"), true, "precondition: a stop ended it");

            requestAutomaticLoginCheck(provider.signIn, deps);

            await settle(SETTLE_TURNS);

            assert.deepEqual(automaticStatesOf("auto-confirm"), [ "checking", "confirmed" ], "the automatic observer heard the check start and confirm");
            assert.deepEqual(checks, [], "and the page's observer heard nothing");
            assert.ok(info.mock.calls.some((call) => (call.arguments[0] === AUTOMATIC_CONFIRMED) && (call.arguments[1] === "auto-confirm")),
              "the automatic line is logged");
            assert.ok(!info.mock.calls.some((call) => call.arguments[0] === PERSON_CONFIRMED), "and a person's line is not");
            assert.equal(getLoginAttemptEnd(provider.signIn), null, "the confirmed answer lifted the ended record");
          });

        test("an automatic check whose rejected walk's page shows a declared signed-out marker over a flag reaches the automatic observer as logged out",
          async (t) => {

            t.mock.method(LOG, "warn", () => { /* The recorder's lines are not under test here. */ });

            const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
            const provider = Object.assign(deferredProvider("auto-page-out", async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL),
              { validatePrecache: (): boolean => false });

            mockProviders = { "auto-page-out": provider };
            stubBrowser = signedOutBrowser();
            markSignInNeedsLogin({ id: "auto-page-out", kind: "signIn" });

            requestAutomaticLoginCheck(provider.signIn, deps);

            await settle(SETTLE_TURNS);

            assert.deepEqual(automaticStatesOf("auto-page-out"), [ "checking", "loggedOut" ], "the automatic observer heard the page answer logged out");
            assert.deepEqual(checks, [], "and the page's observer heard nothing");
            assert.ok(debugLogged(debug.mock.calls, AUTOMATIC_LOGGED_OUT, "auto-page-out"), "and the automatic logged-out line is logged");
          });

        test("an automatic observer that throws is contained at warn naming it, and the run goes on to the check's verdict", async (t) => {

          t.mock.method(LOG, "info", () => { /* The check's result line is not under test here. */ });

          const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
          const provider = deferredProvider("auto-throw");

          mockProviders = { "auto-throw": provider };
          walkResults = { "auto-throw": ONE_CHANNEL };

          // The observer records each report before it throws, so the row reads every report the run made whether or not the throw was contained.
          setAutomaticLoginCheckObserver((check): void => {

            automaticChecks.push(check);

            throw new Error("The observer failed.");
          });

          requestAutomaticLoginCheck(provider.signIn, deps);

          await settle(SETTLE_TURNS);

          assert.deepEqual(automaticStatesOf("auto-throw"), [ "checking", "confirmed" ], "the throw at the check's start ended nothing, and the check answered");
          assert.deepEqual(warn.mock.calls.filter((call) => call.arguments[0] === "The %s observer failed: %s.").map((call) => call.arguments[1]),
            [ "automatic login check", "automatic login check" ], "each throw is contained at warn, naming the automatic login check observer");
        });

        test("an automatic check's logged-out and unconfirmed answers each log one debug line and no info line, and its re-attempt tells the automatic observer",
          async (t) => {

            const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
            const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

            t.mock.method(LOG, "warn", () => { /* The failure's and the recorder's lines are not under test here. */ });

            // The wall provider names the stub page's host as its login wall, so its empty walk classifies as the wall, and the other's first walk fails.
            const failing = failingOnce("auto-failed", ONE_CHANNEL);
            const wall = withWall(deferredProvider("auto-wall"), { hosts: ["www.stub-check.test"] });

            mockProviders = { "auto-failed": failing, "auto-wall": wall };

            requestAutomaticLoginCheck(failing.signIn, deps);
            requestAutomaticLoginCheck(wall.signIn, deps);

            await settle(SETTLE_TURNS);

            assert.deepEqual(automaticStatesOf("auto-failed"), [ "checking", "unconfirmed" ], "the failed walk answered unconfirmed");
            assert.deepEqual(automaticStatesOf("auto-wall"), [ "checking", "loggedOut" ], "and the wall logged out");
            assert.ok(debugLogged(debug.mock.calls, AUTOMATIC_UNCONFIRMED, "auto-failed"), "the unconfirmed answer logs its debug line");
            assert.ok(debugLogged(debug.mock.calls, AUTOMATIC_LOGGED_OUT, "auto-wall"), "and the logged-out answer its own");
            // Every answer line a check logs at info, a person's logged-out lines among them, which open alike; the read's own timing line is no answer.
            const answerFormats: readonly string[] = [ AUTOMATIC_CONFIRMED, PERSON_CONFIRMED, PERSON_UNCONFIRMED ];
            const answerLines = info.mock.calls.map(({ arguments: [format] }) => String(format))
              .filter((format) => answerFormats.includes(format) || format.startsWith("%s still needs you to"));

            assert.deepEqual(answerLines, [], "neither logs an answer line at info");
            assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "the unconfirmed answer earned the check's re-attempt");

            await fire(PRECACHE_RETRY_DELAY);

            assert.deepEqual(automaticStatesOf("auto-failed"), [ "checking", "unconfirmed", "confirmed" ], "whose verdict the automatic observer heard");
            assert.deepEqual(checks, [], "and the page's observer heard nothing of these checks");
          });

        test("an automatic request over a person's check not yet answered takes it as theirs, so the page hears its verdict and its re-attempt's", async (t) => {

          t.mock.method(LOG, "info", () => { /* The checks' result lines are not under test here. */ });
          t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

          // A pick's walk holds the run, so the person's check waits in the queue, unanswered, when the automatic request lands.
          const gate = Promise.withResolvers<DiscoveredChannel[]>();
          const provider = failingOnce("join-unanswered", ONE_CHANNEL);

          mockProviders = { "join-first": deferredProvider("join-first", async (): Promise<DiscoveredChannel[]> => gate.promise), "join-unanswered": provider };

          requestServiceReads(new Set(["join-first"]), deps);

          await settle(SETTLE_TURNS);

          checkLogin("join-unanswered");
          requestAutomaticLoginCheck(provider.signIn, deps);
          gate.resolve(ONE_CHANNEL);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("join-unanswered"), [ "checking", "unconfirmed" ], "the page heard the check start and its walk fail to confirm the login");

          await fire(PRECACHE_RETRY_DELAY);

          assert.deepEqual(statesOf("join-unanswered"), [ "checking", "unconfirmed", "confirmed" ], "and heard its re-attempt's verdict");
          assert.deepEqual(automaticStatesOf("join-unanswered"), [], "while the automatic observer heard nothing");
        });

        test("an automatic request over a person's check still owed its re-attempt's answer takes it as theirs, and once nothing is owed a request is automatic",
          async (t) => {

            const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

            t.mock.method(LOG, "warn", () => { /* The failures' lines are not under test here. */ });

            // The person's check walks first and the joined check second, each failing, so the joined check earns the re-attempt whose read confirms the login.
            let walksSeen = 0;

            const provider = deferredProvider("join-owed", async (): Promise<DiscoveredChannel[]> => {

              if(++walksSeen <= 2) {

                throw new Error("The guide failed to render.");
              }

              return ONE_CHANNEL;
            });

            mockProviders = { "join-owed": provider };

            checkLogin("join-owed");

            await settle(SETTLE_TURNS);

            assert.deepEqual(statesOf("join-owed"), [ "checking", "unconfirmed" ], "precondition: the person's check is owed its re-attempt's answer");

            requestAutomaticLoginCheck(provider.signIn, deps);

            await settle(SETTLE_TURNS);

            assert.deepEqual(statesOf("join-owed"), [ "checking", "unconfirmed", "checking", "unconfirmed" ], "the page heard the joined check start and fail");
            assert.equal(info.mock.calls.filter((call) => call.arguments[0] === PERSON_UNCONFIRMED).length, 2, "each in a person's line");

            await fire(PRECACHE_RETRY_DELAY);

            assert.deepEqual(statesOf("join-owed").slice(4), ["confirmed"], "the page heard the re-attempt's verdict");
            assert.deepEqual(automaticStatesOf("join-owed"), [], "and the automatic observer nothing");

            requestAutomaticLoginCheck(provider.signIn, deps);

            await settle(SETTLE_TURNS);

            assert.deepEqual(automaticStatesOf("join-owed"), [ "checking", "confirmed" ], "a request once the person's check owes nothing is automatic");
            assert.equal(statesOf("join-owed").length, 5, "and the page heard nothing of it");
          });

        test("an automatic request while the re-attempt pass walks another service takes as theirs a person's check that pass still owes an answer", async (t) => {

          t.mock.method(LOG, "info", () => { /* The checks' result lines are not under test here. */ });
          t.mock.method(LOG, "warn", () => { /* The failure's line is not under test here. */ });

          /* The pass owes the first service a plain re-attempt and the person's service its check's, in that order, and its fire takes its record out of the slot,
           * so while it walks the first service the person's entry stands with the pass alone. The first service is in use, so the pass walks it, and its walk
           * waits on the gate.
           */
          const gate = Promise.withResolvers<DiscoveredChannel[]>();
          const first = deferredProvider("pass-first", async (): Promise<DiscoveredChannel[]> => gate.promise);
          const owed = failingOnce("pass-owed", ONE_CHANNEL);

          mockProviders = { "pass-first": first, "pass-owed": owed };
          setServiceOrder(["pass-first"]);
          armDeferredRetry(first, "rejected", deps);
          checkLogin("pass-owed");

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("pass-owed"), [ "checking", "unconfirmed" ], "precondition: the person's check could not confirm the login");

          await fire(PRECACHE_RETRY_DELAY);

          assert.equal(attempts["pass-first"], 1, "precondition: the pass walks the first service, with the person's still ahead of it");

          requestAutomaticLoginCheck(owed.signIn, deps);
          gate.resolve(ONE_CHANNEL);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("pass-owed"), [ "checking", "unconfirmed", "checking", "confirmed" ], "the page heard the joined check start and confirm");
          assert.deepEqual(automaticStatesOf("pass-owed"), [], "and the automatic observer heard nothing");
        });

        test("a person's login end while an automatic check walks withholds the automatic answer, and the person's check answers from that walk's read",
          async (t) => {

            const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
            const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
            const gate = Promise.withResolvers<DiscoveredChannel[]>();
            const provider = deferredProvider("withhold", async (): Promise<DiscoveredChannel[]> => gate.promise);

            mockProviders = { withhold: provider };

            requestAutomaticLoginCheck(provider.signIn, deps);

            await settle(SETTLE_TURNS);

            assert.deepEqual(automaticStatesOf("withhold"), ["checking"], "precondition: the automatic check walks");

            checkLogin("withhold");
            gate.resolve(ONE_CHANNEL);

            await settle(SETTLE_TURNS);

            assert.deepEqual(automaticStatesOf("withhold"), ["checking"], "the automatic check's answer was withheld");
            assert.ok(debugLogged(debug.mock.calls, "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", "withhold"),
              "and logged as withheld");
            assert.ok(!info.mock.calls.some((call) => call.arguments[0] === AUTOMATIC_CONFIRMED), "so no automatic line is logged");
            assert.deepEqual(statesOf("withhold"), ["confirmed"], "the person's check answered confirmed from the walk's read");
          });

        test("a person's login end while an announced automatic check waits on a held page starts the person's check unannounced, so the page hears Checking " +
          "and then its verdict, on a bound of its own", async (t) => {

          t.mock.method(LOG, "info", () => { /* The check's result line is not under test here. */ });

          const provider = deferredProvider("held-auto");

          mockProviders = { "held-auto": provider };

          const holding = holdPage(provider);

          await settle(SETTLE_TURNS);

          requestAutomaticLoginCheck(provider.signIn, deps);

          await settle(SETTLE_TURNS);

          assert.deepEqual(automaticStatesOf("held-auto"), ["checking"], "precondition: the automatic check started and waits for the other page");

          clock.advance(heldPageWaitMs() / 2);
          checkLogin("held-auto");

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("held-auto"), [], "the person's check, queued unannounced, has not started");

          clock.advance(heldPageWaitMs() / 2);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("held-auto"), ["checking"], "the automatic check's lapse answered nothing, and the person's check started at its own turn");
          assert.deepEqual(automaticStatesOf("held-auto"), ["checking"], "while the automatic observer heard nothing more");

          clock.advance(heldPageWaitMs() - 1);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("held-auto"), ["checking"], "the person's check waits out a bound of its own");

          clock.advance(1);

          await settle(SETTLE_TURNS);

          assert.deepEqual(statesOf("held-auto"), [ "checking", "unconfirmed" ], "and its own lapse answers it");

          holding.release();
          await holding.session;
          await settle(SETTLE_TURNS);
        });

        test("an automatic request during a shutdown queues nothing, and one with no browser answers unconfirmed at once to the automatic observer", async (t) => {

          t.mock.method(LOG, "debug", () => { /* The answer's line is not under test here. */ });

          const provider = deferredProvider("auto-gone");

          mockProviders = { "auto-gone": provider };

          requestAutomaticLoginCheck(provider.signIn, { ...deps, isGracefulShutdown: (): boolean => true });

          await settle(SETTLE_TURNS);

          assert.deepEqual(automaticStatesOf("auto-gone"), [], "the shutdown queued and told nothing");

          browserConnected = false;
          requestAutomaticLoginCheck(provider.signIn, deps);
          browserConnected = true;

          assert.deepEqual(automaticStatesOf("auto-gone"), ["unconfirmed"], "with no browser the check answered unconfirmed at once");
          assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "and earned its re-attempt");
          assert.deepEqual(attempts, {}, "having read nothing");
          assert.deepEqual(checks, [], "and the page's observer heard nothing");
        });
      });
    });
  });
});

describe("runPrecacheCycle - deps threading through the internal precacheService call", () => {

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);

    windowSyncCalls = 0;
    mockGuideUrls = { "stub-check": "https://www.stub-check.test/guide" };
    mockProviders = { "stub-check": makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL) };
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;

    stopPrecaching();
    clearLoginState();

    // The health store's flush debounce arms on the clock this establishment supplies, so the one global timer these rows would otherwise leave to the platform
    // is virtual and nothing writes to a real data directory after the test ends. The clock is separate from the scheduler's so this arm never colors that ledger.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    stopPrecaching();
    clearLoginState();
    await disposeHealthStore();
  });

  test("threads the injected deps through to precacheService rather than falling back to defaultPrecachingDeps", async () => {

    /* Traced path: the cycle's per-service call site, `precacheService(provider, { signal }, deps)`. precacheService's own signature defaults its third parameter to
     * defaultPrecachingDeps, so a call site that drops deps silently falls back to the module's real browser accessors instead of the cycle's injected stub - in
     * production this is behavior-neutral (defaultPrecachingDeps IS the real accessors), but it would defeat the PrecachingDeps injection for exactly this test, since a
     * regression here would attempt a real Chrome launch through defaultPrecachingDeps.getCurrentBrowser rather than ever touching the stub deps below. We prove
     * the injected deps reach precacheService by instrumenting getCurrentBrowser - the first collaborator precacheService calls - on a deps copy distinct from the
     * module-level `deps` object the other describe blocks share, so a regression cannot hide behind a call the shared object's own getCurrentBrowser happens to
     * satisfy.
     *
     * The cycle itself is driven off the row's own clock, which is where the scheduler arms it: advancing to the settle delay runs the callback exactly as the
     * platform would, on a timeline no other row in this file shares. The single configured service slug means the cycle's loop runs exactly once and terminates
     * on its own; no re-scheduled timer or second pass follows.
     */
    let getCurrentBrowserCalls = 0;

    const fakeDeps: PrecachingDeps = {

      ...deps,
      getCurrentBrowser: async (): Promise<Browser> => {

        getCurrentBrowserCalls++;

        return stubBrowser;
      }
    };

    setServiceOrder(["stub-check"]);

    startPrecaching(fakeDeps);

    assert.equal(clock.pending, 2, "startPrecaching armed the cycle and the tick on the injected clock");

    clock.advance(PRECACHE_DELAY);

    // Bounded macrotask drain: setImmediate always fires after the entire microtask queue - including continuations queued while draining - has emptied, so two
    // hops give ample margin for precacheService's full await chain (getCurrentBrowser -> newPage -> discoverChannels -> recordDiscoveryOutcome -> page.close ->
    // the window sync) to settle before we assert.
    await immediate();
    await immediate();

    assert.equal(getCurrentBrowserCalls, 1, "the cycle's internal precacheService call received the injected deps rather than defaultPrecachingDeps");
    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "verified", "the walk ran to completion against the stub browser, not a real launch");
  });
});

describe("precacheService - navigation and cleanup", () => {

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);
    windowSyncCalls = 0;

    clearLoginState();

    // The health store's flush debounce arms on the clock this establishment supplies, so the one global timer these rows would otherwise leave to the platform
    // is virtual and nothing writes to a real data directory after the test ends. The clock is separate from the scheduler's so this arm never colors that ledger.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    clearLoginState();
    await disposeHealthStore();
  });

  test("navigates to the guide URL when the provider does not handle its own navigation", async () => {

    /* Traced path: the handlesOwnNavigation branch in withProviderGuidePage, reached through precacheService. A provider that does not intercept its own navigation
     * relies on that helper to drive the page to the guide URL before discovery; dropping the goto would leave discovery running against a blank page.
     */
    const gotoCalls: { options: unknown; url: string }[] = [];
    const page = {

      close: async (): Promise<void> => { /* Nothing to close on a stub. */ },
      evaluate: async (): Promise<unknown> => false,
      evaluateOnNewDocument: async (): Promise<void> => { /* The mute injection is a no-op on a stub. */ },
      goto: async (url: string, options: unknown): Promise<void> => {

        gotoCalls.push({ options, url });
      },
      isClosed: (): boolean => false,
      off: (): void => { /* No listener is recorded. */ },
      on: (): void => { /* No listener is recorded. */ },
      url: (): string => "https://www.stub-check.test/guide"
    } as unknown as Page;

    stubBrowser = { newPage: async (): Promise<Page> => page } as unknown as Browser;

    const stub = {

      discoverChannels: async (): Promise<GuideLineup> => lineupOf(ONE_CHANNEL),
      guideUrl: "https://www.stub-check.test/guide",
      handlesOwnNavigation: false,
      label: "Stub Navigate",
      slug: "stub-navigate",
      strategy: {}
    };
    const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;

    await precacheService(provider, {}, deps);

    assert.equal(gotoCalls.length, 1, "the navigating provider drives exactly one goto");

    const firstGoto = gotoCalls[0];

    assert.ok(firstGoto, "the navigating provider recorded a goto call");
    assert.equal(firstGoto.url, "https://www.stub-check.test/guide", "the goto targets the provider guide URL");
  });

  test("loads the guide through the shared load at the load event, the way the provider's tune loads it", async () => {

    // A guide whose network never goes quiet still fires its load event, so its read goes on to the walk, which waits for its own first row.
    const gotoOptions: unknown[] = [];

    stubBrowser = { newPage: async (): Promise<Page> => Object.assign(makeStubPage(), { goto: async (_url: string, options: unknown): Promise<void> => {

      gotoOptions.push(options);
    } }) } as unknown as Browser;

    await precacheService({ ...makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL), handlesOwnNavigation: false }, {}, deps);

    assert.deepEqual(gotoOptions, [{ timeout: DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS }],
      "the guide loaded once under the load's default ceiling, Puppeteer's own timer just past it");
  });

  test("holds a guide still loading past the navigation timeout and the stall window, giving up only at the load's default ceiling", async () => {

    /* The guide's main-frame navigation is under way and its load event never comes, so the page reads as loading and the stall window stands down: the load
     * holds on the session's clock until the shared load's default ceiling, then gives up.
     */
    const fake = makeFakePage({ clock, onEvaluateOnNewDocument: (call) => { call.resolve({ identifier: "mute" }); } });

    stubBrowser = { newPage: async (): Promise<Page> => fake.page } as unknown as Browser;

    let outcome: unknown = "pending";
    const read = precacheService({ ...makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL), handlesOwnNavigation: false }, {}, deps);

    void read.then((value) => { outcome = value; }, (error: unknown) => { outcome = error; });

    await settle(SETTLE_TURNS);
    fake.commitNavigation("https://www.stub-check.test/guide");
    clock.advance(DOCUMENT_LOAD_CEILING_MS - 1);
    await settle(SETTLE_TURNS);

    assert.equal(outcome, "pending", "the loading guide holds its load past the navigation timeout and the stall window");

    clock.advance(1);
    await settle(SETTLE_TURNS);

    assert.ok(isPageWaitError(outcome) && (outcome.kind === "ceiling") && (outcome.elapsedMs === DOCUMENT_LOAD_CEILING_MS),
      "and gives up at the load's default ceiling, on the session's clock");
  });

  test("skips navigation when the provider handles its own navigation", async () => {

    // Complementary arm: a provider that owns its navigation (setting up interception before navigating) must not have precacheService drive a second goto.
    let gotoCalls = 0;
    const page = {

      close: async (): Promise<void> => { /* Nothing to close on a stub. */ },
      evaluate: async (): Promise<unknown> => false,
      evaluateOnNewDocument: async (): Promise<void> => { /* The mute injection is a no-op on a stub. */ },
      goto: async (): Promise<void> => {

        gotoCalls++;
      },
      isClosed: (): boolean => false,
      url: (): string => "https://www.stub-check.test/guide"
    } as unknown as Page;

    stubBrowser = { newPage: async (): Promise<Page> => page } as unknown as Browser;

    await precacheService(makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL), {}, deps);

    assert.equal(gotoCalls, 0, "an own-navigation provider triggers no precacheService goto");
  });

  test("resolves when page.close throws after the browser disconnects during discovery", async () => {

    /* Traced path: the try/catch around page.close() in withProviderGuidePage's finally, reached through precacheService. If the browser disconnects mid-discovery
     * the page is already gone and close() rejects; swallowing it keeps a per-service teardown failure from turning a successful discovery into a rejected precache.
     */
    const page = {

      close: async (): Promise<void> => {

        throw new Error("Target closed");
      },
      evaluate: async (): Promise<unknown> => false,
      evaluateOnNewDocument: async (): Promise<void> => { /* The mute injection is a no-op on a stub. */ },
      isClosed: (): boolean => false,
      url: (): string => "https://www.stub-check.test/guide"
    } as unknown as Page;

    stubBrowser = { newPage: async (): Promise<Page> => page } as unknown as Browser;

    await assert.doesNotReject(() => precacheService(makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL), {}, deps),
      "a close() failure never rejects the precache");
  });
});

/* The lineup write is the durable half of a completed walk, and it reaches the store through the same PrecachingDeps port the browser accessors do. Driving a real
 * walk through precacheService is what makes these rows the port's assertion rather than a direct call to the recorder: what is observed is that the walk's own
 * collaborators - not the module's production wiring - are what the write travelled through.
 */
describe("precacheService - the lineup write through the injection port", () => {

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);
    persistedLineups.length = 0;
    windowSyncCalls = 0;

    clearLoginState();

    // The health store's flush debounce arms on the clock this establishment supplies, so the one global timer these rows would otherwise leave to the platform
    // is virtual and nothing writes to a real data directory after the test ends. The clock is separate from the scheduler's so this arm never colors that ledger.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    clearLoginState();
    await disposeHealthStore();
  });

  test("a completed walk hands the provider's durable lineup to the injected write", async () => {

    // The provider states its own durable shape, so what the store receives is the provider's answer rather than a projection the recorder invented for it.
    const durable = [{ channelSelector: "Stub", name: "Stub", watchUrl: "https://www.stub-check.test/watch/stub" }];
    const provider = makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL);

    (provider as { exportDurableLineup?: () => PersistedLineupChannel[] }).exportDurableLineup = (): PersistedLineupChannel[] => durable;

    await precacheService(provider, {}, deps);

    assert.deepEqual(persistedLineups, [{ channels: durable, slug: "stub-check" }], "the walk's durable lineup reached the injected write");
  });

  test("a write that rejects leaves the walk's result and its outcome recording untouched", async (t) => {

    /* The containment the feature depends on: the lineup write is fire-and-forget behind a function that absorbs its own failures, and the call site guards the
     * port on top of that, so no implementation a caller injects can turn a successful discovery into a failed one. Without the guard this row would surface as
     * an unhandled rejection rather than a clean pass.
     */
    const rejectingDeps: PrecachingDeps = { ...deps, persistProviderLineup: async (): Promise<void> => Promise.reject(new Error("disk full")) };
    const captured: unknown[] = [];
    const onRejection = (reason: unknown): void => {

      captured.push(reason);
    };

    process.on("unhandledRejection", onRejection);
    t.after(() => process.off("unhandledRejection", onRejection));

    markSignInNeedsLogin({ id: "stub-check", kind: "signIn" });

    const { channels } = await precacheService(makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL), {}, rejectingDeps);

    // Let any rejection the call site failed to guard reach the process handler before the assertions read it.
    await immediate();
    await immediate();

    assert.deepEqual(channels, ONE_CHANNEL, "the walk returns its channels regardless of the write's fate");
    assert.equal(getSignInState({ id: "stub-check", kind: "signIn" })?.status, "verified", "the outcome recording completed and marked the sign-in verified");
    assert.deepEqual(captured, [], "the fire-and-forget write never escapes as an unhandled rejection");
  });
});

describe("withProviderGuidePage", () => {

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);
    discoveryPageCreations = [];
    newPageOptions = [];
    overlayHandlingCalls = [];
    pageEvents = [];
    registrations = [];
    windowSyncCalls = 0;

    stubBrowser = {

      newPage: async (options?: unknown): Promise<Page> => {

        newPageOptions.push(options);

        return makeStubPage();
      }
    } as unknown as Browser;

    clearLoginState();

    // The health store's flush debounce arms on the clock this establishment supplies, so the one global timer these rows would otherwise leave to the platform
    // is virtual and nothing writes to a real data directory after the test ends. The clock is separate from the scheduler's so this arm never colors that ledger.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    clearLoginState();
    await disposeHealthStore();
  });

  /* Builds a stub ProviderModule for the guarded guide-page session. handlesOwnNavigation controls whether the helper drives page.goto or the provider is presumed
   * to navigate inside discoverChannels. The double-cast documents that the session touches this subset, not the full provider surface.
   */
  function guideProvider(handlesOwnNavigation: boolean, discoverChannels: (page: Page) => Promise<DiscoveredChannel[]>): ProviderModule {

    const stub = {

      discoverChannels: async (page: Page): Promise<GuideLineup> => lineupOf(await discoverChannels(page)),
      guideUrl: "https://www.stub-guide.test/guide",
      handlesOwnNavigation,
      label: "Stub Guide",
      slug: "stub-guide",
      strategy: {}
    };

    return { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;
  }

  test("installs the mute override and launches the discovery poll before navigation, then hands afterWalk a poll-quiet page", async () => {

    /* Traced path: the helper's happy sequence for a caller-navigated provider. The event log asserts the mute-before-navigation and poll-before-navigation ordering, the
     * recorded poll asserts the discovery phase, and the abort snapshot taken inside afterWalk asserts that the poll is already stopped before any classification runs -
     * a resolved-without-throwing check would prove none of these.
     */
    let signalAbortedInAfterWalk: boolean | null = null;

    const provider = guideProvider(false, async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL);

    const channels = await withProviderGuidePage(provider, {

      afterWalk: async (): Promise<void> => {

        const firstPoll = overlayHandlingCalls[0];

        signalAbortedInAfterWalk = firstPoll ? (firstPoll.signal?.aborted ?? null) : null;
      }
    }, deps);

    assert.deepEqual(channels, ONE_CHANNEL, "the walk's channels are returned");
    assert.equal(overlayHandlingCalls.length, 1, "exactly one overlay poll was launched");

    const firstPoll = overlayHandlingCalls[0];

    assert.ok(firstPoll, "the overlay poll was recorded");
    assert.equal(firstPoll.phase, "discovery", "the guide walk runs under the discovery phase");
    assert.equal(firstPoll.clock, clock, "the poll runs on the scheduler's own clock rather than on a hard-coded system clock");
    assert.ok(pageEvents.indexOf("mute") < pageEvents.indexOf("goto"), "the mute override installs before navigation");
    assert.ok(pageEvents.indexOf("poll:discovery") < pageEvents.indexOf("goto"), "the discovery poll launches before navigation");
    assert.equal(signalAbortedInAfterWalk, true, "the overlay poll is aborted before afterWalk classifies the page");
  });

  test("takes its page from the discovery-page creator, on the declared layout surface, before it navigates", async () => {

    /* Where the guide page comes from is the assertion here. The session asks the browser layer's creator for it exactly once, handing over the browser it acquired,
     * and passes no creation options of its own - the tab, the window it opens in, and its presentation are the creator's to decide, and they are asserted where
     * the creator lives, in sharedWindow.test.ts. A session that went back to creating the page itself would leave options here rather than the bare undefined its
     * delegation records.
     *
     * The page-operation order carries the second half of the contract. Every guide strategy was written against the preset's dimensions, and a page carries no
     * emulation of its own, so the declaration has to land before the first navigation or the guide lays out once at the window's size and has to be re-laid-out.
     * The prefix is compared exactly rather than by index arithmetic, so a declaration that never happened fails here instead of comparing an index of -1.
     */
    const provider = guideProvider(false, async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL);

    await withProviderGuidePage(provider, {}, deps);

    assert.deepEqual(discoveryPageCreations, [stubBrowser], "the creator was asked exactly once, for the browser the session acquired");
    assert.deepEqual(newPageOptions, [undefined], "the session passes no creation options of its own");
    assert.deepEqual(pageEvents.slice(0, pageEvents.indexOf("goto") + 1), [ "mute", "layout", "poll:discovery", "goto" ],
      "the mute override, the layout declaration, and the overlay poll all precede the first navigation, in that order");
  });

  test("settles the window after the discovery page opens and before the walk takes the page on, then again at cleanup", async () => {

    /* The walk applies the window-visibility policy before its work, as every lifecycle transition does, so a window restored since the last pass is on screen for
     * none of the work. The pass follows the creation - a pass begun before the open resolved could settle a window the open then replaces - and comes before
     * anything the walk does to the page. The row reads every step into one record, so the order is observed rather than inferred from counts, and the cleanup
     * pass closes that record.
     */
    const steps: string[] = [];
    const orderedDeps: PrecachingDeps = {

      ...deps,
      createDiscoveryPage: async (browser: Browser): Promise<Page> => {

        steps.push("create");

        return browser.newPage();
      },
      registerManagedPage: (): void => {

        steps.push("register");
      },
      syncWindowVisibility: async (): Promise<void> => {

        steps.push("sync");
      }
    };

    await withProviderGuidePage(guideProvider(false, async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL), {}, orderedDeps);

    assert.deepEqual(steps, [ "create", "sync", "register", "sync" ],
      "the page is created, the window synced, the page registered, and the window synced once more at cleanup");
  });

  test("launches the discovery poll for a handlesOwnNavigation provider without a caller-driven navigation", async () => {

    // A handlesOwnNavigation provider navigates inside discoverChannels, so the helper drives no goto - but the discovery poll still launches (before that internal
    // navigation) and survives it by the tick-error taxonomy.
    const provider = guideProvider(true, async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL);

    await withProviderGuidePage(provider, {}, deps);

    const firstPoll = overlayHandlingCalls[0];

    assert.ok(firstPoll, "the overlay poll was recorded");
    assert.equal(firstPoll.phase, "discovery", "the walk still runs under the discovery phase");
    assert.ok(pageEvents.includes("poll:discovery"), "the discovery poll launches");
    assert.ok(!pageEvents.includes("goto"), "the helper drives no navigation for a handlesOwnNavigation provider");
  });

  test("throws without opening a page or navigating when the caller has already aborted", async () => {

    // Traced path: the early-abort guard right after the browser acquisition. An already-aborted signal never fires the abort event, so the guard must throw
    // before the page is created - and no page, mute, poll, or navigation happens.
    const controller = new AbortController();

    controller.abort();

    const provider = guideProvider(false, async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL);

    await assert.rejects(withProviderGuidePage(provider, { signal: controller.signal }, deps), "an early abort rejects so the caller can map it to an abort");

    assert.deepEqual(discoveryPageCreations, [], "no page is opened");
    assert.ok(!pageEvents.includes("goto"), "no navigation happens after an early abort");
    assert.ok(!pageEvents.includes("mute"), "no mute injection happens after an early abort");
    assert.equal(overlayHandlingCalls.length, 0, "no overlay poll is launched after an early abort");
  });

  test("closes the page the instant the caller aborts mid-walk", async () => {

    /* Traced path: the close-on-abort listener the helper owns. The walk pends until a gate resolves; aborting while it pends must close the page immediately, before
     * the walk completes. The pre-abort "not yet closed" check and the post-abort "closed" check tie the close to the abort itself rather than the finally.
     */
    const controller = new AbortController();
    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const provider = guideProvider(true, async (): Promise<DiscoveredChannel[]> => gate.promise);

    const pending = withProviderGuidePage(provider, { signal: controller.signal }, deps);

    // Let the helper advance to the pending walk.
    await immediate();
    await immediate();

    assert.ok(!pageEvents.includes("close"), "the page is still open mid-walk");

    controller.abort();

    // Let the close-on-abort listener's page.close() run.
    await immediate();

    assert.ok(pageEvents.includes("close"), "the abort closed the page mid-walk");

    // Release the walk so the helper unwinds cleanly.
    gate.resolve(ONE_CHANNEL);

    await pending.catch(() => { /* The unwind path is not under test here. */ });
  });

  test("closes the page when the walk fails", async () => {

    // Traced path: the finally cleanup on a rejected walk. A discoverChannels failure must still close the page and propagate the error.
    const provider = guideProvider(true, async (): Promise<DiscoveredChannel[]> => {

      throw new Error("walk failed");
    });

    await assert.rejects(withProviderGuidePage(provider, {}, deps), /walk failed/);

    assert.ok(pageEvents.includes("close"), "the failed walk still closes the page");
  });

  test("registers the guide page as held in flight for the walk's duration", async () => {

    /* The stale-page sweep closes a managed page nothing owns once its grace period elapses, and a discovery page is owned by the walk rather than by any stream
     * the registry records - so without the mark the sweep would be the walk's ceiling instead of a safety net, and a walk longer than the grace period would
     * lose its own page. The finally's unregister drops the mark, so nothing outlives the walk.
     */
    const provider = guideProvider(false, async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL);

    await withProviderGuidePage(provider, {}, deps);

    assert.deepEqual(registrations, [{ inFlight: true }], "the page is registered exactly once, marked as held in flight");
  });

  test("stops a walk that outlives its budget, closing its page before the rejection surfaces", async () => {

    /* The deadline has to cancel the walk, not merely stop waiting on it: a walk left running would keep driving a page the session has moved on from. Closing
     * the page is the cancellation, so the row reads the close the instant the deadline fires - synchronously inside the advance, before the rejection has had a
     * microtask to propagate - and only then reads the typed rejection. The clock's ledger is also what proves the budget is the one the module declares rather
     * than some other timer.
     */
    const hang = Promise.withResolvers<DiscoveredChannel[]>();
    const provider = guideProvider(true, async (): Promise<DiscoveredChannel[]> => hang.promise);
    const pending = withProviderGuidePage(provider, {}, deps);

    await settle(SETTLE_TURNS);

    assert.equal(clock.pending, 1, "the walk armed exactly one deadline on the injected clock");
    assert.deepEqual(clock.requested, [WALK_BUDGET], "at the budget the module declares");
    assert.ok(!pageEvents.includes("close"), "the page stays open while the walk is inside its budget");

    clock.advance(WALK_BUDGET);

    assert.equal(pageEvents.filter((event) => event === "close").length, 1, "the lapse itself closed the page, before the rejection could unwind the session");

    await assert.rejects(pending, DiscoveryWalkTimeoutError, "the lapse surfaces as its own type rather than as a generic failure");

    hang.resolve([]);
  });

  /* Opens a watched walk: a provider declaring a login marker selector, whose walk answers when the row releases it, on a page whose every read answers that no
   * marker shows and is counted.
   */
  function startWatchedWalk(): { pending: Promise<DiscoveredChannel[]>; reads: () => number; release: (channels: DiscoveredChannel[]) => void } {

    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    let reads = 0;

    stubBrowser = {

      newPage: async (): Promise<Page> => makeStubPage(async (): Promise<unknown> => {

        reads++;

        return false;
      })
    } as unknown as Browser;

    const provider = withWall(guideProvider(true, async (): Promise<DiscoveredChannel[]> => gate.promise), { selectors: [".stub-login"] });

    return { pending: withProviderGuidePage(provider, {}, deps), reads: (): number => reads, release: (channels): void => gate.resolve(channels) };
  }

  test("answers a watched walk's channels when no login marker shows", async () => {

    const walk = startWatchedWalk();

    await settle(SETTLE_TURNS);
    clock.advance(LOGIN_WATCH_HOLD);
    await settle(SETTLE_TURNS);

    assert.ok(walk.reads() > 0, "the watch read the page while the walk ran");

    walk.release(ONE_CHANNEL);

    assert.deepEqual(await walk.pending, ONE_CHANNEL, "the walk's channels are the session's answer");
    assert.equal(pageEvents.filter((event) => event === "close").length, 1, "the page closed once, at the session's own cleanup");
  });

  test("ends the login watch when the walk settles", async () => {

    // The watch's own stop comes in the walk's finally, so a walk that answers leaves no read of the watch's behind and nothing on the clock.
    const walk = startWatchedWalk();

    await settle(SETTLE_TURNS);

    walk.release(ONE_CHANNEL);
    await walk.pending;

    const readsAtSettle = walk.reads();

    assert.equal(clock.pending, 0, "neither the walk's deadline nor the watch's cadence outlived the walk");

    clock.advance(4 * LOGIN_WATCH_HOLD);
    await settle(SETTLE_TURNS);

    assert.equal(walk.reads(), readsAtSettle, "no read of the page followed the walk's settlement");
  });
});

/* An empty discovery walk is the failure this retry exists to answer: a rail or grid whose lazy content never populated inside the walk's budget leaves the provider
 * untunable for the life of the process. The session gives it one more attempt, but only when the page it left behind offers no explanation - a confirmed sign-in
 * wall or a standing consent banner explains the emptiness completely, and reloading past that evidence would replace a recordable diagnosis with a fresh,
 * undismissed banner.
 *
 * Every row here observes behavior rather than call counts where it can: what the page was asked to do, how many walks ran, and what the outcome hook was handed.
 */
describe("withProviderGuidePage - the incomplete-walk retry", () => {

  // What each successive walk answers, its channels alone for a walk reading as lineupOf reads them, and the page operations the stub recorded. Reset per test.
  let walkResults: (DiscoveredChannel[] | GuideLineup)[] = [];
  let walks = 0;
  let retryEvents: string[] = [];

  // What the outcome hook was handed, one entry per call. A retry that recorded twice, or recorded the wrong walk's result, shows up here.
  let recorded: { channels: DiscoveredChannel[]; classification?: BlockedPageClassification }[] = [];

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);
    overlayHandlingCalls = [];
    retryEvents = [];
    recorded = [];
    walkResults = [];
    walks = 0;

    clearLoginState();

    // The health store's flush debounce arms on the clock this establishment supplies, so the one global timer these rows would otherwise leave to the platform
    // is virtual and nothing writes to a real data directory after the test ends. The clock is separate from the scheduler's so this arm never colors that ledger.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    clearLoginState();
    await disposeHealthStore();
  });

  /* Builds the stub page the retry rows run against. Its evaluate routes on the argument shape, mirroring the lineup/outcome.test.ts convention: a string array is the
   * CMP-detect probe, an object carrying maxDepth is the sign-in container collector, and anything else is the embed-gate probe, which reports a located gate by
   * returning a record rather than null. A string array holding the row's declared login marker is the declared-marker read instead, which answers the marker
   * shown. consentPresent flips the CMP probe so a page can be made to classify as a consent overlay; reloadFails makes the reload throw the way a navigation
   * timeout would. Every operation is recorded, every read included, which is how the rows below tell "reloaded once" apart from "never reloaded". The page
   * reads as open after its close is called, as Puppeteer's does until the close's round trip completes, and the shared load's listeners are answered and left
   * unrecorded.
   */
  function makeRetryPage(options: { consentPresent?: boolean; marker?: string; reloadFails?: boolean } = {}): Page {

    return {

      $: async (): Promise<unknown> => null,
      close: async (): Promise<void> => { retryEvents.push("close"); },
      evaluate: async (_fn: unknown, arg?: unknown): Promise<unknown> => {

        retryEvents.push("evaluate");

        if(Array.isArray(arg)) {

          return ((options.marker !== undefined) && arg.includes(options.marker)) || (options.consentPresent ?? false);
        }

        return ((typeof arg === "object") && (arg !== null) && ("maxDepth" in arg)) ? [] : null;
      },
      evaluateOnNewDocument: async (): Promise<void> => { retryEvents.push("mute"); },
      goto: async (): Promise<void> => { retryEvents.push("goto"); },
      isClosed: (): boolean => false,
      off: (): void => { /* No listener is recorded. */ },
      on: (): void => { /* No listener is recorded. */ },
      reload: async (): Promise<void> => {

        retryEvents.push("reload");

        if(options.reloadFails) {

          throw new Error("Navigation timeout of 10000 ms exceeded");
        }
      },
      url: (): string => "https://www.stub-guide.test/guide"
    } as unknown as Page;
  }

  /* Builds a provider whose successive walks hand back walkResults in order, counting each one. wallIndicators, when set, makes the classifier report an
   * authentication wall off the stub page's own hostname without any DOM to probe; marker declares a login marker selector instead, which the walk's login
   * watch reads.
   */
  function retryProvider(options: { handlesOwnNavigation?: boolean; marker?: string; wallIndicators?: boolean } = {}): ProviderModule {

    const stub = {

      discoverChannels: async (): Promise<GuideLineup> => {

        const result = walkResults[walks] ?? [];

        walks++;

        return Array.isArray(result) ? lineupOf(result) : result;
      },
      guideUrl: "https://www.stub-guide.test/guide",
      handlesOwnNavigation: options.handlesOwnNavigation ?? false,
      label: "Stub Guide",
      slug: "stub-guide",
      strategy: {}
    };

    return { ...stub, signIn: makeSignIn(stub, {

      ...(options.wallIndicators === true ? { wall: { hosts: ["stub-guide.test"] } } : {}),
      ...(options.marker !== undefined ? { wall: { selectors: [options.marker] } } : {})
    }) } as unknown as ProviderModule;
  }

  // The outcome hook every row installs: records what it was handed so the assertions can read the whole call history rather than one flag.
  const afterWalk = async (_page: Page, { channels, classification }: GuideWalk): Promise<void> => {

    recorded.push({ channels, classification });

    await Promise.resolve();
  };

  test("reloads and walks again when the first walk came back empty and the page explains nothing", async () => {

    /* The incident's shape and the cure: the guide rendered, nothing blocked it, and the lineup simply was not there yet. One reload and one more walk, and the
     * outcome that gets recorded is the second walk's - recorded once, with no classification threaded, so the recorder reads the page the retry actually saw.
     */
    walkResults = [ [], ONE_CHANNEL ];
    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

    const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

    assert.equal(walks, 2, "the empty walk was retried exactly once");
    assert.equal(retryEvents.filter((event) => event === "reload").length, 1, "the page was reloaded exactly once before the second walk");
    assert.deepEqual(channels, ONE_CHANNEL, "the retry's result is what the session returns");
    assert.deepEqual(recorded, [{ channels: ONE_CHANNEL, classification: undefined }], "the outcome was recorded once, with the retry's result and no threaded " +
      "classification");
  });

  test("reloads through the shared reload at the load event on the walk's clock, the readiness the guide's first load takes", async () => {

    // A load ending at an earlier readiness listens for the page's DOMContentLoaded, so a reload that never does ends at the load event, and its ceiling
    // arms on the clock the walk runs on.
    const listenedEvents: string[] = [];
    const reloadOptions: unknown[] = [];

    walkResults = [ [], ONE_CHANNEL ];
    stubBrowser = { newPage: async (): Promise<Page> => Object.assign(makeRetryPage(), {

      on: (event: string): void => { listenedEvents.push(event); },
      reload: async (options: unknown): Promise<void> => { reloadOptions.push(options); }
    }) } as unknown as Browser;

    await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

    assert.deepEqual(reloadOptions, [{ timeout: documentReloadCeilingMs() + NAVIGATION_RELEASE_MARGIN_MS, waitUntil: "load" }],
      "the page reloaded once, Puppeteer's own timer just past the reload's ceiling");
    assert.ok(!listenedEvents.includes("domcontentloaded"), "at the load event, listening for no earlier readiness");
    assert.ok(clock.requested.includes(documentReloadCeilingMs()), "with its ceiling armed on the walk's clock");
    assert.equal(walks, 2, "and the second walk ran on the reloaded page");
  });

  test("a reload that gives up ends the retry with its debug line and records the first walk's outcome", async (t) => {

    /* The shared reload throws its give-up for its caller to answer, and the retry answers it as it answers any failed reload: one debug line and the first
     * walk's outcome, never a second walk on a page that did not reload. The page never reloads and shows no progress, so the reload gives up at its ceiling on
     * the session's clock.
     */
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

    walkResults = [ [], ONE_CHANNEL ];
    stubBrowser = { newPage: async (): Promise<Page> => Object.assign(makeRetryPage(), { reload: async (): Promise<never> => {

      retryEvents.push("reload");

      return new Promise<never>(() => { /* Never reloads. */ });
    } }) } as unknown as Browser;

    const session = withProviderGuidePage(retryProvider(), { afterWalk }, deps);

    await settle(SETTLE_TURNS);
    clock.advance(documentReloadCeilingMs());

    const channels = await session;
    const failed = debug.mock.calls.find((call) => call.arguments[1] === "The reload before retrying %s failed: %s. Recording the first walk's outcome instead.");

    assert.deepEqual(channels, [], "the session answers the first walk's empty result");
    assert.equal(walks, 1, "and never walks the page that did not reload");
    assert.equal(retryEvents.filter((event) => event === "reload").length, 1, "the reload was issued once");
    assert.match(String(failed?.arguments[3]), /^The wait for the page to reload reached its \d+ second limit/, "the debug line carries the reload's give-up");
    assert.equal(recorded.length, 1, "the outcome was recorded once");
    assert.equal(recorded[0]?.classification?.kind, "unknown", "with the first walk's classification");
  });

  test("runs a fresh overlay poll for the second walk", async () => {

    // The first walk's poll is aborted before the classification, and an aborted signal makes the poll a silent no-op on entry - so reusing it would leave the
    // retry walking an unprotected page, which is exactly the page a cookie banner reappears on after a reload.
    walkResults = [ [], ONE_CHANNEL ];
    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

    await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

    assert.equal(overlayHandlingCalls.length, 2, "one poll per walk");
    assert.deepEqual(overlayHandlingCalls.map((call) => call.phase), [ "discovery", "discovery" ], "both polls run under the discovery phase");
    assert.deepEqual(overlayHandlingCalls.map((call) => call.clock), [ clock, clock ], "both polls run on the scheduler's own clock");
    assert.equal(overlayHandlingCalls[1]?.signal?.aborted, true, "the retry's poll is aborted once its walk completes");
  });

  test("records the reloaded page's outcome when both walks come back empty", async () => {

    /* Both-walks-empty is the path where the threaded classification must stay absent: the page the recorder is handed is the reloaded one, so a classification
     * computed before the reload would describe a page that no longer exists.
     */
    walkResults = [ [], [] ];
    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

    const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

    assert.equal(walks, 2, "the retry ran");
    assert.deepEqual(channels, [], "an empty retry returns empty");
    assert.deepEqual(recorded, [{ channels: [], classification: undefined }],
      "the outcome was recorded once, with no classification threaded, so the recorder classifies the reloaded page itself");
  });

  test("records the first walk's authentication-wall classification without reloading", async () => {

    // A sign-in wall explains the empty result completely and no reload can clear it. The evidence is on the page as it stands, so the classification travels to
    // the recorder rather than being re-derived after a navigation that would have thrown it away.
    walkResults = [[]];
    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

    await withProviderGuidePage(retryProvider({ wallIndicators: true }), { afterWalk }, deps);

    assert.equal(walks, 1, "a blocked page is not retried");
    assert.ok(!retryEvents.includes("reload"), "the page was never reloaded");
    assert.equal(recorded.length, 1, "the outcome was recorded once");
    assert.equal(recorded[0]?.classification?.kind, "authWall", "the first walk's classification is what the recorder receives");
  });

  test("records the first walk's consent-overlay classification without reloading", async () => {

    // The other blocked arm. A banner the discovery poll could not clear is the standing obstacle, and reloading would put a fresh, undismissed one in front of
    // the recorder - the diagnosis would survive but the walk that produced it would be wasted.
    walkResults = [[]];
    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage({ consentPresent: true }) } as unknown as Browser;

    await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

    assert.equal(walks, 1, "a blocked page is not retried");
    assert.ok(!retryEvents.includes("reload"), "the page was never reloaded");
    assert.equal(recorded[0]?.classification?.kind, "consentOverlay", "the first walk's classification is what the recorder receives");
  });

  test("falls back to the first walk's outcome when the reload throws", async () => {

    // Known evidence is never lost to a throwing reload, and a page in an unknown state is never walked again. The failure is absorbed rather than propagated -
    // the caller asked for a discovery, and it has one.
    walkResults = [[]];
    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage({ reloadFails: true }) } as unknown as Browser;

    const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

    assert.deepEqual(channels, [], "the session still returns the first walk's result");
    assert.equal(retryEvents.filter((event) => event === "reload").length, 1, "the reload was attempted once");
    assert.equal(walks, 1, "no second walk ran against a page whose reload failed");
    assert.equal(recorded[0]?.classification?.kind, "unknown", "the first walk's already-computed classification is what gets recorded");
  });

  test("skips the reload for a provider that navigates inside its own walk", async () => {

    // Its retry re-navigates for itself, so a reload here would be a second navigation buying nothing - and on a heavy SPA that is seconds of the startup window.
    walkResults = [ [], ONE_CHANNEL ];
    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

    const channels = await withProviderGuidePage(retryProvider({ handlesOwnNavigation: true }), { afterWalk }, deps);

    assert.equal(walks, 2, "the retry still ran");
    assert.ok(!retryEvents.includes("reload"), "the session drove no reload of its own");
    assert.deepEqual(channels, ONE_CHANNEL, "the retry produced the lineup");
  });

  test("runs no second walk when the caller aborted during the first", async () => {

    // A refresh request that cancelled this walk wants it gone, not retried. The behavior asserted is the walk count itself rather than a spy on the gate.
    const controller = new AbortController();

    walkResults = [ [], ONE_CHANNEL ];
    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

    const provider = {

      ...retryProvider(),
      discoverChannels: async (): Promise<GuideLineup> => {

        walks++;
        controller.abort();

        return lineupOf([]);
      }
    } as unknown as ProviderModule;

    const channels = await withProviderGuidePage(provider, { afterWalk, signal: controller.signal }, deps);

    assert.equal(walks, 1, "the aborted session ran exactly one walk");
    assert.ok(!retryEvents.includes("reload"), "an aborted session never reloads");
    assert.deepEqual(channels, [], "the aborted walk's empty result is what comes back");
  });

  test("runs no second walk once a graceful shutdown has begun", async () => {

    // The retry opens new work against the browser, and the shutdown path closes it. Retrying here would drive the page after teardown started, which is the same
    // relaunch hazard the precache cycle's own per-service check exists to prevent.
    walkResults = [ [], ONE_CHANNEL ];
    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

    const shutdownDeps: PrecachingDeps = { ...deps, isGracefulShutdown: (): boolean => true };

    const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, shutdownDeps);

    assert.equal(walks, 1, "no retry is attempted during teardown");
    assert.ok(!retryEvents.includes("reload"), "no reload is driven during teardown");
    assert.deepEqual(channels, [], "the first walk's result stands");
  });

  test("gives the retry a budget of its own rather than the remainder of the first walk's", async () => {

    /* Each walk arms its own deadline, which is what keeps the retry bounded exactly like the first attempt: a retry sharing one budget with the walk before it
     * would inherit whatever that walk had already spent, and on a slow guide it would be cut off before it began. The row reads the deadlines the session armed
     * off the clock's ledger by value - one per walk, each at the full budget, among the read bounds the empty walk's classification armed on the same clock -
     * and then fires the retry's own, which is the deadline that has to be the live one: the first walk's was disposed when that walk settled, and the
     * classification's bounds as its reads settled, so the next deadline the clock holds is the retry's.
     */
    const hang = Promise.withResolvers<DiscoveredChannel[]>();

    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

    // The first walk answers immediately and empty, which is what earns the retry; the second hangs, so the retry's own deadline is the one that decides.
    const provider = {

      ...retryProvider(),
      discoverChannels: async (): Promise<GuideLineup> => {

        walks++;

        return lineupOf((walks === 1) ? [] : await hang.promise);
      }
    } as unknown as ProviderModule;

    const pending = withProviderGuidePage(provider, { afterWalk }, deps);

    await settle(SETTLE_TURNS);

    assert.equal(walks, 2, "the empty first walk earned its retry");
    assert.deepEqual(scheduleOf(clock), [ WALK_BUDGET, WALK_BUDGET ], "each walk armed a deadline of its own, both at the full budget");
    assert.equal(clock.pending, 1, "only the retry's deadline is still live - the first walk's was disposed when that walk settled");

    assert.ok(clock.advanceToNext(), "the clock stepped to the retry's deadline");
    assert.ok(retryEvents.includes("close"), "the retry's lapse closes the page");

    await assert.rejects(pending, DiscoveryWalkTimeoutError, "and the retry's lapse is what the session rejects with");

    hang.resolve([]);
  });

  /* The retry a walk short of the whole lineup earns, a read with channels in hand. Each walk's channels carry the walk's own letter, so a row reads which walk stood
   * by what the session answers and what the hook was handed, rather than by a count two walks can share.
   */
  describe("a read short of the whole lineup", () => {

    /**
     * Builds the channels one walk read.
     * @param letter - The walk's letter, which names its channels.
     * @param count - How many channels the walk read.
     * @returns The channels.
     */
    function channelsOf(letter: string, count: number): DiscoveredChannel[] {

      return Array.from({ length: count }, (_unused, index) => ({ channelSelector: letter + String(index), name: letter + " " + String(index) }));
    }

    /**
     * Builds a walk's answer short of the whole lineup.
     * @param letter - The walk's letter, which names its channels.
     * @param count - How many channels the walk read.
     * @returns The walk's answer.
     */
    function shortOf(letter: string, count: number): GuideLineup {

      return { channels: channelsOf(letter, count), complete: false };
    }

    test("reloads and walks again, and a second walk of the whole lineup stands, recorded once", async () => {

      walkResults = [ shortOf("a", 3), channelsOf("b", 5) ];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

      assert.equal(walks, 2, "the read was walked once more");
      assert.equal(retryEvents.filter((event) => event === "reload").length, 1, "on a page reloaded once");
      assert.deepEqual(channels, channelsOf("b", 5), "the second walk's read is what the session answers");
      assert.deepEqual(recorded, [{ channels: channelsOf("b", 5), classification: undefined }], "and what the hook was handed, once");
    });

    test("a second walk still short stands when it read at least as many channels, and no third walk runs", async () => {

      walkResults = [ shortOf("a", 3), shortOf("b", 3), channelsOf("c", 5) ];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

      assert.equal(walks, 2, "the read gets one more walk and no other");
      assert.deepEqual(channels, channelsOf("b", 3), "the second walk's equal read stands");
      assert.deepEqual(recorded, [{ channels: channelsOf("b", 3), classification: undefined }], "recorded once");
    });

    for(const [ name, second ] of [ [ "smaller", shortOf("b", 2) ], [ "empty", [] ] ] as const) {

      test("a second walk that comes back " + name + " leaves the first read standing, recorded once", async () => {

        walkResults = [ shortOf("a", 3), second as DiscoveredChannel[] | GuideLineup ];
        stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

        const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

        assert.equal(walks, 2, "the retry ran");
        assert.deepEqual(channels, channelsOf("a", 3), "the session answers the first read");
        assert.deepEqual(recorded, [{ channels: channelsOf("a", 3), classification: undefined }], "and the hook was handed it, once");
      });
    }

    test("a smaller second walk of the whole lineup stands over the first read", async () => {

      walkResults = [ shortOf("a", 5), { channels: channelsOf("b", 3), complete: true } ];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      assert.deepEqual(await withProviderGuidePage(retryProvider(), { afterWalk }, deps), channelsOf("b", 3), "the whole lineup answers, smaller or not");
    });

    /**
     * Builds a provider whose first walk answers the read given and whose second rejects, after what the row has happen as it fails.
     * @param first - The first walk's answer.
     * @param stop - What happens as the second walk fails: a stop firing, or nothing.
     * @returns The provider.
     */
    function secondWalkRejects(first: GuideLineup, stop: () => void = (): void => { /* The walk fails on its own. */ }): ProviderModule {

      return {

        ...retryProvider(),
        discoverChannels: async (): Promise<GuideLineup> => {

          if(walks++ === 0) {

            return first;
          }

          stop();

          throw new Error("The second walk failed.");
        }
      };
    }

    test("a second walk that rejects leaves the first read standing, recorded once", async () => {

      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      const channels = await withProviderGuidePage(secondWalkRejects(shortOf("a", 3)), { afterWalk }, deps);

      assert.equal(walks, 2, "the second walk ran");
      assert.deepEqual(channels, channelsOf("a", 3), "the first read answers");
      assert.deepEqual(recorded, [{ channels: channelsOf("a", 3), classification: undefined }], "and is what the hook recorded");
    });

    test("a second walk that hangs to its deadline leaves the first read standing, recorded once on the page the lapse closed", async () => {

      const hang = Promise.withResolvers<GuideLineup>();

      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      const provider = { ...retryProvider(), discoverChannels: async (): Promise<GuideLineup> => ((walks++ === 0) ? shortOf("a", 3) : hang.promise) };
      const pending = withProviderGuidePage(provider, { afterWalk }, deps);

      await settle(SETTLE_TURNS);

      assert.equal(walks, 2, "the short first read earned its second walk");
      assert.equal(clock.pending, 1, "whose deadline is the one timer still live");
      assert.ok(clock.advanceToNext(), "the clock stepped to that deadline");
      assert.ok(retryEvents.includes("close"), "and its lapse closes the page");
      assert.deepEqual(await pending, channelsOf("a", 3), "the first read answers");
      assert.deepEqual(recorded, [{ channels: channelsOf("a", 3), classification: undefined }], "and is what the hook recorded");

      hang.resolve(shortOf("b", 5));
    });

    test("a second walk a stop ended fails the read whatever the first found", async () => {

      const controller = new AbortController();

      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      await assert.rejects(withProviderGuidePage(secondWalkRejects(shortOf("a", 3), () => { controller.abort(); }), { afterWalk, signal: controller.signal }, deps),
        /The second walk failed\./, "the walk's own rejection propagates");
      assert.deepEqual(recorded, [], "and the hook heard nothing");
    });

    test("a second walk a shutdown ended fails the read whatever the first found", async () => {

      let shuttingDown = false;

      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      await assert.rejects(withProviderGuidePage(secondWalkRejects(shortOf("a", 3), () => { shuttingDown = true; }), { afterWalk },
        { ...deps, isGracefulShutdown: (): boolean => shuttingDown }), /The second walk failed\./, "the walk's own rejection propagates");
      assert.deepEqual(recorded, [], "and the hook heard nothing");
    });

    test("a second walk that rejects after a read that found nothing fails the read", async () => {

      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      await assert.rejects(withProviderGuidePage(secondWalkRejects(lineupOf([])), { afterWalk }, deps), /The second walk failed\./, "there is no read to stand on");
    });

    test("a provider that defers a short read's retry keeps its read with no second walk and no reload", async () => {

      walkResults = [ shortOf("a", 3), shortOf("b", 5) ];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      const channels = await withProviderGuidePage({ ...retryProvider(), deferShortReadRetry: true }, { afterWalk }, deps);

      assert.equal(walks, 1, "no second walk ran");
      assert.ok(!retryEvents.includes("reload"), "and nothing reloaded");
      assert.deepEqual(channels, channelsOf("a", 3), "the first read answers");
      assert.deepEqual(recorded, [{ channels: channelsOf("a", 3), classification: undefined }], "recorded once, the page unclassified");
    });

    test("a provider that defers a short read's retry still walks again after a read that found nothing", async () => {

      walkResults = [ [], shortOf("b", 5) ];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      const channels = await withProviderGuidePage({ ...retryProvider(), deferShortReadRetry: true }, { afterWalk }, deps);

      assert.equal(walks, 2, "the empty read took its second walk");
      assert.deepEqual(channels, channelsOf("b", 5), "which answers");
    });

    /**
     * Runs a row's read with a login session on screen.
     * @param read - The row's read and its assertions.
     */
    async function duringLoginSession(read: () => Promise<void>): Promise<void> {

      setLoginDeps({

        getBrowserInstance: (): Nullable<Browser> => ({ connected: true, newPage: async (): Promise<Page> => makeLoginPageStub() } as unknown as Browser),
        openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
        prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
        restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
        syncWindowVisibility: async (): Promise<void> => { /* loginMode.ts's own sync path is not under test. */ }
      });

      await startLoginMode("https://www.stub-check.test/login");

      try {

        await read();
      } finally {

        clearLoginState();
      }
    }

    test("a login session on screen keeps a short read from a second walk and its reload", async () => {

      walkResults = [ shortOf("a", 3), shortOf("b", 5) ];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      await duringLoginSession(async () => {

        const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

        assert.equal(walks, 1, "no second walk ran");
        assert.ok(!retryEvents.includes("reload"), "and nothing loaded in the tab strip the user is logging in through");
        assert.deepEqual(channels, channelsOf("a", 3), "the first read answers");
      });
    });

    test("a login session on screen keeps an empty read from a second walk and its reload", async () => {

      walkResults = [ [], shortOf("b", 5) ];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      await duringLoginSession(async () => {

        const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

        assert.equal(walks, 1, "no second walk ran");
        assert.ok(!retryEvents.includes("reload"), "and nothing loaded in the tab strip the user is logging in through");
        assert.deepEqual(channels, [], "the empty read answers");
        assert.deepEqual(recorded, [{ channels: [], classification: undefined }], "and the recorder classifies the page in front of it");
      });
    });

    test("a consent overlay declines the retry and keeps the first read beside its classification", async () => {

      walkResults = [shortOf("a", 3)];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage({ consentPresent: true }) } as unknown as Browser;

      const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

      assert.equal(walks, 1, "a reload cures an overlay no better for a read with channels");
      assert.ok(!retryEvents.includes("reload"), "so the page was never reloaded");
      assert.deepEqual(channels, channelsOf("a", 3), "the session answers the first read");
      assert.deepEqual(recorded, [{ channels: channelsOf("a", 3), classification: { kind: "consentOverlay" } }], "and the hook was handed it with the classification");
    });

    test("a reload that fails keeps the first read beside its classification", async () => {

      walkResults = [ shortOf("a", 3), channelsOf("b", 5) ];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage({ reloadFails: true }) } as unknown as Browser;

      const channels = await withProviderGuidePage(retryProvider(), { afterWalk }, deps);

      assert.equal(walks, 1, "no second walk ran against a page whose reload failed");
      assert.deepEqual(channels, channelsOf("a", 3), "the session answers the first read");
      assert.deepEqual(recorded, [{ channels: channelsOf("a", 3), classification: { kind: "unknown" } }], "and the hook was handed it with the classification");
    });

    test("a provider that navigates for itself walks again with no reload", async () => {

      walkResults = [ shortOf("a", 3), channelsOf("b", 5) ];
      stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

      const channels = await withProviderGuidePage(retryProvider({ handlesOwnNavigation: true }), { afterWalk }, deps);

      assert.equal(walks, 2, "the retry ran");
      assert.ok(!retryEvents.includes("reload"), "and the session drove no reload of its own");
      assert.deepEqual(channels, channelsOf("b", 5), "the second walk stands");
    });

    test("a login page the second walk's watch holds answers rather than the first read", async () => {

      // The first walk answers at once, on a page showing no login marker, so the retry runs. The marker shows once the page has reloaded, and the second walk hangs,
      // so the watch's hold is what ends it, with a classification the first read has no answer to.
      const hang = Promise.withResolvers<GuideLineup>();
      const marker = ".stub-login";

      let reloaded = false;

      stubBrowser = { newPage: async (): Promise<Page> => {

        const page = makeRetryPage();
        const reading = page.evaluate.bind(page) as (fn: unknown, arg?: unknown) => Promise<unknown>;

        return Object.assign(page, {

          evaluate: async (fn: unknown, arg?: unknown): Promise<unknown> => (reloaded && Array.isArray(arg) && arg.includes(marker)) ? true : reading(fn, arg),
          reload: async (): Promise<void> => {

            reloaded = true;
            retryEvents.push("reload");
          }
        });
      } } as unknown as Browser;

      const provider = {

        ...retryProvider({ marker }),
        discoverChannels: async (): Promise<GuideLineup> => ((++walks === 1) ? shortOf("a", 3) : hang.promise)
      } as unknown as ProviderModule;
      const pending = withProviderGuidePage(provider, { afterWalk }, deps);

      await settle(SETTLE_TURNS);

      for(let elapsed = 0; elapsed < LOGIN_WATCH_HOLD; elapsed += LOGIN_WATCH_INTERVAL) {

        clock.advance(LOGIN_WATCH_INTERVAL);

        // eslint-disable-next-line no-await-in-loop -- Each read settles before the clock releases the next.
        await settle(SETTLE_TURNS);
      }

      assert.equal(walks, 2, "the retry ran");
      assert.deepEqual(recorded, [{ channels: [], classification: { evidence: "a provider login page selector matched at www.stub-guide.test/guide",
        kind: "authWall" } }], "the hook was handed no channels and the login page's classification, once");

      hang.resolve(shortOf("b", 3));

      assert.deepEqual(await pending, [], "the session answers the login page rather than the first read");
    });
  });

  test("stops a walk whose login page holds, closing its page and handing afterWalk the login page's classification with no retry and no read after", async () => {

    /* The walk never returns and the page shows the provider's declared login marker on every read, so the watch's hold is the only way the walk ends. The stub
     * page reads as open after its close is called, as Puppeteer's does until the close's round trip completes, so a retry gate resting on the closed page alone
     * would run the retry here, and its classification would read the page after the stop. Everything is read before the session is awaited, because a walk the
     * watch never stops never lets the session settle, and the walk is released only after.
     */
    const hang = Promise.withResolvers<DiscoveredChannel[]>();
    const marker = ".stub-login";

    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage({ marker }) } as unknown as Browser;

    const provider = {

      ...retryProvider({ marker }),
      discoverChannels: async (): Promise<GuideLineup> => {

        walks++;

        return lineupOf(await hang.promise);
      }
    } as unknown as ProviderModule;

    const pending = withProviderGuidePage(provider, {

      afterWalk: async (page, walk): Promise<void> => {

        retryEvents.push("afterWalk");

        await afterWalk(page, walk);
      }
    }, deps);

    await settle(SETTLE_TURNS);

    for(let elapsed = 0; elapsed < LOGIN_WATCH_HOLD; elapsed += LOGIN_WATCH_INTERVAL) {

      clock.advance(LOGIN_WATCH_INTERVAL);

      // eslint-disable-next-line no-await-in-loop -- Each read settles before the clock releases the next.
      await settle(SETTLE_TURNS);
    }

    const stoppedAt = retryEvents.indexOf("close");

    assert.equal(walks, 1, "the walk ran once");
    assert.deepEqual(recorded, [{ channels: [], classification: { evidence: "a provider login page selector matched at www.stub-guide.test/guide", kind: "authWall" } }],
      "afterWalk was handed no channels and the login page's classification, once");
    assert.ok((stoppedAt >= 0) && (stoppedAt < retryEvents.indexOf("afterWalk")), "the watch's stop closed the page before afterWalk was handed it");
    assert.equal(retryEvents.slice(stoppedAt).filter((event) => event === "evaluate").length, 0, "no read of the page followed the stop, so no retry classified it");
    assert.ok(!retryEvents.includes("reload"), "the page was never reloaded");

    hang.resolve([]);

    assert.deepEqual(await pending, [], "the session answers the stopped walk's empty result");
  });
});
