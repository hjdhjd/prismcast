/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * precaching.revalidation.test.ts: Unit tests for the post-login revalidation flow (revalidateDomainAuth), the window syncs around a discovery walk, and the
 * guarded guide-page session (withProviderGuidePage) in precaching.ts. Running a revalidation or a guide-page walk drives getCurrentBrowser/newPage, which would
 * launch a real Chrome; precaching.ts accepts its browser accessors, provider-registry lookups, and the discovery-phase overlay-poll launcher as an injected
 * PrecachingDeps parameter, so we substitute stubs at that PrecachingDeps injection point and never drive a browser. The injected startOverlayHandling stub records
 * each poll's options, so the guide-page tests observe the discovery phase and its abort timing without a live poll. The health and login modules are real - state
 * assertions go through getDomainAuthState, and login mode is driven through the real startLoginMode/clearLoginState with stub accessors.
 *
 * The same injection point carries two further surfaces: the lineup write the discovery-outcome recorder performs, observed rather than executed, and the
 * empty-walk retry the guarded session owns, whose rows drive a stub page that records what it was asked to do and a provider whose successive walks are scripted.
 *
 * It carries the clock as well. Every timer the scheduler arms - the settle delay before a cycle, the deferred re-attempt, and each walk's deadline - runs on
 * deps.clock, so a row drives the whole schedule by advancing one TestClock and reads what was armed off that clock's ledger. The health store's debounced flush
 * runs on a clock of its own, established in each describe, so it arms nothing on the platform and nothing on the ledger these rows read.
 *
 * The same port carries the browser-connected check, which the rows set to stand a browser up or take it away, and a browser acquisition the rows count, so a row
 * proves that the walk a request asks for happens and that no walk ever acquires a browser the check found gone. It carries the busy gates as well - the stream
 * registry's count, the capture impairment, and the registration subscription, whose listeners a row fires the way registerStream does - and the provider
 * registry's slugs, which the stubs answer from the providers a row registers, in the order it registers them. Which of those providers are in use is the real
 * rule's answer, read from the real service filter and health store, so each row states the filter or the login state its pass reads.
 *
 * The reads a user asks for run through the same port. Their rows queue reads directly, and drive the service filter's own observer with saves of the list
 * written to a temporary data directory; the one row that reads a channel browser request joined to a requested read stands the discovery route up on the same
 * stubs.
 */
import type { Browser, Page } from "puppeteer-core";
import { CONFIG, initializeConfiguration } from "../config/index.ts";
import type { DiscoveredChannel, Nullable, ProviderModule } from "../types/index.ts";
import { DiscoveryWalkStoppedError, DiscoveryWalkTimeoutError, applyServiceFilterPicks, armDeferredRetry, awaitProviderPageNotice, isProviderPageHeld,
  joinBackgroundRead, precacheService, recordDiscoveryOutcome, requestServiceReads, resumeRequestedReads, revalidateDomainAuth, startPrecaching, stopPrecaching,
  withProviderGuidePage, withProviderPage, withdrawServiceReads } from "./precaching.ts";
import { LOG, extractDomain, getStreamId, runWithStreamContext } from "../utils/index.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearLoginState, setLoginDeps, startLoginMode } from "./login.ts";
import { getDomainAuthState, markDomainAuth, markDomainAuthRequired } from "../config/health.ts";
import { getEnabledServices, mutateEnabledServices, setEnabledServices, setServiceFilterObserver } from "../config/services.ts";
import type { AddressInfo } from "node:net";
import type { BlockedPageClassification } from "./blockedPage.ts";
import type { CaptureImpairment } from "./index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { ConfigStore } from "../config/index.ts";
import type { PersistedLineupChannel } from "../config/providerLineups.ts";
import type { PrecachingDeps } from "./precaching.ts";
import type { StartOverlayHandlingOptions } from "./consent.ts";
import assert from "node:assert/strict";
import express from "express";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../config/paths.ts";
import os from "node:os";
import { setupServicesEndpoint } from "../routes/services.ts";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";
import { withTempDir } from "../testing.helpers.ts";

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
 * launcher, substituted at precaching's PrecachingDeps boundary so revalidation and discovery run against stubs with no real Chrome. Each field reads the mutable
 * module state above at call time, so a test shapes the registry and browser behavior by reassigning those lets. createDiscoveryPage records the browser it was
 * handed and then delegates to that browser's own newPage, so every per-row browser double keeps handing back the page double its row wrote, and what the
 * creator itself asks the tab opener for is asserted where the creator lives, in index.test.ts. startOverlayHandling stands in for the real poll, recording each
 * call's options (phase and abort signal) into overlayHandlingCalls and logging its launch into pageEvents so the guide-page tests can assert the discovery phase
 * and its abort timing; emulateLayoutSurface logs itself into the same record and answers with a fixed surface, so the walk's declaration is observable in the
 * page-operation order. getCurrentBrowser counts each acquisition and isBrowserConnected answers what the row set, so a row reads whether a walk reached for a
 * browser at all. getProviderSlugs answers the providers the row registered, in the order it registered them, and onStreamRegistered records each listener for
 * startStream to tell. Typed as the production port so the doubles cannot drift. The health and login modules stay real.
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
    getCaptureImpairment: (): Nullable<CaptureImpairment> => captureImpairment,
    getCurrentBrowser: async (): Promise<Browser> => {

      browserAcquisitions++;

      return stubBrowser;
    },
    getPersistedLineup: (): null => null,
    getProviderBySlug: (slug: string): ProviderModule | undefined => mockProviders[slug],
    getProviderSlugs: (): string[] => Object.keys(mockProviders),
    getProvidersForDomain: (domain: string): ProviderModule[] => Object.entries(mockGuideUrls)
      .filter(([ , guideUrl ]) => extractDomain(guideUrl) === domain).flatMap(([slug]) => mockProviders[slug] ?? []),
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
    registerManagedPage: (_page: Page, options?: { inFlight?: boolean }): void => {

      registrations.push(options ?? {});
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

// Builds a stub Page satisfying the surface the guarded guide-page session touches. The evaluate stub answers false to every probe, and the embed-gate probe reads
// any answer other than null as a located gate, so an empty walk against this page classifies as a consent overlay and the session never retries it. The
// revalidation happy paths return non-empty discoveries and never reach classification. Every page operation pushes to pageEvents so the withProviderGuidePage
// tests can assert the order of the mute injection, the navigation, and the close.
function makeStubPage(): Page {

  return {

    close: async (): Promise<void> => { pageEvents.push("close"); },
    evaluate: async (): Promise<unknown> => false,
    evaluateOnNewDocument: async (): Promise<void> => { pageEvents.push("mute"); },
    goto: async (): Promise<void> => { pageEvents.push("goto"); },
    isClosed: (): boolean => false,
    url: (): string => "https://www.stub-revalidate.test/guide"
  } as unknown as Page;
}

/* Builds a stub ProviderModule for the revalidation flow. handlesOwnNavigation skips page.goto (a stub page has nothing to navigate), and strategy is present
 * because the provider shape requires one. The double-cast documents that the flow touches this subset, not the full provider surface.
 */
function makeStubProvider(discoverChannels: (page: Page) => Promise<DiscoveredChannel[]>): ProviderModule {

  return {

    discoverChannels,
    guideUrl: "https://www.stub-revalidate.test/guide",
    handlesOwnNavigation: true,
    label: "Stub Revalidate",
    slug: "stub-revalidate",
    strategy: {}
  } as unknown as ProviderModule;
}

// One discovered channel - enough for recordDiscoveryOutcome's non-empty arm to mark the domain verified.
const ONE_CHANNEL = [{ channelSelector: "Stub", name: "Stub" }] as unknown as DiscoveredChannel[];

// Minimal login-page stub for driving the real startLoginMode in the login-mode-active tests, mirroring the login.test.ts stub shape.
function makeLoginPageStub(): Page {

  return {

    close: async (): Promise<void> => { /* Nothing to close on a stub. */ },
    goto: async (): Promise<void> => { /* Nothing to navigate on a stub. */ },
    isClosed: (): boolean => false,
    on: (): void => { /* Close-handler registration is irrelevant here. */ }
  } as unknown as Page;
}

// The scheduler's settle delay before a cycle, its busy re-check, its periodic tick and its deferred re-attempt delay, mirroring PRECACHE_DELAY,
// PRECACHE_BUSY_RECHECK, PRECACHE_INTERVAL and PRECACHE_RETRY_DELAY in precaching.ts. The module keeps these constants to itself, so the rows here name the same
// values and go red against a schedule that moves without them.
const PRECACHE_DELAY = 5000;
const PRECACHE_BUSY_RECHECK = 60000;
const PRECACHE_INTERVAL = 21600000;
const PRECACHE_RETRY_DELAY = 300000;

/* The ceiling the session holds a single discovery walk to, mirroring DISCOVERY_WALK_TIMEOUT in precaching.ts. The module keeps that constant to itself, so the
 * rows here name the same value and go red against a budget that moves without them.
 */
const WALK_BUDGET = 60000;

/* The macrotask boundaries a row crosses before it reads settled state, so every continuation the module queued has run rather than a schedule still
 * unwinding. setImmediate is untouched by every timer stand-in this file installs, so each turn is a real macrotask boundary taken after the microtask
 * queue has drained.
 */
const SETTLE_TURNS = 10;

// The running service filter each row found, given back when the row ends.
let originalEnabled: string[] = [];

/* Every row starts with the browser free and no service filter set, and gives the filter back when it ends, so a pass a row drives reads only the busy state and
 * the enabled set that row states.
 */
beforeEach(() => {

  streamCount = 0;
  captureImpairment = null;
  registrationListeners.clear();
  originalEnabled = getEnabledServices();
  setEnabledServices([]);
});

afterEach(() => {

  setEnabledServices(originalEnabled);
});

describe("revalidateDomainAuth", () => {

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);
    windowSyncCalls = 0;
    mockGuideUrls = { "stub-revalidate": "https://www.stub-revalidate.test/guide" };
    mockProviders = { "stub-revalidate": makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL) };
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;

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

  test("is a no-op when the domain is not flagged needs-sign-in", async (t) => {

    /* Traced path: the getDomainAuthState status guard at the top of revalidateDomainAuth. With no entry for the domain, the function must return before the
     * discovery INFO line and before any provider work - a mutation dropping the guard would run a discovery for every login session.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    await revalidateDomainAuth("https://www.stub-revalidate.test/somewhere", deps);

    assert.equal(getDomainAuthState("stub-revalidate.test"), null, "no state appears from nowhere");
    assert.equal(info.mock.calls.length, 0, "no discovery is announced for an unflagged domain");
  });

  test("skips with a debug line when login mode is active again (the sequential sign-in flow)", async () => {

    /* Traced path: the isLoginModeActive() guard. The wizard's sequential sign-in flow re-enters login mode immediately after ending it; revalidating mid-wizard
     * would open a discovery page under the user. The final Done fires the observer with login mode inactive, so deferring loses nothing.
     */
    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => ({ connected: true, newPage: async (): Promise<Page> => makeLoginPageStub() } as unknown as Browser),
      prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* Not measured here. */ }
    });

    markDomainAuthRequired("stub-revalidate.test");

    await startLoginMode("https://www.stub-revalidate.test/login");
    await revalidateDomainAuth("https://www.stub-revalidate.test/login", deps);

    assert.equal(getDomainAuthState("stub-revalidate.test")?.status, "needsLogin", "the flag stays set while login mode is active");
  });

  test("defers at INFO to a cycle whose read is running, without touching the flag", async (t) => {

    /* Traced path: the precacheInProgress guard, which a cycle holds from the moment its fire takes it until its loop ends. The cycle's walk pends on a gate, so
     * the revalidation arrives while that read runs and must take the deferral branch - log at INFO and leave the flag for the cycle's own discovery to clear.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    mockProviders = { "stub-revalidate": makeStubProvider(async (): Promise<DiscoveredChannel[]> => gate.promise) };
    setEnabledServices(["stub-revalidate"]);
    startPrecaching(deps);
    clock.advance(PRECACHE_DELAY);

    await settle(SETTLE_TURNS);

    markDomainAuthRequired("stub-revalidate.test");

    await revalidateDomainAuth("https://www.stub-revalidate.test/login", deps);

    assert.equal(getDomainAuthState("stub-revalidate.test")?.status, "needsLogin", "the flag is left for the cycle's read");

    const deferralLine = info.mock.calls.find((call) => String(call.arguments[0]).includes("Deferring the post-login revalidation"));

    assert.ok(deferralLine, "the deferral is reported at INFO");

    gate.resolve(ONE_CHANNEL);

    await settle(SETTLE_TURNS);
  });

  test("skips quietly when no provider guide matches the domain", async () => {

    // Traced path: the empty-providers early return after registry matching - a flagged domain with no registered provider has nothing to revalidate against.
    mockGuideUrls = {};

    markDomainAuthRequired("orphan-flag.test");

    await revalidateDomainAuth("https://www.orphan-flag.test/login", deps);

    assert.equal(getDomainAuthState("orphan-flag.test")?.status, "needsLogin", "the flag stays; only discovery evidence clears it");
  });

  test("runs discovery for the matching provider and clears the flag to verified on success (the happy path)", async () => {

    /* Traced path: the full flow - flag present, no guards trip, the provider matches by extracted guide domain, precacheService discovers a non-empty lineup, and
     * recordDiscoveryOutcome's non-empty arm marks the domain verified through markDomainAuth, the single mutation point. This is the needsLogin -> verified round
     * trip the login-end observer exists to produce.
     */
    markDomainAuthRequired("stub-revalidate.test");

    await revalidateDomainAuth("https://www.stub-revalidate.test/login", deps);

    assert.equal(getDomainAuthState("stub-revalidate.test")?.status, "verified", "success evidence overwrites the flag to verified");
  });

  test("holds the guard while it reads: a launch arms its cycle beside it, and the cycle that fires during it waits for its release and then walks", async (t) => {

    /* Traced path: the guard acquisition (precacheInProgress = true) happens synchronously before the first await in the revalidation flow. A launch arriving
     * mid-revalidation never reads that guard - it arms its cycle at once - and the cycle's fire reads it: held, the fire takes its scope into the waiting slot,
     * logs its already-in-progress line and writes nothing else, so a second revalidation still finds the first one's guard and defers. Once the first
     * revalidation's finally releases the guard, the waiting scope is handed on as a fresh request whose cycle walks. This closes the
     * crash-relaunch-cycle-overlap race the guard exists for.
     */
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    let walksSeen = 0;

    mockProviders = { "stub-revalidate": makeStubProvider(async (): Promise<DiscoveredChannel[]> => {

      walksSeen++;

      return (walksSeen === 1) ? gate.promise : ONE_CHANNEL;
    }) };

    setEnabledServices(["stub-revalidate"]);
    markDomainAuthRequired("stub-revalidate.test");

    const inFlight = revalidateDomainAuth("https://www.stub-revalidate.test/login", deps);

    await settle(SETTLE_TURNS);

    assert.equal(walksSeen, 1, "precondition: the revalidation is reading the guide");

    startPrecaching(deps);

    assert.deepEqual(clock.requested.slice(-2), [ PRECACHE_DELAY, PRECACHE_INTERVAL ], "the launch armed its cycle and its tick at once, held guard or not");

    clock.advance(PRECACHE_DELAY);

    await settle(SETTLE_TURNS);

    assert.ok(debug.mock.calls.some((call) => call.arguments[1] === "Precache deferred: already in progress."), "the cycle's fire found the guard held");
    assert.equal(walksSeen, 1, "and walked nothing beside the revalidation");

    await revalidateDomainAuth("https://www.stub-revalidate.test/login", deps);

    assert.equal(info.mock.calls.filter((call) => String(call.arguments[0]).includes("Deferring the post-login revalidation")).length, 1,
      "a second revalidation still found the first one's guard held, so the fire's exit freed nothing");

    // Release the discovery; the revalidation completes, clears the flag, and its release hands the waiting scope on.
    gate.resolve(ONE_CHANNEL);
    await inFlight;

    assert.equal(getDomainAuthState("stub-revalidate.test")?.status, "verified", "the gated discovery still cleared the flag");

    clock.advance(PRECACHE_DELAY);

    await settle(SETTLE_TURNS);

    assert.equal(walksSeen, 2, "the cycle the release handed on walked the service once");
  });

  test("a cycle that fires during a shutdown writes nothing, so a read holding the guard keeps it", async (t) => {

    /* Traced path: the cycle fire's shutdown exit, the one exit ahead of the guard check. The cycle is armed on dependencies whose shutdown flag the row turns on
     * before the fire, while a revalidation on dependencies with no shutdown holds the guard; a fire that wrote the guard on its way out would let a second
     * revalidation run beside the first instead of deferring.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    let shuttingDown = false;
    let walksSeen = 0;

    const cycleDeps: PrecachingDeps = { ...deps, isGracefulShutdown: (): boolean => shuttingDown };

    // Only the first walk pends, so a second revalidation that wrongly ran beside it would finish rather than hang the row.
    mockProviders = { "stub-revalidate": makeStubProvider(async (): Promise<DiscoveredChannel[]> => {

      walksSeen++;

      return (walksSeen === 1) ? gate.promise : ONE_CHANNEL;
    }) };

    setEnabledServices(["stub-revalidate"]);
    markDomainAuthRequired("stub-revalidate.test");

    startPrecaching(cycleDeps);

    const inFlight = revalidateDomainAuth("https://www.stub-revalidate.test/login", deps);

    await settle(SETTLE_TURNS);

    shuttingDown = true;
    clock.advance(PRECACHE_DELAY);

    await settle(SETTLE_TURNS);
    await revalidateDomainAuth("https://www.stub-revalidate.test/login", deps);

    assert.equal(info.mock.calls.filter((call) => String(call.arguments[0]).includes("Deferring the post-login revalidation")).length, 1,
      "the second revalidation deferred to the first, whose guard the shutdown fire left alone");

    gate.resolve(ONE_CHANNEL);
    await inFlight;
  });

  test("contains a failing provider (still behind the wall), leaves the flag set, earns the re-attempt, and never rejects", async (t) => {

    /* Traced path: the per-provider try/catch inside the revalidation loop. A provider still behind its wall commonly times out the guide navigation; the failure
     * is contained at WARN, the flag stays for the next evidence source, the read earns the deferred re-attempt as every failed read does, and the promise
     * resolves (the observer wiring voids it, so a rejection would surface as an unhandled rejection in production).
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    mockProviders = { "stub-revalidate": makeStubProvider(async (): Promise<DiscoveredChannel[]> => {

      throw new Error("Navigation timeout of 30000 ms exceeded");
    }) };

    markDomainAuthRequired("stub-revalidate.test");

    await assert.doesNotReject(() => revalidateDomainAuth("https://www.stub-revalidate.test/login", deps), "revalidateDomainAuth never rejects");

    assert.equal(getDomainAuthState("stub-revalidate.test")?.status, "needsLogin", "the flag stays set when the wall is still up");
    assert.ok(warn.mock.calls.length >= 1, "the per-provider failure is reported at WARN");
    assert.equal(clock.requested.filter((requested) => requested === PRECACHE_RETRY_DELAY).length, 1, "the failed read armed the deferred re-attempt");
  });

  test("returns without running discovery during graceful shutdown", async () => {

    /* Traced path: the isGracefulShutdown() guard in revalidateDomainAuth, reached only after the flagged-domain and login-inactive guards pass. Discovery opens
     * browser pages via getCurrentBrowser(), which would relaunch Chrome after teardown closed it, so the shutdown guard must return before the provider lookup.
     */
    let providerLookups = 0;
    const shutdownDeps: PrecachingDeps = {

      ...deps,
      getProvidersForDomain: (domain: string): ProviderModule[] => {

        providerLookups++;

        return deps.getProvidersForDomain(domain);
      },
      isGracefulShutdown: (): boolean => true
    };

    markDomainAuthRequired("stub-revalidate.test");

    await revalidateDomainAuth("https://www.stub-revalidate.test/login", shutdownDeps);

    assert.equal(providerLookups, 0, "the provider lookup is never reached during shutdown");
    assert.equal(getDomainAuthState("stub-revalidate.test")?.status, "needsLogin", "the flag stays set when discovery is skipped");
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
      prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* login.ts's own sync path is not under test. */ }
    });

    await startLoginMode("https://www.stub-revalidate.test/login");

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

    setEnabledServices(["stub-revalidate"]);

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
 * empty walk's retry calls discovery again on the same one. It counts attempts rather than guide walks, which keeps the assertions about the schedule rather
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
   * count attempts rather than walks, because an empty walk's retry runs on the same page and calls discovery again. handlesOwnNavigation keeps the stub page
   * free of navigation.
   */
  function deferredProvider(slug: string, walk?: (page: Page) => Promise<DiscoveredChannel[]>): ProviderModule {

    const attemptedPages = new WeakSet<Page>();

    return {

      discoverChannels: async (page: Page): Promise<DiscoveredChannel[]> => {

        if(!attemptedPages.has(page)) {

          attemptedPages.add(page);
          attempts[slug] = (attempts[slug] ?? 0) + 1;
        }

        if(walk) {

          return walk(page);
        }

        walks[slug] = (walks[slug] ?? 0) + 1;

        return walkResults[slug] ?? [];
      },
      guideUrl: "https://www." + slug + ".test/guide",
      handlesOwnNavigation: true,
      label: slug,
      slug,
      strategy: {}
    } as unknown as ProviderModule;
  }

  /**
   * Registers the row's providers in the order given, which is the order getProviderSlugs reports them in, and makes every one of them an enabled service
   * through the running service filter, so a pass reads exactly these.
   * @param providers - The row's providers.
   */
  function enable(...providers: ProviderModule[]): void {

    mockProviders = Object.fromEntries(providers.map((provider) => [ provider.slug, provider ]));
    setEnabledServices(providers.map((provider) => provider.slug));
  }

  /* Builds a browser whose guide pages never finish loading: each page's goto rejects the way Puppeteer's navigation does when it runs past its timeout, naming
   * the error TimeoutError rather than saying so only in its message. Everything else on the page is the file's stub, so a provider that leaves its navigation
   * to the session fails at the guide load and never begins its walk.
   */
  function timingOutBrowser(): Browser {

    return {

      newPage: async (): Promise<Page> => Object.assign(makeStubPage(), { goto: async (): Promise<never> => {

        throw Object.assign(new Error("Navigation timeout of 10000 ms exceeded"), { name: "TimeoutError" });
      } })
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
      prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* login.ts's own sync path is not under test here. */ }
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
    const session = withProviderPage({ provider, url: "https://www." + provider.slug + ".test/home", waitUntil: null, work: async (): Promise<void> => held.promise },
      deps);

    return { release: (): void => held.resolve(), session };
  }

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
    assert.deepEqual(clock.requested, [ PRECACHE_DELAY, PRECACHE_INTERVAL, WALK_BUDGET, PRECACHE_RETRY_DELAY, WALK_BUDGET ],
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

    await withProviderGuidePage(provider, {}, deps);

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

    // A launch requests a cycle over every enabled service, the empty ones included. Letting the deferred pass survive alongside it would set that pass against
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
    assert.deepEqual(lapseCall.arguments.slice(1), [ "deferred-wedged", WALK_BUDGET / 1000 ], "and names the service and the budget in seconds");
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

  test("a guide navigation that times out is queued for the re-attempt and counted on the completion line", async (t) => {

    /* A guide page still loading when the navigation timeout ended it says no more about the guide than a walk stopped at its budget does, so the service goes
     * to the same deferred pass. The row drives the session's own guide load: the provider leaves its navigation to the session, and the page's goto rejects as
     * Puppeteer's does when it runs past its timeout.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    enable({ ...deferredProvider("deferred-slow"), handlesOwnNavigation: false });
    stubBrowser = timingOutBrowser();

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.equal(browserAcquisitions, 1, "the cycle attempted the service, acquiring a browser for its page");
    assert.deepEqual(walks, {}, "and its walk never began, because the guide page never finished loading");

    const naming = warn.mock.calls.filter((call) => call.arguments.map((argument) => String(argument)).includes("deferred-slow"));

    assert.equal(naming.length, 1, "one warning names the service");

    const timeoutCall = naming[0];

    assert.ok(timeoutCall, "the cycle reported the timeout");
    assert.ok(String(timeoutCall.arguments[0]).includes("did not finish loading"), "as its own line rather than as a general precache failure");
    assert.ok(String(timeoutCall.arguments[0]).includes("will be re-attempted"), "promising the re-attempt the service is queued for");
    assert.deepEqual(timeoutCall.arguments.slice(1), [ "deferred-slow", CONFIG.streaming.navigationTimeout / 1000 ], "and names the service and the timeout in seconds");
    assert.ok(completionLine(info.mock.calls)?.includes("1 failed and will be re-attempted"),
      "the completion line counts the timed-out walk among the services the re-attempt will read");

    // The service was queued, so the pass minutes later walks it again, and this time its guide loads.
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;
    walkResults = { "deferred-slow": ONE_CHANNEL };

    await fire(PRECACHE_RETRY_DELAY);

    assert.equal(browserAcquisitions, 2, "the timed-out service was re-attempted");
    assert.deepEqual(walks, { "deferred-slow": 1 }, "and walked once its guide loaded");
  });

  test("a guide navigation that times out again in the deferred pass is reported and not re-armed", async (t) => {

    /* The pass is the one more attempt the timeout earned. A guide that still does not load on a settled system has a standing problem another walk will not
     * solve, so the pass reports it in a line of its own and stops there rather than queuing it again.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    enable({ ...deferredProvider("deferred-slow"), handlesOwnNavigation: false });
    stubBrowser = timingOutBrowser();

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.equal(browserAcquisitions, 1, "the cycle attempted the service and queued it");

    // The pass meets the same timeout.
    await fire(PRECACHE_RETRY_DELAY);

    assert.equal(browserAcquisitions, 2, "the pass attempted the service once more");

    const naming = warn.mock.calls.filter((call) => call.arguments.map((argument) => String(argument)).includes("deferred-slow"));

    assert.equal(naming.length, 2, "the cycle and the pass each name the service once");

    const passCall = naming[1];

    assert.ok(passCall, "the pass reports the timeout");
    assert.ok(String(passCall.arguments[0]).includes("did not finish loading"), "as the timeout's own line rather than the general re-attempt failure line");
    assert.ok(String(passCall.arguments[0]).includes("on the re-attempt"), "the re-attempt's line rather than the cycle's");
    assert.ok(!String(passCall.arguments[0]).includes("will be re-attempted"), "and does not promise another attempt it will never make");
    assert.deepEqual(passCall.arguments.slice(1), [ "deferred-slow", CONFIG.streaming.navigationTimeout / 1000 ], "naming the service and the timeout in seconds");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "the pass armed nothing past the cycle's one re-attempt");

    // Nothing was re-armed, so advancing another full delay walks nothing at all, even with a guide that loads.
    stubBrowser = { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;
    walkResults = { "deferred-slow": ONE_CHANNEL };

    await fire(PRECACHE_RETRY_DELAY);

    assert.equal(browserAcquisitions, 2, "the timeout ended the schedule rather than restarting it");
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
     * domain; another walk cannot get past that wall until the user logs in, and that login's revalidation reads the service then. The provider beside it comes
     * back empty with nothing to explain it, which is the case the re-attempt exists for, so the row reads both arms of the rule in one cycle.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    t.mock.method(LOG, "warn", () => { /* The wall's warning is not under test here. */ });

    enable({ ...deferredProvider("wall-flagged"), authWallIndicators: { hosts: ["stub-revalidate.test"] } }, deferredProvider("wall-unexplained"));

    startPrecaching(deps);

    await fire(PRECACHE_DELAY);

    assert.equal(getDomainAuthState("wall-flagged.test")?.status, "needsLogin", "precondition: the walled read flagged its domain");
    assert.equal(armed(PRECACHE_RETRY_DELAY), 1, "only the unexplained empty read armed the re-attempt");
    assert.ok(completionLine(info.mock.calls)?.includes("1 failed and will be re-attempted"), "and only it is counted as one the re-attempt will read");

    await fire(PRECACHE_RETRY_DELAY);

    assert.deepEqual(attempts, { "wall-flagged": 1, "wall-unexplained": 2 }, "the re-attempt read the unexplained service alone");
  });

  /* A walk opens its tab in the shared window, which during a login session is the window the user is logging in through - and the open takes that window's
   * selection for a moment before handing it back, a moment that lands under the user's clicks. So the automatic walks stand aside while a session is on screen
   * and come back for the services afterwards, on the same deferred schedule the rows above drive. The user-initiated browse endpoint is deliberately not gated:
   * the user asked for that walk.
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
      // an empty walk as a consent overlay, so no empty-walk retry runs here.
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

    test("a service outside the enabled set is neither read nor deferred, even with a login session on screen", async (t) => {

      /* A service the pass does not read is not one it owes a read at all, so it must never be deferred - deferring it would put a service the user switched
       * off onto a schedule that walks it minutes later. The row runs both sides in one cycle: the service the filter leaves out and, beside it, one the session
       * really does defer.
       */
      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      mockProviders = { "login-kept": deferredProvider("login-kept"), "login-outside": deferredProvider("login-outside") };
      setEnabledServices(["login-kept"]);

      await startStubLogin();

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(discoveryPageCreations, [], "neither service opened a discovery tab");
      assert.ok(info.mock.calls.some((call) => (String(call.arguments[0]).startsWith("Starting channel lineup precaching")) && (call.arguments[1] === 1)),
        "the cycle counted only the enabled service as one to read");
      assert.ok(completionLine(info.mock.calls)?.includes("1 deferred for a login session"), "and only it is counted as deferred");

      // The re-attempt is the proof the outside service was never queued: once the session ends, the pass walks the kept service and nothing else.
      walkResults = { "login-kept": ONE_CHANNEL, "login-outside": ONE_CHANNEL };

      clearLoginState();

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(walks, { "login-kept": 1 }, "the re-attempt walked only the enabled service");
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

      await withProviderGuidePage(settled, {}, deps);
      await withProviderGuidePage(lateSettled, {}, deps);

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

  /* Which services a pass reads is isProviderInUse's answer over the provider registry, in the registry's order: with a service filter set, the providers it
   * names, and with none, the providers whose guide domain has a recorded login state. The rows read the order the walks ran in and the skips the enabled set
   * produces at fire time, at a service's turn and at a re-attempt's.
   */
  describe("which services a pass reads", () => {

    test("with a service filter set, a pass reads the providers it names, in the provider registry's order rather than the filter's", async () => {

      const order: string[] = [];
      const ordered = (slug: string): ProviderModule => deferredProvider(slug, async (): Promise<DiscoveredChannel[]> => {

        order.push(slug);

        return ONE_CHANNEL;
      });

      // The registry's order is the order the row registers the providers in, which is neither the filter's nor the alphabet's.
      mockProviders = Object.fromEntries([ "set-third", "set-first", "set-left-out", "set-second" ].map((slug) => [ slug, ordered(slug) ]));
      setEnabledServices([ "set-first", "set-second", "set-third" ]);

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(order, [ "set-third", "set-first", "set-second" ], "the registry's order, and the provider the filter leaves out is not read");
    });

    test("with no filter set, a pass reads the providers verified or flagged as needing login, and leaves out one with no login state", async () => {

      mockProviders = { "set-flagged": deferredProvider("set-flagged"), "set-unknown": deferredProvider("set-unknown"),
        "set-verified": deferredProvider("set-verified") };
      walkResults = { "set-flagged": ONE_CHANNEL, "set-unknown": ONE_CHANNEL, "set-verified": ONE_CHANNEL };

      markDomainAuth("set-verified.test");
      markDomainAuthRequired("set-flagged.test");

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "set-flagged": 1, "set-verified": 1 }, "the verified and the flagged provider were read, and the unknown one was not");
    });

    test("a service that leaves the enabled set while the cycle walks an earlier one is skipped at its turn, and the service after it is walked", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      enable(deferredProvider("turn-first", async (): Promise<DiscoveredChannel[]> => {

        // A filter save lands while this walk runs.
        setEnabledServices([ "turn-first", "turn-third" ]);

        return ONE_CHANNEL;
      }), deferredProvider("turn-second"), deferredProvider("turn-third"));

      walkResults = { "turn-second": ONE_CHANNEL, "turn-third": ONE_CHANNEL };

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "turn-first": 1, "turn-third": 1 }, "the service that left was skipped at its turn and the one after it was walked");

      const skipLine = debug.mock.calls.find((call) => (call.arguments[0] === "precache") &&
        (call.arguments[1] === "Skipping precache for %s: it left the enabled services."));

      assert.ok(skipLine, "the skip is logged in the precache category");
      assert.equal(skipLine.arguments[2], "turn-second", "and names the service that left");
    });

    test("a scope that admits no enabled service fires without a start line, and a later request arms a cycle", async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      enable(deferredProvider("empty-listed"));
      walkResults = { "empty-listed": ONE_CHANNEL };

      startPrecaching(deps);

      // The filter comes to name only a service with no guide inside the settle delay, which leaves the enabled set empty.
      setEnabledServices(["disneyplus"]);

      await fire(PRECACHE_DELAY);

      assert.equal(startLines(info.mock.calls), 0, "the cycle that admitted no enabled service logged no start line");
      assert.deepEqual(attempts, {}, "and walked nothing");

      // A later request arms. Its cycle is the positive control: the harness captures the start line a walking cycle logs.
      setEnabledServices(["empty-listed"]);

      startPrecaching(deps);

      assert.equal(armed(PRECACHE_DELAY), 2, "the later request armed a cycle");

      await fire(PRECACHE_DELAY);

      assert.equal(startLines(info.mock.calls), 1, "the later cycle logged its start line");
      assert.deepEqual(attempts, { "empty-listed": 1 }, "and walked the enabled service");
    });

    test("a deferred pass skips a service that left the enabled set, and stops when no browser is connected", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      enable(deferredProvider("pass-removed"), deferredProvider("pass-kept"));

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, { "pass-kept": 1, "pass-removed": 1 }, "the cycle left each service unread, so the re-attempt owes each one");

      // In the interval the filter comes to leave one service out.
      setEnabledServices(["pass-kept"]);

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "pass-kept": 2, "pass-removed": 1 }, "the pass walked only the service still enabled");

      const skipLines = debug.mock.calls.filter((call) => (call.arguments[0] === "precache") &&
        String(call.arguments[1]).startsWith("Skipping the deferred re-attempt for %s")).map((call) => [ call.arguments[1], call.arguments[2] ]);

      assert.deepEqual(skipLines, [[ "Skipping the deferred re-attempt for %s: it left the enabled services.", "pass-removed" ]],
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

  /* A launch requests a pass over every enabled service and restarts the periodic tick, and the tick makes the launch's request again on its own. The rows read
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

      t.mock.method(LOG, "info", () => { /* The revalidation's lines are not under test here. */ });

      enable(deferredProvider("busy-svc"));
      walkResults = { "busy-svc": ONE_CHANNEL };
      streamCount = 1;

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      assert.deepEqual(attempts, {}, "the cycle read nothing while the stream ran");
      assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Deferring the precache cycle: %s. Re-checking in %ds.") &&
        (call.arguments[2] === "a stream is active") && (call.arguments[3] === PRECACHE_BUSY_RECHECK / 1000)), "and said why and when it looks again");

      // The waiting cycle holds no guard, so a login that ends meanwhile revalidates its domain at once.
      mockGuideUrls = { "busy-svc": "https://www.busy-svc.test/guide" };
      markDomainAuthRequired("busy-svc.test");

      await revalidateDomainAuth("https://www.busy-svc.test/login", deps);

      assert.deepEqual(attempts, { "busy-svc": 1 }, "the revalidation read the service while the cycle waited");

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
      assert.equal(getDomainAuthState("stop-first.test"), null, "recorded no outcome");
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
      assert.equal(getDomainAuthState("shut-first.test"), null, "the stopped walk recorded no outcome");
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
   * last successful read. The rows place a success before the pass, during it, between two failures, and on a walk that was stopped.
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

        await withProviderGuidePage(laterProvider, {}, deps);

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

      await withProviderGuidePage(provider, {}, deps);

      walkResults = {};

      assert.equal(armDeferredRetry(provider, "rejected", deps), true, "a later failed read arms the re-attempt again");

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "order-again": 3 }, "the re-attempt read the service its latest failure owed");
    });

    test("a stopped walk's partial read settles nothing: the re-attempt still reads the service", async () => {

      const provider = deferredProvider("order-stopped");

      enable(provider);

      startPrecaching(deps);

      await fire(PRECACHE_DELAY);

      // An on-demand discovery a refresh aborts mid-walk returns the partial read its walk had gathered.
      const controller = new AbortController();
      const stopping = deferredProvider("order-stopped", async (): Promise<DiscoveredChannel[]> => {

        controller.abort();

        return ONE_CHANNEL;
      });

      await withProviderGuidePage(stopping, { signal: controller.signal }, deps);

      walkResults = { "order-stopped": ONE_CHANNEL };

      await fire(PRECACHE_RETRY_DELAY);

      assert.deepEqual(attempts, { "order-stopped": 3 }, "the re-attempt read the service the aborted walk never settled");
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

      assert.deepEqual(await joined, ONE_CHANNEL, "a joiner meets the read's own channels");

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

  /* A read the user asks for - a service a filter change adds, in Service Setup or from the Channels tab - runs as soon as no other read holds the guard,
   * whatever is streaming, and holds for a login session, a lost browser or an impaired one. The rows queue reads directly through requestServiceReads and drive
   * each line of the queue's lifecycle: the run, the hand-off from a background read's release, a background pass yielding, the resume at a login's end and at
   * the first cycle's fire after a launch, a withdrawal, a shutdown, and the service filter's observer saving the list. Each requested service is registered as
   * a provider outside the enabled set unless the row says otherwise, so no cycle reads it.
   */
  describe("reads a user asks for", () => {

    // An empty configuration file held in memory. Initializing from it resets CONFIG, the persisted service list among it, to the defaults and writes nothing
    // anywhere, so a row that saves the list through the real port starts from no filter.
    const EMPTY_STORE: ConfigStore = {

      mutateConfigThen: async (fn) => fn({})(),
      readConfig: async () => ({ config: {}, parseError: false, readError: false })
    };

    // The line a requested read logs when a login session on screen holds the queue.
    const HOLDING = "Holding the requested guide reads: a login session is on screen.";

    /**
     * Runs a row's saves of the service list in a data directory of its own, so the process write reaches a real file store, and points the data directory back
     * at os.tmpdir() once the row ends and its directory is removed.
     * @param row - The row's saves.
     */
    async function inDataDir(row: () => Promise<void>): Promise<void> {

      await withTempDir(async (dir) => {

        initializeDataDir(dir);

        try {

          await row();
        } finally {

          initializeDataDir(os.tmpdir());
        }
      });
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

    test("a request with no browser connected queues nothing, since the next launch reads every enabled service", async () => {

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
      assert.equal(getDomainAuthState("req-busy.test")?.status, "verified", "and recorded its outcome");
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

      assert.equal(getDomainAuthState("req-stream.test")?.status, "verified", "the walk read to its end and recorded its outcome");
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

    test("the end of a login revalidates first and runs the held reads at the revalidation's release", async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const gate = Promise.withResolvers<DiscoveredChannel[]>();
      const sequence: string[] = [];

      mockGuideUrls = { "reval-first": "https://www.reval-first.test/guide" };
      mockProviders = {

        "req-after": deferredProvider("req-after", async (): Promise<DiscoveredChannel[]> => {

          sequence.push("req-after");

          return ONE_CHANNEL;
        }),
        "reval-first": deferredProvider("reval-first", async (): Promise<DiscoveredChannel[]> => {

          sequence.push("reval-first");

          return gate.promise;
        })
      };

      markDomainAuthRequired("reval-first.test");

      await startStubLogin();

      requestServiceReads(new Set(["req-after"]), deps);
      clearLoginState();

      // The login-end observer's order: the revalidation first, then the resume.
      const revalidation = revalidateDomainAuth("https://www.reval-first.test/login", deps);

      resumeRequestedReads(deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(sequence, ["reval-first"], "the revalidation took the guard and walked first, the held read waiting behind it");
      assert.ok(!info.mock.calls.some((call) => String(call.arguments[0]).includes("Deferring the post-login revalidation")), "and the revalidation deferred to nothing");

      gate.resolve(ONE_CHANNEL);

      await revalidation;
      await settle(SETTLE_TURNS);

      assert.deepEqual(sequence, [ "reval-first", "req-after" ], "the revalidation's release ran the held read");
      assert.equal(getDomainAuthState("reval-first.test")?.status, "verified", "and the read that confirmed the login cleared the flag");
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

      withdrawServiceReads(new Set([ "pick-first", "pick-second" ]));
      gate.resolve(ONE_CHANNEL);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, { "pick-first": 1, "pick-third": 1 }, "the unpicked service behind the walk was never read");
      assert.equal(getDomainAuthState("pick-first.test")?.status, "verified", "and the walk already under way finished and recorded its outcome");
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
          awaitProviderPageNotice,

          // The second lookup is the refresh's, and the refresh's handler joins the read in the same turn as its lookup.
          getProviderBySlug: (slug: string): ProviderModule | undefined => {

            if(++lookups === 2) {

              refreshLooked.resolve();
            }

            return mockProviders[slug];
          },
          isProviderPageHeld,
          joinBackgroundRead,
          precachingDeps: deps,
          recordDiscoveryOutcome,
          withProviderGuidePage: (walked, options): Promise<DiscoveredChannel[]> => withProviderGuidePage(walked, options, deps)
        });

        const server = app.listen(0, "127.0.0.1", () => listening.resolve());

        server.on("error", listening.reject);

        await listening.promise;

        const url = "http://127.0.0.1:" + String((server.address() as AddressInfo).port) + "/services/req-route/channels";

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

    test("a save that picks a service out of the no-filter state reads that service's guide through the filter's observer", async () => {

      mockProviders = { hulu: deferredProvider("hulu"), sling: deferredProvider("sling") };
      walkResults = { hulu: ONE_CHANNEL, sling: ONE_CHANNEL };

      await initializeConfiguration(undefined, EMPTY_STORE);

      setEnabledServices([]);
      setServiceFilterObserver((change): void => { applyServiceFilterPicks(change, deps); });

      try {

        await inDataDir(async () => {

          await mutateEnabledServices(["hulu"]);
        });

        await settle(SETTLE_TURNS);
      } finally {

        setServiceFilterObserver(() => { /* No observer between rows. */ });
      }

      assert.deepEqual(attempts, { hulu: 1 }, "the change the filter reported requested Hulu's read, and no other service's");
    });

    test("a save that clears every pick withdraws the read the pick queued and requests none", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      mockProviders = { hulu: deferredProvider("hulu"), sling: deferredProvider("sling") };
      walkResults = { hulu: ONE_CHANNEL, sling: ONE_CHANNEL };

      // Sling has a recorded login, so the no-filter set the cleared list falls back to admits it.
      markDomainAuth("sling.test");

      await initializeConfiguration(undefined, EMPTY_STORE);

      setEnabledServices([]);
      setServiceFilterObserver((change): void => { applyServiceFilterPicks(change, deps); });

      await startStubLogin();

      try {

        await inDataDir(async () => {

          await mutateEnabledServices(["hulu"]);
          await mutateEnabledServices([]);
        });
      } finally {

        setServiceFilterObserver(() => { /* No observer between rows. */ });
      }

      assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === HOLDING).length, 1,
        "the pick's request met the session once, and the clearing save requested nothing");

      clearLoginState();
      resumeRequestedReads(deps);

      await settle(SETTLE_TURNS);

      assert.deepEqual(attempts, {}, "the withdrawn read never ran, and no service the cleared filter admits was requested");
    });
  });
});

describe("runPrecacheCycle - deps threading through the internal precacheService call", () => {

  beforeEach(async () => {

    // A fresh clock per row, with the dependency set rebuilt around it, so a schedule this row arms is read on a ledger no earlier row wrote to.
    clock = new TestClock();
    deps = makeDeps(clock);

    windowSyncCalls = 0;
    mockGuideUrls = { "stub-revalidate": "https://www.stub-revalidate.test/guide" };
    mockProviders = { "stub-revalidate": makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL) };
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

    setEnabledServices(["stub-revalidate"]);

    startPrecaching(fakeDeps);

    assert.equal(clock.pending, 2, "startPrecaching armed the cycle and the tick on the injected clock");

    clock.advance(PRECACHE_DELAY);

    // Bounded macrotask drain: setImmediate always fires after the entire microtask queue - including continuations queued while draining - has emptied, so two
    // hops give ample margin for precacheService's full await chain (getCurrentBrowser -> newPage -> discoverChannels -> recordDiscoveryOutcome -> page.close ->
    // the window sync) to settle before we assert.
    await immediate();
    await immediate();

    assert.equal(getCurrentBrowserCalls, 1, "the cycle's internal precacheService call received the injected deps rather than defaultPrecachingDeps");
    assert.equal(getDomainAuthState("stub-revalidate.test")?.status, "verified", "the walk ran to completion against the stub browser, not a real launch");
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
      url: (): string => "https://www.stub-revalidate.test/guide"
    } as unknown as Page;

    stubBrowser = { newPage: async (): Promise<Page> => page } as unknown as Browser;

    const provider = {

      discoverChannels: async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL,
      guideUrl: "https://www.stub-revalidate.test/guide",
      handlesOwnNavigation: false,
      label: "Stub Navigate",
      slug: "stub-navigate",
      strategy: {}
    } as unknown as ProviderModule;

    await precacheService(provider, {}, deps);

    assert.equal(gotoCalls.length, 1, "the navigating provider drives exactly one goto");

    const firstGoto = gotoCalls[0];

    assert.ok(firstGoto, "the navigating provider recorded a goto call");
    assert.equal(firstGoto.url, "https://www.stub-revalidate.test/guide", "the goto targets the provider guide URL");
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
      url: (): string => "https://www.stub-revalidate.test/guide"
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
      url: (): string => "https://www.stub-revalidate.test/guide"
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
    const durable = [{ channelSelector: "Stub", name: "Stub", watchUrl: "https://www.stub-revalidate.test/watch/stub" }];
    const provider = makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL);

    (provider as { exportDurableLineup?: () => PersistedLineupChannel[] }).exportDurableLineup = (): PersistedLineupChannel[] => durable;

    await precacheService(provider, {}, deps);

    assert.deepEqual(persistedLineups, [{ channels: durable, slug: "stub-revalidate" }], "the walk's durable lineup reached the injected write");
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

    markDomainAuthRequired("stub-revalidate.test");

    const channels = await precacheService(makeStubProvider(async (): Promise<DiscoveredChannel[]> => ONE_CHANNEL), {}, rejectingDeps);

    // Let any rejection the call site failed to guard reach the process handler before the assertions read it.
    await immediate();
    await immediate();

    assert.deepEqual(channels, ONE_CHANNEL, "the walk returns its channels regardless of the write's fate");
    assert.equal(getDomainAuthState("stub-revalidate.test")?.status, "verified", "the outcome recording completed and marked the domain verified");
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

    return {

      discoverChannels,
      guideUrl: "https://www.stub-guide.test/guide",
      handlesOwnNavigation,
      label: "Stub Guide",
      slug: "stub-guide",
      strategy: {}
    } as unknown as ProviderModule;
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
     * the creator lives, in index.test.ts. A session that went back to creating the page itself would leave options here rather than the bare undefined its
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

    /* The open restores a minimized shared window, so the pass that returns it follows the creation - a pass begun before the open resolved would settle the
     * window ahead of the restore - and comes before anything the walk does to the page, so the window is on screen for the open and nothing after it. The row
     * reads every step into one record, so the order is observed rather than inferred from counts, and the cleanup pass closes that record.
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
});

/* An empty discovery walk is the failure this retry exists to answer: a rail or grid whose lazy content never populated inside the walk's budget leaves the provider
 * untunable for the life of the process. The session gives it one more attempt, but only when the page it left behind offers no explanation - a confirmed sign-in
 * wall or a standing consent banner explains the emptiness completely, and reloading past that evidence would replace a recordable diagnosis with a fresh,
 * undismissed banner.
 *
 * Every row here observes behavior rather than call counts where it can: what the page was asked to do, how many walks ran, and what the outcome hook was handed.
 */
describe("withProviderGuidePage - the empty-walk retry", () => {

  // The channels each successive walk returns, and the page operations the stub recorded. Reset per test.
  let walkResults: DiscoveredChannel[][] = [];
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

  /* Builds the stub page the retry rows run against. Its evaluate routes on the argument shape, mirroring the precaching.test.ts convention: a string array is the
   * CMP-detect probe, an object carrying maxDepth is the sign-in container collector, and anything else is the embed-gate probe, which reports a located gate by
   * returning a record rather than null. consentPresent flips the CMP probe so a page can be made to classify as a consent overlay; reloadFails makes the reload
   * throw the way a navigation timeout would. Every operation is recorded, which is how the rows below tell "reloaded once" apart from "never reloaded".
   */
  function makeRetryPage(options: { consentPresent?: boolean; reloadFails?: boolean } = {}): Page {

    return {

      $: async (): Promise<unknown> => null,
      close: async (): Promise<void> => { retryEvents.push("close"); },
      evaluate: async (_fn: unknown, arg?: unknown): Promise<unknown> => {

        if(Array.isArray(arg)) {

          return options.consentPresent ?? false;
        }

        return ((typeof arg === "object") && (arg !== null) && ("maxDepth" in arg)) ? [] : null;
      },
      evaluateOnNewDocument: async (): Promise<void> => { retryEvents.push("mute"); },
      goto: async (): Promise<void> => { retryEvents.push("goto"); },
      isClosed: (): boolean => false,
      reload: async (): Promise<void> => {

        retryEvents.push("reload");

        if(options.reloadFails) {

          throw new Error("Navigation timeout of 10000 ms exceeded");
        }
      },
      url: (): string => "https://www.stub-guide.test/guide"
    } as unknown as Page;
  }

  /* Builds a provider whose successive walks hand back walkResults in order, counting each one. authWallIndicators, when set, makes the classifier report an
   * authentication wall off the stub page's own hostname without any DOM to probe.
   */
  function retryProvider(options: { handlesOwnNavigation?: boolean; wallIndicators?: boolean } = {}): ProviderModule {

    return {

      ...(options.wallIndicators === true ? { authWallIndicators: { hosts: ["stub-guide.test"] } } : {}),
      discoverChannels: async (): Promise<DiscoveredChannel[]> => {

        const result = walkResults[walks] ?? [];

        walks++;

        return result;
      },
      guideUrl: "https://www.stub-guide.test/guide",
      handlesOwnNavigation: options.handlesOwnNavigation ?? false,
      label: "Stub Guide",
      slug: "stub-guide",
      strategy: {}
    } as unknown as ProviderModule;
  }

  // The outcome hook every row installs: records what it was handed so the assertions can read the whole call history rather than one flag.
  const afterWalk = async (_page: Page, channels: DiscoveredChannel[], classification?: BlockedPageClassification): Promise<void> => {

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
      discoverChannels: async (): Promise<DiscoveredChannel[]> => {

        walks++;
        controller.abort();

        return [];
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
     * off the clock's ledger - one per walk, each at the full budget - and then fires the retry's own, which is the deadline that has to be the live one: the
     * first walk's was disposed when that walk settled, so the next deadline the clock holds is the retry's.
     */
    const hang = Promise.withResolvers<DiscoveredChannel[]>();

    stubBrowser = { newPage: async (): Promise<Page> => makeRetryPage() } as unknown as Browser;

    // The first walk answers immediately and empty, which is what earns the retry; the second hangs, so the retry's own deadline is the one that decides.
    const provider = {

      ...retryProvider(),
      discoverChannels: async (): Promise<DiscoveredChannel[]> => {

        walks++;

        return (walks === 1) ? [] : hang.promise;
      }
    } as unknown as ProviderModule;

    const pending = withProviderGuidePage(provider, { afterWalk }, deps);

    await settle(SETTLE_TURNS);

    assert.equal(walks, 2, "the empty first walk earned its retry");
    assert.deepEqual(clock.requested, [ WALK_BUDGET, WALK_BUDGET ], "each walk armed a deadline of its own, both at the full budget");
    assert.equal(clock.pending, 1, "only the retry's deadline is still live - the first walk's was disposed when that walk settled");

    assert.ok(clock.advanceToNext(), "the clock stepped to the retry's deadline");
    assert.ok(retryEvents.includes("close"), "the retry's lapse closes the page");

    await assert.rejects(pending, DiscoveryWalkTimeoutError, "and the retry's lapse is what the session rejects with");

    hang.resolve([]);
  });
});
