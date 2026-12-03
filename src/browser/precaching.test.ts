/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * precaching.test.ts: Unit tests for the precaching scheduler's launch request and the discovery-outcome recorder in precaching.ts. The module exports
 * startPrecaching (the launch's request tested here), stopPrecaching (the shutdown-time canceller), precacheService (the per-service primitive), and
 * recordDiscoveryOutcome (the discovery-outcome policy, covered by the matrix below with the login verdict each case returns and the read order an accepted
 * walk takes, beside the deferred re-attempt's failure line for a walk that ran past its budget). startPrecaching reads nothing about which services are in
 * use - the cycle reads that when it fires - so the rows here cover what a launch arms: one cycle at the settle delay and one periodic tick, each replaced by
 * the next launch's.
 *
 * requestPrecache's merge logic - the isGracefulShutdown() drop and the merge into a pending cycle - and the cycle's own gates, the precacheInProgress guard's
 * hand-off among them, are covered in the sibling precaching.revalidation.test.ts, along with the full runPrecacheCycle/precacheService flow driven through the
 * PrecachingDeps injection point. The unit tests here lock what a launch arms, so that a refactor of the request cannot silently regress it.
 *
 * One row drives withProviderGuidePage for the page preparation the walk runs before its load. The walk resolves its guide's profile from the guide URL, so the row
 * names a guide on a registered provider's domain and sets a stub preparer on that provider's strategy entry for the row's duration, the entry the registry
 * already holds, since the provider declares no preparer of its own and the registry has no registration call. The withBackgroundPage rows read the shared page
 * helper beneath that walk: its record of the holders it holds pages for, taken before the browser acquisition and given back on every exit, the notice a
 * release or a background read gives, the waits on that notice, a background read's join and its settlement, the signal it hands the page creator, and the load
 * and overlay options a caller other than the walk sets. The precacheService rows run a walk over a provider built on a real cache and the shared draft walk,
 * and read the lineup it holds while the walk runs and after.
 *
 * The site's login check rows read what the end of a login on a site no provider owns does with the site's needs-login flag: each of the check's exits, run
 * through the real page helper and the real sign-in watch over a scripted page. A sign-in row's check, the same check keyed on a record no provider's module
 * names, is read beside them on the same harness: what it reads, the signed-in markers its reads look for, what it records and logs, the warning a reading of
 * Paramount+'s listed channel that finds no marker and no control logs, which observer hears it, its gates in the request's turn and again after a wait for
 * another page of its record, and the newest-check rule and the shutdown that silence it. Its wait for that page, and a provider's check's in
 * the requested run, are read beside a page declaring an automatic login's hold, which the check waits through, and beside one declaring none, as a session
 * renewal's, which lapses the check at its own bound.
 *
 * The background check of linked channel websites is read on the same harness, through the page session it shares with a person's check: which sites it
 * reads and when, what each of their own answers writes and warns, the write a change to the site's state during the reading drops, the gates that hold it
 * back, and what ends its reading or the check, a stream, a requested read, a person's check and the shutdown's stop among them.
 *
 * The rows that fire the scheduler's timers inside a stream's context read the context each fire runs in rather than what the cycle walks. A launch is usually
 * requested by a stream's tune, so the scheduler's timers can be armed inside that tune's context, and each of these rows fires one of them - the cycle, the
 * deferred re-attempt, and the periodic tick - inside a stream's context and reads the stream ID the fired timer's first dependency call sees.
 */
import type { AuthWallIndicators, DiscoveredChannel, GuideLineup, LoginVerdict, Nullable, ProviderModule, ResolvedChannel, SignIn, SignInSubject } from
  "../types/index.ts";
import type { Browser, HTTPResponse, Page } from "puppeteer-core";
import { DISCOVERY_WALK_TIMEOUT, walkIntoDraft } from "./tuning/shared.ts";
import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS } from "./navigation.ts";
import { DiscoveryWalkTimeoutError, __internalForTests, armDeferredRetry, armFlaggedRowReading, awaitBackgroundPageNotice, checkLinkedSites, defaultPrecachingDeps,
  heldPageWaitMs, isBackgroundPageHeld, joinBackgroundRead, precacheService, recordDiscoveryOutcome, requestAutomaticLoginCheck, requestLoginCheck,
  requestServiceReads, setAutomaticLoginCheckObserver, setLoginCheckObserver, startPrecaching, stopPrecaching, withBackgroundPage,
  withProviderGuidePage } from "./precaching.ts";
import { EvaluateTimeoutError, LOG, formatProseDuration, getStreamId, runWithStreamContext } from "../utils/index.ts";
import type { GuideWalk, LoginCheck, PrecachingDeps } from "./precaching.ts";
import { SIGN_IN_PAGE_RULE, SIGN_IN_WATCH_SPAN_MS, readSignInPage } from "./signInState.ts";
import type { SignInPageView, SignInWordKind } from "./signInState.ts";
import { TestClock, settle, settleUntil } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearLoginState, setLoginDeps, startLoginMode } from "./login.ts";
import { clearSignInNeedsLogin, endTvEverywhereLogin, getLinkEntry, getSignInState, liftTvEverywhereLoginEnd, markSignInNeedsLogin, markSignInVerified,
  noteTvEverywhereLoginProvider, recordLoginAttempt, subscribeToHealth } from "../config/health.ts";
import { getServiceOrder, isChannelWebsite, setServiceOrder } from "../config/services.ts";
import { makeFakePage, makePageResponse, nthOf } from "../testing.helpers.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureImpairment } from "./index.ts";
import type { HealthEvent } from "../config/health.ts";
import type { ListedSubjectChannels } from "../config/userChannels.ts";
import type { PersistedLineupChannel } from "../config/providerLineups.ts";
import type { ProviderChannelCache } from "./tuning/cache.ts";
import type { StreamRegistryEntry } from "../streaming/registry.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createProviderChannelCache } from "./tuning/cache.ts";
import { format } from "node:util";
import { getEventListeners } from "node:events";
import { getProviderForSignIn } from "./channelSelection.ts";
import { getSignIn } from "../providers/index.ts";
import { huluProvider } from "../providers/hulu/tuning.ts";
import { makeSignIn } from "../providers/index.helpers.ts";
import { mutateProfiles } from "../config/userProfiles.ts";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";

// The reference instant every clock in this file counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

// The teardown for the health store establishment the discovery-outcome rows hold, assigned by that describe's setup.
let disposeHealthStore: () => Promise<void>;

// The lineup writes the recorder issues, captured by the injected port below so each case can assert what was persisted without touching a real file.
let persistedLineups: { channels: PersistedLineupChannel[]; slug: string }[] = [];

// What the store holds for the provider under test, answered by the injected port below. A row states the saved lineup the plausibility guard measures against by
// assigning here, so no case needs a file or the real store.
let savedLineup: Nullable<PersistedLineupChannel[]> = null;

/* The injected deps the recorder runs against. recordDiscoveryOutcome reaches the lineup store's members of PrecachingDeps and the clock its page classification
 * and its page read run on, and nothing else, so the double-cast documents that this stub covers the recorder's slice of the port rather than the whole surface,
 * matching the makeProvider convention below. The rows' pages answer every read at once, so each bound the classification or the read arms on the clock is
 * disposed as its read settles.
 */
const recorderDeps = {

  clock: new TestClock(),
  getPersistedLineup: (): Nullable<PersistedLineupChannel[]> => savedLineup,
  persistProviderLineup: async (slug: string, channels: PersistedLineupChannel[]): Promise<void> => {

    persistedLineups.push({ channels, slug });
  }
} as unknown as PrecachingDeps;

/**
 * A sign-in page view at an address, loaded and carrying no evidence, which a page a row reads for its sign-in answers unless the row scripts another.
 * @param url - The page's address.
 * @returns The view.
 */
function blankViewAt(url: string): SignInPageView {

  const { host, pathname } = new URL(url);

  return { controls: [], host, loaded: true, marked: false, markedOut: false, path: pathname };
}

describe("startPrecaching", () => {

  // The delay the scheduler waits before the cycle runs, mirroring the module-private PRECACHE_DELAY in precaching.ts so the ledger below reads as a number the
  // row states rather than one it imports.
  const PRECACHE_DELAY_MS = 5000;

  // The interval of the periodic tick each launch restarts, mirroring the module-private PRECACHE_INTERVAL in precaching.ts the same way.
  const PRECACHE_INTERVAL_MS = 21600000;

  // The delay before the deferred re-attempt fires, mirroring the module-private PRECACHE_RETRY_DELAY in precaching.ts the same way.
  const PRECACHE_RETRY_DELAY_MS = 300000;

  let originalEnabled: string[];

  beforeEach(() => {

    // The cycle reads the running service list when it fires, so each row starts from no list and states the one it needs.
    originalEnabled = getServiceOrder();
    setServiceOrder([]);
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);

    // Drain whatever a row left scheduled, so a pending cycle or tick cannot outlive the test that armed it. A no-op when nothing is pending.
    stopPrecaching();
  });

  test("arms one cycle at the settle delay and one periodic tick, whatever the enabled set holds", () => {

    /* The launch reads nothing about which services are in use - the cycle reads that when it fires - so with no list and no login state on record the launch
     * still arms its cycle and its tick. The clock's ledger proves the arms without firing them: firing the cycle is precaching.revalidation.test.ts's job, which
     * drives it on a TestClock through injected PrecachingDeps, so this row stops at the arms.
     */
    const clock = new TestClock();

    startPrecaching({ ...defaultPrecachingDeps, clock });

    assert.equal(clock.pending, 2, "the cycle and the tick are armed on the injected clock");
    assert.deepEqual(clock.requested, [ PRECACHE_DELAY_MS, PRECACHE_INTERVAL_MS ], "the cycle waits the settle delay and the tick the interval");

    stopPrecaching();

    assert.equal(clock.pending, 0, "the stop drained both off the clock");
  });

  test("a repeated launch leaves one cycle and one tick pending, so the tick runs from the latest launch alone", () => {

    // A relaunch inside the settle delay re-arms the cycle and the tick, and each write disposes the timer it replaces, so a process relaunched any number of
    // times holds one tick rather than one per launch.
    const clock = new TestClock();
    const deps = { ...defaultPrecachingDeps, clock };

    startPrecaching(deps);
    clock.advance(PRECACHE_DELAY_MS / 2);
    startPrecaching(deps);

    assert.deepEqual(clock.requested, [ PRECACHE_DELAY_MS, PRECACHE_INTERVAL_MS, PRECACHE_DELAY_MS, PRECACHE_INTERVAL_MS ], "each launch armed a cycle and a tick");
    assert.equal(clock.pending, 2, "and the second launch's replaced the first's rather than standing beside them");
  });

  /**
   * Builds a shutdown check that answers no shutdown and records the stream ID each call reads. The check is the first dependency a precache request, a fired
   * cycle and a fired re-attempt each reach, so the record reads, call by call, the context each of them ran in.
   * @param observed - The record each call appends its stream ID to.
   * @returns The shutdown check to inject.
   */
  function recordingShutdownCheck(observed: (string | undefined)[]): () => boolean {

    return (): boolean => {

      observed.push(getStreamId());

      return false;
    };
  }

  test("fires the cycle outside the stream context it was armed in", async () => {

    /* The row arms the cycle inside a tune's stream context and advances the clock there too. The test clock runs a timer's callback inside the advance, so the
     * fire inherits the tune's context unless the scheduler's callback leaves it. The launch's and the request's shutdown checks read the tune's ID, which proves
     * the context was live when the cycle was armed; the browser check then reports no browser, which ends the fired cycle before any walk.
     */
    const clock = new TestClock();
    const observed: (string | undefined)[] = [];

    await runWithStreamContext({ streamId: "tune-cycle" }, async () => {

      startPrecaching({ ...defaultPrecachingDeps, clock, isBrowserConnected: (): boolean => false, isGracefulShutdown: recordingShutdownCheck(observed) });
      clock.advance(PRECACHE_DELAY_MS);
    });

    assert.deepEqual(observed, [ "tune-cycle", "tune-cycle", undefined ], "the launch and its request read the tune's context, and the fired cycle read none");
  });

  test("fires the periodic tick outside the stream context it was armed in", async () => {

    /* The tick is armed beside the cycle, inside the same tune's context, and the row fires it there too. Its fire makes the launch's request again, so its first
     * dependency calls are the launch's and the request's shutdown checks, and each reads no stream context. The cycle that fires first ends at its browser
     * check, and the row reads only what the tick's fire saw.
     */
    const clock = new TestClock();
    const observed: (string | undefined)[] = [];
    let tickObserved: (string | undefined)[] = [];

    await runWithStreamContext({ streamId: "tune-tick" }, async () => {

      startPrecaching({ ...defaultPrecachingDeps, clock, isBrowserConnected: (): boolean => false, isGracefulShutdown: recordingShutdownCheck(observed) });
      clock.advance(PRECACHE_DELAY_MS);

      const beforeTick = observed.length;

      clock.advance(PRECACHE_INTERVAL_MS - PRECACHE_DELAY_MS);
      tickObserved = observed.slice(beforeTick);
    });

    assert.deepEqual(tickObserved, [ undefined, undefined ], "the fired tick's launch and request read no stream context");
  });

  test("fires the deferred re-attempt outside any stream context, whatever context the clock fires it in", async () => {

    /* The same shape one timer further on. The cycle walks one service whose guide page never finishes loading, which leaves the service unsettled and arms the
     * re-attempt. The browser is then taken away, so the fired re-attempt stops at its browser check once its first dependency call, the shutdown check, has
     * recorded the context it ran in. The cycle itself runs outside any stream context, so the re-attempt is armed with none; the test clock fires each callback
     * in the context of the advance that fires it, and every advance here runs inside the tune's context, so the fire inherits it unless its own callback leaves it.
     */
    const clock = new TestClock();
    const observed: (string | undefined)[] = [];
    let browserConnected = true;
    let retryObserved: (string | undefined)[] = [];

    const { page } = makeFakePage({

      clock,
      onEvaluateOnNewDocument: (registration): void => { registration.resolve({ identifier: "script" }); },
      onGoto: (call): void => { call.reject(Object.assign(new Error("Navigation timeout of 10000 ms exceeded"), { name: "TimeoutError" })); }
    });

    const stub = {

      guideUrl: "https://www.context-retry.test/guide",
      handlesOwnNavigation: false,
      label: "Context Retry",
      slug: "context-retry",
      strategy: {}
    };
    const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;

    const deps: PrecachingDeps = {

      ...defaultPrecachingDeps,
      clock,
      createDiscoveryPage: async (): Promise<Page> => page,
      emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      getProviderBySlug: (): ProviderModule => provider,
      getProviderForSignIn: (): ProviderModule => provider,
      getProviderSlugs: (): string[] => ["context-retry"],
      isBrowserConnected: (): boolean => browserConnected,
      isGracefulShutdown: recordingShutdownCheck(observed),
      registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      startOverlayHandling: async (): Promise<void> => { /* The overlay poll is not under test here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
      unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ }
    };

    setServiceOrder(["context-retry"]);

    await runWithStreamContext({ streamId: "tune-retry" }, async () => {

      startPrecaching(deps);
      clock.advance(PRECACHE_DELAY_MS);

      await settle();

      const beforeRetry = observed.length;

      browserConnected = false;
      clock.advance(PRECACHE_RETRY_DELAY_MS);
      retryObserved = observed.slice(beforeRetry);
    });

    assert.ok(clock.requested.includes(PRECACHE_RETRY_DELAY_MS), "the unsettled service armed the re-attempt");
    assert.deepEqual(retryObserved, [undefined], "the fired re-attempt read no stream context");
  });
});

describe("recordDiscoveryOutcome", () => {

  beforeEach(async () => {

    persistedLineups = [];
    savedLineup = null;

    // Establishing the health store on a clock seeded at BASE_TIME_MS is what makes the marks below stamp a fixed instant and their debounced flush arm on virtual
    // time, so nothing writes to a real data directory after the row, and each test's store is its own, so state from one scenario cannot color another.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock(BASE_TIME_MS));
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  /* Builds a minimal ProviderModule carrying only the fields recordDiscoveryOutcome reads (exportDurableLineup, guideUrl, label, slug, validatePrecache, and the
   * wall on its sign-in record). The double-cast documents that the recorder's contract touches this subset, not the full provider surface.
   */
  function makeProvider({ wall, ...overrides }: { exportDurableLineup?: () => Nullable<PersistedLineupChannel[]>; guideUrl: string; slug?: string;
    validatePrecache?: (channels: DiscoveredChannel[]) => boolean; wall?: AuthWallIndicators; }): ProviderModule {

    const stub = { label: "Stub Service", slug: "stub-service", ...overrides };

    return { ...stub, signIn: makeSignIn(stub, (wall === undefined) ? {} : { wall }) } as unknown as ProviderModule;
  }

  /* Builds a Page stub whose evaluate routes on the argument shape, mirroring the consent.test.ts stub convention: a string array is the CMP-detect probe, an
   * object with a `gate` key is the embed-gate probe, and an object with a `maxDepth` key is the sign-in container collector. The classifier reaches these probes
   * only when no provider indicator already decided. The sign-in page function, which a walk the validator rejects reads, is answered by the row's read, a
   * view at the page's own address carrying no evidence unless the row scripts another.
   */
  function makePage(url: string, router: (arg: unknown) => unknown = (): unknown => false,
    read: () => Promise<SignInPageView> = async (): Promise<SignInPageView> => blankViewAt(url)): Page {

    return {

      $: async (): Promise<unknown> => null,
      evaluate: async (fn: unknown, arg?: unknown): Promise<unknown> => ((fn === readSignInPage) ? read() : router(arg)),
      url: (): string => url
    } as unknown as Page;
  }

  // A complete walk of a single discovered channel for the non-empty scenarios, and the walk that found nothing for the empty ones.
  const NO_CHANNELS: GuideWalk = { channels: [], complete: false };
  const ONE_CHANNEL: GuideWalk = { channels: [{ channelSelector: "Stub", name: "Stub" }], complete: true };

  test("an empty result classified as an auth wall marks the provider's sign-in needs-sign-in and warns with the remedy", async (t) => {

    /* Traced path: channels.length === 0 -> classifyBlockedPage returns authWall via the provider host indicator -> the recorder's authWall case hands
     * recordSignInVerdict a logged-out verdict for the provider's sign-in and emits the WARN. Dropping the mark would leave the state read null; dropping the WARN
     * drops the operator signal this warning exists to provide.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const provider = makeProvider({ guideUrl: "https://www.case-wall.test/guide", wall: { hosts: ["auth.case-wall.test"] } });

    const verdict = await recordDiscoveryOutcome(provider, NO_CHANNELS, makePage("https://auth.case-wall.test/login"), recorderDeps);

    assert.equal(verdict, "loggedOut", "the login wall reads as logged out");
    assert.deepEqual(getSignInState({ id: "stub-service", kind: "signIn" }), { status: "needsLogin", timestamp: BASE_TIME_MS }, "sign-in marked needs-sign-in");
    assert.equal(warn.mock.calls.length, 1, "exactly one WARN");

    // The line is read as the logger renders it, so a format argument missing for any mention of the service shows as a raw specifier.
    const [ message, ...args ] = warn.mock.calls[0]?.arguments ?? [];

    assert.equal(format(message, ...args), "Stub Service returned no channels because it needs you to log in (the landed URL matches the provider's login page " +
      "host at auth.case-wall.test/login instead of the requested www.case-wall.test/guide). Log in to Stub Service from the alert at the top of PrismCast's web " +
      "page, or from any Stub Service channel's login icon in the channel table.", "names the service, the evidence and the remedy");
  });

  test("an empty result classified as a consent overlay warns but never marks auth state", async (t) => {

    /* Traced path: channels.length === 0 -> no indicators -> consentOverlayPresent's CMP probe (the string-array evaluate) returns true -> consentOverlay case.
     * The scenario asserts that the case logs WARN and reaches no health mutator - a mutation that marked needs-sign-in here would trip the null read.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const provider = makeProvider({ guideUrl: "https://www.case-consent.test/guide" });
    const page = makePage("https://www.case-consent.test/guide", (arg) => Array.isArray(arg));

    assert.equal(await recordDiscoveryOutcome(provider, NO_CHANNELS, page, recorderDeps), "unconfirmed", "a consent overlay confirms nothing");
    assert.equal(getSignInState({ id: "stub-service", kind: "signIn" }), null, "no auth state change on a consent overlay");
    assert.equal(warn.mock.calls.length, 1, "the overlay is reported at WARN");
  });

  test("an empty result classified as a provider page asking a person for something besides a login marks the sign-in carrying the ask and reads as logged out",
    async (t) => {

      /* Traced path: channels.length === 0 -> classifyBlockedPage returns authWall carrying the ask through the provider's declared ask page -> the recorder's
       * authWall case marks the provider's sign-in with that ask and warns in the login wall's own words, the evidence naming the page.
       */
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-ask.test/guide",
        wall: { askPages: [{ ask: "zipCode", page: "www.case-ask.test/onboarding/zipcode" }] } });

      const verdict = await recordDiscoveryOutcome(provider, NO_CHANNELS, makePage("https://www.case-ask.test/onboarding/zipcode?step=1"), recorderDeps);

      assert.equal(verdict, "loggedOut", "the ask page reads as logged out");
      assert.deepEqual(getSignInState({ id: "stub-service", kind: "signIn" }), { ask: "zipCode", status: "needsLogin", timestamp: BASE_TIME_MS },
        "the mark carries the ask");

      const [ message, ...args ] = warn.mock.calls[0]?.arguments ?? [];

      assert.equal(format(message, ...args), "Stub Service returned no channels because it needs you to log in (the landed URL matches a provider page that needs a " +
        "person at www.case-ask.test/onboarding/zipcode). Log in to Stub Service from the alert at the top of PrismCast's web page, or from any Stub Service " +
        "channel's login icon in the channel table.", "the warning reads as a login wall's, its evidence naming the page");
    });

  test("an empty result classified unknown changes no state, does not warn, and names the page at debug", async (t) => {

    /* Traced path: channels.length === 0 -> no indicators, no consent, no sign-in containers (the collector probe returns []) -> unknown case: debug-only, no
     * mutation. An unexplained empty walk is not evidence of anything, and its debug line names the page the read landed on, without its query.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const provider = makeProvider({ guideUrl: "https://www.case-unknown.test/guide" });
    const page = makePage("https://www.case-unknown.test/guide", (arg) => {

      // The CMP probe (string array) reports no banner; the embed-gate probe reports no gate; the collector reports no containers.
      if(Array.isArray(arg)) {

        return false;
      }

      return ((typeof arg === "object") && (arg !== null) && ("maxDepth" in arg)) ? [] : null;
    });

    assert.equal(await recordDiscoveryOutcome(provider, NO_CHANNELS, page, recorderDeps), "unconfirmed", "a page that explains nothing confirms nothing");
    assert.equal(getSignInState({ id: "stub-service", kind: "signIn" }), null, "no auth state change on unknown");
    assert.equal(warn.mock.calls.length, 0, "no WARN on unknown");
    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ "precache", "%s returned no channels and the page at %s did not classify as a login wall or " +
      "consent overlay; leaving its sign-in state unchanged.", "Stub Service", "www.case-unknown.test/guide" ]], "the debug line names the service and the page");
  });

  test("an empty result whose page shows a TV provider link classifies unknown as before, its page never read for the link", async (t) => {

    /* A guide read never asks the classification for a channel website's link, so a page showing one beside nothing else the classification recognizes reads as
     * it would with no link arm: unknown, with no mark. The sign-in page function answers the link for every read, so any read of it is the link read.
     */
    t.mock.method(LOG, "debug", () => { /* The unknown page's debug line is not under test here. */ });

    const url = "https://www.case-link.test/guide";
    const provider = makeProvider({ guideUrl: url });
    let reads = 0;
    const page = makePage(url, (arg) => (Array.isArray(arg) ? false : (((typeof arg === "object") && (arg !== null) && ("maxDepth" in arg)) ? [] : null)),
      async (): Promise<SignInPageView> => {

        reads++;

        return { ...blankViewAt(url), controls: [["providerOut"]] };
      });

    assert.equal(await recordDiscoveryOutcome(provider, NO_CHANNELS, page, recorderDeps), "unconfirmed", "the page explains nothing");
    assert.equal(getSignInState({ id: "stub-service", kind: "signIn" }), null, "and marks nothing");
    assert.equal(reads, 0, "the link is never read");
  });

  test("a non-empty result with no validatePrecache marks the sign-in verified (today's semantics)", async () => {

    // Traced path: channels.length > 0 -> the !provider.validatePrecache disjunct -> a confirmed verdict to recordSignInVerdict. This is the verified mark.
    const provider = makeProvider({ guideUrl: "https://www.case-plain.test/guide" });

    assert.equal(await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-plain.test/guide"), recorderDeps), "confirmed",
      "an accepted walk confirms the login");

    assert.deepEqual(getSignInState({ id: "stub-service", kind: "signIn" }), { status: "verified", timestamp: BASE_TIME_MS }, "verified without a validator");
  });

  test("a non-empty result passing validatePrecache marks the sign-in verified", async () => {

    // Traced path: channels.length > 0 -> validatePrecache returns true -> a confirmed verdict to recordSignInVerdict.
    const provider = makeProvider({ guideUrl: "https://www.case-validated.test/guide", validatePrecache: (): boolean => true });

    assert.equal(await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-validated.test/guide"), recorderDeps), "confirmed",
      "a walk the validator accepts confirms the login");

    assert.deepEqual(getSignInState({ id: "stub-service", kind: "signIn" }), { status: "verified", timestamp: BASE_TIME_MS }, "verified through the validator");
  });

  test("an accepted walk's verified mark leaves the record of an automatic login attempt on the sign-in standing", async () => {

    // Only a confirmed login check lifts a record, so the verified mark the recorder makes, which replaces the sign-in's state whole, leaves it as it stands.
    const provider = makeProvider({ guideUrl: "https://www.case-attempt.test/guide" });

    assert.equal(await recordLoginAttempt(provider.signIn), true, "precondition: the record landed");
    assert.equal(await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-attempt.test/guide"), recorderDeps), "confirmed",
      "precondition: the walk confirmed the login");
    assert.equal(getSignInState({ id: "stub-service", kind: "signIn" })?.status, "verified", "precondition: the walk marked the sign-in verified");
    assert.equal(await recordLoginAttempt(provider.signIn), false, "and the record still stands");
  });

  test("a non-empty result failing validatePrecache leaves a standing needs-sign-in flag when its page decides nothing", async () => {

    /* Traced path: channels.length > 0 -> validatePrecache returns false -> the validator-rejected arm, whose read of a page carrying no evidence writes no auth
     * state. Channels came back without proof of paid access, which says nothing about the login the flag reports, so the flag stands until a confirmed login,
     * a page showing the service signed in among them, or the user's dismissal. A clear on this arm would drop the flag, and the alert with it, on a free-tier
     * read for a service the user has not logged in to.
     */
    const provider = makeProvider({ guideUrl: "https://www.case-unproven.test/guide", validatePrecache: (): boolean => false });

    markSignInNeedsLogin({ id: "stub-service", kind: "signIn" });

    assert.equal(await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-unproven.test/guide"), recorderDeps), "unconfirmed",
      "a walk the validator rejects, on a page that decides nothing, confirms nothing");

    assert.deepEqual(getSignInState({ id: "stub-service", kind: "signIn" }), { status: "needsLogin", timestamp: BASE_TIME_MS }, "the needs-sign-in entry stands");
  });

  test("a non-empty result failing validatePrecache never deletes a verified entry when its page decides nothing", async () => {

    /* Traced path: channels.length > 0 -> validatePrecache returns false -> the validator-rejected arm, whose read of a page carrying no evidence writes no auth
     * state. A Sling free-tier walk after a legitimate verified tune leaves the green state alone while its page decides nothing.
     */
    const provider = makeProvider({ guideUrl: "https://www.case-keeps-verified.test/guide", validatePrecache: (): boolean => false });

    markSignInVerified({ id: "stub-service", kind: "signIn" });

    await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-keeps-verified.test/guide"), recorderDeps);

    assert.deepEqual(getSignInState({ id: "stub-service", kind: "signIn" }), { status: "verified", timestamp: BASE_TIME_MS }, "verified state untouched");
  });

  test("a non-empty result failing validatePrecache on an unknown sign-in changes nothing when its page decides nothing", async () => {

    // Traced path: the validator-rejected arm with no standing entry - its read of a page carrying no evidence writes no auth state, so the sign-in stays unknown
    // rather than turning verified.
    const provider = makeProvider({ guideUrl: "https://www.case-still-unknown.test/guide", validatePrecache: (): boolean => false });

    await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-still-unknown.test/guide"), recorderDeps);

    assert.equal(getSignInState({ id: "stub-service", kind: "signIn" }), null, "unknown stays unknown");
  });

  test("a non-empty result persists the walk's channel identities through the injected port", async () => {

    /* Traced path: the non-empty arm's lineup write for a provider with no exportDurableLineup hook. The recorder falls back to the walk's own channels projected
     * onto identity rows, so a provider that tunes in-page contributes a lineup with no watch URL in it - the shape that makes the persisted store inert for
     * in-page-tuning platforms rather than conditionally skipped.
     */
    const provider = makeProvider({ guideUrl: "https://www.case-identity-lineup.test/guide", slug: "case-identity-lineup" });

    await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-identity-lineup.test/guide"), recorderDeps);

    assert.deepEqual(persistedLineups, [{ channels: [{ channelSelector: "Stub", name: "Stub" }], slug: "case-identity-lineup" }],
      "the walk's identities are persisted under the provider's slug, with no watch URL");
  });

  test("a non-empty result prefers the provider's own durable lineup over the walk's identities", async () => {

    // Traced path: the non-empty arm with an exportDurableLineup hook present. Which fields survive a browser session is provider knowledge, so the hook's answer
    // wins outright - dropping the preference would silently strip every watch URL out of the store and reduce the feature to a suggestion list.
    const durable = [{ channelSelector: "Stub", name: "Stub", watchUrl: "https://www.case-durable-lineup.test/watch/stub" }];
    const provider = makeProvider({ exportDurableLineup: (): PersistedLineupChannel[] => durable, guideUrl: "https://www.case-durable-lineup.test/guide",
      slug: "case-durable-lineup" });

    await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-durable-lineup.test/guide"), recorderDeps);

    assert.deepEqual(persistedLineups, [{ channels: durable, slug: "case-durable-lineup" }], "the provider's durable rows are what reach the store");
  });

  test("a non-empty result the validator rejects persists nothing", async () => {

    /* Traced path: the validator-rejected arm, which returns without reaching the lineup write. The store replaces a provider's slice wholesale, so a walk the
     * provider itself judges untrustworthy - Sling's free-tier lineup read without a paid subscription is the case that produces one - could shrink a fuller slice
     * an accepted walk wrote earlier, dropping channels out of the cold-listing fallback and taking their durable watch URLs with them.
     */
    const provider = makeProvider({ guideUrl: "https://www.case-rejected-lineup.test/guide", slug: "case-rejected-lineup",
      validatePrecache: (): boolean => false });

    await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-rejected-lineup.test/guide"), recorderDeps);

    assert.deepEqual(persistedLineups, [], "a rejected walk never reaches the lineup store");
  });

  test("an empty result persists nothing at all", async () => {

    // Traced path: the empty arm returns before the lineup write. A walk that found nothing is not evidence that the provider has no channels, and letting it
    // reach the store would erase the very hints a failed discovery most needs - the store's own empty-array guard is the second line, this is the first.
    const provider = makeProvider({ guideUrl: "https://www.case-empty-lineup.test/guide", slug: "case-empty-lineup" });

    await recordDiscoveryOutcome(provider, NO_CHANNELS, makePage("https://www.case-empty-lineup.test/guide"), recorderDeps);

    assert.deepEqual(persistedLineups, [], "an empty walk never reaches the lineup store");
  });

  /* The store replaces a provider's slice wholesale, so the recorder decides in front of it whether a walk is a complete enough read of the guide to stand in for
   * the lineup already on file. The rows here drive that decision from both sides of the threshold: what a walk holds, what the store holds, and which of the two
   * survives.
   */
  describe("the saved-lineup plausibility guard", () => {

    /**
     * Builds a complete walk of the requested size. The guard reads only the count, so the rows below vary that and nothing else.
     * @param count - How many channels the walk returned.
     * @returns The synthetic walk.
     */
    function walkOf(count: number): GuideWalk {

      const channels = Array.from({ length: count }, (_unused, index) => ({ channelSelector: "Walk" + String(index), name: "Walk " + String(index) }));

      return { channels, complete: true };
    }

    /**
     * Builds a saved lineup of the requested size, standing in for what the store already holds for the provider.
     * @param count - How many channels are on file.
     * @returns The synthetic saved lineup.
     */
    function savedOf(count: number): PersistedLineupChannel[] {

      return Array.from({ length: count }, (_unused, index) => ({ channelSelector: "Saved" + String(index), name: "Saved " + String(index) }));
    }

    test("a walk holding a small fraction of the saved lineup is withheld and reported, and still marks the sign-in verified", async (t) => {

      /* The failure this guard answers, in one row: a screenful read off a virtualized guide, twelve rows against the hundred and twenty-nine on file. Persisting
       * it would replace the slice wholesale and cost the other hundred and seventeen channels. Only the write is withheld - the sign-in is marked verified either
       * way, because twelve channels coming back proves access exactly as well as a hundred and twenty-nine would.
       */
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-truncated.test/guide", slug: "case-truncated" });

      savedLineup = savedOf(129);

      assert.equal(await recordDiscoveryOutcome(provider, walkOf(12), makePage("https://www.case-truncated.test/guide"), recorderDeps), "confirmed",
        "a walk too small to keep still confirms the login");

      assert.deepEqual(persistedLineups, [], "the truncated walk never reaches the lineup store");
      assert.equal(warn.mock.calls.length, 1, "exactly one WARN");

      const reported = warn.mock.calls[0];

      assert.ok(reported, "the warn line was captured");
      assert.deepEqual(reported.arguments.slice(1), [ "Stub Service", 12, 129 ], "the warn line carries the service and both counts");
      assert.match(String(reported.arguments[0]), /treated as incomplete and the saved lineup is kept/, "and names what happens to the saved lineup");
      assert.equal(getSignInState({ id: "case-truncated", kind: "signIn" })?.status, "verified", "channels came back, so access is still proven");
    });

    test("a walk above the threshold persists the rows it found", async () => {

      // A quarter of the hundred and twenty-nine on file is 32.25, so a walk of thirty-three clears it. Paired with the row below, this is what makes the ratio
      // itself observable rather than merely present.
      const provider = makeProvider({ guideUrl: "https://www.case-above.test/guide", slug: "case-above" });

      savedLineup = savedOf(129);

      await recordDiscoveryOutcome(provider, walkOf(33), makePage("https://www.case-above.test/guide"), recorderDeps);

      assert.equal(persistedLineups.length, 1, "a plausible walk is written");
      assert.equal(persistedLineups[0]?.channels.length, 33, "and it is the walk's own rows that reach the store");
    });

    test("a walk one channel below the threshold is withheld", async (t) => {

      // The other side of the same boundary: thirty-two is below 32.25. A comparison that pointed the wrong way, or that rounded, would write here and still
      // satisfy the row above.
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-below.test/guide", slug: "case-below" });

      savedLineup = savedOf(129);

      await recordDiscoveryOutcome(provider, walkOf(32), makePage("https://www.case-below.test/guide"), recorderDeps);

      assert.deepEqual(persistedLineups, [], "a walk below the threshold is withheld");
      assert.equal(warn.mock.calls.length, 1, "and is reported once");
    });

    test("a provider with nothing on file persists whatever the walk found", async (t) => {

      // The first walk a provider ever completes has nothing to be measured against, and a guard that refused it would leave the store empty forever. The row
      // uses a single channel, which is as small as a non-empty walk gets.
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-nosaved.test/guide", slug: "case-nosaved" });

      await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-nosaved.test/guide"), recorderDeps);

      assert.equal(persistedLineups.length, 1, "with nothing on file, size is not a question the guard can ask");
      assert.equal(warn.mock.calls.length, 0, "and nothing is reported");
    });

    test("a small saved lineup obeys the same rule", async () => {

      // Five on file puts the threshold at 1.25, so a single-channel walk falls below it. The guard is a fraction rather than a floor, which is what keeps it
      // meaningful for a provider carrying a handful of channels - at four on file the threshold is exactly one, which a single channel does not fall below.
      const provider = makeProvider({ guideUrl: "https://www.case-small.test/guide", slug: "case-small" });

      savedLineup = savedOf(5);

      await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-small.test/guide"), recorderDeps);

      assert.deepEqual(persistedLineups, [], "one channel against five on file is withheld");
    });

    test("a walk the validator rejects never reaches the guard", async (t) => {

      /* The validator and the guard make separate claims - the validator's is about trustworthiness, the guard's is about completeness - and they are ordered. A
       * walk the provider itself rejects is not also reported as an incomplete read: both outcomes withhold the write, only one of them warns.
       */
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-rejected-guard.test/guide", slug: "case-rejected-guard",
        validatePrecache: (): boolean => false });

      savedLineup = savedOf(129);

      await recordDiscoveryOutcome(provider, walkOf(12), makePage("https://www.case-rejected-guard.test/guide"), recorderDeps);

      assert.deepEqual(persistedLineups, [], "a rejected walk still persists nothing");
      assert.equal(warn.mock.calls.length, 0, "and the incomplete-walk line is not emitted for it");
    });
  });

  /* A read short of the whole lineup proves access as any read with channels does, so it marks the sign-in and confirms the login, and it is no statement of the whole
   * guide, so none of it reaches the store. Each row's count has nothing saved to be measured against, or clears the guard's fraction, so the guard alone would write it.
   */
  describe("a read short of the whole lineup", () => {

    const SHORT_WALK: GuideWalk = {

      channels: Array.from({ length: 3 }, (_unused, index) => ({ channelSelector: "Short" + String(index), name: "Short " + String(index) })),
      complete: false
    };

    test("writes nothing with nothing saved, marks the sign-in, confirms the login and warns once with both arguments", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-short.test/guide", slug: "case-short" });

      assert.equal(await recordDiscoveryOutcome(provider, SHORT_WALK, makePage("https://www.case-short.test/guide"), recorderDeps), "confirmed",
        "channels came back, so the login it answers is confirmed");

      assert.deepEqual(persistedLineups, [], "nothing reaches the store, which has no count to measure the read against");
      assert.equal(getSignInState({ id: "case-short", kind: "signIn" })?.status, "verified", "and the sign-in is marked");
      assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "%s returned %d channels short of its whole lineup, so the saved lineup is kept.",
        "Stub Service", 3 ]], "the one warning names the service and what the read found");
    });

    test("writes nothing with a lineup saved, though its count clears the guard's fraction", async () => {

      const provider = makeProvider({ guideUrl: "https://www.case-short-saved.test/guide", slug: "case-short-saved" });

      savedLineup = Array.from({ length: 4 }, (_unused, index) => ({ channelSelector: "Saved" + String(index), name: "Saved " + String(index) }));

      assert.equal(await recordDiscoveryOutcome(provider, SHORT_WALK, makePage("https://www.case-short-saved.test/guide"), recorderDeps), "confirmed",
        "the login it answers is confirmed");

      assert.deepEqual(persistedLineups, [], "and the lineup on file stands");
      assert.equal(getSignInState({ id: "case-short-saved", kind: "signIn" })?.status, "verified", "the sign-in is marked");
    });

    test("the same read rejected by the validator marks nothing, writes nothing and warns nothing", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-short-rejected.test/guide", slug: "case-short-rejected",
        validatePrecache: (): boolean => false });

      assert.equal(await recordDiscoveryOutcome(provider, SHORT_WALK, makePage("https://www.case-short-rejected.test/guide"), recorderDeps), "unconfirmed",
        "a walk the validator rejects, on a page that decides nothing, confirms nothing, short or whole");

      assert.equal(getSignInState({ id: "case-short-rejected", kind: "signIn" }), null, "the rejection skips the sign-in's mark");
      assert.deepEqual(persistedLineups, [], "and the write");
      assert.equal(warn.mock.calls.length, 0, "and the line that names a read short of its lineup");
    });
  });

  test("a second walk at the login wall of a sign-in the first walk flagged logs at debug, warns nothing, and reads as logged out", async (t) => {

    /* The first walk flags the sign-in and warns. The second finds the flag standing: it marks the sign-in again all the same, refreshing the time the channel table's
     * login icon reports, and logs the same finding at debug under precache rather than warning again. The verdict is the recorder's whatever the flag reads,
     * so a check reads a flag the read marked again as logged out rather than reading the standing flag as no answer at all.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const provider = makeProvider({ guideUrl: "https://www.case-wall-again.test/guide", wall: { hosts: ["auth.case-wall-again.test"] } });
    const walkToWall = async (): Promise<LoginVerdict> => recordDiscoveryOutcome(provider, NO_CHANNELS, makePage("https://auth.case-wall-again.test/login"),
      recorderDeps);
    const STANDING_LINE = "%s returned no channels because it needs you to log in (%s), and it is already marked as needing login.";

    assert.equal(await walkToWall(), "loggedOut", "the first walk reads as logged out");
    assert.equal(warn.mock.calls.length, 1, "and warns as it flags the sign-in");
    assert.equal(getSignInState({ id: "stub-service", kind: "signIn" })?.status, "needsLogin", "precondition: the sign-in reads as needing login");

    // The store's change events are collected from the second walk on, so the mark read below is that walk's and never the first walk's.
    const marks: HealthEvent[] = [];

    t.after(subscribeToHealth((event) => {

      marks.push(event);
    }));

    assert.equal(await walkToWall(), "loggedOut", "the second walk reads as logged out on the sign-in already flagged");
    assert.deepEqual(marks, [{ channelKey: "", status: "needsLogin", subject: { id: "stub-service", kind: "signIn" }, timestamp: BASE_TIME_MS }],
      "and marks the sign-in as needing login again");
    assert.equal(warn.mock.calls.length, 1, "and warns nothing");
    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === STANDING_LINE).map((call) => call.arguments),
      [[ "precache", STANDING_LINE, "Stub Service", "the landed URL matches the provider's login page host at auth.case-wall-again.test/login instead of the " +
        "requested www.case-wall-again.test/guide" ]],
      "it logs the finding once, at debug under precache");
  });

  /* An accepted walk takes the next read order beside the sign-in's mark, which is what settles a re-attempt or a request the service is owed, and a walk the
   * recorder does not accept takes none. Each row arms a re-attempt, records a walk, and fires the re-attempt: a pass that skips the service read an order the
   * walk took, and one that walks it found none. The pass's walk fails at its browser acquisition, so it opens nothing and logs its failure line.
   */
  describe("the read order an accepted walk takes", () => {

    // The delay before the deferred re-attempt fires, mirroring the module-private PRECACHE_RETRY_DELAY in precaching.ts.
    const PRECACHE_RETRY_DELAY_MS = 300000;

    let originalEnabled: string[] = [];

    beforeEach(() => {

      originalEnabled = getServiceOrder();
    });

    afterEach(() => {

      setServiceOrder(originalEnabled);
      stopPrecaching();
    });

    /**
     * Arms a re-attempt for the provider, records a walk through the row's recorder call, fires the re-attempt, and reads whether the pass skipped the service
     * for a read since its failure or walked it.
     * @param t - The row's test context, whose mocks capture the pass's lines.
     * @param provider - The provider owed the re-attempt.
     * @param record - The row's recorder call, handed the dependencies the pass runs on.
     * @returns Whether the pass skipped the service and whether it walked it.
     */
    async function passAfterRecord(t: TestContext, provider: ProviderModule,
      record: (deps: PrecachingDeps) => Promise<LoginVerdict>): Promise<{ skipped: boolean; walked: boolean }> {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const clock = new TestClock(BASE_TIME_MS);
      const deps: PrecachingDeps = {

        ...defaultPrecachingDeps,
        clock,
        getCaptureImpairment: (): null => null,
        getCurrentBrowser: async (): Promise<Browser> => {

          throw new Error("The row's browser acquisition fails.");
        },
        getPersistedLineup: (): Nullable<PersistedLineupChannel[]> => savedLineup,
        getProviderBySlug: (): ProviderModule => provider,
        getProviderForSignIn: (): ProviderModule => provider,
        getStreamCount: (): number => 0,
        isBrowserConnected: (): boolean => true,
        isGracefulShutdown: (): boolean => false,
        persistProviderLineup: recorderDeps.persistProviderLineup,
        syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ }
      };

      setServiceOrder([provider.slug]);
      armDeferredRetry(provider, "rejected", deps);

      await record(deps);

      clock.advance(PRECACHE_RETRY_DELAY_MS);

      await settle(10);

      return {

        skipped: debug.mock.calls.some((call) => call.arguments[1] === "Skipping the deferred re-attempt for %s: a read has succeeded since it failed."),
        walked: warn.mock.calls.some((call) => String(call.arguments[0]).startsWith("The deferred channel discovery re-attempt failed"))
      };
    }

    test("a walk the validator rejects takes no place in the read order, so a re-attempt owed before it still walks the service", async (t) => {

      const provider = makeProvider({ guideUrl: "https://www.case-order-rejected.test/guide", slug: "case-order-rejected", validatePrecache: (): boolean => false });
      const pass = await passAfterRecord(t, provider, async (deps) => recordDiscoveryOutcome(provider, ONE_CHANNEL,
        makePage("https://www.case-order-rejected.test/guide"), deps));

      assert.deepEqual(pass, { skipped: false, walked: true }, "the rejected walk settled nothing, so the pass walked the service");
    });

    test("an accepted walk too small to keep still takes its place in the read order, so a re-attempt owed before it is skipped", async (t) => {

      const provider = makeProvider({ guideUrl: "https://www.case-order-small.test/guide", slug: "case-order-small" });

      savedLineup = Array.from({ length: 129 }, (_unused, index) => ({ channelSelector: "Saved" + String(index), name: "Saved " + String(index) }));

      const pass = await passAfterRecord(t, provider, async (deps) => recordDiscoveryOutcome(provider, ONE_CHANNEL,
        makePage("https://www.case-order-small.test/guide"), deps));

      assert.deepEqual(pass, { skipped: true, walked: false }, "the walk confirmed the login and settled the re-attempt, its lineup withheld or not");
      assert.deepEqual(persistedLineups, [], "and the walk's lineup was withheld");
    });

    test("a read short of the whole lineup takes no place in the read order, so a re-attempt owed before it still walks the service", async (t) => {

      const provider = makeProvider({ guideUrl: "https://www.case-order-short.test/guide", slug: "case-order-short" });
      const pass = await passAfterRecord(t, provider, async (deps) => recordDiscoveryOutcome(provider, { channels: ONE_CHANNEL.channels, complete: false },
        makePage("https://www.case-order-short.test/guide"), deps));

      assert.deepEqual(pass, { skipped: false, walked: true }, "the read delivered nothing the re-attempt is owed, so the pass walked the service");
      assert.deepEqual(persistedLineups, [], "and the read's lineup was withheld");
    });

    test("a walk the validator rejects whose page shows it signed in answers confirmed and marks the sign-in verified, persisting nothing and taking no place " +
      "in the read order", async (t) => {

      const provider = makeProvider({ guideUrl: "https://www.case-order-page-in.test/guide", slug: "case-order-page-in", validatePrecache: (): boolean => false });
      const signedIn: SignInPageView = { ...blankViewAt(provider.guideUrl), controls: [["accountIn"]] };

      let verdict: Nullable<LoginVerdict> = null;

      const pass = await passAfterRecord(t, provider, async (deps) => {

        verdict = await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage(provider.guideUrl, undefined, async (): Promise<SignInPageView> => signedIn), deps);

        return verdict;
      });

      assert.equal(verdict, "confirmed", "the page's signed-in controls confirm the login");
      assert.equal(getSignInState({ id: "case-order-page-in", kind: "signIn" })?.status, "verified", "and mark the sign-in verified");
      assert.deepEqual(persistedLineups, [], "the rejected walk persisted nothing");
      assert.deepEqual(pass, { skipped: false, walked: true }, "and settled nothing, so the pass walked the service");
    });
  });

  /* A walk the validator rejects answers its login by one read of its page's sign-in evidence. Each row's provider rejects every walk, as a free-only Sling TV
   * lineup is rejected, and its record declares a signed-out marker, and each row's page answers the view the row scripts at the guide's own address.
   */
  describe("a walk the validator rejects, answered by its page", () => {

    // The marker each row's record declares, and the lines the reading logs, each a format whose every %s is the service's name.
    const MARKER = "div.case-signed-out";
    const FIRST_FLAG = "%s's guide read found it signed out, so it needs you to log in again. Log in to %s from the alert at the top of PrismCast's web page, " +
      "or from any %s channel's login icon in the channel table.";
    const STANDING = "%s's guide read found it signed out, and it is already marked as needing login.";
    const WITHHELD = "%s's guide read found it signed out, which marks nothing while PrismCast holds no login state for it.";

    /**
     * Builds a provider whose validator rejects every walk and whose record declares the signed-out marker, on a guide of the row's own domain.
     * @param domain - The row's domain.
     * @returns The provider.
     */
    function rejectingProvider(domain: string): ProviderModule {

      const provider = makeProvider({ guideUrl: "https://www." + domain + "/guide", validatePrecache: (): boolean => false });

      return { ...provider, signIn: { ...provider.signIn, signedOutMarkers: [MARKER] } };
    }

    /**
     * Records a one-channel walk of the provider over a page whose sign-in read answers the row's script, and captures the health events the record emitted.
     * @param provider - The provider whose walk the validator rejects.
     * @param read - What the page's sign-in read answers.
     * @returns The verdict and the events.
     */
    async function recordOver(provider: ProviderModule, read: () => Promise<SignInPageView>): Promise<{ events: HealthEvent[]; verdict: LoginVerdict }> {

      const events: HealthEvent[] = [];
      const unsubscribe = subscribeToHealth((event) => {

        events.push(event);
      });

      try {

        return { events, verdict: await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage(provider.guideUrl, undefined, read), recorderDeps) };
      } finally {

        unsubscribe();
      }
    }

    // A view at the provider's guide showing the declared signed-out marker, and nothing else.
    const markedOutAt = (provider: ProviderModule): SignInPageView => ({ ...blankViewAt(provider.guideUrl), markedOut: true });

    test("a shown declared signed-out marker over a verified entry answers logged out, flags the sign-in with no ask and warns once, whole", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = rejectingProvider("case-page-lapsed.test");

      markSignInVerified({ id: "stub-service", kind: "signIn" });

      assert.equal((await recordOver(provider, async (): Promise<SignInPageView> => markedOutAt(provider))).verdict, "loggedOut", "the page answers logged out");
      assert.deepEqual(getSignInState({ id: "stub-service", kind: "signIn" }), { status: "needsLogin", timestamp: BASE_TIME_MS }, "and flags the sign-in with no ask");
      assert.deepEqual(warn.mock.calls.map((call) => format(...call.arguments)), [format(FIRST_FLAG, "Stub Service", "Stub Service", "Stub Service")],
        "one warning, whole");
      assert.deepEqual(persistedLineups, [], "and the walk persisted nothing");
    });

    test("a shown declared signed-out marker over no entry answers unconfirmed, writes nothing and logs the withheld line at debug", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = rejectingProvider("case-page-never.test");
      const { events, verdict } = await recordOver(provider, async (): Promise<SignInPageView> => markedOutAt(provider));

      assert.equal(verdict, "unconfirmed", "a service never seen signed in is answered unconfirmed");
      assert.equal(getSignInState({ id: "stub-service", kind: "signIn" }), null, "and stays unknown");
      assert.deepEqual(events, [], "with no event");
      assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === WITHHELD).map((call) => call.arguments), [[ "precache", WITHHELD, "Stub Service" ]],
        "the withheld line, once, at debug under precache");
      assert.equal(warn.mock.callCount(), 0, "and no warning");
    });

    test("a shown declared signed-out marker over a flag answers logged out, marks it again with one event and logs at debug with no warning", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = rejectingProvider("case-page-flagged.test");

      markSignInNeedsLogin({ id: "stub-service", kind: "signIn" });

      const { events, verdict } = await recordOver(provider, async (): Promise<SignInPageView> => markedOutAt(provider));

      assert.equal(verdict, "loggedOut", "the page answers logged out");
      assert.deepEqual(events, [{ channelKey: "", status: "needsLogin", subject: { id: "stub-service", kind: "signIn" }, timestamp: BASE_TIME_MS }],
        "one needs-login event");
      assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === STANDING).map((call) => call.arguments), [[ "precache", STANDING, "Stub Service" ]],
        "the standing line, once, at debug under precache");
      assert.equal(warn.mock.callCount(), 0, "and no warning");
    });

    test("a loaded page at the guide's address with neither marker and no sign-in control warns once, whole, and one at another address stays silent",
      async (t) => {

        const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
        const provider = rejectingProvider("case-page-unread.test");

        assert.equal((await recordOver(provider, async (): Promise<SignInPageView> => blankViewAt(provider.guideUrl))).verdict, "unconfirmed",
          "a page carrying no evidence answers unconfirmed");
        assert.deepEqual(warn.mock.calls.map((call) => format(...call.arguments)), ["PrismCast found none of Stub Service's sign-in markers and no sign-in " +
          "control on www.case-page-unread.test/guide, so Stub Service may have changed the markers that show whether it is signed in."], "one warning, whole");

        warn.mock.resetCalls();

        assert.equal((await recordOver(provider, async (): Promise<SignInPageView> => blankViewAt("https://www.case-page-unread.test/home"))).verdict,
          "unconfirmed", "a page that moved off the guide answers unconfirmed");
        assert.equal(warn.mock.callCount(), 0, "and warns of nothing");
        assert.equal(getSignInState({ id: "stub-service", kind: "signIn" }), null, "and neither writes");
      });

    test("a read that fails answers unconfirmed, with no write and no warning", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = rejectingProvider("case-page-failed.test");

      markSignInVerified({ id: "stub-service", kind: "signIn" });

      const { events, verdict } = await recordOver(provider, async (): Promise<SignInPageView> => {

        throw new Error("Execution context was destroyed.");
      });

      assert.equal(verdict, "unconfirmed", "a page that could not be read answers unconfirmed");
      assert.deepEqual(events, [], "with no event");
      assert.deepEqual(getSignInState({ id: "stub-service", kind: "signIn" }), { status: "verified", timestamp: BASE_TIME_MS }, "the verified entry stands");
      assert.equal(warn.mock.callCount(), 0, "and no warning");
    });

    test("a walk the validator accepts reads no page and persists its channels", async () => {

      const provider = makeProvider({ guideUrl: "https://www.case-page-accepted.test/guide", slug: "case-page-accepted", validatePrecache: (): boolean => true });

      let reads = 0;

      const verdict = await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage(provider.guideUrl, undefined, async (): Promise<SignInPageView> => {

        reads++;

        return blankViewAt(provider.guideUrl);
      }), recorderDeps);

      assert.equal(verdict, "confirmed", "the accepted walk confirms the login");
      assert.equal(reads, 0, "and reads no page");
      assert.deepEqual(persistedLineups, [{ channels: [{ channelSelector: "Stub", name: "Stub" }], slug: "case-page-accepted" }], "and persists its channels");
    });
  });

  describe("the deferred re-attempt's failure lines", () => {

    // The delay before the deferred re-attempt fires, mirroring the module-private PRECACHE_RETRY_DELAY in precaching.ts.
    const PRECACHE_RETRY_DELAY_MS = 300000;

    let originalEnabled: string[] = [];

    beforeEach(() => {

      originalEnabled = getServiceOrder();
    });

    afterEach(() => {

      setServiceOrder(originalEnabled);
      stopPrecaching();
    });

    test("warns that a re-attempt's walk ran past its budget and was stopped, naming the budget in seconds", async (t) => {

      // The re-attempt's walk fails on the walk's own budget, so the pass's one failure line names that budget and leaves the service there.
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const clock = new TestClock(BASE_TIME_MS);
      const provider = makeProvider({ guideUrl: "https://www.case-budget.test/guide", slug: "case-budget" });
      const deps: PrecachingDeps = {

        ...defaultPrecachingDeps,
        clock,
        getCaptureImpairment: (): null => null,
        getCurrentBrowser: async (): Promise<Browser> => {

          throw new DiscoveryWalkTimeoutError(provider.label, DISCOVERY_WALK_TIMEOUT);
        },
        getProviderBySlug: (): ProviderModule => provider,
        getProviderForSignIn: (): ProviderModule => provider,
        getStreamCount: (): number => 0,
        isBrowserConnected: (): boolean => true,
        isGracefulShutdown: (): boolean => false,
        syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ }
      };

      t.mock.method(LOG, "debug", () => { /* The pass's debug lines are not what this row reads. */ });
      setServiceOrder([provider.slug]);
      armDeferredRetry(provider, "rejected", deps);
      clock.advance(PRECACHE_RETRY_DELAY_MS);

      await settle(10);

      assert.deepEqual(warn.mock.calls.map((call) => format(...call.arguments)), [provider.label + "'s discovery walk exceeded its " +
        formatProseDuration(DISCOVERY_WALK_TIMEOUT, { beforeNoun: true }) + " budget and was stopped."], "the pass warned once, naming the walk's budget");
    });
  });
});

/* A site's login check: the end of a login on a page no provider owns reads the site's own page while the site's domain needs login, and answers the domain's
 * flag from that reading. The rows run the real store on a clock of its own and the scheduler's dependencies on another, with the real page helper and the real
 * watch over a page double whose every read answers what the row scripts, so each row reads the entry the check leaves, the health events it emits, and the page
 * it opened. The rows' site is an invented one no builtin row names, which reads as a channel website, so its page decides by its provider link's words.
 */
describe("requestLoginCheck - a site's login check", () => {

  const { hasSiteReading } = __internalForTests;

  // The listed subjects with the channel each one's page is read as, as a login check reads them.
  type Listing = ListedSubjectChannels;

  /**
   * Builds a listing of the subjects a row lists, each sign-in record by its id and each site by its domain, with the channel each one's page is read as.
   * @param listed - The listed subjects.
   * @param listed.signIns - The listed records' ids, each with its channel.
   * @param listed.sites - The listed sites' domains, each with its channel.
   * @returns The listing.
   */
  function listingOf({ signIns = [], sites = [] }: { signIns?: readonly (readonly [ string, Nullable<ResolvedChannel> ])[];
    sites?: readonly (readonly [ string, Nullable<ResolvedChannel> ])[]; }): Listing {

    return { signIns: new Map(signIns), sites: new Map(sites) };
  }

  // The site the rows log in to, and the channel a channel lists there, whose page the check loads.
  const SITE = "case-site.test";
  const SITE_URL = "https://www." + SITE + "/live";
  const LOGIN_URL = "https://www." + SITE + "/login";
  const SITE_CHANNEL = { name: "Case Site", url: SITE_URL } as ResolvedChannel;

  // The rows' site as the sign-in subject its flag is kept under.
  const SITE_SUBJECT: SignInSubject = { domain: SITE, kind: "site" };

  // What the site's loaded page shows a read, carrying no marker: its provider linked, its offer to link one, or neither.
  const viewOf = (...controls: (readonly SignInWordKind[])[]): SignInPageView => ({ controls, host: "www." + SITE, loaded: true, marked: false, markedOut: false,
    path: "/live" });
  const LINKED = viewOf(["providerIn"]);
  const UNLINKED = viewOf(["providerOut"]);
  const SILENT = viewOf();

  // The impairment a row puts on the browser.
  const IMPAIRED: CaptureImpairment = { reason: "The capture probe did not answer.", since: 0 };

  // The scheduler's clock and the store's, the health events the check emitted, the page operations the check's page recorded, and the arguments each read of
  // a page evaluated beside the page function, each reset per row.
  let clock: TestClock;
  let storeClock: TestClock;
  let events: HealthEvent[] = [];
  let pageEvents: string[] = [];
  let readArguments: unknown[][] = [];
  let unsubscribe: () => void;

  beforeEach(async () => {

    clock = new TestClock();
    storeClock = new TestClock(BASE_TIME_MS);
    disposeHealthStore = await useHealthStoreOnClock(storeClock);
    events = [];
    pageEvents = [];
    readArguments = [];
    unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });
  });

  afterEach(async () => {

    stopPrecaching();
    unsubscribe();
    await disposeHealthStore();
  });

  /**
   * Raises a subject's needs-login flag and starts the row's record of health events after it, so the record holds what the check emits alone.
   * @param subject - The subject to flag; defaults to the rows' site.
   */
  function flag(subject: SignInSubject = SITE_SUBJECT): void {

    markSignInNeedsLogin(subject);
    events = [];
  }

  /**
   * Reads the health events the check emitted, each as its subject and its status.
   * @returns The events.
   */
  function emitted(): [ Nullable<SignInSubject>, HealthEvent["status"] ][] {

    return events.map(({ status, subject }) => [ subject, status ]);
  }

  /**
   * Builds the site's page: every read answers the next entry of the row's script, the last again once the script runs out, and a read scripted to fail throws as
   * a read on a page navigating mid-read does. The page records the address it loads, the arguments each read evaluates beside the page function, and its
   * close, and its load answers at once unless the row hands its own. The network answers a row hands it arrive as the load is sent, each told, through the
   * shared double's emit, to every response listener standing on the page then.
   * @param script - What each read answers.
   * @param load - The load the page's navigation answers with.
   * @param answers - The network answers the page's load brings.
   * @returns The page.
   */
  function makeSitePage(script: readonly ("fails" | SignInPageView)[], load: () => Promise<null> = async (): Promise<null> => null,
    answers: readonly HTTPResponse[] = []): Page {

    // The page's response side is the shared double's: its listener registration and removal, and its emit, which tells each answer to every listener standing.
    const responses = makeFakePage();

    let reads = 0;

    return {

      close: async (): Promise<void> => { pageEvents.push("close"); },
      evaluate: async (_fn: unknown, ...args: unknown[]): Promise<SignInPageView> => {

        const next = script[Math.min(reads++, script.length - 1)] ?? "fails";

        readArguments.push(args);

        if(next === "fails") {

          throw new Error("Execution context was destroyed.");
        }

        return next;
      },
      evaluateOnNewDocument: async (): Promise<void> => { /* The mute override is not under test here. */ },
      goto: async (url: string): Promise<null> => {

        pageEvents.push("goto:" + url);

        for(const answer of answers) {

          responses.emit("response", answer);
        }

        return load();
      },
      isClosed: (): boolean => false,
      off: responses.page.off.bind(responses.page),
      on: responses.page.on.bind(responses.page)
    } as unknown as Page;
  }

  /**
   * Builds the check's dependencies over a page factory: a browser connected and free, no stream, the site's channel listed on its domain, the real registry's
   * sign-in record lookups, by which no record holds the rows' sites, and every other member an inert stand-in unless the row hands its own. Each page opened
   * records itself, and an overlay poll would record its launch.
   * @param open - Answers the page each session opens.
   * @param overrides - The members a row drives itself.
   * @returns The dependencies.
   */
  function makeSiteDeps(open: () => Promise<Page>, overrides: Partial<PrecachingDeps> = {}): PrecachingDeps {

    return {

      ...defaultPrecachingDeps,
      clock,
      createDiscoveryPage: async (): Promise<Page> => {

        pageEvents.push("open");

        return open();
      },
      emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
      getAllStreams: (): StreamRegistryEntry[] => [],
      getCaptureImpairment: (): null => null,
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      isBrowserConnected: (): boolean => true,
      isGracefulShutdown: (): boolean => false,
      readListedSubjectChannels: (): Listing => listingOf({ sites: [[ SITE, SITE_CHANNEL ]] }),
      registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      startOverlayHandling: async (): Promise<void> => { pageEvents.push("overlay"); },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
      unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      ...overrides
    };
  }

  /**
   * Builds a stream registry entry still tuning its one page, at an address.
   * @param url - The address the stream's page tunes.
   * @returns The entry.
   */
  function streamOn(url: string): StreamRegistryEntry {

    return { page: null, sourceAttempts: [], url } as unknown as StreamRegistryEntry;
  }

  // The automatic login's cap, which its attempt's page declares as its hold, mirroring the module-private ATTEMPT_CAP_MS in automaticLogin.ts.
  const ATTEMPT_CAP_MS = 180000;

  // The release of every page a row holds open through holdPage, which each nested describe's row end runs, so a row that fails with a page still held leaves no
  // hold to the next.
  const holds: (() => void)[] = [];

  /**
   * Holds a page of a sign-in record open through the page helper, on dependencies whose page and acquisition record nothing, until the row releases it or the
   * row ends. A page declaring a hold stands in for an automatic login's attempt, which declares its cap, and one declaring none for a session renewal's page.
   * @param holder - The id of the record the page is held under.
   * @param url - The address the page is for.
   * @param holdMs - The hold the page declares, or undefined for a page declaring none.
   * @returns The release.
   */
  function holdPage(holder: string, url: string, holdMs?: number): () => void {

    const held = Promise.withResolvers<undefined>();
    const page = { close: async (): Promise<void> => { /* Nothing to record. */ }, evaluateOnNewDocument: async (): Promise<void> => { /* No mute to install. */ },
      isClosed: (): boolean => false } as unknown as Page;
    const release = (): void => held.resolve(undefined);

    holds.push(release);

    void withBackgroundPage({ holdMs, holder, url, waitUntil: null, work: async (): Promise<undefined> => held.promise },
      makeSiteDeps(async (): Promise<Page> => page, { createDiscoveryPage: async (): Promise<Page> => page }));

    return release;
  }

  /**
   * Stands a login up on screen through the login module, on a login tab double, with its timeout on a clock nothing advances. A row that stands one clears it
   * at its end through clearLoginState.
   */
  async function startLogin(): Promise<void> {

    const tab = { close: async (): Promise<void> => { /* Nothing to close. */ }, goto: async (): Promise<null> => null, isClosed: (): boolean => false,
      off: (): void => { /* No listener is recorded. */ }, on: (): void => { /* No listener is recorded. */ } } as unknown as Page;

    setLoginDeps({

      clock: new TestClock(),
      getBrowserInstance: (): Browser => ({ connected: true, newPage: async (): Promise<Page> => tab }) as unknown as Browser,
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on the login tab needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch. */ },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ }
    });

    assert.equal((await startLoginMode("https://www.another-site.test/login")).success, true, "precondition: a login is on screen");
  }

  /**
   * Advances the scheduler's clock a second at a time, letting what each second releases settle, so a reading's wait, its reads, its answer and its page's close
   * all land.
   * @param seconds - How many seconds to advance.
   */
  async function runFor(seconds: number): Promise<void> {

    for(let second = 0; second < seconds; second++) {

      // eslint-disable-next-line no-await-in-loop -- Each second settles before the clock releases the next.
      await settle(10);
      clock.advance(1000);
      // eslint-disable-next-line no-await-in-loop -- What the second released settles before the next.
      await settle(10);
    }
  }

  test("opens no page and writes nothing once a graceful shutdown has begun", async () => {

    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED]), { isGracefulShutdown: (): boolean => true }));

    assert.equal(hasSiteReading(SITE), false, "a flagged site starts no reading once a shutdown has begun");

    await runFor(6);

    assert.deepEqual(pageEvents, [], "no page was opened");
    assert.deepEqual(events, [], "nothing was written");
    assert.equal(getSignInState(SITE_SUBJECT)?.status, "needsLogin", "and the flag the shutdown met stands");
  });

  test("reads a site holding no state or a verified one: a reading that finds it logged in marks it verified, and one that cannot tell or finds it logged out " +
    "writes nothing", async () => {

    // A site with no state is read, and neither a reading that cannot tell nor a logged-out one gives it a state.
    for(const view of [ SILENT, UNLINKED ]) {

      pageEvents = [];
      requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([view])));

      // eslint-disable-next-line no-await-in-loop -- Each case's reading answers before the next begins.
      await runFor(20);

      assert.deepEqual(pageEvents, [ "open", "goto:" + SITE_URL, "close" ], "the site with no state was read for " + JSON.stringify(view.controls));
      assert.equal(getSignInState(SITE_SUBJECT), null, "and keeps no state after a reading of " + JSON.stringify(view.controls));
      assert.deepEqual(events, [], "with nothing written");
    }

    // A reading that finds it logged in marks it verified.
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED])));

    await runFor(6);

    const verified = getSignInState(SITE_SUBJECT);

    assert.equal(verified?.status, "verified", "the site with no state was marked verified");
    assert.deepEqual(emitted(), [[ SITE_SUBJECT, "success" ]], "with one event");

    // A verified site is read too: a reading that cannot tell leaves its entry as it stood, and a later one that finds it logged in renews it.
    events = [];
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([SILENT])));

    await runFor(20);

    assert.deepEqual(getSignInState(SITE_SUBJECT), verified, "a reading that cannot tell leaves the verified entry as it stood");
    assert.deepEqual(events, [], "with nothing written");

    storeClock.advance(60000);
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED])));

    await runFor(6);

    assert.ok((getSignInState(SITE_SUBJECT)?.timestamp ?? 0) > verified.timestamp, "a reading that finds it logged in renews the verified entry");
    assert.deepEqual(emitted(), [[ SITE_SUBJECT, "success" ]], "with one event");
    assert.equal(clock.pending, 0, "leaving nothing on the clock");
  });

  test("answers that it cannot tell in the request's own turn, opening no page, for a stream on the site, a browser gone or impaired, or no channel listed there",
    async () => {

      const cases: [ string, Partial<PrecachingDeps> ][] = [

        [ "a stream holding a page on the site", { getAllStreams: (): StreamRegistryEntry[] => [streamOn(SITE_URL)] } ],
        [ "no browser connected", { isBrowserConnected: (): boolean => false } ],
        [ "an impaired browser", { getCaptureImpairment: (): CaptureImpairment => IMPAIRED } ],
        [ "no channel listed on the site", { readListedSubjectChannels: (): Listing => listingOf({}) } ],
        [ "a listed site whose sources resolve to no channel", { readListedSubjectChannels: (): Listing => listingOf({ sites: [[ SITE, null ]] }) } ]
      ];

      markSignInNeedsLogin({ domain: "case-other-site.test", kind: "site" });

      for(const [ name, overrides ] of cases) {

        flag();
        requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED]), overrides));

        assert.equal(getSignInState(SITE_SUBJECT), null, name + ": the flag is cleared at once, the person's close acting");
        assert.deepEqual(emitted(), [[ SITE_SUBJECT, "failed" ]], name + ": with one event");
        assert.equal(hasSiteReading(SITE), false, name + ": and the check's reading is dropped");
      }

      await runFor(6);

      assert.deepEqual(pageEvents, [], "no case opened a page");
      assert.equal(getSignInState({ domain: "case-other-site.test", kind: "site" })?.status, "needsLogin", "and another site's flag stands");
    });

  test("reads the listed channel's page held under the site's domain with no overlay poll, and a reading that finds the site logged in marks it verified once",
    async () => {

      // A stream on another site holds nothing back, since the gate reads the site's own domain.
      flag();
      requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED]),
        { getAllStreams: (): StreamRegistryEntry[] => [streamOn("https://www.another-site.test/live")] }));

      await runFor(1);

      assert.equal(isBackgroundPageHeld(SITE), true, "the page is held under the site's domain while it is read");
      assert.equal(hasSiteReading(SITE), true, "and the reading stands under the domain");

      await runFor(5);

      assert.equal(getSignInState(SITE_SUBJECT)?.status, "verified", "the reading confirmed the login through the writer");
      assert.deepEqual(emitted(), [[ SITE_SUBJECT, "success" ]], "with one event");
      assert.deepEqual(pageEvents, [ "open", "goto:" + SITE_URL, "close" ], "the page loaded the listed channel's address with no overlay poll, and closed");
      assert.equal(isBackgroundPageHeld(SITE), false, "giving its hold back");
      assert.equal(hasSiteReading(SITE), false, "and the reading dropped its controller at its end");
      assert.equal(clock.pending, 0, "nothing the reading armed outlives it");
    });

  test("a reading that finds the site logged out writes nothing, so the flag stands", async () => {

    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([UNLINKED])));

    await runFor(6);

    assert.equal(getSignInState(SITE_SUBJECT)?.status, "needsLogin", "the flag stands");
    assert.deepEqual(events, [], "and nothing was written");
    assert.equal(hasSiteReading(SITE), false, "while the reading still dropped its controller");
  });

  test("a site whose link entry holds a TV Everywhere login's end is read though it needs no login: a reading that cannot tell lifts it, a logged-out one keeps it, " +
    "and a confirmed one lifts it through the verified mark", async () => {

    // Each case ends the site's last TV Everywhere login with a stop and leaves no flag, so only the end takes the check to the site's page.
    for(const [ view, end, status ] of [ [ SILENT, undefined, undefined ], [ UNLINKED, "noService", undefined ], [ LINKED, undefined, "verified" ] ] as const) {

      endTvEverywhereLogin(SITE_SUBJECT, "noService");
      requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([view])));

      // eslint-disable-next-line no-await-in-loop -- Each case's reading answers before the next begins.
      await runFor(20);

      assert.equal(getLinkEntry(SITE_SUBJECT)?.end, end, "the end after a reading of " + JSON.stringify(view.controls));
      assert.equal(getSignInState(SITE_SUBJECT)?.status, status, "the state after a reading of " + JSON.stringify(view.controls));

      liftTvEverywhereLoginEnd(SITE_SUBJECT);
      clearSignInNeedsLogin(SITE_SUBJECT);
    }

    // A flag beside the end: a reading that cannot tell clears the flag and lifts the end.
    flag();
    endTvEverywhereLogin(SITE_SUBJECT, "unrecognized");
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([SILENT])));

    await runFor(20);

    assert.equal(getLinkEntry(SITE_SUBJECT)?.end, undefined, "the end is lifted");
    assert.equal(getSignInState(SITE_SUBJECT), null, "and the flag cleared");
  });

  test("a reading that finds the site logged out leaves the flag standing when the page helper throws after the reading answered", async () => {

    // The window sync before the work passes and the one in the helper's cleanup throws, so the session throws once the work has read the site logged out,
    // which would clear the flag were the throw answered as a reading that cannot tell.
    let syncs = 0;

    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([UNLINKED]), {

      syncWindowVisibility: async (): Promise<void> => {

        if(++syncs > 1) {

          throw new Error("The window could not be settled.");
        }
      }
    }));

    await runFor(6);

    assert.equal(syncs, 2, "precondition: the helper's cleanup ran its sync after the work answered");
    assert.equal(getSignInState(SITE_SUBJECT)?.status, "needsLogin", "the flag stands");
    assert.deepEqual(events, [], "and nothing was written");
    assert.equal(hasSiteReading(SITE), false, "while the reading still dropped its controller");
  });

  test("a reading that cannot tell clears the flag with one event: reads that decide nothing, reads that all fail, and a session that throws", async () => {

    const cases: [ string, () => Promise<Page>, number ][] = [

      [ "reads that decide nothing", async (): Promise<Page> => makeSitePage([SILENT]), 16 ],
      [ "reads that all fail", async (): Promise<Page> => makeSitePage(["fails"]), 16 ],
      [ "a session that throws", async (): Promise<never> => { throw new Error("The tab could not be opened."); }, 1 ]
    ];

    for(const [ name, open, seconds ] of cases) {

      flag();
      requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(open));

      // eslint-disable-next-line no-await-in-loop -- Each case's reading runs to its answer before the next case flags the site again.
      await runFor(seconds);

      assert.equal(getSignInState(SITE_SUBJECT), null, name + ": the flag is cleared");
      assert.deepEqual(emitted(), [[ SITE_SUBJECT, "failed" ]], name + ": with one event");
      assert.equal(hasSiteReading(SITE), false, name + ": and the reading dropped its controller");
    }

    assert.equal(clock.pending, 0, "nothing the readings armed outlives them");
  });

  test("a newer reading of the site aborts the older one, closing its page, and only the newer reading answers", async () => {

    // The older reading's page shows the provider linked and the newer one's the offer to link one, so an answer from the older reading would mark the site
    // verified. The older page records its own close apart from the newer page's.
    let olderClosed = false;

    const older = Object.assign(makeSitePage([LINKED]), { close: async (): Promise<void> => { olderClosed = true; } });
    const pages = [ older, makeSitePage([UNLINKED]) ];
    const deps = makeSiteDeps(async (): Promise<Page> => pages.shift() ?? makeSitePage([UNLINKED]));

    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, deps);

    await runFor(2);

    requestLoginCheck({ service: null, url: LOGIN_URL }, deps);

    await runFor(1);

    assert.equal(olderClosed, true, "the newer request's abort closed the older reading's page");
    assert.deepEqual(pageEvents, [ "open", "goto:" + SITE_URL, "open", "goto:" + SITE_URL ], "while the newer reading opened its own, still open");
    assert.equal(hasSiteReading(SITE), true, "and stands under the domain");

    await runFor(5);

    assert.equal(getSignInState(SITE_SUBJECT)?.status, "needsLogin", "the newer reading found the site logged out, and the older answered nothing");
    assert.deepEqual(events, [], "so nothing was written");
    assert.equal(hasSiteReading(SITE), false, "and the newer reading dropped its controller");
  });

  test("a reading superseded while its page opens answers nothing when its session then throws", async () => {

    // The older session's page arrives after the newer request aborted it, so the session throws at its abort check, which reads as cannot tell and would
    // clear the flag were it answered.
    const opening = Promise.withResolvers<Page>();
    const pages = [ opening.promise, Promise.resolve(makeSitePage([UNLINKED])) ];
    const deps = makeSiteDeps(async (): Promise<Page> => pages.shift() ?? makeSitePage([UNLINKED]));

    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, deps);

    await settle(10);

    requestLoginCheck({ service: null, url: LOGIN_URL }, deps);
    opening.resolve(makeSitePage([SILENT]));

    await runFor(6);

    assert.equal(getSignInState(SITE_SUBJECT)?.status, "needsLogin", "the older session's throw cleared nothing");
    assert.deepEqual(events, [], "and nothing was written");
  });

  test("a reading answers nothing once a graceful shutdown has begun, and the shutdown's stop ends a reading and closes its page", async () => {

    let shuttingDown = false;

    const deps = makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED]), { isGracefulShutdown: (): boolean => shuttingDown });

    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, deps);

    await runFor(1);

    shuttingDown = true;

    await runFor(5);

    assert.equal(getSignInState(SITE_SUBJECT)?.status, "needsLogin", "a reading that confirmed once the shutdown began wrote nothing");
    assert.equal(hasSiteReading(SITE), false, "and still dropped its controller");

    shuttingDown = false;
    pageEvents = [];
    requestLoginCheck({ service: null, url: LOGIN_URL }, deps);

    await runFor(1);

    stopPrecaching();

    assert.equal(hasSiteReading(SITE), false, "the stop drops the reading in its own turn");

    await settle(10);

    assert.deepEqual(pageEvents.slice(0, 3), [ "open", "goto:" + SITE_URL, "close" ], "and its abort closed the reading's page before the watch's first read");

    await runFor(6);

    assert.equal(getSignInState(SITE_SUBJECT)?.status, "needsLogin", "the reading answered nothing");
    assert.deepEqual(events, [], "so nothing was written at all");
  });

  test("a flag dismissed or raised again during the reading takes no write", async () => {

    // A dismissal during a reading that confirms leaves the domain unknown rather than verified.
    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED])));

    await runFor(1);

    clearSignInNeedsLogin(SITE_SUBJECT);

    await runFor(5);

    assert.equal(getSignInState(SITE_SUBJECT), null, "the confirmed reading marked nothing over the dismissal");
    assert.deepEqual(emitted(), [[ SITE_SUBJECT, "failed" ]], "and the dismissal's event is the only one");

    // A flag raised again during a reading that cannot tell, by a later page asking for a code, stands rather than being cleared.
    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([SILENT])));

    await runFor(1);

    storeClock.advance(1000);
    markSignInNeedsLogin(SITE_SUBJECT, { ask: "oneTimeCode" });
    events = [];

    await runFor(15);

    assert.deepEqual(getSignInState(SITE_SUBJECT), { ask: "oneTimeCode", status: "needsLogin", timestamp: BASE_TIME_MS + 1000 }, "the flag raised again stands");
    assert.deepEqual(events, [], "with nothing written over it");
  });

  test("reads an account site's page by its account words, since the listed channel decides the site's class", async () => {

    // A user's mapping gives the site a service tag of its own, so it is no channel website, and its page decides by its account's words: the account signed in
    // decides, and the offer to link a provider beside it decides nothing.
    const account = "case-account.test";
    const channel = { name: "Case Account", url: "https://www." + account + "/live" } as ResolvedChannel;
    const view: SignInPageView = { controls: [ ["accountIn"], ["providerOut"] ], host: "www." + account, loaded: true, marked: false, markedOut: false, path: "/live" };

    await mutateProfiles((data) => {

      data.domains["www." + account] = { profile: "standard", service: "Case Account", serviceTag: "caseaccount" };
    });

    try {

      assert.equal(isChannelWebsite(channel), false, "precondition: the mapped site is no channel website");

      flag({ domain: account, kind: "site" });
      requestLoginCheck({ service: null, url: "https://www." + account + "/login" }, makeSiteDeps(async (): Promise<Page> => makeSitePage([view]),
        { readListedSubjectChannels: (): Listing => listingOf({ sites: [[ account, channel ]] }) }));

      await runFor(6);

      assert.equal(getSignInState({ domain: account, kind: "site" })?.status, "verified", "the account's own words confirmed the login");
    } finally {

      await mutateProfiles((data) => {

        Reflect.deleteProperty(data.domains, "www." + account);
      });
    }
  });

  /* The site's own network answers on its TV provider link, in the shapes the platform's recorded answers take, each value invented: its user answer for an
   * account signed in through its TV provider and for an anonymous one, Adobe's REST profiles answer holding no profile, and Adobe's REST authorize answer for
   * a preview's temporary pass, which decides nothing.
   */
  const FOOD_USER_URL = "https://us1-prod-direct.watch.foodnetwork.com/users/me";
  const linkedAnswer = (): HTTPResponse => makePageResponse({ body: JSON.stringify({ data: { attributes: { anonymous: false, authProviders: ["gauth"] },
    type: "user" } }), url: FOOD_USER_URL });
  const unlinkedAnswer = (): HTTPResponse => makePageResponse({ body: JSON.stringify({ profiles: {} }), url: "https://sp.auth.adobe.com/api/v2/CASE/profiles" });
  const previewAnswer = (): HTTPResponse => makePageResponse({ body: JSON.stringify({ decisions: [{ authorized: true, mvpd: "TempPass_CASE" }] }), method: "POST",
    url: "https://api.auth.adobe.com/api/v2/case/decisions/authorize/TempPass_CASE" });

  test("a channel website's own answer on its TV provider link answers over its page's reading, in each direction", async () => {

    // The page reads neither side, which alone would clear the flag, and the site's answer of an account linked through its TV provider marks it verified.
    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([SILENT], undefined, [linkedAnswer()])));

    await runFor(16);

    assert.equal(getSignInState(SITE_SUBJECT)?.status, "verified", "the site's linked answer marked the site verified where its page could not tell");
    assert.deepEqual(emitted(), [[ SITE_SUBJECT, "success" ]], "with one event");

    // The page reads its link control alone, and the site's answer of no profile keeps the flag where the page alone would read the site linked.
    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED], undefined, [unlinkedAnswer()])));

    await runFor(6);

    assert.equal(getSignInState(SITE_SUBJECT)?.status, "needsLogin", "the site's unlinked answer kept the flag over a page reading it linked");
    assert.deepEqual(events, [], "and nothing was written");
    assert.equal(clock.pending, 0, "leaving nothing on the clock");
  });

  test("a channel website's page answers where none of the site's answers decided, and a site that is no channel website reads no answer at all",
    async (t) => {

      // The site answers only a preview's temporary pass, which decides nothing, so the page's reading of its link control decides.
      flag();
      requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED], undefined, [previewAnswer()])));

      await runFor(6);

      assert.equal(getSignInState(SITE_SUBJECT)?.status, "verified", "the page's reading decided");

      // An account site's page reads its account signed out, and the linked answer its page receives is never read, so the flag stands.
      const account = "case-account.test";
      const channel = { name: "Case Account", url: "https://www." + account + "/live" } as ResolvedChannel;
      const view: SignInPageView = { controls: [["accountOut"]], host: "www." + account, loaded: true, marked: false, markedOut: false, path: "/live" };
      const answer = linkedAnswer();
      const read = t.mock.method(answer, "text");

      await mutateProfiles((data) => {

        data.domains["www." + account] = { profile: "standard", service: "Case Account", serviceTag: "caseaccount" };
      });

      try {

        flag({ domain: account, kind: "site" });
        requestLoginCheck({ service: null, url: "https://www." + account + "/login" }, makeSiteDeps(async (): Promise<Page> => makeSitePage([view], undefined, [answer]),
          { readListedSubjectChannels: (): Listing => listingOf({ sites: [[ account, channel ]] }) }));

        await runFor(6);

        assert.equal(getSignInState({ domain: account, kind: "site" })?.status, "needsLogin", "the account site's page decided");
        assert.equal(read.mock.callCount(), 0, "and the answer its page received was never read");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "www." + account);
        });
      }
    });

  test("a page closed before its load settles leaves the load's rejection handled", async (t) => {

    // The load never settles until the page closes, which rejects it as a closed page's navigation rejects, after the reading has answered.
    const captured: unknown[] = [];
    const onRejection = (reason: unknown): void => {

      captured.push(reason);
    };

    process.on("unhandledRejection", onRejection);
    t.after(() => process.off("unhandledRejection", onRejection));

    const load = Promise.withResolvers<null>();
    const page = Object.assign(makeSitePage([LINKED], async (): Promise<null> => load.promise), { close: async (): Promise<void> => {

      pageEvents.push("close");
      load.reject(new Error("Navigating frame was detached."));
    } });

    flag();
    requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => page));

    await runFor(6);
    await settle(10);

    assert.equal(getSignInState(SITE_SUBJECT)?.status, "verified", "the reading answered while the load was still out");
    assert.deepEqual(captured, [], "and the load's rejection at the page's close was handled");
    assert.equal(clock.pending, 0, "leaving nothing on the clock");
  });

  test("a login on a plain YouTube page queues no YouTube TV check and reads the YouTube channel, a login on Fios's sign-in host " +
    "checks Fios, and one on Google's sign-in host checks nothing", async () => {

    /* The listing holds a YouTube TV channel ahead of a plain YouTube channel, both on youtube.com, so a login read by its domain alone would check YouTube TV
     * or read its channel. The real resolver reads www.youtube.com as the site youtube.com, secure.verizon.com as Fios's record and accounts.google.com as the
     * site google.com, which no record holds. A browser that is gone answers a queued check at once, so a check a login queues is heard in its request's turn.
     */
    const checks: LoginCheck[] = [];
    const youtube = { name: "Case YouTube", url: "https://www.youtube.com/@case/live" } as ResolvedChannel;
    const listing = listingOf({ signIns: [[ "yttv", { name: "Case YouTube TV", url: "https://tv.youtube.com/live" } ]],
      sites: [[ "youtube.com", youtube ]] });
    const gone = makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED]), { isBrowserConnected: (): boolean => false });

    setLoginCheckObserver((check) => { checks.push(check); });

    try {

      flag({ domain: "youtube.com", kind: "site" });
      requestLoginCheck({ service: null, url: "https://www.youtube.com/signin" }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED]),
        { readListedSubjectChannels: (): Listing => listing }));

      await runFor(6);

      assert.deepEqual(checks, [], "the plain YouTube login queued no YouTube TV check");
      assert.ok(pageEvents.includes("goto:" + youtube.url), "and read the YouTube channel's page");

      requestLoginCheck({ service: null, url: "https://secure.verizon.com/signin" }, gone);

      assert.ok((checks.length > 0) && checks.every(({ service }) => service === "fios"), "a login on Fios's sign-in host checks Fios");

      checks.length = 0;
      requestLoginCheck({ service: null, url: "https://accounts.google.com/signin" }, gone);

      assert.deepEqual(checks, [], "and a login on Google's sign-in host checks nothing");
      assert.equal(hasSiteReading("google.com"), false, "nor reads the site, where no channel is listed");
    } finally {

      setLoginCheckObserver(() => { /* No observer between rows. */ });
    }
  });

  /* The background check of linked channel websites, which the restart check's quiet observer runs through checkLinkedSites: a site verified a day ago is read
   * on a page of its listed channel, by the site's own network answers alone, and confirmed or marked as needing its TV provider link. The rows call the check
   * as a quiet tick would, on the describe's page double and site dependencies, with Channel Website's switch on, the stream registry's count and its
   * registration subscription standing in, and the scheduler on the store's own clock, since the check reads each site's age on its clock against the store's
   * timestamps. A row that needs a requested read, or a read holding the guard, queues one for a stub provider whose walk answers one channel as its whole
   * lineup on a page it navigates for itself.
   */
  describe("checkLinkedSites - the background check of linked channel websites", () => {

    // The interval the check leaves a site between readings, mirroring the module-private SITE_LINK_CHECK_INTERVAL_MS in precaching.ts, a day.
    const DAY_MS = 86400000;

    // The settle delay before a requested cycle walks, mirroring the module-private PRECACHE_DELAY in precaching.ts.
    const PRECACHE_DELAY_MS = 5000;

    // The seconds a reading runs when no answer confirms: the page watch's whole span.
    const SPAN_SECONDS = SIGN_IN_WATCH_SPAN_MS / 1000;

    // The line a mark the check writes warns with.
    const DROPPED_LINE = "%s has dropped its TV provider link. PrismCast will try to sign you in again.";

    // Food Network's site and the channel listed there, whose own platform answers for its TV provider link.
    const FOOD = "foodnetwork.com";
    const FOOD_CHANNEL = { name: "Food Network", url: "https://watch.foodnetwork.com/channel/food-network" } as ResolvedChannel;
    const FOOD_SUBJECT: SignInSubject = { domain: FOOD, kind: "site" };

    // A third site the listing holds, after Food Network and the describe's site.
    const OTHER = "case-other-link.test";
    const OTHER_CHANNEL = { name: "Case Other Link", url: "https://www." + OTHER + "/live" } as ResolvedChannel;

    /* More of the site's own answers, in the shapes their platforms' recorded answers take, each value invented: Food Network's user answer for an anonymous
     * account, which reads unlinked, and Adobe's classic authorize answer naming a TV provider, which confirms.
     */
    const anonymousAnswer = (): HTTPResponse => makePageResponse({ body: JSON.stringify({ data: { attributes: { anonymous: true }, type: "user" } }),
      url: FOOD_USER_URL });
    const classicAnswer = (): HTTPResponse => makePageResponse({ body: "<authorization><mvpdId>Case_MVPD</mvpdId></authorization>", method: "POST",
      url: "https://sp.auth.adobe.com/adobe-services/shortAuthorize" });

    // A stub provider whose walk answers one channel as its whole lineup, on a page it navigates for itself, and the ended login of a person's login of it.
    const PROVIDER_STUB = { discoverChannels: async (): Promise<GuideLineup> => ({ channels: [{ channelSelector: "Case", name: "Case" }], complete: true }),
      guideUrl: "https://www.case-link-provider.test/guide", handlesOwnNavigation: true, label: "Case Link Provider", slug: "case-link-provider", strategy: {} };
    const PROVIDER = { ...PROVIDER_STUB, signIn: makeSignIn(PROVIDER_STUB) } as unknown as ProviderModule;
    const PROVIDER_LOGIN = { service: PROVIDER.signIn.id, url: "https://www.case-link-provider.test/login" };

    // The running switches the describe's hook restores, how many streams the registry's count reads, the check's registration listeners, how many times the
    // listing was read, and how many browser acquisitions the check's dependencies made, each reset per row.
    let originalServices: string[];
    let streams = 0;
    let listingReads = 0;
    let acquisitions = 0;
    const registrations = new Set<() => void>();

    beforeEach(() => {

      // The check reads each site's age on its own clock against the store's timestamps, so the rows run the scheduler on the store's clock.
      clock = storeClock;
      originalServices = CONFIG.channels.automaticLoginServices;
      CONFIG.channels.automaticLoginServices = ["direct"];
      streams = 0;
      listingReads = 0;
      acquisitions = 0;
      registrations.clear();
    });

    afterEach(async () => {

      CONFIG.channels.automaticLoginServices = originalServices;

      for(const release of holds.splice(0)) {

        release();
      }

      await settle(10);

      clearLoginState();
    });

    /**
     * Builds the check's dependencies: the describe's site dependencies over a page factory, with the listing holding Food Network, the describe's site and a
     * third site in that order, each a channel website, the provider stub answered by its slug and its id with its lineup written nowhere, the stream count and
     * registration this describe drives, and each listing read and browser acquisition counted.
     * @param open - Answers the page each session opens.
     * @param overrides - The members a row drives itself.
     * @returns The dependencies.
     */
    function makeCheckDeps(open: () => Promise<Page>, overrides: Partial<PrecachingDeps> = {}): PrecachingDeps {

      return makeSiteDeps(open, {

        getCurrentBrowser: async (): Promise<Browser> => {

          acquisitions++;

          return {} as unknown as Browser;
        },
        getPersistedLineup: (): null => null,
        getProviderBySlug: (slug: string): ProviderModule | undefined => ((slug === PROVIDER.slug) ? PROVIDER : undefined),
        getProviderForSignIn: (id: string): ProviderModule | undefined => ((id === PROVIDER.signIn.id) ? PROVIDER : undefined),
        getSignIn: (id: string): SignIn | undefined => ((id === PROVIDER.signIn.id) ? PROVIDER.signIn : undefined),
        getStreamCount: (): number => streams,
        onStreamRegistered: (listener: () => void): (() => void) => {

          registrations.add(listener);

          return (): void => {

            registrations.delete(listener);
          };
        },
        persistProviderLineup: async (): Promise<void> => { /* The lineup is not under test here. */ },
        readListedSubjectChannels: (): Listing => {

          listingReads++;

          return listingOf({ sites: [ [ FOOD, FOOD_CHANNEL ], [ SITE, SITE_CHANNEL ], [ OTHER, OTHER_CHANNEL ] ] });
        },
        ...overrides
      });
    }

    /**
     * Builds a page of a site the check reads: the describe's page double, whose network answers the row tells it, those its load brings as the load is sent and
     * any later one through the tell it hands back, each told to every response listener standing then.
     * @param answers - The network answers the page's load brings.
     * @returns The page, and the tell a row hands a later answer to.
     */
    function makeLinkPage(answers: readonly HTTPResponse[] = []): { readonly page: Page; readonly tell: (answer: HTTPResponse) => void } {

      const responses = makeFakePage();
      const tell = (answer: HTTPResponse): void => {

        responses.emit("response", answer);
      };
      const page = Object.assign(makeSitePage([SILENT]), {

        goto: async (url: string): Promise<null> => {

          pageEvents.push("goto:" + url);

          for(const answer of answers) {

            tell(answer);
          }

          return null;
        },
        off: responses.page.off.bind(responses.page),
        on: responses.page.on.bind(responses.page)
      });

      return { page, tell };
    }

    /**
     * Marks each site verified at this instant and moves the clock a day on, so each one's confirmation is a day old and the check reads it due, and starts the
     * row's record of health events after them.
     * @param domains - The sites to mark.
     */
    function verifiedADayAgo(...domains: string[]): void {

      for(const domain of domains) {

        markSignInVerified({ domain, kind: "site" });
      }

      clock.advance(DAY_MS);
      events = [];
    }

    /**
     * Tells each registration listener standing that a stream registered, counting it in the registry's count.
     */
    function startStream(): void {

      streams++;

      for(const listener of Array.from(registrations)) {

        listener();
      }
    }

    /**
     * Counts the lines the warn mock wrote in the dropped link's words.
     * @param warn - The warn mock.
     * @returns The calls in those words, each with its arguments.
     */
    function droppedLines(warn: { mock: { calls: readonly { arguments: readonly unknown[] }[] } }): (readonly unknown[])[] {

      return warn.mock.calls.filter((call) => call.arguments[0] === DROPPED_LINE).map((call) => call.arguments);
    }

    test("a due Food Network site whose own answer reads its account anonymous is marked needing login at its TV provider link, and the drop is warned of once",
      async (t) => {

        const warn = t.mock.method(LOG, "warn", () => undefined);

        assert.equal(isChannelWebsite(FOOD_CHANNEL), true, "precondition: Food Network's listed channel is a channel website");

        verifiedADayAgo(FOOD);
        checkLinkedSites(makeCheckDeps(async (): Promise<Page> => makeLinkPage([anonymousAnswer()]).page));

        await runFor(1);

        assert.equal(isBackgroundPageHeld(FOOD), true, "the page is held under the site's domain while it is read");
        assert.equal(hasSiteReading(FOOD), true, "and the reading stands under the domain");

        await runFor(SPAN_SECONDS + 1);

        const state = getSignInState(FOOD_SUBJECT);

        assert.equal(state?.status, "needsLogin", "the anonymous answer marked the site needing login");
        assert.equal(state.providerLink, true, "carrying its TV provider link's kind");
        assert.deepEqual(emitted(), [[ FOOD_SUBJECT, "needsLogin" ]], "with one event");
        assert.deepEqual(droppedLines(warn), [[ DROPPED_LINE, "Food Network" ]], "and one warning naming the site");
        assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url, "close" ], "the page loaded the listed channel's address with no overlay poll, and closed");
        assert.equal(hasSiteReading(FOOD), false, "and the reading dropped its controller at its end");
      });

    test("a due Food Network site whose own answer reads it linked is marked verified at the answer, which lifts a TV Everywhere login's end written meanwhile",
      async () => {

        const { page, tell } = makeLinkPage();

        verifiedADayAgo(FOOD);
        checkLinkedSites(makeCheckDeps(async (): Promise<Page> => page));

        await runFor(2);

        endTvEverywhereLogin(FOOD_SUBJECT, "noService");

        const answeredAt = clock.now();

        tell(linkedAnswer());

        await runFor(2);

        const state = getSignInState(FOOD_SUBJECT);
        const timestamp = state?.timestamp ?? 0;

        assert.equal(state?.status, "verified", "the linked answer confirmed the site");
        assert.ok((timestamp >= answeredAt) && (timestamp <= clock.now()), "rewriting the verified state at the reading's answer");
        assert.equal(getLinkEntry(FOOD_SUBJECT)?.end, undefined, "and lifting the end the site's link entry took during the reading");
        assert.deepEqual(emitted(), [[ FOOD_SUBJECT, "success" ]], "with one event");
      });

    test("a classic provider answer naming a TV provider confirms the site", async () => {

      verifiedADayAgo(SITE);
      checkLinkedSites(makeCheckDeps(async (): Promise<Page> => makeLinkPage([classicAnswer()]).page));

      await runFor(3);

      assert.equal(getSignInState(SITE_SUBJECT)?.status, "verified", "the classic answer confirmed the site");
      assert.ok((getSignInState(SITE_SUBJECT)?.timestamp ?? 0) > BASE_TIME_MS, "at the reading's answer");
      assert.deepEqual(emitted(), [[ SITE_SUBJECT, "success" ]], "with one event");
      assert.deepEqual(pageEvents, [ "open", "goto:" + SITE_URL, "close" ], "and the page closed at the confirmation");
    });

    test("a logged-out answer a confirmed one follows reads confirmed, the reading running on past the logged-out one", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { page, tell } = makeLinkPage([anonymousAnswer()]);

      verifiedADayAgo(FOOD);
      checkLinkedSites(makeCheckDeps(async (): Promise<Page> => page));

      await runFor(4);

      assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url ], "the logged-out answer at the load leaves the page open");

      tell(linkedAnswer());

      await runFor(2);

      assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url, "close" ], "the confirmed answer after it ends the reading");
      assert.equal(getSignInState(FOOD_SUBJECT)?.status, "verified", "and decides it");
      assert.deepEqual(emitted(), [[ FOOD_SUBJECT, "success" ]], "with one event");
      assert.deepEqual(droppedLines(warn), [], "and no warning");
    });

    test("an answer that decides nothing writes nothing, and the site waits a day from that reading before it is read again", async () => {

      const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([previewAnswer()]).page);

      verifiedADayAgo(SITE);
      checkLinkedSites(deps);

      await runFor(SPAN_SECONDS + 2);

      assert.deepEqual(getSignInState(SITE_SUBJECT), { status: "verified", timestamp: BASE_TIME_MS }, "the preview's answer decided nothing, so the state stands");
      assert.deepEqual(events, [], "and nothing was written");
      assert.deepEqual(pageEvents, [ "open", "goto:" + SITE_URL, "close" ], "precondition: the reading ran its span and closed its page");

      pageEvents = [];
      checkLinkedSites(deps);
      clock.advance(DAY_MS - 5000);
      checkLinkedSites(deps);

      await runFor(1);

      assert.deepEqual(pageEvents, [], "neither the next quiet tick nor one a few seconds short of a day after the reading reads the site");

      clock.advance(5000);
      checkLinkedSites(deps);

      await runFor(1);

      assert.deepEqual(pageEvents, [ "open", "goto:" + SITE_URL ], "and a quiet tick a day after the reading reads it again");
    });

    /* The check's own readings of a site are aged on the clock's monotonic reading, so a step of the time of day moves no site's re-read, while the verified
     * state the store saved is aged on the time of day, a site verified days before standing due whichever way the time of day steps.
     */
    for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

      test("a site the check read is not read again a millisecond short of a day after that reading and is at a day, when the time of day steps " + direction +
        " an hour", async () => {

        const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([previewAnswer()]).page);

        verifiedADayAgo(SITE);
        clock.advance(DAY_MS);
        checkLinkedSites(deps);

        // The reading's instant is noted as its page closes, in the same turn, so the clock's reading at the step that closed it is the reading's own.
        for(let second = 0; !pageEvents.includes("close"); second++) {

          assert.ok(second <= (SPAN_SECONDS + 2), "the reading ran past its span");
          // eslint-disable-next-line no-await-in-loop -- Each second settles before the next is read.
          await runFor(1);
        }

        const readAt = clock.monotonic();

        pageEvents = [];
        clock.stepWall(stepMs);
        clock.advance((readAt + DAY_MS) - 1 - clock.monotonic());
        checkLinkedSites(deps);

        await settle(10);

        assert.deepEqual(pageEvents, [], "a millisecond short of a day after the reading the site is not read");

        clock.advance(1);
        checkLinkedSites(deps);

        await runFor(1);

        assert.deepEqual(pageEvents.slice(0, 2), [ "open", "goto:" + SITE_URL ], "and a day after it the site is read again");
      });
    }

    test("a site verified a millisecond short of a day before the time of day is not read and one verified a day before it is, after the time of day steps",
      async () => {

        const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([linkedAnswer()]).page);

        markSignInVerified(SITE_SUBJECT);
        clock.stepWall(DAY_MS - 1);
        checkLinkedSites(deps);

        await settle(10);

        assert.deepEqual(pageEvents, [], "the verified state a millisecond short of a day old by the time of day leaves the site unread");

        clock.stepWall(1);
        checkLinkedSites(deps);

        await runFor(1);

        assert.deepEqual(pageEvents.slice(0, 2), [ "open", "goto:" + SITE_URL ], "and a day old by the time of day the site is read");
      });

    test("no site is read that was verified within a day, needs login, holds a TV Everywhere login's end, holds no state with or without a linking provider, " +
      "is a sign-in record, or is no channel website", async () => {

      // Every case stands on a site or a record a channel lists, the account site under a user's mapping that gives it a service tag of its own.
      const account = "case-account.test";
      const accountChannel = { name: "Case Account", url: "https://www." + account + "/live" } as ResolvedChannel;
      const listed = (domain: string): readonly [ string, ResolvedChannel ] => [ domain, { name: domain, url: "https://www." + domain + "/live" } ];
      const ROW = getSignIn("disneyplus") ?? assert.fail("The registry holds Disney+'s row.");
      const sites = [ "case-needs-link.test", "case-ended-link.test", "case-linked-by.test", "case-unknown-link.test" ];
      const rowChannel = { name: "Case Disney", url: "https://www.disneyplus.com/browse/live" } as ResolvedChannel;
      const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([linkedAnswer()]).page, {

        readListedSubjectChannels: (): Listing => listingOf({ signIns: [[ ROW.id, rowChannel ]],
          sites: [ ...sites.map(listed), [ account, accountChannel ], [ SITE, SITE_CHANNEL ] ] })
      });

      await mutateProfiles((data) => {

        data.domains["www." + account] = { profile: "standard", service: "Case Account", serviceTag: "caseaccount" };
      });

      try {

        assert.equal(isChannelWebsite(accountChannel), false, "precondition: the mapped site is no channel website");

        // Every case but the describe's site is a day old, and the describe's site a millisecond short of a day.
        markSignInNeedsLogin({ domain: "case-needs-link.test", kind: "site" });
        markSignInVerified({ domain: "case-ended-link.test", kind: "site" });
        endTvEverywhereLogin({ domain: "case-ended-link.test", kind: "site" }, "noService");
        noteTvEverywhereLoginProvider({ domain: "case-linked-by.test", kind: "site" }, "yttv", "linked");
        markSignInVerified({ domain: account, kind: "site" });
        markSignInVerified({ id: ROW.id, kind: "signIn" });
        clock.advance(1);
        markSignInVerified(SITE_SUBJECT);
        clock.advance(DAY_MS - 1);
        events = [];

        assert.equal(getLinkEntry({ domain: "case-linked-by.test", kind: "site" })?.linkedBy, "yttv", "precondition: a site holds its linking provider alone");

        checkLinkedSites(deps);

        await runFor(2);

        assert.deepEqual(pageEvents, [], "no case's page was opened");
        assert.equal(acquisitions, 0, "and no browser was asked for");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "www." + account);
        });
      }
    });

    // The quiet observer calls the check at every quiet tick, so a tick with nothing due reads the store alone, never the listing, and drops the subscription to
    // stream registration it took, so the ticks leave no listener behind them.
    test("a quiet tick with no site in the store due walks no listing, and one with a site due walks it", async () => {

      const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([linkedAnswer()]).page);

      markSignInVerified(SITE_SUBJECT);
      checkLinkedSites(deps);

      await runFor(1);

      assert.equal(listingReads, 0, "a site verified within a day leaves the store with no candidate, so the listing is never walked");
      assert.deepEqual(pageEvents, [], "and nothing is read");
      assert.equal(registrations.size, 0, "and the tick dropped its subscription to stream registration");

      clock.advance(DAY_MS);
      checkLinkedSites(deps);

      await runFor(1);

      assert.notEqual(listingReads, 0, "a day later the store names the site, and the listing is walked");
      assert.deepEqual(pageEvents.slice(0, 2), [ "open", "goto:" + SITE_URL ], "and the site is read");
    });

    /* Each gate the check's start reads stands it down before it opens a page or asks for a browser. The guard is held by a requested read, whose wait the
     * check's turns read as well, and by a guide cycle's walk with nothing queued, which the start's own read of the guard alone stops, since a check started
     * under it would open a site's page beside the walk and release at its end a guard it never took.
     */
    test("nothing is read with the switch off, a login on screen, an impaired or absent browser, a stream registered, the guard held, or once a shutdown has begun",
      async () => {

        const open = async (): Promise<Page> => makeLinkPage([linkedAnswer()]).page;

        // The provider the cycle's case walks, a provider of its own whose walk pends until that case's restore releases it.
        const walk = Promise.withResolvers<GuideLineup>();
        const walkedStub = { ...PROVIDER_STUB, discoverChannels: async (): Promise<GuideLineup> => walk.promise, guideUrl: "https://www.case-walked-provider.test/guide",
          label: "Case Walked Provider", slug: "case-walked-provider" };
        const walked = { ...walkedStub, signIn: makeSignIn(walkedStub) } as unknown as ProviderModule;
        const cases: [ string, () => Promise<Partial<PrecachingDeps>>, () => void ][] = [

          [ "Channel Website's switch off", async (): Promise<Partial<PrecachingDeps>> => {

            CONFIG.channels.automaticLoginServices = [];

            return {};
          }, (): void => {

            CONFIG.channels.automaticLoginServices = ["direct"];
          } ],
          [ "a login on screen", async (): Promise<Partial<PrecachingDeps>> => {

            await startLogin();

            return {};
          }, clearLoginState ],
          [ "an impaired browser", async (): Promise<Partial<PrecachingDeps>> => ({ getCaptureImpairment: (): CaptureImpairment => IMPAIRED }), (): void => undefined ],
          [ "no browser connected", async (): Promise<Partial<PrecachingDeps>> => ({ isBrowserConnected: (): boolean => false }), (): void => undefined ],
          [ "a stream registered", async (): Promise<Partial<PrecachingDeps>> => {

            streams = 1;

            return {};
          }, (): void => {

            streams = 0;
          } ],
          [ "a graceful shutdown begun", async (): Promise<Partial<PrecachingDeps>> => ({ isGracefulShutdown: (): boolean => true }), (): void => undefined ],
          [ "a guide cycle's walk holding the guard with no requested read waiting", async (): Promise<Partial<PrecachingDeps>> => {

            // The cycle starts as a launch requests one, with the walked provider in use by its record's verified state, on dependencies whose page,
            // acquisition and overlay poll record nothing, so the case's reads see the check alone.
            const page = { close: async (): Promise<void> => { /* Nothing to record. */ },
              evaluateOnNewDocument: async (): Promise<void> => { /* No mute to install. */ }, isClosed: (): boolean => false } as unknown as Page;

            markSignInVerified({ id: walked.signIn.id, kind: "signIn" });
            startPrecaching(makeCheckDeps(async (): Promise<Page> => page, { createDiscoveryPage: async (): Promise<Page> => page,
              getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser, getProviderBySlug: (): ProviderModule => walked,
              getProviderSlugs: (): string[] => [walked.slug], startOverlayHandling: async (): Promise<void> => { /* No poll to record. */ } }));

            await runFor(PRECACHE_DELAY_MS / 1000 + 1);

            assert.equal(isBackgroundPageHeld(walked.signIn.id), true, "precondition: the cycle's walk holds its guide page");

            return {};
          }, (): void => {

            walk.resolve({ channels: [{ channelSelector: "Case", name: "Case" }], complete: true });
          } ],
          [ "a requested read holding the guard while it waits on another page of its service", async (): Promise<Partial<PrecachingDeps>> => {

            holdPage(PROVIDER.signIn.id, PROVIDER.guideUrl);
            requestLoginCheck(PROVIDER_LOGIN, makeCheckDeps(open));

            await settle(10);

            return {};
          }, (): void => undefined ]
        ];

        verifiedADayAgo(SITE);

        for(const [ name, stand, restore ] of cases) {

          // eslint-disable-next-line no-await-in-loop -- Each case stands its gate before the check reads it.
          checkLinkedSites(makeCheckDeps(open, await stand()));

          // eslint-disable-next-line no-await-in-loop -- What the call started, were it anything, lands before the case is read.
          await runFor(1);

          assert.deepEqual(pageEvents, [], name + ": no page is opened");
          assert.equal(acquisitions, 0, name + ": and no browser is asked for");
          assert.equal(hasSiteReading(SITE), false, name + ": nor a reading started");

          restore();
        }

        assert.equal(getSignInState(SITE_SUBJECT)?.timestamp, BASE_TIME_MS, "and the site's verification stands as it was");
      });

    test("a stream registering mid-reading closes the page at once, writes nothing and ends the check, its next due site unread though the stream has ended",
      async () => {

        const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([anonymousAnswer()]).page);

        verifiedADayAgo(FOOD, SITE);
        checkLinkedSites(deps);

        await runFor(2);

        assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url ], "precondition: the check reads Food Network first");

        startStream();
        streams = 0;

        await settle(10);

        assert.deepEqual(pageEvents.slice(0, 3), [ "open", "goto:" + FOOD_CHANNEL.url, "close" ], "the registration closed the reading's page at once");
        assert.equal(hasSiteReading(FOOD), false, "and the reading dropped its controller");

        await runFor(SPAN_SECONDS + 2);

        assert.deepEqual(pageEvents.filter((event) => event !== "close"), [ "open", "goto:" + FOOD_CHANNEL.url ],
          "the check ended there, leaving the site due next unread");
        assert.deepEqual(events, [], "and nothing was written");
        assert.equal(registrations.size, 0, "the check dropped its subscription to stream registration");

        pageEvents = [];
        checkLinkedSites(deps);

        await runFor(1);

        assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url ], "and a later quiet tick starts a check afresh, the ended reading having kept no instant");
      });

    test("the sites go one at a time, in the listing's order, and a quiet tick during the check starts no second one", async () => {

      const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([previewAnswer()]).page);

      verifiedADayAgo(OTHER, SITE, FOOD);
      checkLinkedSites(deps);

      await runFor(2);

      checkLinkedSites(deps);

      await runFor(1);

      assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url ], "Food Network, first in the listing, is read alone");
      assert.equal(isBackgroundPageHeld(SITE), false, "with no page of the next site open beside it");

      await runFor(SPAN_SECONDS);

      assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url, "close", "open", "goto:" + SITE_URL ], "the next site's page opens once the first has closed");

      await runFor(2 * SPAN_SECONDS);

      assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url, "close", "open", "goto:" + SITE_URL, "close", "open", "goto:" + OTHER_CHANNEL.url, "close" ],
        "and the third's after the second's");
    });

    test("a requested read queued during the check ends it at its next turn, and runs at the check's release", async () => {

      const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([previewAnswer()]).page);

      verifiedADayAgo(FOOD, SITE);
      checkLinkedSites(deps);

      await runFor(2);

      requestServiceReads(new Set([PROVIDER.slug]), deps);

      await runFor(SPAN_SECONDS + 2);

      assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url, "close", "open", "overlay", "close" ],
        "the check read Food Network alone, and its release ran the requested read's walk on a page of its own");
      assert.equal(isBackgroundPageHeld(SITE), false, "leaving the next site unread");
    });

    test("a person's check of the same site ends the check's reading, and only the person's reading answers", async () => {

      const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([previewAnswer()]).page);

      verifiedADayAgo(SITE);
      checkLinkedSites(deps);

      await runFor(2);

      // A tune raises the site's flag during the reading, and the person's login of the site then ends with its check.
      flag();
      requestLoginCheck({ service: null, url: LOGIN_URL }, deps);

      await settle(10);

      assert.deepEqual(pageEvents.slice(0, 3), [ "open", "goto:" + SITE_URL, "close" ], "the person's check ended the check's reading, closing its page");
      assert.equal(hasSiteReading(SITE), true, "and its own reading stands under the domain");

      await runFor(SPAN_SECONDS + 2);

      assert.equal(getSignInState(SITE_SUBJECT), null, "the person's reading, which could not tell, cleared the flag");
      assert.deepEqual(emitted(), [[ SITE_SUBJECT, "failed" ]], "and is the only one that answered");
    });

    test("a cycle that fires during the check waits for the check's release before it walks", async () => {

      let walks = 0;

      const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([previewAnswer()]).page, {

        // The cycle reads the registry's slugs only once it walks, past the guard, the browser and the busy gates, so each read is one walk.
        getProviderSlugs: (): string[] => {

          walks++;

          return [];
        }
      });

      verifiedADayAgo(SITE);
      checkLinkedSites(deps);

      await runFor(1);

      startPrecaching(deps);

      await runFor(PRECACHE_DELAY_MS / 1000 + 1);

      assert.equal(walks, 0, "the cycle fired during the check's reading and walked nothing");

      await runFor(SPAN_SECONDS - 5);

      assert.equal(hasSiteReading(SITE), false, "precondition: the check has released the guard");
      assert.equal(walks, 0, "the scope it waited with is handed on as a fresh request, on its own settle delay");

      await runFor(PRECACHE_DELAY_MS / 1000 + 1);

      assert.equal(walks, 1, "and the cycle that request armed walks");
    });

    test("the shutdown's stop ends the check and its reading, closing the page and writing nothing", async () => {

      const deps = makeCheckDeps(async (): Promise<Page> => makeLinkPage([anonymousAnswer()]).page);

      verifiedADayAgo(FOOD, SITE);
      checkLinkedSites(deps);

      await runFor(2);

      stopPrecaching();

      assert.equal(hasSiteReading(FOOD), false, "the stop drops the reading in its own turn");

      await settle(10);

      assert.deepEqual(pageEvents.slice(0, 3), [ "open", "goto:" + FOOD_CHANNEL.url, "close" ], "and its abort closed the reading's page");

      await runFor(SPAN_SECONDS + 2);

      assert.deepEqual(pageEvents.filter((event) => event !== "close"), [ "open", "goto:" + FOOD_CHANNEL.url ], "the check read no further site");
      assert.deepEqual(events, [], "and nothing was written");
    });

    // A reading writes its answer only while the site's state entry stands as the reading found it, so a confirmation a tune writes during the reading stands over
    // the reading's own answer. The row reads the reading under way before the tune's confirmation, since a check that read nothing would leave the state standing too.
    test("a reading's write is dropped when the site's state changed during the reading", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { page, tell } = makeLinkPage();

      verifiedADayAgo(FOOD);
      checkLinkedSites(makeCheckDeps(async (): Promise<Page> => page));

      await runFor(2);

      assert.equal(hasSiteReading(FOOD), true, "precondition: the reading stands under the domain");
      assert.deepEqual(pageEvents, [ "open", "goto:" + FOOD_CHANNEL.url ], "and its page opened");

      // A tune confirms the site during the reading, and the site's answer then reads its account anonymous.
      markSignInVerified(FOOD_SUBJECT);

      const confirmedAt = clock.now();

      events = [];
      tell(anonymousAnswer());

      await runFor(SPAN_SECONDS + 2);

      assert.deepEqual(getSignInState(FOOD_SUBJECT), { status: "verified", timestamp: confirmedAt }, "the confirmation the reading did not find stands");
      assert.deepEqual(events, [], "with nothing written over it");
      assert.deepEqual(droppedLines(warn), [], "and no warning");
    });

    test("on the shared page session, a confirming answer at the load ends the check's reading at once, while a person's check still closes its page at its " +
      "page watch's end", async () => {

      // The site's answer confirms its link as the load is sent, and the page reads neither side, so a page watch runs to its ceiling.
      const open = async (): Promise<Page> => makeSitePage([SILENT], undefined, [linkedAnswer()]);

      verifiedADayAgo(SITE);
      checkLinkedSites(makeCheckDeps(open));

      await runFor(3);

      assert.deepEqual(pageEvents, [ "open", "goto:" + SITE_URL, "close" ], "the check's reading ended at the confirming answer, well short of the span");
      assert.equal(getSignInState(SITE_SUBJECT)?.status, "verified", "and confirmed the site");

      flag();
      pageEvents = [];
      requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(open));

      await runFor(SPAN_SECONDS - 2);

      assert.deepEqual(pageEvents, [ "open", "goto:" + SITE_URL ], "a person's check keeps its page open while its page watch reads, though the answer confirmed");

      await runFor(4);

      assert.deepEqual(pageEvents, [ "open", "goto:" + SITE_URL, "close" ], "and closes it at the page watch's end");
      assert.equal(getSignInState(SITE_SUBJECT)?.status, "verified", "where the site's answer decides");
    });
  });

  /* A sign-in row's check: the site's check keyed on a record no provider's module names, which the end of a login reaches for the row's service and an
   * automatic login's submit reaches for its record. The rows read Disney+'s row from the real registry on the describe's store, clock and page double, list a
   * channel for the row's record, whose page the check reads, and record what each login check observer heard and the browser acquisitions the check's
   * dependencies made, so a row reads whether the check reached for a browser at all. A row that needs another page of the record open holds one through the
   * page helper on dependencies of its own, which the count leaves out.
   */
  describe("a sign-in row's check", () => {

    const { hasBackgroundPageWaiters } = __internalForTests;

    // Disney+'s row and its sign-in subject, the start page a login by service opens, and the channel listed for the row, whose page the check reads.
    const ROW = getSignIn("disneyplus") ?? assert.fail("The registry holds Disney+'s row.");
    const ROW_SUBJECT: SignInSubject = { id: ROW.id, kind: "signIn" };
    const START_PAGE = "https://www.disneyplus.com/identity/login";
    const CHANNEL_URL = "https://www.disneyplus.com/browse/live";
    const CHANNEL = { name: "Case Disney", url: CHANNEL_URL } as ResolvedChannel;

    // What the row's loaded page shows a read, carrying no marker: the account signed in, signed out or neither on the channel's page, and a landing on the
    // site's profile picker.
    const rowViewOf = (path: string, ...controls: (readonly SignInWordKind[])[]): SignInPageView => ({ controls, host: "www.disneyplus.com", loaded: true,
      marked: false, markedOut: false, path });
    const SIGNED_IN = rowViewOf("/browse/live", ["accountIn"]);
    const SIGNED_OUT = rowViewOf("/browse/live", ["accountOut"]);
    const UNDECIDED = rowViewOf("/browse/live");
    const ON_PICKER = rowViewOf("/profiles/select");

    // The ended login a login by service of the row hands the check.
    const BY_SERVICE = { service: ROW.id, url: START_PAGE };

    // Paramount+'s row and its sign-in subject, which declares a signed-in marker, the live TV channel listed for it, whose page its check reads, and what that
    // page shows a read: loaded, with no control and no marker, unless the read names otherwise.
    const PARAMOUNT = getSignIn("paramountplus") ?? assert.fail("The registry holds Paramount+'s row.");
    const PARAMOUNT_SUBJECT: SignInSubject = { id: PARAMOUNT.id, kind: "signIn" };
    const PARAMOUNT_LIVE_URL = "https://www.paramountplus.com/live-tv/";
    const PARAMOUNT_CHANNEL = { name: "Case Paramount", url: PARAMOUNT_LIVE_URL } as ResolvedChannel;
    const paramountViewOf = (path: string, read: Partial<SignInPageView> = {}): SignInPageView => ({ controls: [], host: "www.paramountplus.com", loaded: true,
      marked: false, markedOut: false, path, ...read });

    // What the login check observer and the automatic one heard, and the browser acquisitions the check's dependencies made, each reset per row.
    let personChecks: LoginCheck[] = [];
    let automaticChecks: LoginCheck[] = [];
    let acquisitions = 0;

    // The signal each row's end aborts before it releases the pages the row held, which ends any wait a row started beside the check's.
    let rowEnd = new AbortController();

    beforeEach(() => {

      rowEnd = new AbortController();
      personChecks = [];
      automaticChecks = [];
      acquisitions = 0;
      setLoginCheckObserver((check) => {

        personChecks.push(check);
      });
      setAutomaticLoginCheckObserver((check) => {

        automaticChecks.push(check);
      });
    });

    afterEach(async () => {

      rowEnd.abort();

      for(const release of holds.splice(0)) {

        release();
      }

      await settle(10);

      clearLoginState();
      setLoginCheckObserver(() => { /* No observer between rows. */ });
      setAutomaticLoginCheckObserver(() => { /* No observer between rows. */ });
    });

    /**
     * Builds the check's dependencies: the describe's site dependencies over the page factory, with the channels listed for the row's record and for
     * Paramount+'s beside the site's, and each browser acquisition counted.
     * @param open - Answers the page each session opens.
     * @param overrides - The members a row drives itself.
     * @returns The dependencies.
     */
    function makeRowDeps(open: () => Promise<Page>, overrides: Partial<PrecachingDeps> = {}): PrecachingDeps {

      return makeSiteDeps(open, {

        getCurrentBrowser: async (): Promise<Browser> => {

          acquisitions++;

          return {} as unknown as Browser;
        },
        readListedSubjectChannels: (): Listing => listingOf({ signIns: [ [ ROW.id, CHANNEL ], [ PARAMOUNT.id, PARAMOUNT_CHANNEL ] ], sites: [[ SITE, SITE_CHANNEL ]] }),
        ...overrides
      });
    }

    /**
     * Builds the dependencies of a check whose page answers one view to every read.
     * @param view - What every read of the page answers.
     * @param overrides - The members a row drives itself.
     * @returns The dependencies.
     */
    function readingOf(view: SignInPageView, overrides: Partial<PrecachingDeps> = {}): PrecachingDeps {

      return makeRowDeps(async (): Promise<Page> => makeSitePage([view]), overrides);
    }

    /**
     * Holds a page of the record open at the listed channel's address through holdPage, until the row releases it or the row ends.
     * @param holdMs - The hold the page declares, or undefined for a page declaring none.
     * @returns The release.
     */
    function holdRecordPage(holdMs?: number): () => void {

      return holdPage(ROW.id, CHANNEL_URL, holdMs);
    }

    /**
     * Reads the states a check's observer heard, in order.
     * @param heard - What the observer heard.
     * @returns The states.
     */
    function statesOf(heard: readonly LoginCheck[]): LoginCheck["state"][] {

      return heard.map(({ state }) => state);
    }

    test("reads the first channel listed for the row's record, its page held under the record's id with no overlay poll, and confirms the login", async () => {

      assert.equal(getProviderForSignIn(ROW.id), undefined, "precondition: no provider's module names the row");

      flag(ROW_SUBJECT);
      requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

      await runFor(1);

      assert.equal(isBackgroundPageHeld(ROW.id), true, "the page is held under the record's id while it is read");
      assert.equal(isBackgroundPageHeld(ROW.domain), false, "and never under its domain, where a site's page is held");
      assert.equal(hasSiteReading(ROW.id), true, "while the reading stands under the record's id");

      await runFor(5);

      assert.equal(getSignInState(ROW_SUBJECT)?.status, "verified", "the reading confirmed the login through the writer");
      assert.deepEqual(emitted(), [[ ROW_SUBJECT, "success" ]], "with one event");
      assert.deepEqual(pageEvents, [ "open", "goto:" + CHANNEL_URL, "close" ], "on one page that loaded the listed channel's address with no overlay poll");
      assert.equal(acquisitions, 1, "acquiring the browser once");
      assert.equal(isBackgroundPageHeld(ROW.id), false, "giving its hold back");
      assert.equal(hasSiteReading(ROW.id), false, "and dropping its reading at its end");
      assert.equal(clock.pending, 0, "nothing the check armed outlives it");
    });

    test("a landing under the site's declared profile picker reads the service logged in, the landed address deciding with no control to read", async () => {

      flag(ROW_SUBJECT);
      requestLoginCheck(BY_SERVICE, readingOf(ON_PICKER));

      await runFor(6);

      assert.equal(getSignInState(ROW_SUBJECT)?.status, "verified", "the picker's landing confirmed the login");
      assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed" ], "and the check answered confirmed");
    });

    test("answers in the page's lines, whole, and a confirmed answer lifts the record of an automatic login attempt on the row's record", async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
      const lines = (): string[] => info.mock.calls.map((call) => format(...call.arguments)).filter((line) => line.includes(ROW.name));

      assert.equal(await recordLoginAttempt(ROW), true, "precondition: the record landed");

      requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

      await runFor(6);

      assert.deepEqual(lines(), ["Disney+ is logged in: its page, read after the login window closed, showed it signed in."], "a person's confirmed line");
      assert.equal(await recordLoginAttempt(ROW), true, "the confirmed answer lifted the record, so a new attempt records one");

      info.mock.resetCalls();
      requestLoginCheck(BY_SERVICE, readingOf(SIGNED_OUT));

      await runFor(6);

      assert.deepEqual(lines(), ["Disney+ still needs you to log in: its page, read after the login window closed, showed it signed out. Log in to Disney+ " +
        "from the alert at the top of PrismCast's web page, or from any Disney+ channel's login icon in the channel table."], "a person's logged-out line");
      assert.equal(await recordLoginAttempt(ROW), false, "a logged-out answer leaves the record standing");

      info.mock.resetCalls();
      requestAutomaticLoginCheck(ROW, readingOf(SIGNED_IN));

      await runFor(6);

      assert.deepEqual(lines(), ["PrismCast logged in to Disney+ automatically: its page showed it signed in."], "an automatic check's confirmed line");
      assert.equal(await recordLoginAttempt(ROW), true, "and its confirmed answer lifted the record too");
    });

    test("each read of a row's page looks for its record's declared markers, a hidden one alone confirming, and a record declaring none or a site looks for none",
      async () => {

        requestLoginCheck({ service: PARAMOUNT.id, url: PARAMOUNT.startPage }, readingOf(paramountViewOf("/live-tv/", { marked: true })));

        await runFor(6);

        assert.ok(readArguments.length > 0, "precondition: Paramount+'s page was read");
        assert.deepEqual(readArguments.map(([ rule, markers ]) => [ rule === SIGN_IN_PAGE_RULE, markers ]),
          readArguments.map(() => [ true, { signedIn: PARAMOUNT.signedInMarkers, signedOut: [] } ]), "each read of Paramount+'s page looked for its record's markers");
        assert.equal(getSignInState(PARAMOUNT_SUBJECT)?.status, "verified", "and the marker alone confirmed the login");

        readArguments = [];
        requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

        await runFor(6);

        flag();
        requestLoginCheck({ service: null, url: LOGIN_URL }, makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED])));

        await runFor(6);

        assert.ok(readArguments.length > 0, "precondition: Disney+'s page and the site's were read");
        assert.deepEqual(readArguments.map(([ rule, markers ]) => [ rule === SIGN_IN_PAGE_RULE, markers ]),
          readArguments.map(() => [ true, { signedIn: [], signedOut: [] } ]), "their reads looked for no marker of any kind");
      });

    test("warns once, whole, when a reading of Paramount+'s listed channel ends unconfirmed on its loaded page with no marker and no sign-in control",
      async (t) => {

        const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
        const warning = "PrismCast found none of Paramount+'s sign-in markers and no sign-in control on www.paramountplus.com/live-tv/, so Paramount+ may " +
          "have changed the markers that show whether it is signed in.";

        requestLoginCheck({ service: PARAMOUNT.id, url: PARAMOUNT.startPage }, readingOf(paramountViewOf("/live-tv/")));

        await runFor(16);

        assert.deepEqual(statesOf(personChecks), [ "checking", "unconfirmed" ], "precondition: the reading could not confirm the login");
        assert.deepEqual(warn.mock.calls.map((call) => format(...call.arguments)), [warning], "one warning, naming the service and the page");
      });

    test("warns once, whole, when a reading of a record declaring signed-out markers alone ends unconfirmed on its listed channel's loaded page with neither kind",
      async (t) => {

        const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
        const declaring: SignIn = { ...ROW, signedOutMarkers: ["div.case-signed-out"] };
        const warning = "PrismCast found none of Disney+'s sign-in markers and no sign-in control on www.disneyplus.com/browse/live, so Disney+ may have " +
          "changed the markers that show whether it is signed in.";

        requestLoginCheck(BY_SERVICE, readingOf(UNDECIDED, { getSignIn: (id: string): SignIn | undefined => ((id === ROW.id) ? declaring : getSignIn(id)) }));

        await runFor(16);

        assert.deepEqual(statesOf(personChecks), [ "checking", "unconfirmed" ], "precondition: the reading could not confirm the login");
        assert.deepEqual(readArguments.map(([ , markers ]) => markers), readArguments.map(() => ({ signedIn: [], signedOut: declaring.signedOutMarkers })),
          "precondition: each read looked for the record's signed-out markers");
        assert.deepEqual(warn.mock.calls.map((call) => format(...call.arguments)), [warning], "one warning, naming the service and the page");
      });

    test("warns of nothing when the reading says nothing of the markers: each way it can, and a reading a newer check ends", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const cases: [ string, SignIn, readonly ("fails" | SignInPageView)[] ][] = [

        [ "a logged-out address", PARAMOUNT, [paramountViewOf("/account/signin/")] ],
        [ "a confirmed read", PARAMOUNT, [paramountViewOf("/live-tv/", { marked: true })] ],
        [ "reads that all fail", PARAMOUNT, ["fails"] ],
        [ "a read at the listed channel followed by reads that fail to the ceiling", PARAMOUNT, [ paramountViewOf("/live-tv/"), "fails" ] ],
        [ "a page not finished loading", PARAMOUNT, [paramountViewOf("/live-tv/", { loaded: false })] ],
        [ "another address than the listed channel's", PARAMOUNT, [paramountViewOf("/home/")] ],
        [ "a sign-in control of the other side", PARAMOUNT, [paramountViewOf("/live-tv/", { controls: [["providerOut"]] })] ],

        // Reads deciding nothing hold the watch until its last reads show a signed-out marker, too few of them to agree, so it answers unconfirmed at its ceiling
        // on a final view the marker shows.
        [ "a shown signed-out marker", PARAMOUNT,
          [ ...Array.from({ length: 11 }, () => paramountViewOf("/live-tv/")), paramountViewOf("/live-tv/", { markedOut: true }) ] ],
        [ "a record declaring no markers", ROW, [UNDECIDED] ]
      ];

      for(const [ name, signIn, script ] of cases) {

        personChecks = [];
        requestLoginCheck({ service: signIn.id, url: signIn.startPage }, makeRowDeps(async (): Promise<Page> => makeSitePage(script)));

        // eslint-disable-next-line no-await-in-loop -- Each case's reading runs to its answer before the next case's request.
        await runFor(16);

        assert.equal(statesOf(personChecks).length, 2, name + ": precondition: the check answered");
        assert.equal(warn.mock.callCount(), 0, name + ": and warned of nothing");
      }

      // The older reading's reads at the listed channel decide nothing, and the newer request ends it before its ceiling, so it answers nothing.
      const pages = [ makeSitePage([paramountViewOf("/live-tv/")]), makeSitePage([paramountViewOf("/live-tv/", { marked: true })]) ];
      const deps = makeRowDeps(async (): Promise<Page> => pages.shift() ?? makeSitePage(["fails"]));

      requestLoginCheck({ service: PARAMOUNT.id, url: PARAMOUNT.startPage }, deps);

      await runFor(6);

      requestLoginCheck({ service: PARAMOUNT.id, url: PARAMOUNT.startPage }, deps);

      await runFor(8);

      assert.equal(getSignInState(PARAMOUNT_SUBJECT)?.status, "verified", "precondition: the newer reading answered");
      assert.equal(warn.mock.callCount(), 0, "and the older reading, ended after its reads, warned of nothing");
    });

    test("the check's kind picks its observer, and an automatic request while a person's check of the record is unanswered takes the person's kind", async () => {

      requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

      await runFor(6);

      assert.deepEqual(personChecks, [ { service: ROW.id, state: "checking" }, { service: ROW.id, state: "confirmed" } ],
        "a person's check told the login check observer Checking and its verdict");
      assert.deepEqual(automaticChecks, [], "and the automatic observer nothing");

      requestAutomaticLoginCheck(ROW, readingOf(SIGNED_OUT));

      await runFor(6);

      assert.deepEqual(automaticChecks, [ { service: ROW.id, state: "checking" }, { service: ROW.id, state: "loggedOut" } ],
        "an automatic check told the automatic observer alone");
      assert.equal(personChecks.length, 2, "and the login check observer nothing more");

      // A person's check waits on another page of the record, unanswered, when the automatic request lands.
      const release = holdRecordPage();

      personChecks = [];
      automaticChecks = [];
      requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

      await runFor(1);

      requestAutomaticLoginCheck(ROW, readingOf(SIGNED_IN));
      release();

      await runFor(6);

      assert.deepEqual(statesOf(personChecks), [ "checking", "checking", "confirmed" ], "the person heard the request taken as theirs, and its verdict");
      assert.deepEqual(automaticChecks, [], "and the automatic observer nothing");
    });

    test("reads its page whatever the row's entry reads, by service or by the session page's address, so a logged-out reading flags an unflagged row",
      async () => {

        requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

        await runFor(6);

        assert.equal(getSignInState(ROW_SUBJECT)?.status, "verified", "a row with no entry was read and confirmed");

        requestLoginCheck({ service: null, url: CHANNEL_URL }, readingOf(SIGNED_OUT));

        await runFor(6);

        assert.equal(getSignInState(ROW_SUBJECT)?.status, "needsLogin", "a verified row reached by its channel's address was read and flagged as needing login");
        assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed", "checking", "loggedOut" ], "each check told its observer");
        assert.equal(acquisitions, 2, "and each opened its page");
      });

    test("a reading that cannot tell clears the flag for a person's check while the entry stands as found, and leaves it for an automatic check", async (t) => {

      const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      flag(ROW_SUBJECT);
      requestLoginCheck(BY_SERVICE, readingOf(UNDECIDED));

      await runFor(16);

      assert.equal(getSignInState(ROW_SUBJECT), null, "the person's close cleared the flag");
      assert.deepEqual(emitted(), [[ ROW_SUBJECT, "failed" ]], "with one event");
      assert.ok(info.mock.calls.some((call) => format(...call.arguments) === "PrismCast could not confirm the Disney+ login after the login window closed."),
        "and the unconfirmed line is logged");

      flag(ROW_SUBJECT);
      requestAutomaticLoginCheck(ROW, readingOf(UNDECIDED));

      await runFor(16);

      assert.equal(getSignInState(ROW_SUBJECT)?.status, "needsLogin", "an automatic check's reading left the flag standing");
      assert.deepEqual(events, [], "writing nothing");

      // A flag raised again during a person's reading, by a later page asking for a code, stands rather than being cleared.
      flag(ROW_SUBJECT);
      requestLoginCheck(BY_SERVICE, readingOf(UNDECIDED));

      await runFor(1);

      storeClock.advance(1000);
      markSignInNeedsLogin(ROW_SUBJECT, { ask: "oneTimeCode" });
      events = [];

      await runFor(15);

      assert.deepEqual(getSignInState(ROW_SUBJECT), { ask: "oneTimeCode", status: "needsLogin", timestamp: BASE_TIME_MS + 1000 }, "the flag raised again stands");
      assert.deepEqual(events, [], "with nothing written over it");
      assert.equal(clock.pending, 0, "nothing the readings armed outlives them");
    });

    test("waits for another page of the record and opens its own at the record's notice, and a wait past its bound from its first held finding answers unconfirmed",
      async () => {

        const release = holdRecordPage();

        requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

        await runFor(2);

        assert.deepEqual(statesOf(personChecks), ["checking"], "the check told Checking and waits");
        assert.equal(hasBackgroundPageWaiters(ROW.id), true, "on the record's notice");
        assert.deepEqual(pageEvents, [], "opening no page beside the one held");
        assert.equal(acquisitions, 0, "and acquiring no browser");

        release();

        await runFor(6);

        assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed" ], "the notice opened the check's page, which confirmed the login");
        assert.deepEqual(pageEvents, [ "open", "goto:" + CHANNEL_URL, "close" ], "on one page");

        /* A second page of the record opens at the first one's notice, from a waiter that joined the record's set ahead of the check's and so wakes and settles
         * first, so the check finds the record held again and waits on, its bound running from its first held finding rather than from the notice.
         */
        let releaseSecond = (): void => undefined;
        const releaseFirst = holdRecordPage();

        void awaitBackgroundPageNotice(ROW.id, { clock, signal: rowEnd.signal, timeoutMs: 2 * heldPageWaitMs() }).then((noticed) => {

          if(noticed) {

            releaseSecond = holdRecordPage();
          }
        }, () => { /* The row's end ended the wait before the notice. */ });

        personChecks = [];
        pageEvents = [];
        requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

        await runFor(40);

        releaseFirst();

        await runFor(heldPageWaitMs() / 1000 - 41);

        assert.deepEqual(statesOf(personChecks), ["checking"], "a second short of the bound the check still waits on the second page");
        assert.equal(hasBackgroundPageWaiters(ROW.id), true, "on the record's notice");

        await runFor(1);

        assert.deepEqual(statesOf(personChecks), [ "checking", "unconfirmed" ], "the bound's lapse answered unconfirmed");
        assert.deepEqual(pageEvents, [], "with no page opened");
        assert.equal(hasBackgroundPageWaiters(ROW.id), false, "leaving no waiter");

        releaseSecond();

        await runFor(1);
      });

    test("waits through an automatic login of the record past heldPageWaitMs, reads its page at the attempt's close, and lapses past the attempt's declared end",
      async () => {

        // The attempt's page declares the attempt's cap as its hold, so the check waits heldPageWaitMs past that hold's end rather than from its first held finding.
        const release = holdRecordPage(ATTEMPT_CAP_MS);

        requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

        await runFor(heldPageWaitMs() / 1000 + 20);

        assert.deepEqual(statesOf(personChecks), ["checking"], "past heldPageWaitMs the check still waits on the attempt's page");
        assert.equal(hasBackgroundPageWaiters(ROW.id), true, "on the record's notice");
        assert.deepEqual(pageEvents, [], "opening no page beside the attempt's");

        release();

        await runFor(6);

        assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed" ], "the attempt's close opened the check's page, which confirmed the login");
        assert.deepEqual(pageEvents, [ "open", "goto:" + CHANNEL_URL, "close" ], "on one page");

        // An attempt held to its cap: the check's wait runs heldPageWaitMs past the end the attempt declared, and its lapse there answers unconfirmed.
        holdRecordPage(ATTEMPT_CAP_MS);
        personChecks = [];
        pageEvents = [];
        requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

        await runFor((ATTEMPT_CAP_MS + heldPageWaitMs()) / 1000 - 1);

        assert.deepEqual(statesOf(personChecks), ["checking"], "a second short of heldPageWaitMs past the declared end the check still waits");

        await runFor(1);

        assert.deepEqual(statesOf(personChecks), [ "checking", "unconfirmed" ], "and the lapse there answers unconfirmed");
        assert.deepEqual(pageEvents, [], "with no page opened");
      });

    test("a page of the record declaring no hold, as a session renewal's declares none, lapses the check at heldPageWaitMs from its first held finding", async () => {

      holdRecordPage();
      requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

      await runFor(heldPageWaitMs() / 1000 - 1);

      assert.deepEqual(statesOf(personChecks), ["checking"], "a second short of the bound the check still waits");

      await runFor(1);

      assert.deepEqual(statesOf(personChecks), [ "checking", "unconfirmed" ], "and the bound's lapse answers unconfirmed");
      assert.deepEqual(pageEvents, [], "with no page opened");
    });

    /* The check's bound is a monotonic reading of the clock, and the wait a turn after a notice runs to what the bound leaves, so a step of the time of day
     * before that notice moves the check's lapse neither way. A waiter that joined the record's set ahead of the check opens a later page at the first page's
     * notice, so the check finds the record held again and waits once more.
     */
    for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

      test("a check waiting through a later page of the record lapses at heldPageWaitMs from its first held finding and not before it when the time of day " +
        "steps " + direction + " an hour", async () => {

        let releaseLater = (): void => undefined;
        const releaseFirst = holdRecordPage();

        void awaitBackgroundPageNotice(ROW.id, { clock, signal: rowEnd.signal, timeoutMs: 2 * heldPageWaitMs() }).then((noticed) => {

          if(noticed) {

            releaseLater = holdRecordPage();
          }
        }, () => { /* The row's end ended the wait before the notice. */ });

        requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

        await runFor(40);

        clock.stepWall(stepMs);
        releaseFirst();

        await runFor(heldPageWaitMs() / 1000 - 41);

        assert.deepEqual(statesOf(personChecks), ["checking"], "a second short of its bound the check still waits on the later page");

        await runFor(1);

        assert.deepEqual(statesOf(personChecks), [ "checking", "unconfirmed" ], "and its bound's lapse answers unconfirmed");
        assert.deepEqual(pageEvents, [], "with no page opened");

        releaseLater();

        await runFor(1);
      });
    }

    test("the end an attempt declared leaves with its release, so a later page of the record declaring none lapses the check at its own bound", async () => {

      /* A waiter that joined the record's set ahead of the check's opens a page declaring no hold at the attempt's notice, so the check finds the record held
       * again. The attempt's end left with the attempt's release, so the check's wait runs to its own bound, heldPageWaitMs from its first held finding.
       */
      let releaseLater = (): void => undefined;
      const releaseAttempt = holdRecordPage(ATTEMPT_CAP_MS);

      void awaitBackgroundPageNotice(ROW.id, { clock, signal: rowEnd.signal, timeoutMs: 2 * heldPageWaitMs() }).then((noticed) => {

        if(noticed) {

          releaseLater = holdRecordPage();
        }
      }, () => { /* The row's end ended the wait before the notice. */ });

      requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

      await runFor(40);

      releaseAttempt();

      await runFor(heldPageWaitMs() / 1000 - 41);

      assert.deepEqual(statesOf(personChecks), ["checking"], "a second short of its own bound the check still waits on the later page");

      await runFor(1);

      assert.deepEqual(statesOf(personChecks), [ "checking", "unconfirmed" ], "and its own bound's lapse answers unconfirmed");
      assert.deepEqual(pageEvents, [], "with no page opened");

      releaseLater();

      await runFor(1);
    });

    test("only the record's newest check answers: a newer request ends the older reading, closing its page, and the older answers nothing", async () => {

      // The older reading's page shows the account signed in and the newer one's signed out, so an answer from the older reading would mark the row verified.
      let olderClosed = false;

      const older = Object.assign(makeSitePage([SIGNED_IN]), { close: async (): Promise<void> => { olderClosed = true; } });
      const pages = [ older, makeSitePage([SIGNED_OUT]) ];
      const deps = makeRowDeps(async (): Promise<Page> => pages.shift() ?? makeSitePage([SIGNED_OUT]));

      flag(ROW_SUBJECT);
      requestLoginCheck(BY_SERVICE, deps);

      await runFor(2);

      requestLoginCheck(BY_SERVICE, deps);

      await runFor(8);

      assert.equal(olderClosed, true, "the newer request's abort closed the older reading's page");
      assert.deepEqual(statesOf(personChecks), [ "checking", "checking", "loggedOut" ], "the older check told Checking and nothing more");
      assert.equal(getSignInState(ROW_SUBJECT)?.status, "needsLogin", "the newer reading found the row logged out");
      assert.deepEqual(emitted(), [[ ROW_SUBJECT, "needsLogin" ]], "and the older wrote nothing");
      assert.equal(hasSiteReading(ROW.id), false, "the newer reading dropped its controller at its end");
    });

    test("answers nothing once a graceful shutdown has begun, and the shutdown's stop ends a reading and a wait", async () => {

      let shuttingDown = false;

      const deps = readingOf(SIGNED_IN, { isGracefulShutdown: (): boolean => shuttingDown });

      flag(ROW_SUBJECT);
      requestLoginCheck(BY_SERVICE, deps);

      await runFor(1);

      shuttingDown = true;

      await runFor(5);

      assert.equal(getSignInState(ROW_SUBJECT)?.status, "needsLogin", "a reading that confirmed once the shutdown began wrote nothing");
      assert.deepEqual(statesOf(personChecks), ["checking"], "and answered nothing");
      assert.equal(hasSiteReading(ROW.id), false, "while still dropping its reading");

      shuttingDown = false;
      pageEvents = [];
      requestLoginCheck(BY_SERVICE, deps);

      await runFor(1);

      stopPrecaching();

      assert.equal(hasSiteReading(ROW.id), false, "the stop drops the reading in its own turn");

      await settle(10);

      assert.deepEqual(pageEvents.slice(0, 3), [ "open", "goto:" + CHANNEL_URL, "close" ], "and its abort closed the reading's page");

      const release = holdRecordPage();
      const opened = acquisitions;

      personChecks = [];
      requestLoginCheck(BY_SERVICE, deps);

      await runFor(1);

      stopPrecaching();

      await runFor(1);

      assert.equal(hasBackgroundPageWaiters(ROW.id), false, "the stop ended a check's wait on another page of the record");

      release();

      await runFor(7);

      assert.deepEqual(statesOf(personChecks), ["checking"], "and the waiting check answered nothing");
      assert.equal(acquisitions, opened, "opening no page at the notice");
    });

    test("answers unconfirmed in the request's own turn, telling no Checking and opening no page, for each gate the request reads", async () => {

      const cases: [ string, Partial<PrecachingDeps> ][] = [

        [ "a stream holding a page on the record's domain", { getAllStreams: (): StreamRegistryEntry[] => [streamOn(CHANNEL_URL)] } ],
        [ "no browser connected", { isBrowserConnected: (): boolean => false } ],
        [ "an impaired browser", { getCaptureImpairment: (): CaptureImpairment => IMPAIRED } ],
        [ "no channel listed for the record", { readListedSubjectChannels: (): Listing => listingOf({ sites: [[ SITE, SITE_CHANNEL ]] }) } ],
        [ "a listed record whose sources resolve to no channel", { readListedSubjectChannels: (): Listing => listingOf({ signIns: [[ ROW.id, null ]] }) } ]
      ];

      for(const [ name, overrides ] of cases) {

        flag(ROW_SUBJECT);
        personChecks = [];
        requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN, overrides));

        assert.deepEqual(personChecks, [{ service: ROW.id, state: "unconfirmed" }], name + ": the observer heard the verdict alone, in the request's turn");
        assert.equal(getSignInState(ROW_SUBJECT), null, name + ": the person's close cleared the flag");
        assert.equal(hasSiteReading(ROW.id), false, name + ": and the reading is dropped");
      }

      await startLogin();

      flag(ROW_SUBJECT);
      personChecks = [];
      requestLoginCheck(BY_SERVICE, readingOf(SIGNED_IN));

      assert.deepEqual(personChecks, [{ service: ROW.id, state: "unconfirmed" }], "a login on screen: the observer heard the verdict alone, in the request's turn");
      assert.equal(getSignInState(ROW_SUBJECT), null, "a login on screen: the person's close cleared the flag");

      await runFor(6);

      assert.deepEqual(pageEvents, [], "no case opened a page");
      assert.equal(acquisitions, 0, "or acquired a browser");
    });

    test("reads its gates again in the turn it would open its page after a wait, so a gate that fails meanwhile answers and acquires no browser", async () => {

      // Each case fails one gate while the check waits on another page of the record and then releases that page. The browser acquisitions are counted on the
      // check's own dependencies, and the last part fails none, so the count reads an opening as one.
      let connected = true;
      let impairment: Nullable<CaptureImpairment> = null;
      let shuttingDown = false;
      let streams: StreamRegistryEntry[] = [];

      const deps = readingOf(SIGNED_IN, { getAllStreams: (): StreamRegistryEntry[] => streams, getCaptureImpairment: (): Nullable<CaptureImpairment> => impairment,
        isBrowserConnected: (): boolean => connected, isGracefulShutdown: (): boolean => shuttingDown });

      const cases: [ string, () => Promise<void>, LoginCheck["state"][] ][] = [

        [ "the browser lost", async (): Promise<void> => { connected = false; }, [ "checking", "unconfirmed" ] ],
        [ "the browser impaired", async (): Promise<void> => { impairment = IMPAIRED; }, [ "checking", "unconfirmed" ] ],
        [ "a stream begun on the record's domain", async (): Promise<void> => { streams = [streamOn(CHANNEL_URL)]; }, [ "checking", "unconfirmed" ] ],
        [ "a login started", startLogin, [ "checking", "unconfirmed" ] ],
        [ "a graceful shutdown begun", async (): Promise<void> => { shuttingDown = true; }, ["checking"] ]
      ];

      for(const [ name, fail, heard ] of cases) {

        connected = true;
        impairment = null;
        shuttingDown = false;
        streams = [];
        clearLoginState();
        personChecks = [];

        const release = holdRecordPage();

        requestLoginCheck(BY_SERVICE, deps);

        // eslint-disable-next-line no-await-in-loop -- Each case's check settles into its wait before its gate fails.
        await runFor(1);

        assert.deepEqual(statesOf(personChecks), ["checking"], name + ": precondition: the check waits on the record's other page");

        // eslint-disable-next-line no-await-in-loop -- The gate fails before the held page closes.
        await fail();
        release();

        // eslint-disable-next-line no-await-in-loop -- The notice and the gates read again settle before the case is read.
        await runFor(2);

        assert.deepEqual(statesOf(personChecks), heard, name + ": the check answered at the notice as the failed gate says");
        assert.equal(acquisitions, 0, name + ": acquiring no browser");
      }

      assert.deepEqual(pageEvents, [], "no case opened a page");

      connected = true;
      impairment = null;
      shuttingDown = false;
      streams = [];
      clearLoginState();
      personChecks = [];

      const release = holdRecordPage();

      requestLoginCheck(BY_SERVICE, deps);

      await runFor(1);

      release();

      await runFor(6);

      assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed" ], "with every gate passing the notice opened the page");
      assert.equal(acquisitions, 1, "its one acquisition counted");
    });

    /* The startup pass a launch arms: a settle delay out it reads the page of each flagged sign-in row in use, held under the record's id, and records what it
     * reads through the sign-in state writer alone, in lines of its own. Each row arms it on the describe's dependencies and reads its lines off the mocks.
     */
    describe("the startup pass over flagged rows", () => {

      // The lines the pass logs, each a format whose every %s is the service's name, and the skip line, whose last %s is the reason.
      const CONFIRMED = "%s is logged in: its page, read as Chrome started, showed it signed in.";
      const LOGGED_OUT = "%s still needs you to log in: its page, read as Chrome started, showed it signed out. Log in to %s from the alert at the top of " +
        "PrismCast's web page, or from any %s channel's login icon in the channel table.";
      const UNDECIDED_LINE = "The page of %s, read as Chrome started, could not tell whether it is logged in, so it stays marked as needing login.";
      const SKIP = "The page of %s is left unread as Chrome started, since %s.";

      /**
       * Reads the skip reasons the pass logged at debug, in order.
       * @param debug - The debug mock.
       * @param debug.mock - The mock's record.
       * @param debug.mock.calls - Its calls.
       * @returns The reasons.
       */
      function skipsOf(debug: { mock: { calls: { arguments: unknown[] }[] } }): unknown[] {

        return debug.mock.calls.filter((call) => call.arguments[1] === SKIP).map((call) => call.arguments[3]);
      }

      // Counts the pages the row's dependencies opened.
      const opened = (): number => pageEvents.filter((event) => event === "open").length;

      // The pass's settle delay after its arm, mirroring the module-private PRECACHE_DELAY in precaching.ts.
      const PASS_DELAY_MS = 5000;

      test("an arm reads a flagged row once, a settle delay out, and a signed-out page marks it again with one needs-login event and the line", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        flag(ROW_SUBJECT);
        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(4);

        assert.equal(opened(), 0, "no page opens before the settle delay");

        await runFor(12);

        assert.deepEqual(pageEvents, [ "open", "goto:" + CHANNEL_URL, "close" ], "one page, loading the listed channel's address");
        assert.deepEqual(emitted(), [[ ROW_SUBJECT, "needsLogin" ]], "the signed-out page marks the row again with one event");
        assert.deepEqual(info.mock.calls.map((call) => format(...call.arguments)), [format(LOGGED_OUT, "Disney+", "Disney+", "Disney+")], "and logs the line whole");
        assert.deepEqual([ personChecks, automaticChecks ], [ [], [] ], "telling neither observer");
        assert.equal(clock.pending, 0, "nothing the pass armed outlives it");
      });

      test("a confirmed page marks the row verified and logs the line", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        flag(ROW_SUBJECT);
        armFlaggedRowReading(readingOf(SIGNED_IN));

        await runFor(16);

        assert.deepEqual(emitted(), [[ ROW_SUBJECT, "success" ]], "the signed-in page marks the row verified");
        assert.deepEqual(info.mock.calls.map((call) => format(...call.arguments)), [format(CONFIRMED, "Disney+")], "and logs the line whole");
      });

      test("an undecided page writes nothing, tells neither observer, leaves a standing attempt record, keeps the flag and logs at debug", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

        assert.equal(await recordLoginAttempt(ROW), true, "precondition: the attempt record landed");

        flag(ROW_SUBJECT);
        armFlaggedRowReading(readingOf(UNDECIDED));

        await runFor(24);

        assert.equal(opened(), 1, "precondition: the pass read the row's page");
        assert.deepEqual(emitted(), [], "the undecided page writes nothing");
        assert.equal(getSignInState(ROW_SUBJECT)?.status, "needsLogin", "and the flag stands");
        assert.deepEqual([ personChecks, automaticChecks ], [ [], [] ], "telling neither observer");
        assert.equal(await recordLoginAttempt(ROW), false, "and the attempt record stands");
        assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === UNDECIDED_LINE).map((call) => call.arguments), [[ "precache", UNDECIDED_LINE,
          "Disney+" ]], "the undecided line, once, at debug under precache");
      });

      test("no page opens, silently, for an unflagged row, a flag with an ask, a site no record holds, a provider's record or a row not in use", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const hulu = { name: "Case Hulu", url: "https://www.hulu.com/live" } as ResolvedChannel;
        const listing = listingOf({ signIns: [ [ ROW.id, CHANNEL ], [ "hulu", hulu ] ], sites: [[ SITE, SITE_CHANNEL ]] });
        const deps = readingOf(SIGNED_OUT, { readListedSubjectChannels: (): Listing => listing });
        const original = getServiceOrder();
        const cases: [ string, () => void, () => void ][] = [

          [ "an unflagged row", (): void => { /* Nothing is flagged. */ }, (): void => { /* Nothing to clear. */ } ],
          [ "a flag with an ask", (): void => markSignInNeedsLogin(ROW_SUBJECT, { ask: "zipCode" }), (): void => clearSignInNeedsLogin(ROW_SUBJECT) ],
          [ "a site no record holds", (): void => flag(), (): void => clearSignInNeedsLogin(SITE_SUBJECT) ],
          [ "a provider's record", (): void => flag({ id: "hulu", kind: "signIn" }), (): void => clearSignInNeedsLogin({ id: "hulu", kind: "signIn" }) ],
          [ "a row not in use", (): void => {

            flag(ROW_SUBJECT);
            setServiceOrder(["hulu"]);
          }, (): void => {

            setServiceOrder(original);
            clearSignInNeedsLogin(ROW_SUBJECT);
          } ]
        ];

        for(const [ name, raise, clear ] of cases) {

          raise();

          try {

            armFlaggedRowReading(deps);

            // eslint-disable-next-line no-await-in-loop -- Each case's pass runs to its end before the next case's arm.
            await runFor(8);

            assert.equal(opened(), 0, name + ": no page opens");
            assert.deepEqual(skipsOf(debug), [], name + ": and the pass logs no skip line");
          } finally {

            clear();
          }
        }

        assert.equal(acquisitions, 0, "and no browser was acquired");
      });

      test("no page opens for a login on screen, a stream on the key, no browser, a held id or no listed channel, each logged", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

        flag(ROW_SUBJECT);

        const blocked = "a login, a stream on it or the browser holds its page back";
        const cases: [ string, Partial<PrecachingDeps>, string ][] = [

          [ "a stream on the key", { getAllStreams: (): StreamRegistryEntry[] => [streamOn(CHANNEL_URL)] }, blocked ],
          [ "no browser", { isBrowserConnected: (): boolean => false }, blocked ],
          [ "no listed channel", { readListedSubjectChannels: (): Listing => listingOf({}) }, "no listed channel has a source on it" ]
        ];

        for(const [ name, overrides, reason ] of cases) {

          armFlaggedRowReading(readingOf(SIGNED_OUT, overrides));

          // eslint-disable-next-line no-await-in-loop -- Each case's pass runs to its end before the next case's arm.
          await runFor(8);

          assert.equal(opened(), 0, name + ": no page opens");
          assert.deepEqual(skipsOf(debug).at(-1), reason, name + ": and the skip line gives the reason");
        }

        await startLogin();
        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(8);

        assert.deepEqual(skipsOf(debug).at(-1), blocked, "a login on screen holds the page back");
        clearLoginState();

        const release = holdRecordPage();

        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(8);

        assert.deepEqual(skipsOf(debug).at(-1), "another page of it is open", "a page held under the record's id stands the pass aside");
        release();
      });

      test("a second arm before the fire reads once, and stopPrecaching before the fire reads nothing and mid-read writes nothing", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        flag(ROW_SUBJECT);
        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(3);

        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(4);

        assert.equal(opened(), 0, "the first arm's timer was disposed, so nothing fired at its settle delay");

        await runFor(12);

        assert.equal(opened(), 1, "the second arm's pass read the row once");
        assert.equal(info.mock.callCount(), 1, "and logged its line once");

        pageEvents = [];
        flag(ROW_SUBJECT);
        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(2);

        stopPrecaching();

        await runFor(10);

        assert.equal(opened(), 0, "a stop before the fire reads nothing");

        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(7);

        assert.equal(opened(), 1, "precondition: the pass is mid-read");

        stopPrecaching();

        await runFor(12);

        assert.deepEqual(emitted(), [], "a stop mid-read writes nothing");
        assert.equal(info.mock.callCount(), 1, "and logs no line");
        assert.equal(hasSiteReading(ROW.id), false, "its reading is dropped");
        assert.equal(clock.pending, 0, "and nothing the pass armed outlives the stop");
      });

      test("a person's check requested mid-read ends the pass's reading and answers itself", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const pages = [ makeSitePage([UNDECIDED]), makeSitePage([SIGNED_IN]) ];
        const deps = makeRowDeps(async (): Promise<Page> => pages.shift() ?? makeSitePage(["fails"]));

        flag(ROW_SUBJECT);
        armFlaggedRowReading(deps);

        await runFor(7);

        assert.equal(opened(), 1, "precondition: the pass is mid-read");

        requestLoginCheck(BY_SERVICE, deps);

        await runFor(12);

        assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed" ], "the person's check answered itself");
        assert.equal(getSignInState(ROW_SUBJECT)?.status, "verified", "and confirmed the login");
        assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === UNDECIDED_LINE).length, 0, "and the pass's ended reading answered nothing");
      });

      test("a dismissal mid-read takes no write", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        flag(ROW_SUBJECT);
        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(7);

        assert.equal(opened(), 1, "precondition: the pass is mid-read");

        clearSignInNeedsLogin(ROW_SUBJECT);
        events = [];

        await runFor(12);

        assert.deepEqual(emitted(), [], "the reading writes nothing over the dismissal");
        assert.equal(getSignInState(ROW_SUBJECT), null, "the dismissed row stays unknown");
        assert.equal(info.mock.callCount(), 0, "and the pass logs no line");
      });

      test("an arm while the earlier pass's reading is in flight ends that reading with no write, and the new pass reads the row once", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        flag(ROW_SUBJECT);
        armFlaggedRowReading(readingOf(UNDECIDED));

        await runFor(7);

        assert.equal(hasSiteReading(ROW.id), true, "precondition: the earlier pass's reading is in flight");

        armFlaggedRowReading(readingOf(SIGNED_OUT));

        assert.equal(hasSiteReading(ROW.id), false, "the arm frees the key at once");

        await runFor(24);

        assert.equal(opened(), 2, "one page for each pass");
        assert.deepEqual(emitted(), [[ ROW_SUBJECT, "needsLogin" ]], "the new pass's signed-out page marks the row once");
        assert.equal(info.mock.callCount(), 1, "with its one line");
        assert.deepEqual(skipsOf(debug), [], "the new pass met no reading in its way");
        assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === UNDECIDED_LINE).length, 0, "and the ended reading answered nothing");
      });

      test("an arm during the first flagged row's reading ends the earlier pass, and the new pass reads each flagged row once", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        flag(ROW_SUBJECT);
        flag(PARAMOUNT_SUBJECT);
        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(7);

        assert.equal(opened(), 1, "precondition: the earlier pass is reading the first row");

        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(30);

        assert.deepEqual(pageEvents.filter((event) => event.startsWith("goto:")), [ "goto:" + CHANNEL_URL, "goto:" + CHANNEL_URL, "goto:" + PARAMOUNT_LIVE_URL ],
          "the earlier pass opens no further page, and the new pass opens each row's page once");
        assert.deepEqual(emitted(), [ [ ROW_SUBJECT, "needsLogin" ], [ PARAMOUNT_SUBJECT, "needsLogin" ] ], "the new pass alone writes, once for each row");
        assert.deepEqual(info.mock.calls.map((call) => format(...call.arguments)), [ format(LOGGED_OUT, "Disney+", "Disney+", "Disney+"),
          format(LOGGED_OUT, "Paramount+", "Paramount+", "Paramount+") ], "and logs each row's line once");
      });

      test("stopPrecaching during a reading leaves the later rows unread", async () => {

        flag(ROW_SUBJECT);
        flag(PARAMOUNT_SUBJECT);
        armFlaggedRowReading(readingOf(SIGNED_OUT));

        await runFor(7);

        assert.equal(opened(), 1, "precondition: the pass is reading the first row");

        stopPrecaching();

        await runFor(24);

        assert.deepEqual(pageEvents.filter((event) => event.startsWith("goto:")), ["goto:" + CHANNEL_URL], "the second row's page never opens");
        assert.deepEqual(emitted(), [], "and nothing is written");
        assert.equal(acquisitions, 1, "and its turn acquires no browser");
      });

      test("a shutdown begun between turns leaves the later rows unread", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        // The shutdown begins once the first row's line is logged, after its answer read the shutdown, so the pass's next turn is the first to meet it.
        const deps = readingOf(SIGNED_OUT, { isGracefulShutdown: (): boolean => info.mock.callCount() > 0 });

        flag(ROW_SUBJECT);
        flag(PARAMOUNT_SUBJECT);
        armFlaggedRowReading(deps);

        await runFor(24);

        assert.deepEqual(emitted(), [[ ROW_SUBJECT, "needsLogin" ]], "precondition: the first row answered before the shutdown began");
        assert.deepEqual(pageEvents.filter((event) => event.startsWith("goto:")), ["goto:" + CHANNEL_URL], "the second row's page never opens");
      });

      test("a shutdown begun during a reading takes no write and logs no line when the reading answers signed out", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
        let shuttingDown = false;

        flag(ROW_SUBJECT);
        armFlaggedRowReading(readingOf(SIGNED_OUT, { isGracefulShutdown: (): boolean => shuttingDown }));

        await runFor(7);

        assert.equal(opened(), 1, "precondition: the pass is mid-read");

        shuttingDown = true;

        await runFor(12);

        assert.deepEqual(pageEvents, [ "open", "goto:" + CHANNEL_URL, "close" ], "precondition: the reading ran to its page's close");
        assert.deepEqual(emitted(), [], "the reading writes nothing once the shutdown has begun");
        assert.equal(info.mock.callCount(), 0, "and logs no line");
      });

      test("a reading a check superseded takes no write and no line when its session answers that it cannot tell", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        // The pass's page opens only once the row lets it, so the check lands while it opens, and the session the check's abort ends answers that it cannot tell.
        const opening = Promise.withResolvers<Page>();
        const pages = [opening.promise];
        const deps = makeRowDeps(async (): Promise<Page> => pages.shift() ?? makeSitePage([SIGNED_IN]));

        flag(ROW_SUBJECT);
        armFlaggedRowReading(deps);

        await runFor(6);

        assert.equal(opened(), 1, "precondition: the pass's page is opening");

        requestLoginCheck(BY_SERVICE, deps);
        opening.resolve(makeSitePage([SIGNED_OUT]));

        await runFor(12);

        assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed" ],
          "precondition: the check took the reading's place under the record's id and answered itself");
        assert.deepEqual(emitted(), [[ ROW_SUBJECT, "success" ]], "the check's write alone lands");
        assert.deepEqual(info.mock.calls.filter((call) => [ CONFIRMED, LOGGED_OUT ].some((line) => call.arguments[0] === line)), [], "the pass logs no line");
        assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === UNDECIDED_LINE), [], "not even at debug");
      });

      test("the pass stands aside for another reading in flight under the row's own id, which stays that reading's", async (t) => {

        const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

        /* The row fires the pass while a reading's page has closed and its window sync is pending: a person's check of the row reads the row's page and closes
         * it, and the window sync the page helper runs after the page's release is held, so the check's reading stands under the row's id with no page of the
         * record held until the sync ends and the reading answers. The sync is held by its condition, the call made once no page of the record is held, and the
         * row waits a bounded number of turns for that call, so a change that keeps the reading from its held sync fails the row by the wait's name. What the
         * pass's turn meets is read at its fire and asserted once the row has run to its end, and the gate holding the sync is released on every exit of the row,
         * a failed wait's among them, so a row that fails leaves no held sync to the next.
         */
        let synced = false;

        const gate = Promise.withResolvers<undefined>();
        const deps = readingOf(SIGNED_IN, { syncWindowVisibility: async (): Promise<void> => {

          if(!isBackgroundPageHeld(ROW.id)) {

            synced = true;
            await gate.promise;
          }
        } });

        t.after(() => { gate.resolve(undefined); });

        flag(ROW_SUBJECT);
        requestLoginCheck(BY_SERVICE, deps);

        // The reading's waits run on the scheduler's clock, so the row runs the clock across the reading, which comes to rest at the held sync, and then reads the
        // sync's call, which has been made by then, so the wait answers at once.
        await runFor(8);
        await settleUntil(() => synced, { description: "the check's reading to reach its held window sync" });

        const heldAtFire = isBackgroundPageHeld(ROW.id);
        const readingAtFire = hasSiteReading(ROW.id);

        armFlaggedRowReading(deps);
        clock.advance(PASS_DELAY_MS);

        const skipsAtFire = skipsOf(debug);

        gate.resolve(undefined);

        await runFor(12);

        assert.equal(heldAtFire, false, "precondition: no page of the record was held as the pass fired");
        assert.equal(readingAtFire, true, "precondition: the check's reading stood under the row's id");
        assert.deepEqual(skipsAtFire, ["another page of it is open"], "the pass stood aside for the reading in flight");
        assert.equal(opened(), 1, "the check's page alone opened");
        assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed" ], "and the check's reading stayed its own and answered");
      });

      test("an arm after a check took over the pass's reading, before that reading returns, leaves the check its key, and the check answers confirmed", async () => {

        // The pass's page opens only once the row lets it, so the check takes the key while that page opens and the arm ends the pass before its reading
        // returns. The key is read at the arm and asserted once the row has run to its end, so a row that fails leaves no page of the record held to the next.
        const opening = Promise.withResolvers<Page>();
        const pages = [opening.promise];
        const deps = makeRowDeps(async (): Promise<Page> => pages.shift() ?? makeSitePage([SIGNED_IN]));

        flag(ROW_SUBJECT);
        armFlaggedRowReading(deps);

        await runFor(6);

        assert.equal(opened(), 1, "precondition: the pass's page is opening");

        requestLoginCheck(BY_SERVICE, deps);
        armFlaggedRowReading(deps);

        const keyAfterArm = hasSiteReading(ROW.id);

        opening.resolve(makeSitePage([SIGNED_OUT]));

        await runFor(20);

        assert.equal(keyAfterArm, true, "the arm left the check's key standing");
        assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed" ], "and the check answers confirmed");
        assert.deepEqual(emitted(), [[ ROW_SUBJECT, "success" ]], "with one success event");
      });

      test("an ended pass whose page close outlasts the next pass's fire leaves the later pass its slot, so a third arm ends it", async (t) => {

        const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

        // The first pass's page closes only once the row lets it, so the ended first pass unwinds after the second pass has fired, while that pass reads the
        // other row. Each reading is taken at its moment and asserted once the row has run to its end, so a row that fails leaves no page held to the next.
        const closing = Promise.withResolvers<undefined>();
        const pages = [Object.assign(makeSitePage([SIGNED_OUT]), { close: async (): Promise<void> => {

          await closing.promise;
          pageEvents.push("close");
        } })];
        const deps = makeRowDeps(async (): Promise<Page> => pages.shift() ?? makeSitePage([SIGNED_OUT]));

        flag(ROW_SUBJECT);
        flag(PARAMOUNT_SUBJECT);
        armFlaggedRowReading(deps);

        await runFor(7);

        assert.equal(opened(), 1, "precondition: the first pass is reading the first row");

        armFlaggedRowReading(deps);

        await runFor(7);

        const firstRowHeld = isBackgroundPageHeld(ROW.id);
        const otherRowRead = hasSiteReading(PARAMOUNT.id);

        closing.resolve(undefined);

        await runFor(1);

        armFlaggedRowReading(deps);

        const otherKeyAfterArm = hasSiteReading(PARAMOUNT.id);

        await runFor(30);

        assert.equal(firstRowHeld, true, "precondition: the ended pass's page still held the first row's id past the second pass's fire");
        assert.equal(otherRowRead, true, "precondition: and the second pass was reading the other row");
        assert.equal(otherKeyAfterArm, false, "the third arm ended the second pass, freeing its reading's key at once");
        assert.deepEqual(emitted(), [ [ ROW_SUBJECT, "needsLogin" ], [ PARAMOUNT_SUBJECT, "needsLogin" ] ], "the third pass alone writes, once for each row");
        assert.deepEqual(info.mock.calls.map((call) => format(...call.arguments)), [ format(LOGGED_OUT, "Disney+", "Disney+", "Disney+"),
          format(LOGGED_OUT, "Paramount+", "Paramount+", "Paramount+") ], "and logs each row's line once");
      });

      test("a person's check of the first row mid-read ends that reading alone, and the pass goes on to the second row", async () => {

        // The doubles hand out pages in the order they are requested, not by address, so every page past the first reads signed in and the row asserts what
        // holds whichever reader asks first: one load of the second row's page, the check's answer and each row's write.
        const pages = [makeSitePage([UNDECIDED])];
        const deps = makeRowDeps(async (): Promise<Page> => pages.shift() ?? makeSitePage([SIGNED_IN]));

        flag(ROW_SUBJECT);
        flag(PARAMOUNT_SUBJECT);
        armFlaggedRowReading(deps);

        await runFor(7);

        assert.equal(opened(), 1, "precondition: the pass is reading the first row");

        requestLoginCheck(BY_SERVICE, deps);

        await runFor(30);

        const gotos = pageEvents.filter((event) => event.startsWith("goto:"));

        assert.equal(gotos.filter((event) => event === "goto:" + PARAMOUNT_LIVE_URL).length, 1, "the pass opens the second row's page");
        assert.deepEqual(statesOf(personChecks), [ "checking", "confirmed" ], "the check answers");

        // The readings answer in whichever order their pages do, so the events compare as sets, which no order decides and whose size still counts a repeat.
        assert.deepEqual(new Set(emitted()), new Set([ [ PARAMOUNT_SUBJECT, "success" ], [ ROW_SUBJECT, "success" ] ]), "and each reading writes its own row");
      });
    });
  });

  /* A provider's check beside an automatic login of its record: the check the end of a person's login queues for a record a provider's module names, read in the
   * requested run while a page of the record stands open through holdPage. The rows' provider walks its guide on a page it navigates for itself and answers one
   * channel as its whole lineup, so its walk confirms the login, and its lineup is written nowhere.
   */
  describe("a provider's check beside an automatic login of its record", () => {

    const PROVIDER_STUB = { discoverChannels: async (): Promise<GuideLineup> => ({ channels: [{ channelSelector: "Case", name: "Case" }], complete: true }),
      guideUrl: "https://www.case-held-provider.test/guide", handlesOwnNavigation: true, label: "Case Held Provider", slug: "case-held-provider", strategy: {} };
    const PROVIDER = { ...PROVIDER_STUB, signIn: makeSignIn(PROVIDER_STUB) } as unknown as ProviderModule;

    // The ended login a person's login of the provider by service hands the check.
    const BY_SERVICE = { service: PROVIDER.signIn.id, url: "https://www.case-held-provider.test/login" };

    // The states the login check observer heard, reset per row.
    let states: LoginCheck["state"][] = [];

    beforeEach(() => {

      states = [];
      setLoginCheckObserver(({ state }) => {

        states.push(state);
      });
    });

    afterEach(async () => {

      for(const release of holds.splice(0)) {

        release();
      }

      await settle(10);

      setLoginCheckObserver(() => { /* No observer between rows. */ });
    });

    /**
     * Builds the check's dependencies: the describe's site dependencies, with the provider's record and module answered by its id and its lineup written nowhere.
     * @returns The dependencies.
     */
    function makeProviderDeps(): PrecachingDeps {

      return makeSiteDeps(async (): Promise<Page> => makeSitePage([LINKED]), {

        getPersistedLineup: (): null => null,
        getProviderForSignIn: (id: string): ProviderModule | undefined => ((id === PROVIDER.signIn.id) ? PROVIDER : undefined),
        getSignIn: (id: string): SignIn | undefined => ((id === PROVIDER.signIn.id) ? PROVIDER.signIn : undefined),
        persistProviderLineup: async (): Promise<void> => { /* The lineup is not under test here. */ }
      });
    }

    test("waits through an automatic login of its record past heldPageWaitMs, and walks the guide at the attempt's close", async () => {

      const release = holdPage(PROVIDER.signIn.id, PROVIDER.guideUrl, ATTEMPT_CAP_MS);

      requestLoginCheck(BY_SERVICE, makeProviderDeps());

      await runFor(heldPageWaitMs() / 1000 + 20);

      assert.deepEqual(states, ["checking"], "past heldPageWaitMs the check still waits on the attempt's page");
      assert.deepEqual(pageEvents, [], "opening no page beside it");

      release();

      await runFor(2);

      assert.deepEqual(states, [ "checking", "confirmed" ], "the attempt's close let the check walk the guide, which confirmed the login");
      assert.deepEqual(pageEvents, [ "open", "overlay", "close" ], "on one page of its own");
    });

    test("a page of its record declaring no hold, as a session renewal's declares none, lapses the check at heldPageWaitMs from its first held finding",
      async () => {

        holdPage(PROVIDER.signIn.id, PROVIDER.guideUrl);
        requestLoginCheck(BY_SERVICE, makeProviderDeps());

        await runFor(heldPageWaitMs() / 1000 - 1);

        assert.deepEqual(states, ["checking"], "a second short of the bound the check still waits");

        await runFor(1);

        assert.deepEqual(states, [ "checking", "unconfirmed" ], "and the bound's lapse answers unconfirmed");
        assert.deepEqual(pageEvents, [], "with no page opened");
      });

    /* The check's bound is a monotonic reading of the clock, and the wait a turn after a notice runs to what the bound leaves, so a step of the time of day
     * before that notice moves the check's lapse neither way. A waiter that joined the record's set ahead of the check opens a later page at the first page's
     * notice, so the check finds the record held again and waits once more.
     */
    for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

      test("a check waiting through a later page of its record lapses at heldPageWaitMs from its first held finding and not before it when the time of day " +
        "steps " + direction + " an hour", async () => {

        const waiterEnd = new AbortController();

        let releaseLater = (): void => undefined;
        const releaseFirst = holdPage(PROVIDER.signIn.id, PROVIDER.guideUrl);

        void awaitBackgroundPageNotice(PROVIDER.signIn.id, { clock, signal: waiterEnd.signal, timeoutMs: 2 * heldPageWaitMs() }).then((noticed) => {

          if(noticed) {

            releaseLater = holdPage(PROVIDER.signIn.id, PROVIDER.guideUrl);
          }
        }, () => { /* The row's end ended the wait before the notice. */ });

        requestLoginCheck(BY_SERVICE, makeProviderDeps());

        await runFor(40);

        clock.stepWall(stepMs);
        releaseFirst();

        await runFor(heldPageWaitMs() / 1000 - 41);

        assert.deepEqual(states, ["checking"], "a second short of its bound the check still waits on the later page");

        await runFor(1);

        assert.deepEqual(states, [ "checking", "unconfirmed" ], "and its bound's lapse answers unconfirmed");
        assert.deepEqual(pageEvents, [], "with no page opened");

        waiterEnd.abort();
        releaseLater();

        await runFor(1);
      });
    }
  });
});

describe("withProviderGuidePage - page preparation", () => {

  test("prepares the guide page for its strategy before the walk's load", async () => {

    /* The guide URL sits on Hulu's domain, so the walk resolves Hulu's profile and the preparer it reads is the stub on Hulu's strategy entry. The provider itself
     * is a stand-in that leaves the navigation to the walk, which is the load the preparation has to precede; every page operation and the preparer write one
     * shared record, so the order is read rather than inferred.
     */
    const events: string[] = [];
    const page = {

      close: async (): Promise<void> => { events.push("close"); },
      evaluateOnNewDocument: async (): Promise<void> => { events.push("mute"); },
      goto: async (): Promise<void> => { events.push("goto"); },
      isClosed: (): boolean => false,
      off: (): void => { /* The shared load's listeners are not recorded. */ },
      on: (): void => { /* The shared load's listeners are not recorded. */ }
    } as unknown as Page;

    const deps: PrecachingDeps = {

      ...defaultPrecachingDeps,
      clock: new TestClock(),
      createDiscoveryPage: async (): Promise<Page> => page,
      emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      isGracefulShutdown: (): boolean => false,
      registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      startOverlayHandling: async (): Promise<void> => { /* The overlay poll is not under test here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
      unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ }
    };

    const stub = {

      discoverChannels: async (): Promise<GuideLineup> => ({ channels: [{ channelSelector: "Stub", name: "Stub" }], complete: true }),
      guideUrl: "https://www.hulu.com/live",
      handlesOwnNavigation: false,
      label: "Stub Guide",
      slug: "stub-guide",
      strategy: {}
    };
    const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;

    const prepared: Page[] = [];

    huluProvider.strategy.prepare = async (preparedPage: Page): Promise<void> => {

      prepared.push(preparedPage);
      events.push("prepare");
    };

    try {

      await withProviderGuidePage(provider, {}, deps);
    } finally {

      delete huluProvider.strategy.prepare;
    }

    assert.deepEqual(prepared, [page], "the walk prepares its own page, once");
    assert.deepEqual(events.slice(0, events.indexOf("goto") + 1), [ "mute", "prepare", "goto" ], "the preparation lands before the walk loads the guide");
  });
});

/* The shared page helper's own surface: the record of the holders it holds pages for, which work reads before it opens a page of a provider beside one already
 * open or opening, the notice a release or a background read gives the requests waiting on it, and the options a caller other than the guide walk sets. Every
 * page operation writes one shared record, and the record of held pages is read from inside those operations, so the rows observe when a page starts and stops
 * counting rather than inferring it from the session's settlement.
 */
describe("withBackgroundPage", () => {

  const { hasBackgroundPageWaiters } = __internalForTests;

  // The page operations a row's page recorded, and the overlay polls the session launched, reset per row.
  let events: string[] = [];
  let overlayPolls = 0;

  /**
   * Builds a page double that records each operation, and records at its close whether the slug given still reads as held. The shared load's listeners are
   * answered, and the events they listen for land in the list the row hands, apart from the operations.
   * @param slug - The slug whose held state the close records.
   * @param listenedFor - Where the events the page's listeners are registered for are recorded.
   * @returns The page double.
   */
  function makeHeldPage(slug: string, listenedFor: string[] = []): Page {

    return {

      close: async (): Promise<void> => { events.push("close:" + (isBackgroundPageHeld(slug) ? "held" : "free")); },
      evaluateOnNewDocument: async (): Promise<void> => { events.push("mute"); },
      goto: async (url: string, options: unknown): Promise<void> => { events.push("goto:" + url + ":" + JSON.stringify(options)); },
      isClosed: (): boolean => false,
      off: (): void => { /* Listener removal is not recorded. */ },
      on: (event: string): void => { listenedFor.push(event); }
    } as unknown as Page;
  }

  /**
   * Builds the page helper's dependency set over a page factory, every other member an inert stand-in unless the row hands its own.
   * @param nextPage - Answers the page each session opens, handed the options the session gave the page creator.
   * @param overrides - The members a row drives itself.
   * @returns The dependencies.
   */
  function makeHelperDeps(nextPage: () => Page | Promise<Page>, overrides: Partial<PrecachingDeps> = {}): PrecachingDeps {

    return {

      ...defaultPrecachingDeps,
      clock: new TestClock(),
      createDiscoveryPage: async (): Promise<Page> => nextPage(),
      emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      isGracefulShutdown: (): boolean => false,
      registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      startOverlayHandling: async (): Promise<void> => { overlayPolls++; },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
      unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      ...overrides
    };
  }

  test("runs the overlay poll in the phase its option names, handing the poll its click gate, and runs none with no phase", async () => {

    const handed: unknown[] = [];
    const polled: (readonly [ string, boolean ])[] = [];

    // The session's gate records the page it is handed and answers false, so a poll whose gate answers false having handed it the helper's own page holds the
    // session's gate bound to that page.
    const mayClick = (page: Page): boolean => {

      handed.push(page);

      return false;
    };
    const deps = makeHelperDeps(() => makeHeldPage("held-overlay"), { startOverlayHandling: async (page, _profile, options): Promise<void> => {

      polled.push([ options.phase, (options.mayClick?.() === false) && (handed.at(-1) === page) ]);
    } });

    for(const overlay of [ "discovery", "tvEverywhereLogin", null ] as const) {

      // eslint-disable-next-line no-await-in-loop -- Each session runs to its close before the next opens.
      await withBackgroundPage({ holder: "held-overlay", mayClick, ...((overlay === null) ? {} : { overlay }), url: "https://www.held-overlay.test/home",
        waitUntil: null, work: async (): Promise<undefined> => undefined }, deps);
    }

    assert.deepEqual(polled, [ [ "discovery", true ], [ "tvEverywhereLogin", true ] ],
      "each phase named starts its poll with the session's click gate bound to the helper's page, and none starts none");
  });

  /**
   * Opens a session of a provider through the helper and holds it open until the row releases it.
   * @param slug - The provider's slug.
   * @param deps - The helper's dependencies.
   * @returns The release, and the session's settlement.
   */
  function holdSession(slug: string, deps: PrecachingDeps): { release: () => void; session: Promise<void> } {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const held = Promise.withResolvers<void>();
    const session = withBackgroundPage({ holder: slug, url: "https://www." + slug + ".test/home", waitUntil: null,
      work: async (): Promise<void> => held.promise }, deps);

    return { release: (): void => held.resolve(), session };
  }

  /**
   * Starts a wait on a provider's notice and records its answer once it settles, so a row reads whether the wait has ended without awaiting it, and a wait that
   * never ends fails the row rather than holding it open.
   * @param slug - The provider's slug.
   * @param options - The wait's clock, signal and bound; the bound defaults to an hour and the signal to one nobody aborts.
   * @param options.clock - The clock the bound runs on.
   * @param options.signal - The signal that ends the wait.
   * @param options.timeoutMs - The bound.
   * @returns The wait, and its answer once it has one.
   */
  function watchNotice(slug: string, { clock = new TestClock(), signal = new AbortController().signal, timeoutMs = 3600000 }: { clock?: TestClock;
    signal?: AbortSignal; timeoutMs?: number; } = {}): { answer: () => Nullable<boolean>; wait: Promise<boolean> } {

    let answer: Nullable<boolean> = null;

    const wait = awaitBackgroundPageNotice(slug, { clock, signal, timeoutMs });

    void wait.then((noticed) => { answer = noticed; }, () => { /* A row that aborts reads the rejection from the wait itself. */ });

    return { answer: (): Nullable<boolean> => answer, wait };
  }

  /**
   * Builds a stand-in provider carrying only what the helper and the walk read, whose walk answers complete when it found channels.
   * @param slug - The provider's slug.
   * @param discoverChannels - The provider's walk.
   * @returns The provider.
   */
  function heldProvider(slug: string, discoverChannels: () => Promise<DiscoveredChannel[]> = async (): Promise<DiscoveredChannel[]> => []): ProviderModule {

    const stub = {

      discoverChannels: async (): Promise<GuideLineup> => {

        const channels = await discoverChannels();

        return { channels, complete: channels.length > 0 };
      },
      guideUrl: "https://www." + slug + ".test/guide",
      handlesOwnNavigation: true,
      label: "Held Stub",
      slug,
      strategy: {}
    };

    return { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;
  }

  beforeEach(() => {

    events = [];
    overlayPolls = 0;
  });

  test("a guide walk holds its provider from before its walk until its page has closed, and releases it after", async () => {

    // The walk pends on a gate, so the held state is read while the walk is in progress, then at the close the finally runs, then once the session has settled. The
    // gate opens on a channel, so the walk never reaches the incomplete-walk retry.
    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const provider = heldProvider("held-walk", async (): Promise<DiscoveredChannel[]> => gate.promise);

    assert.equal(isBackgroundPageHeld("held-walk"), false, "nothing is held before the session begins");

    const walking = withProviderGuidePage(provider, {}, makeHelperDeps(() => makeHeldPage("held-walk")));

    await settle();

    assert.equal(isBackgroundPageHeld("held-walk"), true, "the provider is held while its walk runs");

    gate.resolve([{ channelSelector: "Stub", name: "Stub" }]);
    await walking;

    assert.deepEqual(events.filter((event) => event.startsWith("close")), ["close:held"], "the provider was still held when its page closed");
    assert.equal(isBackgroundPageHeld("held-walk"), false, "and released once the session settled");
  });

  test("overlapping sessions of one provider keep it held until the last of them has closed, a failing one included", async () => {

    // Sessions of one provider run at once, as a precache walk and an on-demand discovery can. The first fails, which still releases its own count, and the
    // provider stays held for the other until that one settles.
    const second = Promise.withResolvers<DiscoveredChannel[]>();
    const deps = makeHelperDeps(() => makeHeldPage("held-overlap"));
    const failing = withBackgroundPage({ holder: "held-overlap", url: "https://www.held-overlap.test/home", waitUntil: null,
      work: async (): Promise<never> => { throw new Error("The work failed."); } }, deps);
    const pending = withBackgroundPage({ holder: "held-overlap", url: "https://www.held-overlap.test/home", waitUntil: null,
      work: async (): Promise<DiscoveredChannel[]> => second.promise }, deps);

    await assert.rejects(failing, /The work failed\./, "the failing session rejects with its work's error");

    assert.equal(isBackgroundPageHeld("held-overlap"), true, "the provider stays held while its other session is open");

    second.resolve([]);
    await pending;

    assert.equal(isBackgroundPageHeld("held-overlap"), false, "and is released once the last session has closed");
  });

  test("loads the URL it is handed with the caller's wait, and launches no overlay poll unless the caller asks for one", async () => {

    // A caller other than the guide walk names its own URL and wait, and a page whose work reads nothing the page shows asks for no overlay poll. The load goes
    // through the shared load, which issues the goto with Puppeteer's own timer just past the load's ceiling and ends at the readiness the caller names.
    const listenedFor: string[] = [];
    const deps = makeHelperDeps(() => makeHeldPage("held-options", listenedFor));
    const answer = await withBackgroundPage({ holder: "held-options", url: "https://www.held-options.test/home", waitUntil: "domcontentloaded",
      work: async ({ page }): Promise<boolean> => !page.isClosed() }, deps);

    assert.equal(answer, true, "the work's answer is the session's answer");
    assert.deepEqual(events, [ "mute", "goto:https://www.held-options.test/home:{\"timeout\":" + String(DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS) + "}",
      "close:held" ], "the page was muted, loaded at the caller's URL through the shared load under its default ceiling, and closed");
    assert.ok(listenedFor.includes("domcontentloaded"), "the load waited for the caller's readiness, the page's DOMContentLoaded");
    assert.equal(overlayPolls, 0, "no overlay poll ran");
  });

  test("holds its provider from its first statement, while it is still acquiring its browser, so a check in the caller's turn finds it held", async () => {

    const acquisition = Promise.withResolvers<Browser>();
    const deps = makeHelperDeps(() => makeHeldPage("held-acquiring"), { getCurrentBrowser: async (): Promise<Browser> => acquisition.promise });
    const { release, session } = holdSession("held-acquiring", deps);

    assert.equal(isBackgroundPageHeld("held-acquiring"), true, "the provider is held in the turn of the call, before the acquisition answers");

    await settle();

    assert.equal(isBackgroundPageHeld("held-acquiring"), true, "and stays held while the acquisition is pending");

    acquisition.resolve({} as unknown as Browser);
    release();
    await session;

    assert.equal(isBackgroundPageHeld("held-acquiring"), false, "and is released once the session has settled");
  });

  test("a failed acquisition gives the hold back, opening no page, and the release gives the provider's notice", async () => {

    const created: Page[] = [];
    const deps = makeHelperDeps(() => {

      const page = makeHeldPage("held-no-browser");

      created.push(page);

      return page;
    }, { getCurrentBrowser: async (): Promise<never> => { throw new Error("No browser could be launched."); } });
    const notice = watchNotice("held-no-browser");

    await assert.rejects(withBackgroundPage({ holder: "held-no-browser", url: "https://www.held-no-browser.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* Never reached. */ } }, deps), /No browser could be launched\./, "the session rejects with the acquisition's error");

    assert.equal(isBackgroundPageHeld("held-no-browser"), false, "the hold is given back");
    assert.deepEqual(created, [], "and no page was opened");

    await settle();

    assert.equal(notice.answer(), true, "the release told the provider's waiter");
  });

  test("a failed page creation gives the hold back", async () => {

    const deps = makeHelperDeps(() => { throw new Error("The tab could not be opened."); });

    await assert.rejects(withBackgroundPage({ holder: "held-no-tab", url: "https://www.held-no-tab.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* Never reached. */ } }, deps), /The tab could not be opened\./, "the session rejects with the creation's error");

    assert.equal(isBackgroundPageHeld("held-no-tab"), false, "the hold is given back");
  });

  test("a failed first window sync closes the page it opened and gives the hold back", async () => {

    let syncs = 0;

    const deps = makeHelperDeps(() => makeHeldPage("held-no-sync"), { syncWindowVisibility: async (): Promise<void> => {

      // The first sync, the one after the open, fails; the one at cleanup succeeds, so the rejection the row reads is the first sync's.
      if(++syncs === 1) {

        throw new Error("The window could not be settled.");
      }
    } });

    await assert.rejects(withBackgroundPage({ holder: "held-no-sync", url: "https://www.held-no-sync.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* Never reached. */ } }, deps), /The window could not be settled\./, "the session rejects with the sync's error");

    assert.deepEqual(events, ["close:held"], "the page it opened was closed while the provider was still held");
    assert.equal(isBackgroundPageHeld("held-no-sync"), false, "and the hold is given back");
  });

  test("an abort during the acquisition gives the hold back without opening a page", async () => {

    const acquisition = Promise.withResolvers<Browser>();
    const controller = new AbortController();
    const created: Page[] = [];
    const deps = makeHelperDeps(() => {

      const page = makeHeldPage("held-aborted");

      created.push(page);

      return page;
    }, { getCurrentBrowser: async (): Promise<Browser> => acquisition.promise });
    const session = withBackgroundPage({ holder: "held-aborted", signal: controller.signal, url: "https://www.held-aborted.test/home",
      waitUntil: null, work: async (): Promise<void> => { /* Never reached. */ } }, deps);

    controller.abort();
    acquisition.resolve({} as unknown as Browser);

    await assert.rejects(session, /aborted before its first load/, "the session reads the abort as soon as its acquisition answers");

    assert.deepEqual(created, [], "and opens no page");
    assert.equal(isBackgroundPageHeld("held-aborted"), false, "and the hold is given back");
  });

  test("an audio suppression install held past its bound fails the session, closes the page and gives the hold back", async (t) => {

    // The install waits under the evaluate wrapper's default bound, which arms on the system clock, so the row drives it through the timer mock.
    const held = Promise.withResolvers<undefined>();
    const registered = Promise.withResolvers<undefined>();

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const page = Object.assign(makeHeldPage("held-install"), { evaluateOnNewDocument: async (): Promise<void> => {

      events.push("mute");
      registered.resolve(undefined);

      return held.promise;
    } });
    const session = withBackgroundPage({ holder: "held-install", url: "https://www.held-install.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* A session whose install lapsed never reaches its work. */ } }, makeHelperDeps(() => page, {

      registerManagedPage: (): void => { events.push("mark"); }
    }));

    let answered = false;

    const mark = (): void => { answered = true; };

    void session.then(mark, mark);

    await registered.promise;

    t.mock.timers.tick(14999);
    await settle();

    assert.equal(answered, false, "the install is still out a millisecond short of its bound");

    t.mock.timers.tick(1);

    await assert.rejects(session, EvaluateTimeoutError);

    assert.deepEqual(events, [ "mute", "close:held" ], "the install went ahead of the managed mark, and the page closed while its provider was held");
    assert.equal(isBackgroundPageHeld("held-install"), false, "and the hold is given back");
  });

  test("an abort while the page is being created closes that page without loading it, and gives the hold back", async () => {

    const creation = Promise.withResolvers<Page>();
    const controller = new AbortController();
    const deps = makeHelperDeps(() => makeHeldPage("held-opening"), { createDiscoveryPage: async (): Promise<Page> => creation.promise });
    const session = withBackgroundPage({ holder: "held-opening", signal: controller.signal, url: "https://www.held-opening.test/home",
      waitUntil: "domcontentloaded", work: async (): Promise<void> => { /* Never reached. */ } }, deps);

    await settle();

    controller.abort();
    creation.resolve(makeHeldPage("held-opening"));

    await assert.rejects(session, /aborted before its first load/, "the session reads the abort once its page exists");

    assert.deepEqual(events, ["close:held"], "and closes that page, unmuted and unloaded, while the provider is still held");
    assert.equal(isBackgroundPageHeld("held-opening"), false, "and the hold is given back");
  });

  test("a release gives the provider's notice only once none of its pages is left open", async () => {

    const deps = makeHelperDeps(() => makeHeldPage("held-last"));
    const first = holdSession("held-last", deps);
    const second = holdSession("held-last", deps);
    const notice = watchNotice("held-last");

    first.release();
    await first.session;
    await settle();

    assert.equal(notice.answer(), null, "a release that leaves another page open tells no waiter");

    second.release();
    await second.session;
    await settle();

    assert.equal(notice.answer(), true, "and the release that leaves none open does");
  });

  test("a background read recording itself gives its provider's notice", async (t) => {

    t.mock.method(LOG, "info", () => { /* The timing line is not under test here. */ });

    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    // The validator rejects the read and its page decides nothing, so the outcome recorder writes no health state for it.
    const provider = Object.assign(heldProvider("held-read", async (): Promise<DiscoveredChannel[]> => gate.promise), { validatePrecache: (): boolean => false });
    const notice = watchNotice("held-read");
    const read = precacheService(provider, {}, makeHelperDeps(() => makeHeldPage("held-read")));

    await settle();

    assert.equal(notice.answer(), true, "the read's record told the provider's waiter while the read ran");

    gate.resolve([{ channelSelector: "Stub", name: "Stub" }]);
    await read;
  });

  test("a request that joins a background read and the read's own caller meet the same read, its channels and its verdict", async (t) => {

    t.mock.method(LOG, "info", () => { /* The timing line is not under test here. */ });

    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const walked = [{ channelSelector: "Stub", name: "Stub" }] as unknown as DiscoveredChannel[];

    // The validator rejects the read and its page decides nothing, so the outcome recorder writes no health state for it and its verdict is unconfirmed.
    const provider = Object.assign(heldProvider("held-join", async (): Promise<DiscoveredChannel[]> => gate.promise), { validatePrecache: (): boolean => false });
    const read = precacheService(provider, {}, makeHelperDeps(() => makeHeldPage("held-join")));

    await settle();

    const joined = joinBackgroundRead("held-join");

    assert.ok(joined, "precondition: the read is the provider's background read");

    gate.resolve(walked);

    const settled = await read;

    assert.deepEqual(settled, { channels: walked, complete: true, verdict: "unconfirmed" }, "the read's caller meets its channels with the recorder's verdict");
    assert.equal(await joined, settled, "and the joiner meets that same read");
  });

  test("a background read that fails with no request joined leaves no rejection unhandled", async (t) => {

    /* The record keeps the read's own settlement, the one promise a joiner is handed, and precacheService awaits that promise on every path. A promise derived
     * from it at the walk instead would reject with nobody holding it whenever a read no request joined fails, which the process handler reports.
     */
    const captured: unknown[] = [];
    const onRejection = (reason: unknown): void => {

      captured.push(reason);
    };

    process.on("unhandledRejection", onRejection);
    t.after(() => process.off("unhandledRejection", onRejection));

    const provider = heldProvider("held-failed", async (): Promise<DiscoveredChannel[]> => {

      throw new Error("The guide failed to render.");
    });

    await assert.rejects(precacheService(provider, {}, makeHelperDeps(() => makeHeldPage("held-failed"))), /The guide failed to render/,
      "the read's caller meets the failure");

    await settle();

    assert.deepEqual(captured, [], "and the record's own promise, which precacheService awaits, rejected with nothing left unhandled");
  });

  test("one notice wakes every waiter of the provider, and each leaves the provider's set", async () => {

    const deps = makeHelperDeps(() => makeHeldPage("held-waiters"));
    const held = holdSession("held-waiters", deps);
    const first = watchNotice("held-waiters");
    const second = watchNotice("held-waiters");

    assert.equal(hasBackgroundPageWaiters("held-waiters"), true, "precondition: the provider has waiters");

    held.release();
    await held.session;
    await settle();

    assert.deepEqual([ first.answer(), second.answer() ], [ true, true ], "one release woke every waiter");
    assert.equal(hasBackgroundPageWaiters("held-waiters"), false, "and the provider's set is gone");
  });

  test("a wait whose bound lapses answers false, leaving no waiter, no timer and no listener on its signal", async () => {

    const clock = new TestClock();
    const controller = new AbortController();
    const notice = watchNotice("held-lapse", { clock, signal: controller.signal, timeoutMs: 1000 });

    clock.advance(999);
    await settle();

    assert.equal(notice.answer(), null, "the wait stands until its bound");
    assert.equal(getEventListeners(controller.signal, "abort").length, 1, "precondition: the standing wait holds one listener on its signal");

    clock.advance(1);

    assert.equal(await notice.wait, false, "and answers false at the bound");
    assert.equal(hasBackgroundPageWaiters("held-lapse"), false, "leaving no waiter in the provider's set");
    assert.equal(clock.pending, 0, "and no timer on the clock");

    // The wait on the notice inside the bound lets its listener go a few microtasks after the answer, so the listeners are read once the queue has come to rest.
    await settle();

    assert.equal(getEventListeners(controller.signal, "abort").length, 0, "and no listener on its signal");
  });

  test("an abort ends a wait with the signal's reason and leaves the provider's set", async () => {

    const clock = new TestClock();
    const controller = new AbortController();
    const reason = new Error("The request gave way to a refresh.");
    const notice = watchNotice("held-abort", { clock, signal: controller.signal });

    controller.abort(reason);

    await assert.rejects(notice.wait, (error: unknown): boolean => error === reason, "the wait rejects with the signal's own reason");
    assert.equal(hasBackgroundPageWaiters("held-abort"), false, "leaving no waiter in the provider's set");
    assert.equal(clock.pending, 0, "and no timer on the clock");
  });

  test("a signal already aborted rejects the wait with its reason, leaving no waiter", async () => {

    const controller = new AbortController();
    const reason = new Error("The request gave way to a refresh.");

    controller.abort(reason);

    await assert.rejects(awaitBackgroundPageNotice("held-pre-aborted", { clock: new TestClock(), signal: controller.signal, timeoutMs: 1000 }),
      (error: unknown): boolean => error === reason, "the wait rejects with the signal's own reason");
    assert.equal(hasBackgroundPageWaiters("held-pre-aborted"), false, "leaving no waiter in the provider's set");
  });

  test("closes the page an open hands over after the session's abort through its abort check and its finally, and runs no work", async () => {

    // An open that began before the abort runs to its end and hands over its page, which the session's abort check refuses before the first load and
    // whose finally closes it.
    const controller = new AbortController();

    let worked = false;

    const deps = makeHelperDeps((): Page => {

      controller.abort(new Error("The session was aborted."));

      return makeHeldPage("held-abort-after");
    });

    await assert.rejects(withBackgroundPage({ holder: "held-abort-after", signal: controller.signal, url: "https://www.held-abort-after.test/home",
      waitUntil: null, work: async (): Promise<void> => { worked = true; } }, deps), /aborted before its first load/, "the session fails at its abort check");

    assert.equal(worked, false, "the work never ran");
    assert.deepEqual(events, ["close:held"], "and the page was closed once, by the session's finally, with nothing muted or loaded");
    assert.equal(isBackgroundPageHeld("held-abort-after"), false, "and the provider released");
  });
});

describe("precacheService - the held lineup", () => {

  /* A precache walk never clears its provider's cache: the provider's discovery reads into a draft of the cache through the shared draft walk, the held lineup
   * answers every reader while the walk runs, and the draft replaces it only when the walk returns with its page still open. The provider here is built on a real
   * cache and the real draft walk, its read gated so a row decides when it lands, and its validator rejects every walk on a page that decides nothing, so the
   * outcome recorder writes no health state. The page records its close, which is how the walk's deadline stops a walk.
   */
  const HELD = [{ channelSelector: "Held", name: "Held" }] as unknown as DiscoveredChannel[];
  const WALKED = [{ channelSelector: "Walked", name: "Walked" }] as unknown as DiscoveredChannel[];
  const WALK_BUDGET = 60000;

  let clears = 0;

  /**
   * Builds a provider on a real cache holding the held lineup, whose walk reads whatever the gate resolves with into a draft through the shared draft walk.
   * @param gate - The deferred the walk's read waits on.
   * @returns The provider and its cache.
   */
  function heldLineupProvider(gate: PromiseWithResolvers<DiscoveredChannel[]>): { cache: ProviderChannelCache<DiscoveredChannel>; provider: ProviderModule } {

    const cache = createProviderChannelCache<DiscoveredChannel>((entry) => entry);
    const held = cache.refresh();

    held.map.set("Held", nthOf(HELD, 0));
    held.markComplete();
    held.commit();

    const stub = {

      discoverChannels: async (page: Page): Promise<GuideLineup> => walkIntoDraft({ cache, listeners: () => ({}), page,
        walk: async (draft): Promise<DiscoveredChannel[]> => {

          const channels = await gate.promise;

          for(const channel of channels) {

            draft.map.set(channel.name, channel);
          }

          draft.markComplete();

          return channels;
        } }),
      getCachedChannels: cache.cached,
      guideUrl: "https://www.held-lineup.test/guide",
      handlesOwnNavigation: true,
      label: "Held Lineup",
      slug: "held-lineup",
      strategy: { clearCache: (): void => { clears++; } },
      validatePrecache: (): boolean => false
    };
    const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;

    return { cache, provider };
  }

  /**
   * Builds the dependencies a precache walk runs on over a page that records its close, every other member an inert stand-in.
   * @param clock - The clock the walk's deadline arms on.
   * @returns The dependencies.
   */
  function makeWalkDeps(clock: TestClock): PrecachingDeps {

    let closed = false;

    const page = {

      close: async (): Promise<void> => { closed = true; },
      evaluateOnNewDocument: async (): Promise<void> => { /* The mute override is not under test here. */ },
      isClosed: (): boolean => closed,
      off: (): void => { /* No listeners. */ },
      on: (): void => { /* No listeners. */ }
    } as unknown as Page;

    return {

      ...defaultPrecachingDeps,
      clock,
      createDiscoveryPage: async (): Promise<Page> => page,
      emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      isGracefulShutdown: (): boolean => false,
      registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      startOverlayHandling: async (): Promise<void> => { /* No overlay poll runs here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
      unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ }
    };
  }

  beforeEach(() => {

    clears = 0;
  });

  test("never clears the cache, serves the held lineup while the walk runs, and lets the walk's read replace it", async (t) => {

    t.mock.method(LOG, "info", () => { /* The timing line is not under test here. */ });

    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const { provider } = heldLineupProvider(gate);
    const walk = precacheService(provider, {}, makeWalkDeps(new TestClock()));

    await settle(10);

    assert.deepEqual(provider.getCachedChannels(), HELD, "the held lineup answers while the walk runs");

    gate.resolve(WALKED);

    assert.deepEqual((await walk).channels, WALKED, "the walk answers its own read");
    assert.deepEqual(provider.getCachedChannels(), WALKED, "which replaced the held lineup");
    assert.equal(clears, 0, "and nothing cleared the cache");
  });

  test("a walk its deadline stopped returns late without its read reaching the held lineup", async (t) => {

    t.mock.method(LOG, "info", () => { /* The timing line is not under test here. */ });

    const clock = new TestClock();
    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const { provider } = heldLineupProvider(gate);
    const walk = precacheService(provider, {}, makeWalkDeps(clock));

    await settle(10);

    clock.advance(WALK_BUDGET);

    await assert.rejects(walk, DiscoveryWalkTimeoutError, "the deadline stops the walk and closes its page");

    // The stopped walk's read lands after its caller has moved on, on a page that has closed.
    gate.resolve(WALKED);

    await settle(10);

    assert.deepEqual(provider.getCachedChannels(), HELD, "the late read never reached the held lineup");
    assert.equal(clears, 0, "and nothing cleared the cache");
  });
});

/* Deferred to e2e (require Puppeteer/Chrome integration):
 *
 * precaching.revalidation.test.ts covers runPrecacheCycle's deps threading through to precacheService, full multi-service cycles and the completion sentence their
 * counters compose, the enabled-set skip, precacheService's navigation, mute injection, cleanup ordering, and the window sync on discovery-page cleanup, and the
 * precacheInProgress guard's positive case, all through the PrecachingDeps injection point without a real browser. What remains deferred is the real Puppeteer
 * mechanics of page.evaluateOnNewDocument and page.goto against an actual page, which the injection point stubs out.
 */
