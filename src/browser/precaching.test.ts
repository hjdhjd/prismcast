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
 * already holds, since the provider declares no preparer of its own and the registry has no registration call. The withProviderPage rows read the shared page
 * helper beneath that walk: its record of the providers it holds pages for, taken before the browser acquisition and given back on every exit, the notice a
 * release or a background read gives, the waits on that notice, a background read's join and its settlement, the signal it hands the page creator, and the load
 * and overlay options a caller other than the walk sets. The precacheService rows run a walk over a provider built on a real cache and the shared draft walk,
 * and read the lineup it holds while the walk runs and after.
 *
 * The rows that fire the scheduler's timers inside a stream's context read the context each fire runs in rather than what the cycle walks. A launch is usually
 * requested by a stream's tune, so the scheduler's timers can be armed inside that tune's context, and each of these rows fires one of them - the cycle, the
 * deferred re-attempt, and the periodic tick - inside a stream's context and reads the stream ID the fired timer's first dependency call sees.
 */
import type { AuthWallIndicators, DiscoveredChannel, GuideLineup, LoginVerdict, Nullable, ProviderModule } from "../types/index.ts";
import type { Browser, Page } from "puppeteer-core";
import { DISCOVERY_WALK_TIMEOUT, walkIntoDraft } from "./tuning/shared.ts";
import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS } from "./navigation.ts";
import { DiscoveryWalkTimeoutError, __internalForTests, armDeferredRetry, awaitProviderPageNotice, defaultPrecachingDeps, isProviderPageHeld, joinBackgroundRead,
  precacheService, recordDiscoveryOutcome, requestLoginCheck, startPrecaching, stopPrecaching, withProviderGuidePage, withProviderPage } from "./precaching.ts";
import { EvaluateTimeoutError, LOG, formatProseDuration, getStreamId, runWithStreamContext } from "../utils/index.ts";
import type { GuideWalk, PrecachingDeps } from "./precaching.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getDomainAuthState, markDomainAuth, markDomainAuthRequired, recordLoginAttempt, subscribeToHealth } from "../config/health.ts";
import { getServiceOrder, setServiceOrder } from "../config/services.ts";
import type { HealthEvent } from "../config/health.ts";
import type { PersistedLineupChannel } from "../config/providerLineups.ts";
import type { ProviderChannelCache } from "./tuning/cache.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createProviderChannelCache } from "./tuning/cache.ts";
import { format } from "node:util";
import { getEventListeners } from "node:events";
import { huluProvider } from "../providers/hulu/tuning.ts";
import { makeSignIn } from "../providers/index.helpers.ts";
import { nthOf } from "../testing.helpers.ts";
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
 * runs on, and nothing else, so the double-cast documents that this stub covers the recorder's slice of the port rather than the whole surface, matching the
 * makeProvider convention below. The rows' pages answer every read at once, so each bound the classification arms on the clock is disposed as its read settles.
 */
const recorderDeps = {

  clock: new TestClock(),
  getPersistedLineup: (): Nullable<PersistedLineupChannel[]> => savedLineup,
  persistProviderLineup: async (slug: string, channels: PersistedLineupChannel[]): Promise<void> => {

    persistedLineups.push({ channels, slug });
  }
} as unknown as PrecachingDeps;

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

    const page = {

      close: async (): Promise<void> => { /* Nothing to close on a stub. */ },
      evaluateOnNewDocument: async (): Promise<void> => { /* No document to prepare. */ },
      goto: async (): Promise<never> => {

        throw Object.assign(new Error("Navigation timeout of 10000 ms exceeded"), { name: "TimeoutError" });
      },
      isClosed: (): boolean => false
    } as unknown as Page;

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
    // time, so nothing writes to a real data directory after the row. Each test uses unique synthetic domains so state from one scenario cannot color another.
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
   * only when no provider indicator already decided.
   */
  function makePage(url: string, router: (arg: unknown) => unknown = (): unknown => false): Page {

    return {

      $: async (): Promise<unknown> => null,
      evaluate: async (_fn: unknown, arg?: unknown): Promise<unknown> => router(arg),
      url: (): string => url
    } as unknown as Page;
  }

  // A complete walk of a single discovered channel for the non-empty scenarios, and the walk that found nothing for the empty ones.
  const NO_CHANNELS: GuideWalk = { channels: [], complete: false };
  const ONE_CHANNEL: GuideWalk = { channels: [{ channelSelector: "Stub", name: "Stub" }], complete: true };

  test("an empty result classified as an auth wall marks the domain needs-sign-in and warns with the remedy", async (t) => {

    /* Traced path: channels.length === 0 -> classifyBlockedPage returns authWall via the provider host indicator -> the recorder's authWall case hands
     * recordSignInVerdict a logged-out verdict for extractDomain(guideUrl) and emits the WARN. Dropping the mark would leave the state read null; dropping the WARN
     * drops the operator signal this warning exists to provide.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const provider = makeProvider({ guideUrl: "https://www.case-wall.test/guide", wall: { hosts: ["auth.case-wall.test"] } });

    const verdict = await recordDiscoveryOutcome(provider, NO_CHANNELS, makePage("https://auth.case-wall.test/login"), recorderDeps);

    assert.equal(verdict, "loggedOut", "the login wall reads as logged out");
    assert.deepEqual(getDomainAuthState("case-wall.test"), { status: "needsLogin", timestamp: BASE_TIME_MS }, "domain marked needs-sign-in");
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
    assert.equal(getDomainAuthState("case-consent.test"), null, "no auth state change on a consent overlay");
    assert.equal(warn.mock.calls.length, 1, "the overlay is reported at WARN");
  });

  test("an empty result classified as a provider page asking a person for something besides a login marks the domain carrying the ask and reads as logged out",
    async (t) => {

      /* Traced path: channels.length === 0 -> classifyBlockedPage returns authWall carrying the ask through the provider's declared ask page -> the recorder's
       * authWall case marks the domain with that ask and warns in the login wall's own words, the evidence naming the page.
       */
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-ask.test/guide",
        wall: { askPages: [{ ask: "zipCode", page: "www.case-ask.test/onboarding/zipcode" }] } });

      const verdict = await recordDiscoveryOutcome(provider, NO_CHANNELS, makePage("https://www.case-ask.test/onboarding/zipcode?step=1"), recorderDeps);

      assert.equal(verdict, "loggedOut", "the ask page reads as logged out");
      assert.deepEqual(getDomainAuthState("case-ask.test"), { ask: "zipCode", status: "needsLogin", timestamp: BASE_TIME_MS }, "the mark carries the ask");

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
    assert.equal(getDomainAuthState("case-unknown.test"), null, "no auth state change on unknown");
    assert.equal(warn.mock.calls.length, 0, "no WARN on unknown");
    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ "precache", "%s returned no channels and the page at %s did not classify as a login wall or " +
      "consent overlay; leaving domain auth unchanged.", "Stub Service", "www.case-unknown.test/guide" ]], "the debug line names the service and the page");
  });

  test("a non-empty result with no validatePrecache marks the domain verified (today's semantics)", async () => {

    // Traced path: channels.length > 0 -> the !provider.validatePrecache disjunct -> a confirmed verdict to recordSignInVerdict. This is the verified mark.
    const provider = makeProvider({ guideUrl: "https://www.case-plain.test/guide" });

    assert.equal(await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-plain.test/guide"), recorderDeps), "confirmed",
      "an accepted walk confirms the login");

    assert.deepEqual(getDomainAuthState("case-plain.test"), { status: "verified", timestamp: BASE_TIME_MS }, "verified without a validator");
  });

  test("a non-empty result passing validatePrecache marks the domain verified", async () => {

    // Traced path: channels.length > 0 -> validatePrecache returns true -> a confirmed verdict to recordSignInVerdict.
    const provider = makeProvider({ guideUrl: "https://www.case-validated.test/guide", validatePrecache: (): boolean => true });

    assert.equal(await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-validated.test/guide"), recorderDeps), "confirmed",
      "a walk the validator accepts confirms the login");

    assert.deepEqual(getDomainAuthState("case-validated.test"), { status: "verified", timestamp: BASE_TIME_MS }, "verified through the validator");
  });

  test("an accepted walk's verified mark leaves the record of an automatic login attempt on the domain standing", async () => {

    // Only a confirmed login check lifts a record, so the verified mark the recorder makes, which replaces the domain's entry whole, leaves it as it stands.
    const provider = makeProvider({ guideUrl: "https://www.case-attempt.test/guide" });

    assert.equal(await recordLoginAttempt("case-attempt.test"), true, "precondition: the record landed");
    assert.equal(await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-attempt.test/guide"), recorderDeps), "confirmed",
      "precondition: the walk confirmed the login");
    assert.equal(getDomainAuthState("case-attempt.test")?.status, "verified", "precondition: the walk marked the domain verified");
    assert.equal(await recordLoginAttempt("case-attempt.test"), false, "and the record still stands");
  });

  test("a non-empty result failing validatePrecache leaves a standing needs-sign-in flag as it stands", async () => {

    /* Traced path: channels.length > 0 -> validatePrecache returns false -> the validator-rejected arm, which writes no auth state. Channels came back without
     * proof of paid access, which says nothing about the login the flag reports, so the flag stands until a confirmed login or the user's dismissal. A clear on
     * this arm would drop the flag, and the alert with it, on a free-tier read for a service the user has not logged in to.
     */
    const provider = makeProvider({ guideUrl: "https://www.case-unproven.test/guide", validatePrecache: (): boolean => false });

    markDomainAuthRequired("case-unproven.test");

    assert.equal(await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-unproven.test/guide"), recorderDeps), "unconfirmed",
      "a walk the validator rejects confirms nothing");

    assert.deepEqual(getDomainAuthState("case-unproven.test"), { status: "needsLogin", timestamp: BASE_TIME_MS }, "the needs-sign-in entry stands");
  });

  test("a non-empty result failing validatePrecache never deletes a verified entry", async () => {

    /* Traced path: channels.length > 0 -> validatePrecache returns false -> the validator-rejected arm, which writes no auth state. A Sling free-tier walk after a
     * legitimate verified tune must leave the green state alone.
     */
    const provider = makeProvider({ guideUrl: "https://www.case-keeps-verified.test/guide", validatePrecache: (): boolean => false });

    markDomainAuth("case-keeps-verified.test");

    await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-keeps-verified.test/guide"), recorderDeps);

    assert.deepEqual(getDomainAuthState("case-keeps-verified.test"), { status: "verified", timestamp: BASE_TIME_MS }, "verified state untouched");
  });

  test("a non-empty result failing validatePrecache on an unknown domain changes nothing", async () => {

    // Traced path: the validator-rejected arm with no standing entry - the arm writes no auth state, so the domain stays unknown rather than turning verified.
    const provider = makeProvider({ guideUrl: "https://www.case-still-unknown.test/guide", validatePrecache: (): boolean => false });

    await recordDiscoveryOutcome(provider, ONE_CHANNEL, makePage("https://www.case-still-unknown.test/guide"), recorderDeps);

    assert.equal(getDomainAuthState("case-still-unknown.test"), null, "unknown stays unknown");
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

    test("a walk holding a small fraction of the saved lineup is withheld and reported, and still marks the domain verified", async (t) => {

      /* The failure this guard answers, in one row: a screenful read off a virtualized guide, twelve rows against the hundred and twenty-nine on file. Persisting
       * it would replace the slice wholesale and cost the other hundred and seventeen channels. Only the write is withheld - the domain is marked verified either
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
      assert.equal(getDomainAuthState("case-truncated.test")?.status, "verified", "channels came back, so access is still proven");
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

  /* A read short of the whole lineup proves access as any read with channels does, so it marks the domain and confirms the login, and it is no statement of the whole
   * guide, so none of it reaches the store. Each row's count has nothing saved to be measured against, or clears the guard's fraction, so the guard alone would write it.
   */
  describe("a read short of the whole lineup", () => {

    const SHORT_WALK: GuideWalk = {

      channels: Array.from({ length: 3 }, (_unused, index) => ({ channelSelector: "Short" + String(index), name: "Short " + String(index) })),
      complete: false
    };

    test("writes nothing with nothing saved, marks the domain, confirms the login and warns once with both arguments", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-short.test/guide", slug: "case-short" });

      assert.equal(await recordDiscoveryOutcome(provider, SHORT_WALK, makePage("https://www.case-short.test/guide"), recorderDeps), "confirmed",
        "channels came back, so the login it answers is confirmed");

      assert.deepEqual(persistedLineups, [], "nothing reaches the store, which has no count to measure the read against");
      assert.equal(getDomainAuthState("case-short.test")?.status, "verified", "and the domain is marked");
      assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "%s returned %d channels short of its whole lineup, so the saved lineup is kept.",
        "Stub Service", 3 ]], "the one warning names the service and what the read found");
    });

    test("writes nothing with a lineup saved, though its count clears the guard's fraction", async () => {

      const provider = makeProvider({ guideUrl: "https://www.case-short-saved.test/guide", slug: "case-short-saved" });

      savedLineup = Array.from({ length: 4 }, (_unused, index) => ({ channelSelector: "Saved" + String(index), name: "Saved " + String(index) }));

      assert.equal(await recordDiscoveryOutcome(provider, SHORT_WALK, makePage("https://www.case-short-saved.test/guide"), recorderDeps), "confirmed",
        "the login it answers is confirmed");

      assert.deepEqual(persistedLineups, [], "and the lineup on file stands");
      assert.equal(getDomainAuthState("case-short-saved.test")?.status, "verified", "the domain is marked");
    });

    test("the same read rejected by the validator marks nothing, writes nothing and warns nothing", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const provider = makeProvider({ guideUrl: "https://www.case-short-rejected.test/guide", slug: "case-short-rejected",
        validatePrecache: (): boolean => false });

      assert.equal(await recordDiscoveryOutcome(provider, SHORT_WALK, makePage("https://www.case-short-rejected.test/guide"), recorderDeps), "unconfirmed",
        "a walk the validator rejects confirms nothing, short or whole");

      assert.equal(getDomainAuthState("case-short-rejected.test"), null, "the rejection skips the domain's mark");
      assert.deepEqual(persistedLineups, [], "and the write");
      assert.equal(warn.mock.calls.length, 0, "and the line that names a read short of its lineup");
    });
  });

  test("a second walk at the login wall of a domain the first walk flagged logs at debug, warns nothing, and reads as logged out", async (t) => {

    /* The first walk flags the domain and warns. The second finds the flag standing: it marks the domain again all the same, refreshing the time the channel table's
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
    assert.equal(warn.mock.calls.length, 1, "and warns as it flags the domain");
    assert.equal(getDomainAuthState("case-wall-again.test")?.status, "needsLogin", "precondition: the domain reads as needing login");

    // The store's change events are collected from the second walk on, so the mark read below is that walk's and never the first walk's.
    const marks: HealthEvent[] = [];

    t.after(subscribeToHealth((event) => {

      marks.push(event);
    }));

    assert.equal(await walkToWall(), "loggedOut", "the second walk reads as logged out on the domain already flagged");
    assert.deepEqual(marks, [{ channelKey: "", domain: "case-wall-again.test", status: "needsLogin", timestamp: BASE_TIME_MS }],
      "and marks the domain as needing login again");
    assert.equal(warn.mock.calls.length, 1, "and warns nothing");
    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === STANDING_LINE).map((call) => call.arguments),
      [[ "precache", STANDING_LINE, "Stub Service", "the landed URL matches the provider's login page host at auth.case-wall-again.test/login instead of the " +
        "requested www.case-wall-again.test/guide" ]],
      "it logs the finding once, at debug under precache");
  });

  /* An accepted walk takes the next read order beside the domain's mark, which is what settles a re-attempt or a request the service is owed, and a walk the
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

describe("requestLoginCheck - a login on a page no provider owns", () => {

  beforeEach(async () => {

    // The store on a clock of its own, so the clear below stamps virtual time and its debounced flush never writes to a real data directory.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock(BASE_TIME_MS));
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("clears the page's domain's needs-login flag and no other, since no guide read can confirm a site's login", () => {

    // The lookup owns neither domain, and the browser reads as gone, so nothing the check could queue would start a run.
    markDomainAuthRequired("case-site.test");
    markDomainAuthRequired("case-other-site.test");

    requestLoginCheck({ service: null, url: "https://www.case-site.test/live" }, { ...defaultPrecachingDeps, clock: new TestClock(BASE_TIME_MS),
      getProvidersForDomain: (): ProviderModule[] => [], isBrowserConnected: (): boolean => false, isGracefulShutdown: (): boolean => false });

    assert.equal(getDomainAuthState("case-site.test"), null, "the login's page's domain is cleared");
    assert.equal(getDomainAuthState("case-other-site.test")?.status, "needsLogin", "and another site's flag stands");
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

/* The shared page helper's own surface: the record of the providers it holds pages for, which work reads before it opens a page of a provider beside one already
 * open or opening, the notice a release or a background read gives the requests waiting on it, and the options a caller other than the guide walk sets. Every
 * page operation writes one shared record, and the record of held providers is read from inside those operations, so the rows observe when a page starts and
 * stops counting rather than inferring it from the session's settlement.
 */
describe("withProviderPage", () => {

  const { hasProviderPageWaiters } = __internalForTests;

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

      close: async (): Promise<void> => { events.push("close:" + (isProviderPageHeld(slug) ? "held" : "free")); },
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

  /**
   * Opens a session of a provider through the helper and holds it open until the row releases it.
   * @param slug - The provider's slug.
   * @param deps - The helper's dependencies.
   * @returns The release, and the session's settlement.
   */
  function holdSession(slug: string, deps: PrecachingDeps): { release: () => void; session: Promise<void> } {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const held = Promise.withResolvers<void>();
    const session = withProviderPage({ provider: heldProvider(slug), url: "https://www." + slug + ".test/home", waitUntil: null,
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

    const wait = awaitProviderPageNotice(slug, { clock, signal, timeoutMs });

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

    assert.equal(isProviderPageHeld("held-walk"), false, "nothing is held before the session begins");

    const walking = withProviderGuidePage(provider, {}, makeHelperDeps(() => makeHeldPage("held-walk")));

    await settle();

    assert.equal(isProviderPageHeld("held-walk"), true, "the provider is held while its walk runs");

    gate.resolve([{ channelSelector: "Stub", name: "Stub" }]);
    await walking;

    assert.deepEqual(events.filter((event) => event.startsWith("close")), ["close:held"], "the provider was still held when its page closed");
    assert.equal(isProviderPageHeld("held-walk"), false, "and released once the session settled");
  });

  test("overlapping sessions of one provider keep it held until the last of them has closed, a failing one included", async () => {

    // Sessions of one provider run at once, as a precache walk and an on-demand discovery can. The first fails, which still releases its own count, and the
    // provider stays held for the other until that one settles.
    const second = Promise.withResolvers<DiscoveredChannel[]>();
    const deps = makeHelperDeps(() => makeHeldPage("held-overlap"));
    const failing = withProviderPage({ provider: heldProvider("held-overlap"), url: "https://www.held-overlap.test/home", waitUntil: null,
      work: async (): Promise<never> => { throw new Error("The work failed."); } }, deps);
    const pending = withProviderPage({ provider: heldProvider("held-overlap"), url: "https://www.held-overlap.test/home", waitUntil: null,
      work: async (): Promise<DiscoveredChannel[]> => second.promise }, deps);

    await assert.rejects(failing, /The work failed\./, "the failing session rejects with its work's error");

    assert.equal(isProviderPageHeld("held-overlap"), true, "the provider stays held while its other session is open");

    second.resolve([]);
    await pending;

    assert.equal(isProviderPageHeld("held-overlap"), false, "and is released once the last session has closed");
  });

  test("loads the URL it is handed with the caller's wait, and launches no overlay poll unless the caller asks for one", async () => {

    // A caller other than the guide walk names its own URL and wait, and a page whose work reads nothing the page shows asks for no overlay poll. The load goes
    // through the shared load, which issues the goto with Puppeteer's own timer just past the load's ceiling and ends at the readiness the caller names.
    const listenedFor: string[] = [];
    const provider = heldProvider("held-options");
    const deps = makeHelperDeps(() => makeHeldPage("held-options", listenedFor));
    const answer = await withProviderPage({ provider, url: "https://www.held-options.test/home", waitUntil: "domcontentloaded",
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

    assert.equal(isProviderPageHeld("held-acquiring"), true, "the provider is held in the turn of the call, before the acquisition answers");

    await settle();

    assert.equal(isProviderPageHeld("held-acquiring"), true, "and stays held while the acquisition is pending");

    acquisition.resolve({} as unknown as Browser);
    release();
    await session;

    assert.equal(isProviderPageHeld("held-acquiring"), false, "and is released once the session has settled");
  });

  test("a failed acquisition gives the hold back, opening no page, and the release gives the provider's notice", async () => {

    const created: Page[] = [];
    const deps = makeHelperDeps(() => {

      const page = makeHeldPage("held-no-browser");

      created.push(page);

      return page;
    }, { getCurrentBrowser: async (): Promise<never> => { throw new Error("No browser could be launched."); } });
    const notice = watchNotice("held-no-browser");

    await assert.rejects(withProviderPage({ provider: heldProvider("held-no-browser"), url: "https://www.held-no-browser.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* Never reached. */ } }, deps), /No browser could be launched\./, "the session rejects with the acquisition's error");

    assert.equal(isProviderPageHeld("held-no-browser"), false, "the hold is given back");
    assert.deepEqual(created, [], "and no page was opened");

    await settle();

    assert.equal(notice.answer(), true, "the release told the provider's waiter");
  });

  test("a failed page creation gives the hold back", async () => {

    const deps = makeHelperDeps(() => { throw new Error("The tab could not be opened."); });

    await assert.rejects(withProviderPage({ provider: heldProvider("held-no-tab"), url: "https://www.held-no-tab.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* Never reached. */ } }, deps), /The tab could not be opened\./, "the session rejects with the creation's error");

    assert.equal(isProviderPageHeld("held-no-tab"), false, "the hold is given back");
  });

  test("a failed first window sync closes the page it opened and gives the hold back", async () => {

    let syncs = 0;

    const deps = makeHelperDeps(() => makeHeldPage("held-no-sync"), { syncWindowVisibility: async (): Promise<void> => {

      // The first sync, the one after the open, fails; the one at cleanup succeeds, so the rejection the row reads is the first sync's.
      if(++syncs === 1) {

        throw new Error("The window could not be settled.");
      }
    } });

    await assert.rejects(withProviderPage({ provider: heldProvider("held-no-sync"), url: "https://www.held-no-sync.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* Never reached. */ } }, deps), /The window could not be settled\./, "the session rejects with the sync's error");

    assert.deepEqual(events, ["close:held"], "the page it opened was closed while the provider was still held");
    assert.equal(isProviderPageHeld("held-no-sync"), false, "and the hold is given back");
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
    const session = withProviderPage({ provider: heldProvider("held-aborted"), signal: controller.signal, url: "https://www.held-aborted.test/home",
      waitUntil: null, work: async (): Promise<void> => { /* Never reached. */ } }, deps);

    controller.abort();
    acquisition.resolve({} as unknown as Browser);

    await assert.rejects(session, /aborted before its first load/, "the session reads the abort as soon as its acquisition answers");

    assert.deepEqual(created, [], "and opens no page");
    assert.equal(isProviderPageHeld("held-aborted"), false, "and the hold is given back");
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
    const session = withProviderPage({ provider: heldProvider("held-install"), url: "https://www.held-install.test/home", waitUntil: null,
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
    assert.equal(isProviderPageHeld("held-install"), false, "and the hold is given back");
  });

  test("an abort while the page is being created closes that page without loading it, and gives the hold back", async () => {

    const creation = Promise.withResolvers<Page>();
    const controller = new AbortController();
    const deps = makeHelperDeps(() => makeHeldPage("held-opening"), { createDiscoveryPage: async (): Promise<Page> => creation.promise });
    const session = withProviderPage({ provider: heldProvider("held-opening"), signal: controller.signal, url: "https://www.held-opening.test/home",
      waitUntil: "domcontentloaded", work: async (): Promise<void> => { /* Never reached. */ } }, deps);

    await settle();

    controller.abort();
    creation.resolve(makeHeldPage("held-opening"));

    await assert.rejects(session, /aborted before its first load/, "the session reads the abort once its page exists");

    assert.deepEqual(events, ["close:held"], "and closes that page, unmuted and unloaded, while the provider is still held");
    assert.equal(isProviderPageHeld("held-opening"), false, "and the hold is given back");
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

    // The validator rejects the read, so the outcome recorder writes no health state for it.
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

    // The validator rejects the read, so the outcome recorder writes no health state for it and its verdict is unconfirmed.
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

    assert.equal(hasProviderPageWaiters("held-waiters"), true, "precondition: the provider has waiters");

    held.release();
    await held.session;
    await settle();

    assert.deepEqual([ first.answer(), second.answer() ], [ true, true ], "one release woke every waiter");
    assert.equal(hasProviderPageWaiters("held-waiters"), false, "and the provider's set is gone");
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
    assert.equal(hasProviderPageWaiters("held-lapse"), false, "leaving no waiter in the provider's set");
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
    assert.equal(hasProviderPageWaiters("held-abort"), false, "leaving no waiter in the provider's set");
    assert.equal(clock.pending, 0, "and no timer on the clock");
  });

  test("a signal already aborted rejects the wait with its reason, leaving no waiter", async () => {

    const controller = new AbortController();
    const reason = new Error("The request gave way to a refresh.");

    controller.abort(reason);

    await assert.rejects(awaitProviderPageNotice("held-pre-aborted", { clock: new TestClock(), signal: controller.signal, timeoutMs: 1000 }),
      (error: unknown): boolean => error === reason, "the wait rejects with the signal's own reason");
    assert.equal(hasProviderPageWaiters("held-pre-aborted"), false, "leaving no waiter in the provider's set");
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

    await assert.rejects(withProviderPage({ provider: heldProvider("held-abort-after"), signal: controller.signal, url: "https://www.held-abort-after.test/home",
      waitUntil: null, work: async (): Promise<void> => { worked = true; } }, deps), /aborted before its first load/, "the session fails at its abort check");

    assert.equal(worked, false, "the work never ran");
    assert.deepEqual(events, ["close:held"], "and the page was closed once, by the session's finally, with nothing muted or loaded");
    assert.equal(isProviderPageHeld("held-abort-after"), false, "and the provider released");
  });
});

describe("precacheService - the held lineup", () => {

  /* A precache walk never clears its provider's cache: the provider's discovery reads into a draft of the cache through the shared draft walk, the held lineup
   * answers every reader while the walk runs, and the draft replaces it only when the walk returns with its page still open. The provider here is built on a real
   * cache and the real draft walk, its read gated so a row decides when it lands, and its validator rejects every walk so the outcome recorder takes its no-op
   * branch and writes no health state. The page records its close, which is how the walk's deadline stops a walk.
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
