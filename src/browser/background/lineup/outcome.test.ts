/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * outcome.test.ts: Unit tests for the discovery-outcome recorder (recordDiscoveryOutcome in outcome.ts), covered by the matrix below with the login verdict
 * each case returns and the read order an accepted walk takes, beside the deferred re-attempt's failure line for a walk that ran past its budget.
 */

import type { AuthWallIndicators, DiscoveredChannel, LoginVerdict, Nullable, ProviderModule } from "../../../types/index.ts";
import type { Browser, Page } from "puppeteer-core";
import { LOG, formatProseDuration } from "../../../utils/index.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { armDeferredRetry, stopPrecaching } from "../precaching.ts";
import { getServiceOrder, setServiceOrder } from "../../../config/services/services.ts";
import { getSignInState, markSignInNeedsLogin, markSignInVerified, recordLoginAttempt } from "../../../config/services/health/signInHealth.ts";
import { DISCOVERY_WALK_TIMEOUT } from "../../tuning/shared.ts";
import { DiscoveryWalkTimeoutError } from "./guideWalk.ts";
import type { GuideWalk } from "./guideWalk.ts";
import type { HealthEvent } from "../../../config/services/health/healthFile.ts";
import type { PersistedLineupChannel } from "../../../config/services/providerLineups.ts";
import type { PrecachingDeps } from "../precachingDeps.ts";
import type { SignInPageView } from "../../signIn/signInState.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { defaultPrecachingDeps } from "../precachingDeps.ts";
import { format } from "node:util";
import { makeSignIn } from "../../../providers/registry.helpers.ts";
import { readSignInPage } from "../../signIn/signInState.ts";
import { recordDiscoveryOutcome } from "./outcome.ts";
import { subscribeToHealth } from "../../../config/services/health/health.ts";
import { useHealthStoreOnClock } from "../../../config/services/health/healthFile.helpers.ts";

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
