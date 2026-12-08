/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * blockedTune.test.ts: Unit tests for the failed-tune blocked-page diagnosis in blockedTune.ts (diagnoseBlockedTune, reached through initializePlayback's failure
 * sites, and the classifyBlockedTune decision it throws from, read directly where its answer is the subject). initializePlayback accepts its tune collaborators
 * (selectChannel, the overlay poll and the provider lookup on the main path; the sign-in subject resolver, the provider lookup by sign-in record and the
 * blocked-page classifier on the failure path) as an injected VideoTuneDeps parameter, so we pass a deps object of stubs through that interface and never drive a
 * browser. The health module is real, so marking assertions go through getSignInState and getSubjectsNeedingLogin, a row that marks nothing reads the
 * snapshot's sign-in state maps empty, and each test establishes the store afresh so no mark carries from one test to the next. A provider's playback walls are
 * read from the page itself rather than through an injected collaborator, so the wall rows hand the classification a page whose evaluate answers the shared
 * shown-marker check. The tune's own network reading is read from the page's entry as well, so the link rows start the tune's watch on their page and hand it
 * the site's answer through a response double, as the establishment's watch reads it. The phase-scoped overlay poll block drives initializePlayback in playback.ts on the
 * same harness.
 */

import type { BlockedPageClassification, ClassifyBlockedPageOptions } from "../signIn/blockedPage.ts";
import type { ChannelSelectorResult, PlaybackWall, ProviderModule, SignInSubject } from "../../types/index.ts";
import type { HTTPResponse, Page } from "puppeteer-core";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { flushMicrotasks, makeFakePage, makePageResponse } from "../../testing.helpers.ts";
import { getLinkEntry, getSignInState, getSubjectsNeedingLogin } from "../../config/services/health/signInHealth.ts";
import { readTuneLink, watchTuneLink } from "../signIn/linkReading.ts";
import type { HealthSnapshot } from "../../config/services/health/health.ts";
import { LOG } from "../../utils/index.ts";
import type { OverlayPhase } from "../page/consent.ts";
import { PageWaitError } from "../page/pageWait.ts";
import { StreamLimitError } from "../page/streamLimit.ts";
import { TuneFailureError } from "./tuneFailure.ts";
import type { VideoTuneDeps } from "./playback.ts";
import assert from "node:assert/strict";
import { classifyBlockedPage } from "../signIn/blockedPage.ts";
import { classifyBlockedTune } from "./blockedTune.ts";
import { coxProvider } from "../../providers/cox/tuning.ts";
import { getDomainConfig } from "../../config/profiles/profiles.ts";
import { getHealthSnapshot } from "../../config/services/health/health.ts";
import { getProviderForSignIn } from "../tuning/channelSelection.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { initializePlayback } from "./playback.ts";
import { isCaptureInfrastructureError } from "../../streaming/recovery/recovery.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { makeSignIn } from "../../providers/registry.helpers.ts";
import { resolveSignInSubject } from "../../config/services/services.ts";
import { systemClock } from "homebridge-plugin-utils";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";
import { xfinityProvider } from "../../providers/xfinity/tuning.ts";

// The teardown for the health store establishment each describe below holds, assigned by that describe's setup.
let disposeHealthStore: () => Promise<void>;

// A record of one startOverlayHandling invocation, captured by the deps.startOverlayHandling double. abortedAtCall and priorTuneSetupAborted snapshot abort state AT
// THE MOMENT of the call - the fields that assert the phase-poll lifecycle ordering (a post-hoc read of the signal is useless because every poll's finally
// aborts its signal by the time the tune settles).
interface OverlayCallRecord {

  // Whether this call's own signal was already aborted when the poll was launched.
  abortedAtCall: boolean;

  // The videoWait arm's embed-gate resolver, captured so a test can deterministically make the gate win the video-wait race.
  onEmbedGateAccepted?: () => void;

  // The phase declared for this poll.
  phase: OverlayPhase;

  // Whether the earliest tuneSetup poll's signal was already aborted when this call was launched, or null when no tuneSetup poll has been recorded yet.
  priorTuneSetupAborted: boolean | null;

  // This poll's abort signal, retained so a test can read its final aborted state after the tune settles.
  signal?: AbortSignal;
}

// Mutable state the module mocks read, so each test can shape the provider match, the channel selection outcome, and the classification without re-registering
// mocks. classifyCalls records the options object of every classifier invocation, so tests can assert both the call count and the forwarded indicators.
let classifyCalls: ClassifyBlockedPageOptions[] = [];
let classifyResult: () => Promise<BlockedPageClassification>;
let mockDomainProviders: ProviderModule[] = [];
let mockSelectResult: ChannelSelectorResult = { success: true };

// startOverlayHandling invocations in order, and the tuneSetup poll's aborted state captured at each classifier invocation - the two channels the phase-poll
// lifecycle tests assert over.
let overlayCalls: OverlayCallRecord[] = [];
let classifyTuneSetupAborted: (boolean | null)[] = [];

/* The injected tune collaborators: channel selection, the overlay poll and the provider lookup on the main path, plus the sign-in subject resolver, the provider
 * lookup by sign-in record and the blocked-page classifier on the failure path, substituted at playback.ts's VideoTuneDeps interface so the diagnosis paths run without a
 * real browser. Each field reads the mutable module state above at call time. A mock provider stands in for the registry: an address resolves to its record
 * whatever the address, as the provider lookup answers it, and with no mock provider an address resolves as the real resolver reads it. classifyBlockedPage
 * records every options object into classifyCalls and snapshots the tuneSetup poll's aborted state into classifyTuneSetupAborted, and startOverlayHandling
 * records every poll's phase, its own aborted-at-call state, and (for videoWait) the embed-gate resolver - the channels the phase-poll lifecycle tests assert
 * over. Typed as the production port so the doubles cannot drift, and contextually typed so options resolves to StartOverlayHandlingOptions without importing
 * it; invalidateDirectUrl/resolveDirectUrl stay real because initializePlayback's tested paths never call them.
 */
const deps: VideoTuneDeps = {

  classifyBlockedPage: async (_page, options) => {

    classifyCalls.push(options);

    // Snapshot the tuneSetup poll's aborted state at the moment of classification. The pre-diagnosis abort() must have already fired, so an in-span failure
    // classifies a poll-quiet page; this is what tells apart the explicit abort from a too-late shared-finally abort.
    const tuneSetupSignal = overlayCalls.find((call) => call.phase === "tuneSetup")?.signal;

    classifyTuneSetupAborted.push(tuneSetupSignal ? tuneSetupSignal.aborted : null);

    return classifyResult();
  },
  clock: systemClock,
  getDomainConfig,
  getProviderForDomain: (): ProviderModule | undefined => mockDomainProviders[0],
  getProviderForSignIn: (id: string): ProviderModule | undefined => mockDomainProviders.find(({ signIn }) => signIn.id === id),
  resolveSignInSubject: (url: string): SignInSubject => {

    const [provider] = mockDomainProviders;

    return provider ? { id: provider.signIn.id, kind: "signIn" } : resolveSignInSubject(url);
  },
  selectChannel: async (): Promise<ChannelSelectorResult> => mockSelectResult,

  // The real poll is not under test, but its options ARE: the double records each call's phase, its own aborted-at-call state, the tuneSetup poll's aborted state at
  // that moment, and (for videoWait) the embed-gate resolver, so the phase-poll lifecycle tests can assert the poll choreography without a live Chrome.
  startOverlayHandling: async (_page, _profile, options): Promise<void> => {

    const tuneSetupSignal = overlayCalls.find((call) => call.phase === "tuneSetup")?.signal;

    overlayCalls.push({

      abortedAtCall: options.signal?.aborted ?? false,
      onEmbedGateAccepted: (options.phase === "videoWait") ? options.onEmbedGateAccepted : undefined,
      phase: options.phase,
      priorTuneSetupAborted: tuneSetupSignal ? tuneSetupSignal.aborted : null,
      signal: options.signal
    });
  }
};

/* Builds a stub Page satisfying the surface the exercised initializePlayback paths touch: evaluate for the best-effort video mute, and waitForSelector for the
 * video-readiness wait (site B) and the iframe context resolution (site C). A test drives a failure site by passing a waitForSelector that rejects; the default
 * resolves so selection-failure tests (site A) never reach it. Each wait runs through the shared page wait, which listens to the page while it runs; the stub
 * delivers no page events, so a wait answers when its selector does.
 */
function makeStubPage(waitForSelector?: (selector: string, options?: unknown) => Promise<unknown>): Page {

  return {

    evaluate: async (): Promise<unknown> => undefined,
    isClosed: (): boolean => false,
    off: (): void => { /* The stub delivers no page events. */ },
    on: (): void => { /* The stub delivers no page events. */ },
    url: (): string => "https://www.stub-tune.test/landed",
    waitForSelector: waitForSelector ?? (async (): Promise<unknown> => ({}))
  } as unknown as Page;
}

/* Builds a stub Page whose evaluate answers the shared shown-marker check for the selectors a read hands it, through the row's own answer per selector, which may
 * reject or never settle. Every read of the check is recorded with the selectors it named, in order, so a row asserts which walls were read, one selector each,
 * and in what order. Any other evaluate answers undefined.
 */
function makeWallPage(shown: (selector: string) => Promise<boolean>): { page: Page; reads: string[][] } {

  const reads: string[][] = [];
  const page = {

    evaluate: async (fn: { name: string }, selectors?: readonly string[]): Promise<unknown> => {

      if(fn.name !== "isAnySelectorRendered") {

        return undefined;
      }

      reads.push([...(selectors ?? [])]);

      return shown(selectors?.[0] ?? "");
    },
    isClosed: (): boolean => false,
    url: (): string => "https://www.stub-wall.test/landed"
  } as unknown as Page;

  return { page, reads };
}

/* Builds a stub Page that shows every wall a read names and answers the stream limit screen's read with the row's answer. Each such read is recorded as its
 * function's name and the selector or sentence it was handed, in order, so a row asserts which reads ran and in what order.
 */
function makeLimitPage(limitShown: boolean): { page: Page; reads: [ string, string ][] } {

  const reads: [ string, string ][] = [];
  const page = {

    evaluate: async (fn: { name: string }, arg?: readonly string[] | string): Promise<unknown> => {

      reads.push([ fn.name, ((typeof arg === "string") ? arg : arg?.[0]) ?? "" ]);

      return (fn.name === "readStreamLimitScreen") ? { present: limitShown } : true;
    },
    isClosed: (): boolean => false,
    url: (): string => "https://www.stub-wall-limit.test/landed"
  } as unknown as Page;

  return { page, reads };
}

/**
 * Reads every sign-in state the store holds, each sign-in record's and each site's, so a row that marks nothing reads each map empty, whatever state a mark
 * would have written.
 * @returns The snapshot's sign-in state maps.
 */
function heldSignInStates(): Pick<HealthSnapshot, "signIns" | "sites"> {

  const { signIns, sites } = getHealthSnapshot();

  return { signIns, sites };
}

/* Builds a provider for the provider lookup to answer, carrying only the fields a failed tune's classification reads: its declared sign-in marker, its label and,
 * when the row hands any, its playback walls.
 */
function makeWallProvider(playbackWalls?: readonly PlaybackWall[]): ProviderModule {

  const stub = { guideUrl: "https://www.stub-wall.test/guide", label: "Stub Provider" };

  return { ...stub, ...(playbackWalls ? { playbackWalls } : {}), signIn: makeSignIn(stub, { wall: { selectors: ["#stub-sign-in"] } }) } as unknown as ProviderModule;
}

describe("initializePlayback - failed-tune blocked-page diagnosis", () => {

  beforeEach(async () => {

    classifyCalls = [];
    classifyResult = async (): Promise<BlockedPageClassification> => ({ kind: "unknown" });
    mockDomainProviders = [];
    mockSelectResult = { success: true };
    overlayCalls = [];
    classifyTuneSetupAborted = [];

    // Establish the health store on a clock of its own so its flush debounce arms on virtual time and nothing fires against a real data directory during these
    // diagnosis tests.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("marks the sign-in, warns, and enriches the error when the wall sits on a registered provider's domain", async (t) => {

    /* Traced path: the authWall provider arm in diagnoseBlockedTune - a logged-out verdict for the provider's sign-in through recordSignInVerdict, the WARN naming the
     * provider label, the evidence, and the remedy, then the enriched throw - reached from the selection-failure site in initializePlayback. A mutation dropping
     * the mark, the WARN, or any message component fails here.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const indicators = { hosts: ["auth.stub-a.test"] };
    const stub = { guideUrl: "https://www.stub-a.test/guide", label: "Stub Provider" };

    mockDomainProviders = [{ ...stub, signIn: makeSignIn(stub, { wall: indicators }) } as unknown as ProviderModule];
    mockSelectResult = { reason: "Station code FBN not found.", success: false };
    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a login form is present at stub-a.test/signin", kind: "authWall" });

    await assert.rejects(initializePlayback(makeStubPage(), makeProfile(), { requestedUrl: "https://www.stub-a.test/guide" }, deps), (error: unknown) => {

      assert.ok(error instanceof TuneFailureError, "the enriched failure is typed");
      assert.deepEqual(error.reason, { kind: "signIn" }, "as a sign-in wall");
      assert.equal(error.message, "Tune failed: Stub Provider needs you to log in (a login form is present at stub-a.test/signin). Log in from the alert at " +
        "the top of PrismCast's web page, or from this channel's login icon in the channel table.", "the error names the provider, the evidence, and the remedy");

      return true;
    });

    assert.deepEqual(getSubjectsNeedingLogin(), [{ id: "stub-sign-in", kind: "signIn" }],
      "the wall sighting marks the provider's sign-in needs-sign-in, and nothing else");
    assert.ok(!("ask" in (getSignInState({ id: "stub-sign-in", kind: "signIn" }) ?? {})), "and the mark of a login page carries no ask key");
    assert.equal(classifyCalls.length, 1, "the classifier ran once");
    assert.equal(classifyCalls[0]?.indicators, indicators, "the provider's declared indicators are forwarded to the classifier");

    const warnLine = warn.mock.calls.find((call) => String(call.arguments[0]).includes("needs you to log in"));

    assert.ok(warnLine, "the wall is reported at WARN");
    assert.ok(String(warnLine.arguments[0]).includes("Log in from the alert at the top of PrismCast's web page, or from this channel's login icon in the channel " +
      "table."), "the WARN carries the remedy");
    assert.equal(warnLine.arguments[1], "Stub Provider", "the WARN names the provider label");
    assert.equal(warnLine.arguments[2], "a login form is present at stub-a.test/signin", "the WARN carries the evidence");
  });

  test("marks the provider's sign-in carrying the ask when a provider page asks a person for something besides a login, and answers as for a login", async (t) => {

    /* Traced path: the authWall provider arm with a classification carrying an ask. The mark keeps the ask, so the alert and the check read the page's request
     * from the entry, while the tune's error and warning read the evidence exactly as a login wall's do.
     */
    t.mock.method(LOG, "warn", () => { /* The wall's warning is not under test here. */ });

    const evidence = "the landed URL matches a provider page that needs a person at www.stub-ask.test/onboarding/zipcode";

    const stub = { guideUrl: "https://www.stub-ask.test/guide", label: "Stub Provider" };
    const signIn = makeSignIn(stub, { wall: { askPages: [{ ask: "zipCode", page: "www.stub-ask.test/onboarding/zipcode" }] } });

    mockDomainProviders = [{ ...stub, signIn } as unknown as ProviderModule];
    classifyResult = async (): Promise<BlockedPageClassification> => ({ ask: "zipCode", evidence, kind: "authWall" });

    const answer = await classifyBlockedTune(makeStubPage(), "https://www.stub-ask.test/guide", false, deps);

    assert.equal(answer?.message, "Tune failed: Stub Provider needs you to log in (" + evidence + "). Log in from the alert at the top of PrismCast's web page, " +
      "or from this channel's login icon in the channel table.", "the error reads as a login wall's");

    const entry = getSignInState({ id: "stub-sign-in", kind: "signIn" });

    assert.equal(entry?.status, "needsLogin", "the provider's sign-in is marked needs-sign-in");
    assert.equal(entry.ask, "zipCode", "carrying the page's ask");
  });

  test("reports a wall on an unregistered domain without marking and without the remedy sentence", async () => {

    /* Traced path: the authWall arm for a domain that neither a provider nor a domain configuration carries, as a stub domain is - no verdict recorded,
     * no remedy sentence, an enriched error naming the domain and the evidence only. An ad-hoc /play or custom-channel domain has no login alert row or login
     * icon to read a mark, and an unmarked entry would have no clearing path.
     */
    mockSelectResult = { reason: "Station code FBN not found.", success: false };
    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a login form is present at stub-b.test/login", kind: "authWall" });

    await assert.rejects(initializePlayback(makeStubPage(), makeProfile(), { requestedUrl: "https://www.stub-b.test/play" }, deps), (error: unknown) => {

      assert.ok(error instanceof TuneFailureError, "the enriched failure is typed");
      assert.deepEqual(error.reason, { kind: "signIn" }, "as a sign-in wall");
      assert.equal(error.message, "Tune failed: stub-b.test needs you to log in (a login form is present at stub-b.test/login).",
        "the error names the domain and the evidence, with no remedy sentence");

      return true;
    });

    assert.deepEqual(getSubjectsNeedingLogin(), [], "no needs-sign-in mark lands without a registered provider");
    assert.equal(classifyCalls[0]?.indicators, undefined, "no indicators exist to forward without a provider match");
  });

  test("marks a site that a domain configuration carries, warning once and naming the site, when no provider owns it", async (t) => {

    /* Traced path: the authWall arm for a site no provider owns. USA Network's channel website carries a builtin domain configuration and no provider, so the
     * wall marks its site, which the login alert then lists, and the warning and the error name the site as the service list does, with the remedy sentence.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    mockSelectResult = { reason: "Station code FBN not found.", success: false };
    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a login form is present at usanetwork.com/signin", kind: "authWall" });

    await assert.rejects(initializePlayback(makeStubPage(), makeProfile(), { requestedUrl: "https://www.usanetwork.com/live" }, deps), (error: unknown) => {

      assert.ok(error instanceof TuneFailureError, "the enriched failure is typed");
      assert.deepEqual(error.reason, { kind: "signIn" }, "as a sign-in wall");
      assert.equal(error.message, "Tune failed: USA Network needs you to log in (a login form is present at usanetwork.com/signin). Log in from the alert at " +
        "the top of PrismCast's web page, or from this channel's login icon in the channel table.", "the error names the site, the evidence, and the remedy");

      return true;
    });

    const warnLines = warn.mock.calls.filter((call) => String(call.arguments[0]).includes("needs you to log in"));

    assert.deepEqual(getSubjectsNeedingLogin(), [{ domain: "usanetwork.com", kind: "site" }], "the wall sighting marks the site needs-sign-in");
    assert.equal(warnLines.length, 1, "the wall is reported at WARN once");
    assert.equal(warnLines[0]?.arguments[1], "USA Network", "naming the site");
  });

  test("a wall on a plain YouTube page names YouTube and marks the site youtube.com, leaving YouTube TV's sign-in unmarked", async (t) => {

    /* The real resolver and the real registry decide, so a plain YouTube address reads as the site youtube.com, which no sign-in record holds, though YouTube
     * TV's record sits on the same registrable domain. The site carries a builtin domain configuration, so the wall names it as the service list does.
     */
    t.mock.method(LOG, "warn", () => { /* The wall's warning is not under test here. */ });

    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a login form is present at youtube.com/signin", kind: "authWall" });

    const answer = await classifyBlockedTune(makeStubPage(), "https://www.youtube.com/watch", false, { ...deps, getProviderForSignIn, resolveSignInSubject });

    assert.ok(answer?.message.startsWith("Tune failed: YouTube needs you to log in "), "the wall names YouTube");
    assert.deepEqual(getSubjectsNeedingLogin(), [{ domain: "youtube.com", kind: "site" }], "and marks the site alone, YouTube TV's sign-in unmarked");
  });

  test("a wall on a YouTube TV page names YouTube TV and marks its sign-in, leaving the site youtube.com unmarked", async (t) => {

    // The real resolver reads tv.youtube.com as YouTube TV's record, so the provider its module names reads the wall and the mark is filed under the record's id.
    t.mock.method(LOG, "warn", () => { /* The wall's warning is not under test here. */ });

    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a login form is present at tv.youtube.com/signin", kind: "authWall" });

    const answer = await classifyBlockedTune(makeStubPage(), "https://tv.youtube.com/live", false, { ...deps, getProviderForSignIn, resolveSignInSubject });

    assert.ok(answer?.message.startsWith("Tune failed: YouTube TV needs you to log in "), "the wall names YouTube TV");
    assert.deepEqual(getSubjectsNeedingLogin(), [{ id: "yttv", kind: "signIn" }], "and marks its sign-in alone, the site youtube.com unmarked");
  });

  test("surfaces the standing consent guidance text, character-identical, when a consent overlay blocks the page", async () => {

    /* Traced path: the consentOverlay arm in diagnoseBlockedTune. The guidance text is the detect-and-guide sentence diagnoseBlockedTune throws for a
     * consentOverlay classification; equality (not substring) asserts it character-identical.
     */
    mockSelectResult = { reason: "Station code FBN not found.", success: false };
    classifyResult = async (): Promise<BlockedPageClassification> => ({ kind: "consentOverlay" });

    await assert.rejects(initializePlayback(makeStubPage(), makeProfile(), { requestedUrl: "https://www.stub-c.test/guide" }, deps), (error: unknown) => {

      assert.ok(error instanceof TuneFailureError, "the guidance is typed");
      assert.deepEqual(error.reason, { kind: "consent" }, "as a consent prompt");
      assert.equal(error.message, "This site is displaying a consent or cookie prompt that is blocking playback. Open it once in setup or login mode and " +
        "dismiss the prompt - your choice is remembered.", "the consent guidance text is character-identical");

      return true;
    });

    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "a consent overlay never marks a sign-in");
  });

  test("rethrows the video-wait rejection by reference when the page classifies as unknown", async () => {

    /* Traced path: the default (unknown) arm in classifyBlockedTune, reached from the video-wait catch in initializePlayback, which rethrows on its null answer - the
     * original rejection value must propagate unchanged, asserted by reference identity, with the classifier having run exactly once.
     */
    const sentinel = new Error("Waiting for selector `video` failed: Waiting failed: 30000ms exceeded");

    mockSelectResult = { success: true };

    const page = makeStubPage(async (): Promise<unknown> => {

      throw sentinel;
    });

    await assert.rejects(initializePlayback(page, makeProfile(), { requestedUrl: "https://www.stub-d.test/guide" }, deps), (error: unknown) => {

      assert.equal(error, sentinel, "the raw rejection propagates by reference");

      return true;
    });

    assert.equal(classifyCalls.length, 1, "the failure routed through the classifier before rethrowing");
    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "an unknown page never marks a sign-in");
  });

  test("classifyBlockedTune answers null for an unrecognized page, marking nothing", async () => {

    /* Traced path: the default (unknown) arm of the classification the diagnosis throws from and a first tune's lapse reads before deciding on its reload. A null
     * answer is what leaves the failure as it stands, or lets an unrecognized first load reload, so an unknown page must answer null, not an error, with the
     * classifier having run exactly once and nothing marked.
     */
    const answer = await classifyBlockedTune(makeStubPage(), "https://www.stub-g.test/guide", false, deps);

    assert.equal(answer, null, "an unrecognized page answers null");
    assert.equal(classifyCalls.length, 1, "the classifier ran once");
    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "an unknown page never marks a sign-in");
  });

  test("throws today's exact selection error with zero classifier invocation when requestedUrl is absent", async () => {

    /* Traced path: the requestedUrl presence gate at the selection-failure site in initializePlayback. With the option absent, the failure must produce the plain
     * selection error, byte-identical to the pre-diagnosis behavior, and the classifier must never run.
     */
    mockSelectResult = { reason: "Station code FBN not found.", success: false };

    await assert.rejects(initializePlayback(makeStubPage(), makeProfile(), {}, deps), (error: unknown) => {

      assert.ok(error instanceof TuneFailureError, "the failure is typed");
      assert.deepEqual(error.reason, { kind: "notFound" }, "as a selection that did not reach the channel");
      assert.equal(error.message, "Channel selection failed: Station code FBN not found.", "the selection error is byte-identical to the plain throw");

      return true;
    });

    assert.equal(classifyCalls.length, 0, "no classifier pass runs without the option");
  });

  test("routes a video-context resolution failure through the diagnosis and rethrows the raw rejection when unknown", async () => {

    /* Traced path: the findVideoContext try/catch in initializePlayback (an iframe-handling profile whose player iframe never appears rejects with a raw selector
     * timeout) - the rejection must route through diagnoseBlockedTune, proven by the classifier invocation, and the unknown outcome must rethrow the original
     * rejection by reference.
     */
    const sentinel = new Error("Waiting for selector `iframe` failed: Waiting failed: 30000ms exceeded");

    mockSelectResult = { success: true };

    const page = makeStubPage(async (): Promise<unknown> => {

      throw sentinel;
    });

    const pending = initializePlayback(page, makeProfile({ needsIframeHandling: true }), { requestedUrl: "https://www.stub-f.test/guide" }, deps);

    await assert.rejects(pending, (error: unknown) => {

      assert.equal(error, sentinel, "the raw context-resolution rejection propagates by reference");

      return true;
    });

    assert.equal(classifyCalls.length, 1, "the context-resolution failure routed through the classifier");
  });
});

describe("initializePlayback - phase-scoped overlay poll lifecycle", () => {

  beforeEach(async () => {

    classifyCalls = [];
    classifyResult = async (): Promise<BlockedPageClassification> => ({ kind: "unknown" });
    mockDomainProviders = [];
    mockSelectResult = { success: true };
    overlayCalls = [];
    classifyTuneSetupAborted = [];

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("launches the tuneSetup poll un-aborted, then the videoWait poll only after the tuneSetup poll is aborted", async (t) => {

    /* Traced path: the tuneSetup withOverlayGuard span wraps channel selection, context resolution, and click-to-play; its finally aborts the tuneSetup poll at the
     * phase boundary before the videoWait poll launches. A video-wait failure makes the tune reject after both polls have been launched, so both are observable. The
     * abortedAtCall/priorTuneSetupAborted snapshots would both read differently if the guard aborted late or the polls overlapped.
     */
    t.mock.method(LOG, "debug", () => { /* Silenced. */ });
    t.mock.method(LOG, "warn", () => { /* Silenced. */ });

    const sentinel = new Error("Waiting for selector `video` failed: Waiting failed: 30000ms exceeded");

    mockSelectResult = { success: true };

    const page = makeStubPage(async (): Promise<unknown> => {

      throw sentinel;
    });

    await assert.rejects(initializePlayback(page, makeProfile(), { requestedUrl: "https://www.stub-order-a.test/guide" }, deps));

    assert.equal(overlayCalls.length, 2, "exactly two polls run for a tune that fails at the video wait - tuneSetup then videoWait");

    const tuneSetupCall = overlayCalls[0];
    const videoWaitCall = overlayCalls[1];

    assert.ok(tuneSetupCall, "the tuneSetup poll was launched");
    assert.ok(videoWaitCall, "the videoWait poll was launched");
    assert.equal(tuneSetupCall.phase, "tuneSetup", "the tuneSetup poll launches first");
    assert.equal(tuneSetupCall.abortedAtCall, false, "the tuneSetup poll starts un-aborted");
    assert.equal(videoWaitCall.phase, "videoWait", "the videoWait poll launches second");
    assert.equal(videoWaitCall.priorTuneSetupAborted, true, "the tuneSetup poll is already aborted by the time the videoWait poll launches - the polls never overlap");
  });

  test("aborts the tuneSetup poll before diagnosing a channel-selection failure", async (t) => {

    /* Traced path: the selection-failure site inside the tuneSetup span calls abortGuard() before diagnoseBlockedTune. The classifier mock records the tuneSetup
     * signal's aborted state at classification time; it must be true, which is exactly what distinguishes the explicit pre-diagnosis abort from a too-late abort in
     * the guard's shared finally (that would abort only after the classifier had already read a still-clicking page).
     */
    t.mock.method(LOG, "debug", () => { /* Silenced. */ });
    t.mock.method(LOG, "warn", () => { /* Silenced. */ });

    mockSelectResult = { reason: "Station code FBN not found.", success: false };

    await assert.rejects(initializePlayback(makeStubPage(), makeProfile(), { requestedUrl: "https://www.stub-order-b.test/guide" }, deps));

    assert.equal(classifyCalls.length, 1, "the selection failure routed through the classifier");
    assert.equal(classifyTuneSetupAborted[0], true, "the tuneSetup poll was aborted before the page was classified");
  });

  test("aborts the tuneSetup poll before diagnosing a video-context resolution failure", async (t) => {

    /* Traced path: the findVideoContext catch inside the tuneSetup span calls abortGuard() before diagnoseBlockedTune. Same pre-diagnosis-abort signal as the
     * selection-failure path, on the other in-span failure site.
     */
    t.mock.method(LOG, "debug", () => { /* Silenced. */ });
    t.mock.method(LOG, "warn", () => { /* Silenced. */ });

    const sentinel = new Error("Waiting for selector `iframe` failed: Waiting failed: 30000ms exceeded");

    mockSelectResult = { success: true };

    const page = makeStubPage(async (): Promise<unknown> => {

      throw sentinel;
    });

    await assert.rejects(initializePlayback(page, makeProfile({ needsIframeHandling: true }), { requestedUrl: "https://www.stub-order-c.test/guide" }, deps));

    assert.equal(classifyCalls.length, 1, "the context-resolution failure routed through the classifier");
    assert.equal(classifyTuneSetupAborted[0], true, "the tuneSetup poll was aborted before the page was classified");
  });

  test("starts a postReload poll after an accepted embed gate and aborts it once the second wait settles", async (t) => {

    /* Traced path: the gate branch of the video-wait race. The first video wait pends until it is abandoned; invoking the recorded videoWait resolver makes the gate
     * win the race, which aborts that wait, reloads the page, and runs the postReload span (context resolution + a second wait) under its own poll. The second
     * wait rejects here, so the span settles and the guard's finally aborts the postReload poll without depending on the fullscreen/ensurePlayback path. The
     * not-aborted-at-call / aborted-after-settle pair ties the abort to the span boundary rather than a premature or missing abort.
     */
    t.mock.method(LOG, "debug", () => { /* Silenced. */ });
    t.mock.method(LOG, "warn", () => { /* Silenced. */ });
    t.mock.method(LOG, "info", () => { /* Silenced. */ });

    mockSelectResult = { success: true };

    let reloadCount = 0;
    let selectorWaits = 0;

    const page = {

      evaluate: async (): Promise<unknown> => undefined,
      isClosed: (): boolean => false,

      // The reload waits through the page wait, which listens to the page while it runs; the stub delivers no events, so the reload answers when it resolves.
      mainFrame: (): unknown => ({ url: (): string => "https://www.stub-pg.test/landed" }),
      off: (): void => { /* The stub delivers no page events. */ },
      on: (): void => { /* The stub delivers no page events. */ },
      reload: async (): Promise<unknown> => {

        reloadCount++;

        return undefined;
      },
      url: (): string => "https://www.stub-pg.test/landed",
      waitForSelector: async (_selector: string, options?: { signal?: AbortSignal }): Promise<unknown> => {

        selectorWaits++;

        // Every video wait hands Puppeteer its page wait's slice signal, so the waits are told apart by order. The first pends until the accepted gate abandons it,
        // which aborts that signal; the post-reload wait, the second, rejects at once, settling the postReload span so its poll is aborted.
        if(selectorWaits === 1) {

          const abandoned = Promise.withResolvers<never>();

          options?.signal?.addEventListener("abort", () => { abandoned.reject(new Error("first video wait abandoned")); }, { once: true });

          return abandoned.promise;
        }

        throw new Error("post-reload readiness rejected");
      }
    } as unknown as Page;

    const pending = initializePlayback(page, makeProfile(), {}, deps);

    // Let the tune advance through the tuneSetup span and launch the videoWait poll, then make the gate win the race.
    for(let i = 0; (i < 50) && !overlayCalls.some((call) => call.phase === "videoWait"); i++) {

      // eslint-disable-next-line no-await-in-loop
      await immediate();
    }

    const videoWaitCall = overlayCalls.find((call) => call.phase === "videoWait");

    assert.ok(videoWaitCall?.onEmbedGateAccepted, "the videoWait poll exposed an embed-gate resolver");

    videoWaitCall.onEmbedGateAccepted();

    await assert.rejects(pending);

    assert.equal(reloadCount, 1, "the accepted gate triggered exactly one reload");

    const third = overlayCalls[2];

    assert.ok(third, "a third overlay poll was launched after the reload");
    assert.equal(third.phase, "postReload", "the post-reload span runs under the postReload phase");
    assert.equal(third.abortedAtCall, false, "the postReload poll starts un-aborted");
    assert.equal(third.signal?.aborted, true, "the postReload poll is aborted once the second wait settles");
  });
});

describe("classifyBlockedTune - provider playback walls", () => {

  // The bound blockedPage.ts gives each declared-marker read, restated as its own suite restates it, so a wall read bounded at any other window changes what
  // the hung-read row reads.
  const WALL_READ_BOUND_MS = 4000;

  // The home-network reason every Comcast SPA provider declares, the text a refused Cox or Xfinity tune answers.
  const HOME_NETWORK_REASON = "plays this channel only on the account's home network (TVAPP-00101)";

  // The sentence a row provider's stream limit screen renders.
  const LIMIT_TEXT = "You can only stream video in one browser tab at a time";

  beforeEach(async () => {

    classifyCalls = [];
    classifyResult = async (): Promise<BlockedPageClassification> => ({ kind: "unknown" });
    mockDomainProviders = [];
    mockSelectResult = { success: true };
    overlayCalls = [];
    classifyTuneSetupAborted = [];

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("a shown home-network overlay on a Cox tune answers the wall's reason and warns once, marking nothing and classifying nothing", async (t) => {

    /* Traced path: the wall read ahead of the classification in classifyBlockedTune, on the Cox provider's own declaration. The classifier is stubbed to answer
     * a login form, so an answer read after the classification, or a needs-sign-in mark, fails here.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    mockDomainProviders = [coxProvider];
    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a login form is present at watchtv.cox.com/listings", kind: "authWall" });

    const { page, reads } = makeWallPage(async (selector) => selector === "tv-overlay-ooh");
    const answer = await classifyBlockedTune(page, "https://watchtv.cox.com/listings", false, deps);

    assert.equal(answer?.message, "Tune failed: Cox Contour TV " + HOME_NETWORK_REASON + ".", "the answer names the provider and the wall's reason");
    assert.ok(answer instanceof TuneFailureError, "the answer is typed");
    assert.deepEqual(answer.reason, { kind: "refused", phrase: HOME_NETWORK_REASON }, "as the wall's refusal, carrying its reason");
    assert.deepEqual(reads, [["tv-overlay-ooh"]], "the wall was read once, by its own selector");
    assert.equal(classifyCalls.length, 0, "the shown wall answered before the blocked-page classification ran");
    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "a playback wall never marks a sign-in");
    assert.equal(warn.mock.callCount(), 1, "the wall is reported once at WARN");
    assert.deepEqual(warn.mock.calls[0]?.arguments, [ "The tune failed because %s %s.", "Cox Contour TV", HOME_NETWORK_REASON ],
      "the WARN names the provider and the wall's reason");
  });

  test("the home-network answer on an Xfinity tune reads as neither a stream's own end nor a capture failure", async (t) => {

    /* Traced path: the answer the wall read returns, as stream setup reads it. Setup keeps a message carrying one of its benign patterns, "abort" and "session
     * closed", out of the error log, and answers a capture-infrastructure failure with a 503 back-off, so a home-network refusal carrying such a pattern would be
     * hidden or retried rather than reported as the tune's failure.
     */
    t.mock.method(LOG, "warn", () => { /* Silenced. */ });

    mockDomainProviders = [xfinityProvider];

    const { page } = makeWallPage(async (selector) => selector === "tv-overlay-ooh");
    const answer = await classifyBlockedTune(page, "https://www.xfinity.com/stream/listings", false, deps);

    assert.ok(answer, "the shown wall answers");
    assert.equal(answer.message, "Tune failed: Xfinity Stream " + HOME_NETWORK_REASON + ".", "the answer names the provider and the wall's reason");
    assert.equal([ "abort", "session closed" ].some((pattern) => answer.message.toLowerCase().includes(pattern)), false,
      "the answer carries no pattern stream setup reads as a stream's own end");
    assert.equal(isCaptureInfrastructureError(answer), false, "the answer carries no capture-infrastructure signature");
    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "a playback wall never marks a sign-in");
  });

  test("a hidden overlay falls through to the classification, whose answer stands as it would without the wall", async (t) => {

    /* Traced path: the wall read answering no wall shown. The page keeps the overlay hidden, as the SPA does until it refuses a channel, so the classification
     * runs once with the provider's own indicators and its answer is the tune's.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    mockDomainProviders = [coxProvider];

    const { page, reads } = makeWallPage(async () => false);
    const answer = await classifyBlockedTune(page, "https://watchtv.cox.com/listings", false, deps);

    assert.equal(answer, null, "the classification's unknown answer stands");
    assert.deepEqual(reads, [["tv-overlay-ooh"]], "the wall was read once, by its own selector");
    assert.equal(classifyCalls.length, 1, "the classification ran once");
    assert.equal(classifyCalls[0]?.indicators, coxProvider.signIn.wall, "the provider's sign-in indicators reached the classification");
    assert.equal(warn.mock.callCount(), 0, "a hidden wall reports nothing");
  });

  test("a provider with no walls reads no wall and goes to the classification", async () => {

    /* Traced path: the wall read over an empty list. A provider declaring no walls costs the failed tune no page read, and the classification's answer stands.
     */
    mockDomainProviders = [makeWallProvider()];
    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a provider login page selector matched at stub-wall-none.test/login",
      kind: "authWall" });

    const { page, reads } = makeWallPage(async () => true);
    const answer = await classifyBlockedTune(page, "https://www.stub-wall-none.test/guide", false, deps);

    assert.deepEqual(reads, [], "no wall was read");
    assert.equal(classifyCalls.length, 1, "the classification ran once");
    assert.ok(answer?.message.startsWith("Tune failed: Stub Provider needs you to log in"), "the classification's login answer stands");
    assert.equal(getSignInState({ id: "stub-sign-in", kind: "signIn" })?.status, "needsLogin", "the classification's mark stands");
  });

  test("a stream limit screen the provider declares answers ahead of its walls and the classification, marking and warning nothing", async (t) => {

    /* Traced path: the screen read at the head of classifyBlockedTune. The page shows the screen and a wall alike, and the classifier is stubbed to answer a
     * login form, so a screen read after the walls or the classification, a needs-sign-in mark or a warning fails here.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    mockDomainProviders = [{ ...makeWallProvider([{ reason: "refuses wall a", selector: ".wall-a" }]), streamLimit: { known: 1, screenText: LIMIT_TEXT } }];
    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a login form is present at stub-wall-limit.test/login", kind: "authWall" });

    const { page, reads } = makeLimitPage(true);
    const answer = await classifyBlockedTune(page, "https://www.stub-wall-limit.test/guide", false, deps);

    assert.ok(answer instanceof StreamLimitError, "the screen answers the tune's limit");
    assert.equal(answer.message, "Tune failed: Stub Provider is at its stream limit.", "naming the provider");
    assert.deepEqual(reads, [[ "readStreamLimitScreen", LIMIT_TEXT ]], "one read of the declared sentence, and no wall read");
    assert.equal(classifyCalls.length, 0, "the screen answered before the blocked-page classification ran");
    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "a limit never marks a sign-in");
    assert.equal(warn.mock.callCount(), 0, "and writes no warning of its own");
  });

  test("a stream limit screen that is not showing leaves the walls to answer", async (t) => {

    t.mock.method(LOG, "warn", () => { /* Silenced. */ });

    mockDomainProviders = [{ ...makeWallProvider([{ reason: "refuses wall a", selector: ".wall-a" }]), streamLimit: { known: 1, screenText: LIMIT_TEXT } }];

    const { page, reads } = makeLimitPage(false);
    const answer = await classifyBlockedTune(page, "https://www.stub-wall-limit.test/guide", false, deps);

    assert.equal(answer?.message, "Tune failed: Stub Provider refuses wall a.", "the wall answers");
    assert.deepEqual(reads, [ [ "readStreamLimitScreen", LIMIT_TEXT ], [ "isAnySelectorRendered", ".wall-a" ] ], "the screen is read first, then the wall");
  });

  test("walls are read in declared order, one selector each, and the first one shown answers", async (t) => {

    /* Traced path: the declared-order loop. The first wall is hidden and the later walls are shown, so the second answers and the third is never read.
     */
    t.mock.method(LOG, "warn", () => { /* Silenced. */ });

    mockDomainProviders = [makeWallProvider([ { reason: "refuses wall a", selector: ".wall-a" }, { reason: "refuses wall b", selector: ".wall-b" },
      { reason: "refuses wall c", selector: ".wall-c" } ])];

    const { page, reads } = makeWallPage(async (selector) => selector !== ".wall-a");
    const answer = await classifyBlockedTune(page, "https://www.stub-wall-order.test/guide", false, deps);

    assert.equal(answer?.message, "Tune failed: Stub Provider refuses wall b.", "the first shown wall answers");
    assert.ok(answer instanceof TuneFailureError, "the answer is typed");
    assert.deepEqual(answer.reason, { kind: "refused", phrase: "refuses wall b" }, "with that wall's reason");
    assert.deepEqual(reads, [ [".wall-a"], [".wall-b"] ], "the walls were read in declared order until one showed");
    assert.equal(classifyCalls.length, 0, "a shown wall leaves the classification unrun");
  });

  test("a wall read that fails ends the wall reads and goes on to the classification", async (t) => {

    /* Traced path: the reads' catch. The first wall's read rejects, as one on a page navigating mid-read does, so the shown wall after it is never read and the
     * classification answers the tune.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    mockDomainProviders = [makeWallProvider([ { reason: "refuses wall a", selector: ".wall-a" }, { reason: "refuses wall b", selector: ".wall-b" } ])];

    const { page, reads } = makeWallPage(async (selector) => {

      if(selector === ".wall-a") {

        throw new Error("Execution context was destroyed, most likely because of a navigation.");
      }

      return true;
    });

    const answer = await classifyBlockedTune(page, "https://www.stub-wall-failed.test/guide", false, deps);

    assert.equal(answer, null, "the classification's unknown answer stands");
    assert.deepEqual(reads, [[".wall-a"]], "the failed read ended the wall reads");
    assert.equal(classifyCalls.length, 1, "the classification ran once");
    assert.equal(warn.mock.callCount(), 0, "a failed read reports no wall");
  });

  test("a wall read that never settles ends at the declared-marker read's bound, on the tune's clock, and goes on to the classification", async (t) => {

    /* Traced path: the declared-marker read's bound. The first wall's read never settles, as on a hung renderer, so the read holds until its bound lapses on the
     * clock the tune hands the classification, and the lapse ends the wall reads, so the wall after it arms no bound of its own.
     */
    t.mock.method(LOG, "warn", () => { /* Silenced. */ });

    const clock = new TestClock();

    mockDomainProviders = [makeWallProvider([ { reason: "refuses wall a", selector: ".wall-a" }, { reason: "refuses wall b", selector: ".wall-b" } ])];

    const { page, reads } = makeWallPage(async (selector) => (selector === ".wall-a") ? Promise.withResolvers<boolean>().promise : true);
    const pending = classifyBlockedTune(page, "https://www.stub-wall-hung.test/guide", false, { ...deps, clock });

    await settle();

    assert.deepEqual(clock.requested, [WALL_READ_BOUND_MS], "the read armed the declared-marker read's bound on the tune's clock");

    clock.advance(WALL_READ_BOUND_MS - 1);
    await settle();

    assert.equal(classifyCalls.length, 0, "the read holds the classification until its bound lapses");

    clock.advance(1);

    assert.equal(await pending, null, "the classification's unknown answer stands");
    assert.deepEqual(reads, [[".wall-a"]], "the lapse ended the wall reads");
    assert.equal(classifyCalls.length, 1, "the classification ran once the read lapsed");
    assert.deepEqual(clock.requested, [WALL_READ_BOUND_MS], "no later wall armed a bound of its own");
  });
});

/* Builds a stub Page at a landed address that shows a TV provider link and nothing else the classification recognizes: the sign-in reading's page function
 * answers one shown control carrying the link's kind, the container collector answers none, the stream limit read answers no screen, the shown-marker check
 * answers nothing shown, and every other read, the embed-gate scanner's among them, answers that it found nothing. Each read is recorded by its function's name
 * and runs the row's hook with that name before it answers, so a row acts in the moment the classifier reads, and each network answer a row hands the page is
 * told, through the shared double's emit, to every response listener standing on it.
 */
function makeLinkPage(landedUrl: string,
  onRead: (name: string) => void = () => { /* The read answers with nothing more. */ }): { answer: (response: HTTPResponse) => void; page: Page; reads: string[] } {

  const reads: string[] = [];
  const { host, pathname } = new URL(landedUrl);

  // The answer each read takes, by its function's name.
  const answerOf = (name: string): unknown => {

    switch(name) {

      case "collectSignInContainers": {

        return [];
      }

      case "readSignInPage": {

        return { controls: [["providerOut"]], host, loaded: true, marked: false, markedOut: false, path: pathname };
      }

      case "isAnySelectorRendered": {

        return false;
      }

      case "readStreamLimitScreen": {

        return { present: false };
      }

      default: {

        return null;
      }
    }
  };

  const fake = makeFakePage({ onEvaluate: (call): void => {

    const { name } = call.args[0] as { name: string };

    reads.push(name);
    onRead(name);
    call.resolve(answerOf(name));
  }, url: landedUrl });

  return { answer: (response: HTTPResponse): void => { fake.emit("response", response); }, page: fake.page, reads };
}

describe("classifyBlockedTune - a channel website's TV provider link", () => {

  // USA Network's live page, a channel website whose site a builtin domain configuration carries and no sign-in record holds.
  const SITE_URL = "https://www.usanetwork.com/live";
  const SITE: SignInSubject = { domain: "usanetwork.com", kind: "site" };

  // The real classifier, the real registry's provider lookup and the real resolver, so the flag reaches the page read a tune's classification makes.
  const realDeps: VideoTuneDeps = { ...deps, classifyBlockedPage, getProviderForSignIn, resolveSignInSubject };

  beforeEach(async () => {

    classifyCalls = [];
    classifyResult = async (): Promise<BlockedPageClassification> => ({ kind: "unknown" });
    mockDomainProviders = [];

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("a channel website's tune asking for the link marks its site at its TV provider link, the mark carrying the link's kind", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The wall's warning is not under test here. */ });

    const { page, reads } = makeLinkPage(SITE_URL);
    const answer = await classifyBlockedTune(page, SITE_URL, true, realDeps);

    assert.equal(answer?.message, "Tune failed: USA Network needs you to log in (a TV provider link is showing at www.usanetwork.com/live). Log in from the " +
      "alert at the top of PrismCast's web page, or from this channel's login icon in the channel table.", "the error names the site and the link's evidence");
    assert.deepEqual(getSignInState(SITE), { providerLink: true, status: "needsLogin", timestamp: 0 }, "the site is marked at its link, carrying the kind");
    assert.deepEqual(getSubjectsNeedingLogin(), [SITE], "and nothing else is marked");
    assert.ok(reads.includes("readSignInPage"), "the link was read");
  });

  test("the same page classifies unknown and marks nothing for a provider's tune, a channel website on a provider's domain and a tune with no flag", async () => {

    /* Each tune here is one launchTuneAttempt hands no flag: a provider's source, a channel website on a provider's domain, whose subject is that provider's
     * record, and a channel website's tune that asks for no link. Each reads the page as it would with no link arm.
     */
    for(const url of [ "https://www.hulu.com/live", "https://sling.com/live", SITE_URL ]) {

      const { page, reads } = makeLinkPage(url);

      // eslint-disable-next-line no-await-in-loop
      assert.equal(await classifyBlockedTune(page, url, false, realDeps), null, url + " answers no error");
      assert.ok(!reads.includes("readSignInPage"), url + " reads no link");
    }

    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "and nothing is marked");
  });

  test("the link wall's mark of a site carries the link's kind, and a login form's and a declared ask page's marks of the same site carry none", async (t) => {

    // The stubbed classification answers each kind of wall on the same site in turn, and each mark writes the site's entry whole.
    t.mock.method(LOG, "warn", () => { /* The walls' warnings are not under test here. */ });

    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a TV provider link is showing at www.usanetwork.com/live", kind: "authWall",
      providerLink: true });
    await classifyBlockedTune(makeStubPage(), SITE_URL, true, deps);

    assert.deepEqual(getSignInState(SITE), { providerLink: true, status: "needsLogin", timestamp: 0 }, "the link wall's mark carries the kind");

    classifyResult = async (): Promise<BlockedPageClassification> => ({ evidence: "a login form is present at www.usanetwork.com/signin", kind: "authWall" });
    await classifyBlockedTune(makeStubPage(), SITE_URL, true, deps);

    assert.deepEqual(getSignInState(SITE), { status: "needsLogin", timestamp: 0 }, "a login form's mark carries none, taking the kind off");

    classifyResult = async (): Promise<BlockedPageClassification> => ({ ask: "zipCode", evidence: "the landed URL matches a provider page that needs a person at " +
      "www.usanetwork.com/zip", kind: "authWall" });
    await classifyBlockedTune(makeStubPage(), SITE_URL, true, deps);

    assert.deepEqual(getSignInState(SITE), { ask: "zipCode", status: "needsLogin", timestamp: 0 }, "and a declared ask page's mark carries its ask alone");
  });

  /* The tune's own network reading, as the establishment runs it on its page from before its navigation: each row starts the tune's watch on the link page and
   * hands it the site's answer, in the shape its platform's recorded answers take with every value invented, before the failed tune classifies the page.
   */
  const READING_START_MS = 1800000000000;
  const regularProfile = (): HTTPResponse => makePageResponse({ body: JSON.stringify({ profiles: { CaseProvider: { notAfter: READING_START_MS + 86400000,
    notBefore: READING_START_MS, type: "regular" } } }), url: "https://sp.auth.adobe.com/api/v2/casemedia/profiles" });
  const emptyProfiles = (): HTTPResponse => makePageResponse({ body: JSON.stringify({ profiles: {} }), url: "https://sp.auth.adobe.com/api/v2/casemedia/profiles" });
  const foodUser = (anonymous: boolean): HTTPResponse => makePageResponse({ body: JSON.stringify({ data: { attributes: anonymous ? { anonymous, packages: ["Free"] } :
    { anonymous, authProviders: ["gauth"] }, type: "user" } }), url: "https://default.tve-amer.prd.api.bolt.foodnetwork.com/users/me" });

  /**
   * Starts the tune's watch on a link page and hands it one answer of the site, letting the body read settle.
   * @param landedUrl - The page's address.
   * @param response - The site's answer.
   * @returns The link page, its watch running.
   */
  async function answeredLinkPage(landedUrl: string, response: HTTPResponse): Promise<ReturnType<typeof makeLinkPage>> {

    const linkPage = makeLinkPage(landedUrl);

    watchTuneLink(linkPage.page, new TestClock(READING_START_MS));
    linkPage.answer(response);
    await flushMicrotasks();

    return linkPage;
  }

  test("a tune whose own reading of the site's answers confirmed its link reads no link wall, and one whose reading found it unlinked still marks it", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The wall's warning is not under test here. */ });

    const linked = await answeredLinkPage(SITE_URL, regularProfile());

    assert.equal(await classifyBlockedTune(linked.page, SITE_URL, true, realDeps), null, "a confirmed reading leaves the failure as it stands");
    assert.ok(!linked.reads.includes("readSignInPage"), "with no link read");
    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "and nothing marked");

    const unlinked = await answeredLinkPage(SITE_URL, emptyProfiles());

    assert.ok((await classifyBlockedTune(unlinked.page, SITE_URL, true, realDeps))?.message.startsWith("Tune failed: USA Network needs you to log in"),
      "a logged-out reading leaves the link wall to answer");
    assert.deepEqual(getSignInState(SITE), { providerLink: true, status: "needsLogin", timestamp: 0 }, "and the site is marked at its link");
  });

  test("a Food Network page at its Watch Live control is held back from the link wall by a signed-in user answer, and marked at it by an anonymous one",
    async (t) => {

      // Food Network's page reads its link control while linked, and its user answer is what tells a linked page apart.
      const url = "https://play.foodnetwork.com/channel/watch/case-channel/case-program";
      const site: SignInSubject = { domain: "foodnetwork.com", kind: "site" };

      t.mock.method(LOG, "warn", () => { /* The wall's warning is not under test here. */ });

      const linked = await answeredLinkPage(url, foodUser(false));

      assert.equal(await classifyBlockedTune(linked.page, url, true, realDeps), null, "the signed-in answer holds the link wall back");
      assert.equal(getSignInState(site), null, "marking nothing");

      const unlinked = await answeredLinkPage(url, foodUser(true));

      assert.ok((await classifyBlockedTune(unlinked.page, url, true, realDeps))?.message.startsWith("Tune failed: Food Network needs you to log in"),
        "the anonymous answer leaves the link wall to answer");
      assert.deepEqual(getSignInState(site), { providerLink: true, status: "needsLogin", timestamp: 0 }, "and the site is marked at its link");
    });

  test("a confirming authorize answer whose body finishes while the classifier reads the page's containers answers null and marks nothing on a known " +
    "domain, and answers null with no needs-login error on a domain PrismCast does not know", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Counted through the mock. */ });

    // USA Network's site, which a builtin domain configuration names, and an invented site no configuration names.
    for(const url of [ SITE_URL, "https://www.stub-unknown-site.test/live" ]) {

      // The confirming body is held until the classifier reads the page's containers, so the tune's reading holds nothing as the classification starts and
      // the page read goes on to find the link wall.
      const body = Promise.withResolvers<string>();
      const authorize = makePageResponse({ method: "POST", url: "https://api.auth.adobe.com/api/v2/casemedia/decisions/authorize/CaseProvider" });

      Object.assign(authorize, { text: async (): Promise<string> => body.promise });

      const linkPage = makeLinkPage(url, (name): void => {

        if(name === "collectSignInContainers") {

          body.resolve(JSON.stringify({ decisions: [{ authorized: true, mvpd: "CaseProvider" }] }));
        }
      });

      watchTuneLink(linkPage.page, new TestClock(READING_START_MS));
      linkPage.answer(authorize);

      // eslint-disable-next-line no-await-in-loop -- Each site's watch hears its answer before its classification starts.
      await flushMicrotasks();

      assert.equal(readTuneLink(linkPage.page), null, "precondition: the body is still being read as " + url + " classifies");

      // eslint-disable-next-line no-await-in-loop -- Each site's classification runs on its own page.
      const answer = await classifyBlockedTune(linkPage.page, url, true, realDeps);

      assert.equal(readTuneLink(linkPage.page)?.verdict, "confirmed", "precondition: the body finished during " + url + "'s classification");
      assert.ok(linkPage.reads.includes("readSignInPage"), "the page read found " + url + "'s link wall");
      assert.equal(answer, null, url + " answers no error, its original failure standing");
    }

    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "nothing is marked");
    assert.equal(warn.mock.callCount(), 0, "and nothing is warned");
  });

  test("a link page tuned at a sign-in record's address with the flag set reads no link and marks nothing", async (t) => {

    t.mock.method(LOG, "warn", () => { /* A wall's warning is not under test here. */ });

    const url = "https://www.hulu.com/live";
    const { page, reads } = makeLinkPage(url);

    assert.equal(await classifyBlockedTune(page, url, true, realDeps), null, "the tune answers no error");
    assert.ok(!reads.includes("readSignInPage"), "and reads no link");
    assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "and nothing is marked");
  });

  /* The TV provider plan's refusal of the tuned channel, read from the tune's own watch as the establishment runs it. Each row hands the page the site's
   * authorize answer refusing the channel under the TV provider's denial, in the shape the recorded refusal takes with every value invented, a second after the
   * readings' start, and classifies the failed tune with the bound a tune whose channel selection ended half a second earlier hands it. The classification the
   * shared deps stub answers unknown, so a row whose refusal does not answer reads the failure as it stands, which is the answer the page gives with no refusal.
   */
  describe("the TV provider plan's refusal of a channel", () => {

    // The phrase and the sentence the owner's ruling sets for a channel the TV provider's plan refuses.
    const PLAN_PHRASE = "is linked, but your TV provider's plan doesn't include this channel";
    const PLAN_SENTENCE = "Tune failed: USA Network is linked, but your TV provider's plan doesn't include this channel.";

    // How long after the readings' start the refusal arrives, and how long before it the bound the rows hand the classification stands.
    const REFUSAL_DELAY_MS = 1000;
    const SELECTION_LEAD_MS = 500;

    // The authorize address the site's answers arrive at.
    const AUTHORIZE_URL = "https://api.auth.adobe.com/api/v2/casemedia/decisions/authorize/CaseProvider";

    const refusal = (): HTTPResponse => makePageResponse({ body: JSON.stringify({ decisions: [{ authorized: false, error: { action: "none",
      code: "authorization_denied_by_mvpd", details: "case details", message: "case message", status: 403 }, mvpd: "CaseProvider", resource: "case" }] }),
    method: "POST", url: AUTHORIZE_URL });
    const authorized = (): HTTPResponse => makePageResponse({ body: JSON.stringify({ decisions: [{ authorized: true, mvpd: "CaseProvider", resource: "case" }] }),
      method: "POST", url: AUTHORIZE_URL });

    /**
     * Starts the tune's watch on a link page at the readings' start and hands it the refusal a second later, letting the body read settle.
     * @returns The link page, the watch's clock, the clock's monotonic reading as the refusal arrived, which the watch orders its answers by, and the bound the
     *   rows hand the classification, half a second before it on the same reading, where a tune's selection that reached the channel sets it.
     */
    async function refusedPage(): Promise<ReturnType<typeof makeLinkPage> & { clock: TestClock; refusedAt: number; selectedAt: number }> {

      const linkPage = makeLinkPage(SITE_URL);
      const clock = new TestClock(READING_START_MS);

      watchTuneLink(linkPage.page, clock);
      clock.advance(REFUSAL_DELAY_MS);

      const refusedAt = clock.monotonic();

      linkPage.answer(refusal());
      await flushMicrotasks();

      return { ...linkPage, clock, refusedAt, selectedAt: refusedAt - SELECTION_LEAD_MS };
    }

    /**
     * Reads the refusal warnings a row's log mock recorded.
     * @param warn - The warn mock.
     * @returns Each refusal warning's arguments.
     */
    function refusalLines(warn: { mock: { calls: { arguments: unknown[] }[] } }): unknown[][] {

      return warn.mock.calls.filter((call) => call.arguments[0] === "The tune failed because %s %s.").map((call) => call.arguments);
    }

    test("a refused authorize answer after the tune's bound answers the owner's sentence and warns once, ahead of the classification and marking nothing",
      async (t) => {

        const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
        const { page, selectedAt } = await refusedPage();
        const answer = await classifyBlockedTune(page, SITE_URL, true, deps, selectedAt);

        assert.ok(answer instanceof TuneFailureError, "the refusal is typed");
        assert.equal(answer.message, PLAN_SENTENCE, "naming the site and the plan's refusal");
        assert.deepEqual(answer.reason, { kind: "refused", phrase: PLAN_PHRASE }, "as a refusal carrying its phrase");
        assert.deepEqual(refusalLines(warn), [[ "The tune failed because %s %s.", "USA Network", PLAN_PHRASE ]], "the refusal is reported once at WARN");
        assert.equal(warn.mock.callCount(), 1, "and nothing else is warned");
        assert.equal(classifyCalls.length, 0, "the refusal answered before the blocked-page classification ran");
        assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "nothing is marked");
        assert.equal(getLinkEntry(SITE), null, "and no link entry is written");
      });

    test("the same page showing its TV provider link control answers the same and reads no link", async (t) => {

      t.mock.method(LOG, "warn", () => { /* The refusal's warning is read by the row above. */ });

      const { page, reads, selectedAt } = await refusedPage();
      const answer = await classifyBlockedTune(page, SITE_URL, true, realDeps, selectedAt);

      assert.equal(answer?.message, PLAN_SENTENCE, "the plan's refusal answers");
      assert.ok(!reads.includes("readSignInPage"), "with no link read");
      assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "and nothing marked");
    });

    test("an authorized answer after the refusal answers as the page does with no refusal", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const { answer, clock, page, selectedAt } = await refusedPage();

      assert.equal((await classifyBlockedTune(page, SITE_URL, true, deps, selectedAt))?.message, PLAN_SENTENCE, "precondition: the refusal answers");

      clock.advance(1000);
      answer(authorized());
      await flushMicrotasks();

      assert.equal(await classifyBlockedTune(page, SITE_URL, true, deps, selectedAt), null, "the later authorized answer leaves the failure as it stands");
      assert.equal(classifyCalls.length, 1, "through the classification");
      assert.equal(refusalLines(warn).length, 1, "with no second refusal warned");
    });

    test("a refusal that arrived before the tune's bound, or a classification handed no bound, answers as the page does with no refusal", async (t) => {

      t.mock.method(LOG, "warn", () => { /* The refusal's warning is read by the first row. */ });

      const { page, refusedAt } = await refusedPage();

      assert.equal((await classifyBlockedTune(page, SITE_URL, true, deps, refusedAt - 1))?.message, PLAN_SENTENCE,
        "precondition: a refusal after the bound answers");
      assert.equal(await classifyBlockedTune(page, SITE_URL, true, deps, refusedAt), null, "a refusal at the bound itself is not after it");
      assert.equal(await classifyBlockedTune(page, SITE_URL, true, deps, null), null, "and a classification that reads no refusal reads none");
    });

    test("a page that has closed answers as the page does with no refusal", async (t) => {

      t.mock.method(LOG, "warn", () => { /* The refusal's warning is read by the first row. */ });

      const { page, selectedAt } = await refusedPage();

      assert.equal((await classifyBlockedTune(page, SITE_URL, true, deps, selectedAt))?.message, PLAN_SENTENCE, "precondition: the open page answers");

      await page.close();

      assert.equal(await classifyBlockedTune(page, SITE_URL, true, deps, selectedAt), null, "the closed page leaves the failure as it stands");
    });

    test("a tune that reads no link, and one at a provider's address, answer as the page does with no refusal", async (t) => {

      t.mock.method(LOG, "warn", () => { /* The refusal's warning is read by the first row. */ });

      const { page, selectedAt } = await refusedPage();

      assert.equal((await classifyBlockedTune(page, SITE_URL, true, deps, selectedAt))?.message, PLAN_SENTENCE, "precondition: the site's tune answers");
      assert.equal(await classifyBlockedTune(page, SITE_URL, false, deps, selectedAt), null, "a tune that reads no link reads no refusal");
      assert.equal(await classifyBlockedTune(page, "https://www.hulu.com/live", true, deps, selectedAt), null, "and neither does a provider's tune");
    });

    test("through the tune, a selection failure with the default channel's refusal standing answers the selection's own error, a refusal from before a " +
      "selection that reached the channel answers nothing, and the tuned channel's refusal after it answers the plan", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const contextFailure = new Error("Waiting for selector `iframe` failed: Waiting failed: 30000ms exceeded");

      t.mock.method(LOG, "debug", () => { /* Silenced. */ });

      /* One tune of USA Network's live page through its guide. The page's first load authorizes its default channel and the TV provider refuses it, the
       * selection takes a second and answers as the row says, and a tune whose selection reached the channel fails at the player's iframe, the tuned channel's
       * refusal arriving a second after the selection first when the row says so.
       */
      const tuneOnce = async ({ selected, tunedRefusal }: { selected: boolean; tunedRefusal: boolean }): Promise<unknown> => {

        const clock = new TestClock(READING_START_MS);
        const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(undefined); }, onWaitForSelector: (call): void => {

          if(tunedRefusal) {

            clock.advance(1000);
            fake.emit("response", refusal());
          }

          void flushMicrotasks().then(() => { call.reject(contextFailure); });
        }, url: SITE_URL });

        const watch = watchTuneLink(fake.page, clock);

        fake.emit("response", refusal());
        await flushMicrotasks();

        const selectChannel = async (): Promise<ChannelSelectorResult> => {

          clock.advance(1000);

          return selected ? { success: true } : { reason: "Station code USA not found.", success: false };
        };

        // The watch stops once the tune has answered, as the establishment stops it, so it reads every answer the tune brings.
        const outcome = await initializePlayback(fake.page, makeProfile({ channelSelector: "usa", needsIframeHandling: true }), { providerLinkWall: true,
          requestedUrl: SITE_URL }, { ...deps, clock, selectChannel }).then(() => null, (error: unknown) => error);

        watch.stop();

        return outcome;
      };

      const selectionFailed = await tuneOnce({ selected: false, tunedRefusal: false });

      assert.ok(selectionFailed instanceof TuneFailureError, "the selection's failure is typed");
      assert.deepEqual(selectionFailed.reason, { kind: "notFound" }, "as a selection that did not reach the channel");
      assert.equal(selectionFailed.message, "Channel selection failed: Station code USA not found.", "the selection's own error stands");
      assert.deepEqual(refusalLines(warn), [], "with no refusal warned");

      assert.equal(await tuneOnce({ selected: true, tunedRefusal: false }), contextFailure, "the default channel's refusal before the selection answers nothing");
      assert.deepEqual(refusalLines(warn), [], "and warns no refusal");

      const refused = await tuneOnce({ selected: true, tunedRefusal: true });

      assert.ok(refused instanceof TuneFailureError, "the tuned channel's refusal is typed");
      assert.equal(refused.message, PLAN_SENTENCE, "and answers the plan's refusal");
      assert.deepEqual(refusalLines(warn), [[ "The tune failed because %s %s.", "USA Network", PLAN_PHRASE ]], "warning it once");
      assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "and nothing is marked through the tune");
    });

    /* The tune's refusal bound and the watch's order are the tune clock's monotonic readings, so a step of the time of day between the selection that reached
     * the channel and the tuned channel's refusal moves neither past the other. The clock is zero-seeded, so its time of day stands decades behind its
     * monotonic reading, and a refusal ordered by the time of day would read as arriving before the bound.
     */
    test("through the tune, the tuned channel's refusal after a selection that reached it answers the plan when the time of day steps back an hour between them",
      async (t) => {

        const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
        const contextFailure = new Error("Waiting for selector `iframe` failed: Waiting failed: 30000ms exceeded");
        const clock = new TestClock();
        const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(undefined); }, onWaitForSelector: (call): void => {

          clock.stepWall(-3600000);
          clock.advance(1000);
          fake.emit("response", refusal());

          void flushMicrotasks().then(() => { call.reject(contextFailure); });
        }, url: SITE_URL });

        t.mock.method(LOG, "debug", () => { /* Silenced. */ });

        const watch = watchTuneLink(fake.page, clock);
        const selectChannel = async (): Promise<ChannelSelectorResult> => {

          clock.advance(1000);

          return { success: true };
        };

        // The watch stops once the tune has answered, as the establishment stops it, so it reads every answer the tune brings.
        const outcome = await initializePlayback(fake.page, makeProfile({ channelSelector: "usa", needsIframeHandling: true }), { providerLinkWall: true,
          requestedUrl: SITE_URL }, { ...deps, clock, selectChannel }).then(() => null, (error: unknown) => error);

        watch.stop();

        assert.ok(outcome instanceof TuneFailureError, "the tuned channel's refusal is typed");
        assert.equal(outcome.message, PLAN_SENTENCE, "and answers the plan's refusal");
        assert.deepEqual(refusalLines(warn), [[ "The tune failed because %s %s.", "USA Network", PLAN_PHRASE ]], "warning it once");
      });

    /* The plan's refusal read where a tune's video wait lapses, the failure a tune meets when its player appears and never buffers: the lapse classifies the
     * page from the bound the tune's selection set, so the tuned channel's refusal after a selection that reached it answers the plan, the default channel's
     * refusal before that selection answers nothing, and a tune that ran no selection reads every answer its watch has heard since before its navigation.
     */
    test("through the tune, a video wait that lapses answers the plan for the tuned channel's refusal after a selection that reached it, its own failure for " +
      "the default channel's refusal before that selection, and the plan for a refusal before a tune that runs no selection", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

      t.mock.method(LOG, "debug", () => { /* Silenced. */ });

      // The video timeout each tune's profile names, which the readiness wait holds as its deadline on the tune's clock.
      const VIDEO_TIMEOUT_MS = 10000;

      /* One tune of USA Network's live page, its player on the page itself. The page's first load brings a refusal before the tune begins: the default
       * channel's for a profile that names a channel, whose selection then takes a second, and the page's own channel's for a profile that names none, which
       * selects nothing. The video appears at once and never buffers, so the readiness wait lapses at its deadline, the tuned channel's refusal arriving a second
       * into that wait first when the row says so.
       */
      const tuneOnce = async ({ selects, tunedRefusal }: { selects: boolean; tunedRefusal: boolean }): Promise<unknown> => {

        const clock = new TestClock(READING_START_MS);
        const fake = makeFakePage({ clock, onEvaluate: (call): void => { call.resolve(undefined); }, onWaitForFunction: (): void => {

          if(tunedRefusal) {

            clock.advance(1000);
            fake.emit("response", refusal());
          }

          void flushMicrotasks().then(() => { clock.advance(VIDEO_TIMEOUT_MS); });
        }, onWaitForSelector: (call): void => { call.resolve({}); }, url: SITE_URL });

        const watch = watchTuneLink(fake.page, clock);

        fake.emit("response", refusal());
        await flushMicrotasks();

        const selectChannel = async (): Promise<ChannelSelectorResult> => {

          if(selects) {

            clock.advance(1000);
          }

          return { success: true };
        };

        // The watch stops once the tune has answered, as the establishment stops it, so it reads every answer the tune brings.
        const outcome = await initializePlayback(fake.page, makeProfile({ channelSelector: selects ? "usa" : null, videoTimeout: VIDEO_TIMEOUT_MS }),
          { providerLinkWall: true, requestedUrl: SITE_URL }, { ...deps, clock, selectChannel }).then(() => null, (error: unknown) => error);

        watch.stop();

        return outcome;
      };

      const refused = await tuneOnce({ selects: true, tunedRefusal: true });

      assert.ok(refused instanceof TuneFailureError, "the tuned channel's refusal is typed");
      assert.equal(refused.message, PLAN_SENTENCE, "and answers the plan's refusal");
      assert.deepEqual(refusalLines(warn), [[ "The tune failed because %s %s.", "USA Network", PLAN_PHRASE ]], "warning it once");

      assert.ok((await tuneOnce({ selects: true, tunedRefusal: false })) instanceof PageWaitError, "the default channel's refusal before the selection leaves the " +
        "lapse's own failure standing");
      assert.equal(refusalLines(warn).length, 1, "and warns no refusal");

      const unselected = await tuneOnce({ selects: false, tunedRefusal: false });

      assert.ok(unselected instanceof TuneFailureError, "a refusal before a tune that runs no selection is typed");
      assert.equal(unselected.message, PLAN_SENTENCE, "and answers the plan's refusal");
      assert.deepEqual(heldSignInStates(), { signIns: {}, sites: {} }, "and nothing is marked through the tunes");
    });
  });
});
