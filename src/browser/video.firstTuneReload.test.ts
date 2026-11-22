/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.firstTuneReload.test.ts: Unit tests for a first tune's one reload inside initializePlayback's video wait. A stream's first tune that ran no channel
 * selection reloads its page once when the player's own first load failed: when the first manifest it observed was refused and the video is still not playable
 * MANIFEST_REFUSAL_GRACE_MS later, or when its readiness wait lapses on a page that classifies as unknown. The rows assert each trigger, the exclusions (no
 * first-tune option, a channel-selection profile, a terminated stream or a bound a reload cannot fit, each on a lapse and on a refusal, a sign-in wall, a
 * consent overlay), the one-reload limit across triggers, and the timing: the grace is cancelled when the video plays first, and the post-reload wait takes a
 * fresh full deadline.
 *
 * The rows drive initializePlayback through its VideoTuneDeps injection point on the doubles video.diagnosis.test.ts uses - a recording overlay poll, a scripted
 * classifier, a page stub - with a TestClock in the deps, so the grace, the fit's elapsed time and the playback step's fullscreen settle all run on one virtual
 * timeline the row advances. Each video readiness wait the page is asked for is answered by the next entry of the row's script: a wait that pends until its
 * signal aborts it, one that lapses, holding while it advances the clock by the video timeout so the shared page wait the readiness wait runs on gives up
 * there, or one that resolves.
 *
 * The video wait's other second pass is held here too: the requested site's profile selection screen, showing during the wait, is passed in place of a reload.
 * Those rows run on Paramount+'s declared screen, with the page double playing the site: the page sits on the screen when the wait begins, the first profile's
 * tile reads while the page is there, a pointer click on it lands the page where the row says, and a document load moves the page or pends forever.
 *
 * The check that closes the video wait is held here as well: a channel's tune must read its ready video on the page its provider's channels play on. Those rows hand the
 * deps a provider of the row's own and sit the page double on the address the row names. So is a tune whose playable video is optional, whose lapse on a page
 * the classification does not recognize keeps the channel its selection reached while the classification and the player-path check still apply.
 *
 * So is the stream limit screen a provider declares: shown during the video wait, standing when an optional tune's wait lapses, or met by the lapse's reload, it
 * ends the tune on the limit's own error with no diagnosis and no further wait, and a provider that declares none costs the wait no read of one. Those rows hand
 * the deps a provider declaring the row's screen, or the reload's navigator the provider's limit.
 */
import type { BlockedPageClassification, ClassifyBlockedPageOptions } from "./blockedPage.ts";
import type { ChannelSelectorResult, ChannelStrategyEntry, ProviderModule, ResolvedSiteProfile, SignInSubject, TuneResult } from "../types/index.ts";
import type { FirstTuneReload, VideoTuneDeps } from "./video.ts";
import { LOG, formatProseDuration, registerAbortController, runWithStreamContext, unregisterAbortController } from "../utils/index.ts";
import { MANIFEST_REFUSAL_GRACE_MS, POST_RELOAD_ALLOWANCE_MS, firstTuneReloadFits, initializePlayback } from "./video.ts";
import { TestClock, drainClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { CONFIG } from "../config/index.ts";
import type { OverlayPhase } from "./consent.ts";
import type { Page } from "puppeteer-core";
import { PageWaitError } from "./pageWait.ts";
import { ProfilePickerError } from "./profilePicker.ts";
import { StreamLimitError } from "./streamLimit.ts";
import type { TestContext } from "node:test";
import { TuneFailureError } from "./tuneFailure.ts";
import assert from "node:assert/strict";
import { huluProvider } from "../providers/hulu/tuning.ts";
import { invalidateDirectUrl } from "./channelSelection.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeSignIn } from "../providers/index.helpers.ts";
import { resolveSignInSubject } from "../config/services.ts";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";

// The timeout every row's profile names, and the bound every first-tune option carries unless a row states its own.
const VIDEO_TIMEOUT = 10000;
const BOUND_MS = 45000;

// The format strings of the reload warnings, of the readiness warning a lapse that is not reloaded writes, and of the debug line a skipped reload writes.
const REFUSAL_WARNING = "The service refused this tune's first stream manifest with HTTP %s, and the video is still not playing %s later, so the page is " +
  "reloaded once.";
const LAPSE_WARNING = "The video did not become playable within %s on this tune's first load (%s), so the page is reloaded once.";
const READINESS_WARNING = "The video did not become playable within %s: %s.";
const SKIPPED_LINE = "The first tune's reload is skipped because %s, with %sms left of the establishment bound and %sms needed for a reload.";

// The phrase a lapse of the element wait names, the wait every row's script answers.
const ELEMENT_PHRASE = "no video player appeared on the page";

/**
 * Answers the arguments of every recorded warning that reports a video readiness lapse, the merged reload line and the readiness warning, in the order they
 * were written, so a row compares the whole list and a missing, doubled or reordered line fails it.
 * @param calls - The calls the row's LOG.warn mock recorded.
 * @returns Each such warning's arguments.
 */
function readinessLines(calls: readonly { readonly arguments: readonly unknown[] }[]): unknown[][] {

  return calls.filter((call) => [ LAPSE_WARNING, READINESS_WARNING ].includes(String(call.arguments[0]))).map((call) => [...call.arguments]);
}

// The address every row's page sits on unless the row plays a profile selection screen.
const STUB_URL = "https://www.stub-first-tune.test/watch";

// The format string of the warning a tune off its player page writes, the failure it answers, the label every stand-in provider here carries and derives its
// sign-in record from, and a provider that declares its player page.
const PLAYER_LINE = "The tune failed because %s did not open its player page.";
const PLAYER_FAILURE = "Tune failed: Stub TV did not open its player page.";
const STUB_TV = { label: "Stub TV" };
const PATTERNED = { ...STUB_TV, playerPathPattern: /\/watch$/, signIn: makeSignIn(STUB_TV) } as ProviderModule;

// A selector tune, which a provider's channel always is.
const SELECTOR: Partial<ResolvedSiteProfile> = { channelSelection: { strategy: "spectrumGrid" }, channelSelector: "ESPN" };

// The Paramount+ addresses the profile selection screen rows run on: the live guide the tune loaded, the screen the site routes to, a locked profile's PIN
// prompt and the home page a pick lands on.
const PARAMOUNT_URL = "https://www.paramountplus.com/live-tv/";
const PARAMOUNT_PICKER_URL = "https://www.paramountplus.com/user-profile/whos-watching/";
const PARAMOUNT_PIN_URL = "https://www.paramountplus.com/user-profile/enter-pin/1/";
const PARAMOUNT_HOME_URL = "https://www.paramountplus.com/home/";

// The name the first profile's tile reads as.
const PROFILE_NAME = "Alex";

// The format string of the INFO line a pass's choice writes, and the warning a screen that cleared onto a locked profile's route writes and raises.
const PICKER_CHOSE_LINE = "Automatically chose the first profile on %s's profile selection screen.";
const PARAMOUNT_STAYED_OPEN = "Paramount+'s profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked " +
  "profile the first one in your Paramount+ account, or click any Paramount+ channel's login icon in the channel table and choose another profile.";

// The teardown for the health store establishment each describe below holds, assigned by that describe's setup.
let disposeHealthStore: () => Promise<void>;

// The mutable state the doubles read and record, reset per row: the classification the classifier answers, the order of the page events and classifications,
// and the phase of every overlay poll the tune launched.
let classifyResult: BlockedPageClassification = { kind: "unknown" };
let events: string[] = [];
let phases: OverlayPhase[] = [];

/**
 * Builds the injected tune collaborators over a row's clock. Channel selection succeeds, an address resolves to the sign-in subject the real resolver reads, the
 * provider lookups find none, the classifier records its call into the event log and answers the row's classification, and the overlay poll records its phase.
 * @param clock - The row's virtual clock.
 * @returns The deps.
 */
function makeDeps(clock: TestClock): VideoTuneDeps {

  return {

    classifyBlockedPage: async (_page: Page, _options: ClassifyBlockedPageOptions): Promise<BlockedPageClassification> => {

      events.push("classify");

      return classifyResult;
    },
    clock,
    getDomainConfig: (): undefined => undefined,
    getProviderForDomain: (): undefined => undefined,
    getProviderForSignIn: (): undefined => undefined,
    resolveSignInSubject,
    selectChannel: async (): Promise<ChannelSelectorResult> => ({ success: true }),
    startOverlayHandling: async (_page, _profile, options): Promise<void> => {

      phases.push(options.phase);
    }
  };
}

/**
 * Builds the lookups a row's provider answers: the provider by domain the limit watch and the player path read, and the sign-in subject and the provider by
 * sign-in record the blocked-page classification reads, so every lookup of the tune answers the one provider whatever the address.
 * @param provider - The provider every lookup answers.
 * @returns The lookups.
 */
function providerLookups(provider: ProviderModule): Pick<VideoTuneDeps, "getProviderForDomain" | "getProviderForSignIn" | "resolveSignInSubject"> {

  return { getProviderForDomain: (): ProviderModule => provider, getProviderForSignIn: (): ProviderModule => provider,
    resolveSignInSubject: (): SignInSubject => ({ id: provider.signIn.id, kind: "signIn" }) };
}

// The options a video readiness wait is issued with.
interface WaitOptions {

  readonly signal?: AbortSignal;
  readonly timeout?: number;
}

// One scripted answer to a video readiness wait.
type WaitAnswer = (options: WaitOptions) => Promise<unknown>;

/**
 * A wait that pends until its signal aborts it, the shape of a first wait a reload supersedes.
 * @param options - The wait's options.
 * @returns A promise that rejects once the signal aborts.
 */
async function pendUntilAborted(options: WaitOptions): Promise<unknown> {

  const abandoned = Promise.withResolvers<never>();

  options.signal?.addEventListener("abort", () => { abandoned.reject(new Error("the superseded wait was abandoned")); }, { once: true });

  return abandoned.promise;
}

/**
 * A wait that lapses: it holds while the clock is advanced by the video timeout, so the shared page wait the readiness wait runs on gives up at its window.
 * @param clock - The row's virtual clock.
 * @returns The scripted answer.
 */
function lapseAfterTimeout(clock: TestClock): WaitAnswer {

  return async (): Promise<unknown> => {

    clock.advance(VIDEO_TIMEOUT);

    return Promise.withResolvers<never>().promise;
  };
}

// The rejection a readiness wait's lapse leaves with: the shared page wait's give-up, one video timeout into the wait.
const LAPSE = { constructor: PageWaitError, elapsedMs: VIDEO_TIMEOUT };

// A wait that resolves at once.
const resolveNow: WaitAnswer = async (): Promise<unknown> => ({});

// The site a row's page plays.
interface TuneSite {

  // The page's address, which a document load that settles and a pointer click on the first profile move.
  address: string;

  // Where a pointer click on the first profile lands the page.
  readonly landing: string;

  // Whether the page shows a stream limit screen, and how many times the page was read for one. A site that names neither shows none.
  limitReads?: number;
  limitShown?: boolean;

  // Whether a document load settles. One that does not pends forever, leaving the page where it was.
  readonly loadSettles: boolean;

  // The address of the profile selection screen, whose first profile's tile reads while the page is there.
  readonly screen: string;
}

/**
 * Builds the site of a page that sits on Paramount+'s profile selection screen when the tune's video wait begins.
 * @param landing - Where a pointer click on the first profile lands the page.
 * @param loadSettles - Whether a document load settles.
 * @returns The site.
 */
function makeScreenSite(landing: string, loadSettles = true): TuneSite {

  return { address: PARAMOUNT_PICKER_URL, landing, loadSettles, screen: PARAMOUNT_PICKER_URL };
}

/**
 * Builds the page stub a tune runs against. Every video readiness wait takes the next answer of the script and records the options it was issued with; the
 * playable wait and every evaluate the stub does not name resolve, so a wait whose element appeared is playable and the playback step after it completes; a
 * reload records itself in the event log. The profile selection screen's reads are answered by name from the site: the first profile's tile reads while the
 * page is on the screen and the click helper finds it laid out, and the pointer click on it and each document load record themselves and move the page.
 * @param script - The answers to the tune's video readiness waits, in the order they are issued.
 * @param site - The site the page plays. Defaults to a page with no profile selection screen.
 * @returns The page and the options of every video wait it was asked for.
 */
function makeTunePage(script: WaitAnswer[],
  site: TuneSite = { address: STUB_URL, landing: STUB_URL, loadSettles: true, screen: "" }): { page: Page; videoWaits: WaitOptions[] } {

  const videoWaits: WaitOptions[] = [];

  const page = {

    evaluate: async (pageFunction: { name?: string }): Promise<unknown> => {

      switch(pageFunction.name) {

        case "readProfilePickerTile": {

          return (site.address === site.screen) ? PROFILE_NAME : null;
        }

        case "locateSelectorCoordinate": {

          return { x: 10, y: 10 };
        }

        case "readStreamLimitScreen": {

          site.limitReads = (site.limitReads ?? 0) + 1;

          return { present: site.limitShown === true };
        }

        default: {

          return true;
        }
      }
    },
    // The strategy's page preparation registers its new-document script before each load, which the stub accepts at once.
    evaluateOnNewDocument: async (): Promise<unknown> => ({ identifier: "script" }),
    goto: async (url: string): Promise<unknown> => {

      events.push("goto");

      if(!site.loadSettles) {

        return Promise.withResolvers<never>().promise;
      }

      site.address = url;

      return null;
    },
    isClosed: (): boolean => false,

    // A document load and a reload wait through the page wait, which listens to the page while it runs; the stub delivers no events, so a load answers when its
    // goto or reload does.
    mainFrame: (): unknown => ({ url: (): string => site.address }),
    mouse: {

      click: async (): Promise<void> => {

        events.push("pick");
        site.address = site.landing;
      }
    },
    off: (): void => { /* The stub delivers no page events. */ },
    on: (): void => { /* The stub delivers no page events. */ },
    reload: async (): Promise<unknown> => {

      events.push("reload");

      return null;
    },
    url: (): string => site.address,
    waitForFunction: async (): Promise<unknown> => true,
    waitForSelector: async (_selector: string, options: WaitOptions = {}): Promise<unknown> => {

      videoWaits.push(options);

      const answer = script.shift();

      if(!answer) {

        throw new Error("No scripted answer remains for this video wait.");
      }

      return answer(options);
    }
  } as unknown as Page;

  return { page, videoWaits };
}

/**
 * Builds a first-tune option at the given bound, over a refusal the row resolves and a stream signal it may abort.
 * @param boundMs - The establishment's bound.
 * @returns The option, the refusal's resolvers and the stream's controller.
 */
function makeFirstTune(boundMs: number = BOUND_MS): { controller: AbortController; firstTune: FirstTuneReload; refusal: PromiseWithResolvers<number> } {

  const controller = new AbortController();
  const refusal = Promise.withResolvers<number>();

  return { controller, firstTune: { boundMs, manifestRefusal: refusal.promise, signal: controller.signal }, refusal };
}

/**
 * Lets the tune's released continuations run, then drains the clock so the playback step's fullscreen settle comes due and the tune completes.
 * @param clock - The row's virtual clock.
 */
async function finish(clock: TestClock): Promise<void> {

  await settle();
  await drainClock(clock);
}

// The profile every row tunes, a single-channel page with no channel selector unless a row names one.
function makeTuneProfile(overrides: Partial<ResolvedSiteProfile> = {}): ResolvedSiteProfile {

  return makeProfile({ videoTimeout: VIDEO_TIMEOUT, ...overrides });
}

// The milliseconds a reload's second pass needs on the row profile, which carries no iframe search.
const SECOND_PASS_MS = CONFIG.streaming.navigationTimeout + VIDEO_TIMEOUT + POST_RELOAD_ALLOWANCE_MS;

describe("initializePlayback - a first tune's reload", () => {

  beforeEach(async () => {

    classifyResult = { kind: "unknown" };
    events = [];
    phases = [];

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("reloads once on a refused first manifest whose video is not playable at the grace, and the second wait succeeds", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const { firstTune, refusal } = makeFirstTune();
    const { page } = makeTunePage([ pendUntilAborted, resolveNow ]);
    const pending = initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock));

    refusal.resolve(403);
    await settle();

    assert.ok(clock.requested.includes(MANIFEST_REFUSAL_GRACE_MS), "the refusal arms the grace");

    clock.advance(MANIFEST_REFUSAL_GRACE_MS);
    await finish(clock);

    const result = await pending;

    assert.equal(result.context, page, "the tune completes on the reloaded page");
    assert.deepEqual(events, ["reload"], "the page is reloaded once, with no classification");

    const reloadWarnings = warn.mock.calls.filter((call) => call.arguments[0] === REFUSAL_WARNING);

    assert.equal(reloadWarnings.length, 1, "the refusal warning is written once");
    assert.deepEqual(reloadWarnings[0]?.arguments.slice(1), [ 403, formatProseDuration(MANIFEST_REFUSAL_GRACE_MS) ], "naming the status and the grace");
    assert.deepEqual(phases, [ "tuneSetup", "videoWait", "postReload" ], "the second wait runs under the postReload poll");
  });

  test("does not reload a refused first manifest whose video plays within the grace, and leaves no timer on the clock", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const { firstTune, refusal } = makeFirstTune();
    const firstWait = Promise.withResolvers<unknown>();
    const { page } = makeTunePage([async (): Promise<unknown> => firstWait.promise]);
    const pending = initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock));

    refusal.resolve(403);
    await settle();

    assert.ok(clock.requested.includes(MANIFEST_REFUSAL_GRACE_MS), "precondition: the refusal armed the grace");

    firstWait.resolve({});
    await finish(clock);

    await pending;

    assert.deepEqual(events, [], "the page is never reloaded");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === REFUSAL_WARNING).length, 0, "and no refusal warning is written");
    assert.ok(clock.now() < MANIFEST_REFUSAL_GRACE_MS, "the drain never stepped to the grace's deadline, so the grace was cancelled when the video played");
    assert.equal(clock.pending, 0, "no timer is left on the clock");
  });

  test("reloads once on a lapse on an unrecognized page, after the classification, and the second wait succeeds", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const { firstTune } = makeFirstTune();
    const { page } = makeTunePage([ lapseAfterTimeout(clock), resolveNow ]);
    const pending = initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock));

    await finish(clock);

    const result = await pending;

    assert.equal(result.context, page, "the tune completes on the reloaded page");
    assert.deepEqual(events, [ "classify", "reload" ], "the page is classified first and then reloaded once");
    assert.deepEqual(readinessLines(warn.mock.calls), [[ LAPSE_WARNING, formatProseDuration(VIDEO_TIMEOUT), ELEMENT_PHRASE ]],
      "one warning, the merged line naming the timeout and the phase that lapsed, and no readiness warning beside it");
    assert.deepEqual(phases, [ "tuneSetup", "videoWait", "postReload" ], "the second wait runs under the postReload poll");
  });

  test("gives the post-reload wait a fresh full deadline", async (t) => {

    // The first wait spent its whole timeout before lapsing, so a second wait measured on the first one's deadline would be issued with a spent one. The
    // second wait is its own readiness wait, issued with the whole timeout again.
    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const { firstTune } = makeFirstTune();
    const { page, videoWaits } = makeTunePage([ lapseAfterTimeout(clock), async (): Promise<unknown> => {

      // The post-reload wait answers a millisecond short of a whole timeout, which only a fresh deadline, under no signal the reload ended, holds for.
      clock.advance(VIDEO_TIMEOUT - 1);

      return {};
    } ]);
    const pending = initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock));

    await finish(clock);

    const result = await pending;
    const postReload = videoWaits[1];

    assert.equal(videoWaits.length, 2, "precondition: a first wait and a post-reload wait were issued");
    assert.ok(postReload, "the post-reload wait was issued");
    assert.equal(result.context, page, "the post-reload wait holds the whole timeout, so its answer a millisecond short of it completes the tune");
    assert.equal(postReload.timeout, 0, "with Puppeteer's own timer off, the shared page wait holding the window");
  });

  test("fails a second lapse after the lapse's reload with the diagnosis, running no third wait", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const { firstTune } = makeFirstTune();
    const { page, videoWaits } = makeTunePage([ lapseAfterTimeout(clock), lapseAfterTimeout(clock) ]);

    await assert.rejects(initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock)),
      LAPSE, "the second wait's give-up rethrows once the diagnosis reads an unrecognized page");

    assert.deepEqual(events, [ "classify", "reload", "classify" ], "each lapse is classified and the page reloaded once between them");
    assert.equal(videoWaits.length, 2, "no third wait runs");
    assert.deepEqual(readinessLines(warn.mock.calls), [ [ LAPSE_WARNING, formatProseDuration(VIDEO_TIMEOUT), ELEMENT_PHRASE ],
      [ READINESS_WARNING, formatProseDuration(VIDEO_TIMEOUT), ELEMENT_PHRASE ] ],
    "the merged line for the first lapse, then the second wait's own readiness warning, and nothing more");
  });

  test("rethrows a profile screen's error from the lapse's reload with no diagnosis", async (t) => {

    /* A strategy that owns its route reloads through its navigator, which can meet a profile screen. The pass's error is the tune's answer as it stands: the
     * diagnosis could read the screen, or a PIN prompt behind it, as a sign-in wall. The registry entry's own navigator is replaced for the row's duration with one
     * that raises the error, and the mock restores it on the way out.
     */
    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "debug", () => undefined);

    const screenError = new ProfilePickerError("Hulu's profile selection screen stayed open after its first profile was chosen.");

    t.mock.method(huluProvider.strategy as Required<Pick<ChannelStrategyEntry, "navigate">>, "navigate", async (): Promise<void> => {

      await Promise.resolve();

      throw screenError;
    });

    const clock = new TestClock();
    const { firstTune } = makeFirstTune();
    const { page, videoWaits } = makeTunePage([lapseAfterTimeout(clock)]);

    await assert.rejects(initializePlayback(page, makeTuneProfile({ channelSelection: { strategy: "guideGrid" } }), { firstTune,
      requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock)), (error: unknown) => error === screenError, "the pass's error leaves the tune");

    assert.deepEqual(events, ["classify"], "the lapse was classified before the reload, and the reload's failure was not");
    assert.equal(videoWaits.length, 1, "no second wait runs");
  });

  test("rethrows a stream limit screen's error from the lapse's reload with no diagnosis", async (t) => {

    /* The reload's navigator can also meet the provider's stream limit screen, which no diagnosis or further wait changes, so its error is the tune's answer as it
     * stands, the error the walk reads to fall back at once. For the row's duration the mock stands a navigator raising the provider's limit in the registry
     * entry's own place, and it restores the entry's navigator on the way out.
     */
    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "debug", () => undefined);

    const limitError = new StreamLimitError("Hulu");

    t.mock.method(huluProvider.strategy as Required<Pick<ChannelStrategyEntry, "navigate">>, "navigate", async (): Promise<void> => {

      await Promise.resolve();

      throw limitError;
    });

    const clock = new TestClock();
    const { firstTune } = makeFirstTune();
    const { page, videoWaits } = makeTunePage([lapseAfterTimeout(clock)]);

    await assert.rejects(initializePlayback(page, makeTuneProfile({ channelSelection: { strategy: "guideGrid" } }), { firstTune,
      requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock)), (error: unknown) => error === limitError, "the limit's error leaves the tune");

    assert.deepEqual(events, ["classify"], "the lapse was classified before the reload, and the reload's failure was not");
    assert.equal(videoWaits.length, 1, "no second wait runs");
  });

  test("fails a lapse after the refused manifest's reload with the diagnosis and no second reload", async (t) => {

    // The reload the refusal ran holds the tune to it: the lapse trigger that follows reads the reload already spent and fails as a tune without the option does.
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const { firstTune, refusal } = makeFirstTune();
    const { page } = makeTunePage([ pendUntilAborted, lapseAfterTimeout(clock) ]);
    const pending = initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock));

    refusal.resolve(403);
    await settle();
    clock.advance(MANIFEST_REFUSAL_GRACE_MS);

    await assert.rejects(pending, LAPSE, "the second wait's give-up rethrows");

    assert.deepEqual(events, [ "reload", "classify" ], "the page is reloaded once, and the lapse that follows is classified and never reloaded");
    assert.deepEqual(readinessLines(warn.mock.calls), [[ READINESS_WARNING, formatProseDuration(VIDEO_TIMEOUT), ELEMENT_PHRASE ]],
      "no lapse reload is announced, and the second wait writes its readiness warning once");
  });

  test("fails a lapse with no first-tune option", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);

    t.mock.method(LOG, "warn", () => undefined);

    const clock = new TestClock();
    const { page } = makeTunePage([lapseAfterTimeout(clock)]);

    await assert.rejects(initializePlayback(page, makeTuneProfile(), { requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock)),
      LAPSE, "the lapse rethrows the page wait's give-up");

    assert.deepEqual(events, ["classify"], "the page is classified and never reloaded");
    assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === SKIPPED_LINE).length, 0, "a tune with no option writes no skipped-reload line");
  });

  test("fails a lapse whose remaining bound cannot fit a reload, naming the bound at debug and then writing the readiness warning", async (t) => {

    const written: string[] = [];
    const debug = t.mock.method(LOG, "debug", (_category: string, message: string) => { written.push(message); });
    const warn = t.mock.method(LOG, "warn", (message: string) => { written.push(message); });

    // A bound one millisecond short of the lapse's elapsed time plus the second pass.
    const clock = new TestClock();
    const { firstTune } = makeFirstTune(VIDEO_TIMEOUT + SECOND_PASS_MS - 1);
    const { page } = makeTunePage([lapseAfterTimeout(clock)]);

    await assert.rejects(initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock)),
      LAPSE, "the lapse rethrows the page wait's give-up");

    assert.deepEqual(events, ["classify"], "the page is classified and never reloaded");

    const skipped = debug.mock.calls.filter((call) => call.arguments[1] === SKIPPED_LINE);

    assert.equal(skipped.length, 1, "the skipped reload is written once at debug");
    assert.deepEqual(skipped[0]?.arguments, [ "browser:video", SKIPPED_LINE, "the reload does not fit", SECOND_PASS_MS - 1, SECOND_PASS_MS ],
      "naming the reason, what the bound has left and what a reload needs");
    assert.deepEqual(readinessLines(warn.mock.calls), [[ READINESS_WARNING, formatProseDuration(VIDEO_TIMEOUT), ELEMENT_PHRASE ]],
      "the readiness warning is written once");
    assert.ok(written.indexOf(READINESS_WARNING) > written.indexOf(SKIPPED_LINE), "after the skipped reload's line");
  });

  test("forecasts the reload at the ceiling the reload itself waits under, which follows the navigation timeout", async (t) => {

    // A raised navigation timeout raises the reload's own ceiling, so the forecast that decides the reload has to raise with it or it would let one overrun.
    const navigationTimeout = CONFIG.streaming.navigationTimeout;

    CONFIG.streaming.navigationTimeout = 20000;
    t.after(() => { CONFIG.streaming.navigationTimeout = navigationTimeout; });

    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });

    t.mock.method(LOG, "warn", () => { /* The readiness warning is not under test here. */ });

    const clock = new TestClock();
    const secondPass = 20000 + VIDEO_TIMEOUT + POST_RELOAD_ALLOWANCE_MS;
    const { firstTune } = makeFirstTune(VIDEO_TIMEOUT + secondPass - 1);
    const { page } = makeTunePage([lapseAfterTimeout(clock)]);

    await assert.rejects(initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock)),
      LAPSE, "the lapse rethrows the page wait's give-up");

    assert.deepEqual(events, ["classify"], "a bound a millisecond short of the raised forecast reloads nothing");
    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === SKIPPED_LINE).map((call) => call.arguments.slice(2)),
      [[ "the reload does not fit", secondPass - 1, secondPass ]], "and names the forecast at the raised ceiling");
  });

  test("fails a lapse with no requested URL, writing the readiness warning once and reloading nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const { firstTune } = makeFirstTune();
    const { page } = makeTunePage([lapseAfterTimeout(clock)]);

    await assert.rejects(initializePlayback(page, makeTuneProfile(), { firstTune }, makeDeps(clock)), LAPSE,
      "the lapse rethrows the page wait's give-up");

    assert.deepEqual(events, [], "the page is neither classified nor reloaded");
    assert.deepEqual(readinessLines(warn.mock.calls), [[ READINESS_WARNING, formatProseDuration(VIDEO_TIMEOUT), ELEMENT_PHRASE ]],
      "the readiness warning is written once");
  });

  test("writes no readiness warning for a first wait a gate supersedes while the wait reads the video's state", async (t) => {

    /* The first wait lapses, and while it reads the video's state for its diagnosis, the embed gate is accepted and the gate's reload supersedes it. The wait
     * is abandoned as one superseded before its state read is, so the tune that the second wait completes writes no readiness line at all. The state read is
     * held by the page double until the gate has won.
     */
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const { firstTune } = makeFirstTune();
    const stateRead = Promise.withResolvers<string>();
    let acceptGate: (() => void) | undefined;
    let holdStateRead = false;
    const deps: VideoTuneDeps = { ...makeDeps(clock), startOverlayHandling: async (_page, _profile, options): Promise<void> => {

      phases.push(options.phase);

      if(options.phase === "videoWait") {

        acceptGate = options.onEmbedGateAccepted;
      }
    } };

    const { page } = makeTunePage([ async (): Promise<unknown> => {

      holdStateRead = true;
      clock.advance(VIDEO_TIMEOUT);

      return Promise.withResolvers<never>().promise;
    }, resolveNow ]);
    const evaluate = page.evaluate.bind(page);

    Object.assign(page, { evaluate: async (pageFunction: { name?: string }, ...args: unknown[]): Promise<unknown> => {

      if(holdStateRead) {

        holdStateRead = false;

        return stateRead.promise;
      }

      return (evaluate as (fn: unknown, ...rest: unknown[]) => Promise<unknown>)(pageFunction, ...args);
    } });

    const pending = initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, deps);

    await settle();

    assert.ok(acceptGate, "precondition: the video wait's overlay poll was started");
    acceptGate();
    await settle();
    stateRead.resolve("[0] readyState=0");
    await finish(clock);

    const result = await pending;

    assert.equal(result.context, page, "the tune completes on the reloaded page");
    assert.deepEqual(events, ["reload"], "the gate's reload ran, with no classification");
    assert.deepEqual(readinessLines(warn.mock.calls), [], "and no readiness line is written");
  });

  test("never reloads a first tune whose stream was terminated at the lapse", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);

    t.mock.method(LOG, "warn", () => undefined);

    const clock = new TestClock();
    const { controller, firstTune } = makeFirstTune();
    const { page } = makeTunePage([async (): Promise<unknown> => {

      controller.abort();
      clock.advance(VIDEO_TIMEOUT);

      return Promise.withResolvers<never>().promise;
    }]);

    await assert.rejects(initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock)),
      LAPSE, "the lapse rethrows the page wait's give-up");

    assert.deepEqual(events, ["classify"], "the page is classified and never reloaded");
    assert.equal(debug.mock.calls.find((call) => call.arguments[1] === SKIPPED_LINE)?.arguments[2], "its stream was terminated", "naming the termination");
  });

  test("never reloads a refused first manifest whose stream was terminated at the grace's end, waiting on the first wait instead", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    const clock = new TestClock();
    const { controller, firstTune, refusal } = makeFirstTune();
    const firstWait = Promise.withResolvers<unknown>();
    const { page, videoWaits } = makeTunePage([async (): Promise<unknown> => firstWait.promise]);
    const pending = initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock));

    refusal.resolve(403);
    await settle();
    controller.abort();
    clock.advance(MANIFEST_REFUSAL_GRACE_MS);
    await settle();

    assert.deepEqual(events, [], "the grace's end reloads nothing");
    assert.deepEqual(debug.mock.calls.find((call) => call.arguments[1] === SKIPPED_LINE)?.arguments,
      [ "browser:video", SKIPPED_LINE, "its stream was terminated", BOUND_MS - MANIFEST_REFUSAL_GRACE_MS, SECOND_PASS_MS ], "naming the termination at debug");

    firstWait.resolve({});
    await finish(clock);

    const result = await pending;

    assert.equal(result.context, page, "the first wait resolves the tune");
    assert.deepEqual(events, [], "the page is never reloaded");
    assert.equal(videoWaits.length, 1, "no second wait runs");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === REFUSAL_WARNING).length, 0, "and no refusal reload is announced");
  });

  test("keeps waiting on a refused first manifest whose remaining bound cannot fit a reload, naming the bound at debug", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    // A bound one millisecond short of the grace's elapsed time plus the second pass.
    const clock = new TestClock();
    const { firstTune, refusal } = makeFirstTune(MANIFEST_REFUSAL_GRACE_MS + SECOND_PASS_MS - 1);
    const firstWait = Promise.withResolvers<unknown>();
    const { page, videoWaits } = makeTunePage([async (): Promise<unknown> => firstWait.promise]);
    const pending = initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock));

    refusal.resolve(403);
    await settle();
    clock.advance(MANIFEST_REFUSAL_GRACE_MS);
    await settle();

    const skipped = debug.mock.calls.filter((call) => call.arguments[1] === SKIPPED_LINE);

    assert.deepEqual(events, [], "the grace's end reloads nothing");
    assert.equal(skipped.length, 1, "the skipped reload is written once at debug");
    assert.deepEqual(skipped[0]?.arguments, [ "browser:video", SKIPPED_LINE, "the reload does not fit", SECOND_PASS_MS - 1, SECOND_PASS_MS ],
      "naming the reason, what the bound has left and what a reload needs");

    firstWait.resolve({});
    await finish(clock);

    const result = await pending;

    assert.equal(result.context, page, "the first wait resolves the tune");
    assert.deepEqual(events, [], "the page is never reloaded");
    assert.equal(videoWaits.length, 1, "no second wait runs");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === REFUSAL_WARNING).length, 0, "and no refusal reload is announced");
  });

  test("never reloads a first tune on a channel-selection profile, on a refusal or a lapse", async (t) => {

    // A reload after a guide walk lands on whatever the page then shows, so a tune that ran selection takes neither trigger: the refusal arms no grace, and the
    // lapse fails with no reload.
    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const { firstTune, refusal } = makeFirstTune();
    const { page } = makeTunePage([lapseAfterTimeout(clock)]);

    refusal.resolve(403);

    await assert.rejects(initializePlayback(page, makeTuneProfile({ channelSelection: { strategy: "spectrumGrid" }, channelSelector: "ESPN" }),
      { firstTune, requestedUrl: "https://www.stub-first-tune.test/guide" }, makeDeps(clock)), LAPSE, "the lapse rethrows the page wait's give-up");

    assert.deepEqual(events, ["classify"], "the page is classified and never reloaded");
    assert.ok(!clock.requested.includes(MANIFEST_REFUSAL_GRACE_MS), "the refusal armed no grace");
  });

  test("never reloads a lapse on a sign-in wall, throwing the actionable error after the classification and the readiness warning", async (t) => {

    const warn = t.mock.method(LOG, "warn", (message: string) => {

      if(message === READINESS_WARNING) {

        events.push("readiness");
      }
    });

    t.mock.method(LOG, "debug", () => undefined);

    classifyResult = { evidence: "a login form is present at stub-first-tune.test/signin", kind: "authWall" };

    const clock = new TestClock();
    const { firstTune } = makeFirstTune();
    const { page } = makeTunePage([lapseAfterTimeout(clock)]);

    await assert.rejects(initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock)),
      { constructor: TuneFailureError, message: /needs you to log in/, reason: { kind: "signIn" } }, "the wall's actionable error is thrown, typed");

    assert.deepEqual(events, [ "classify", "readiness" ], "the page is classified, never reloaded, and the readiness warning follows the classification");
    assert.deepEqual(readinessLines(warn.mock.calls), [[ READINESS_WARNING, formatProseDuration(VIDEO_TIMEOUT), ELEMENT_PHRASE ]], "written once");
  });

  test("never reloads a lapse on a consent overlay, throwing the actionable error", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "debug", () => undefined);

    classifyResult = { kind: "consentOverlay" };

    const clock = new TestClock();
    const { firstTune } = makeFirstTune();
    const { page } = makeTunePage([lapseAfterTimeout(clock)]);

    await assert.rejects(initializePlayback(page, makeTuneProfile(), { firstTune, requestedUrl: "https://www.stub-first-tune.test/watch" }, makeDeps(clock)),
      { constructor: TuneFailureError, message: /is displaying a consent or cookie prompt/, reason: { kind: "consent" } },
      "the overlay's actionable error is thrown, typed");

    assert.deepEqual(events, ["classify"], "the page is classified and never reloaded");
  });
});

describe("initializePlayback - a profile selection screen during the video wait", () => {

  beforeEach(async () => {

    classifyResult = { kind: "unknown" };
    events = [];
    phases = [];

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("passes the screen in place of a reload, loads the guide back and waits once more", async (t) => {

    /* Paramount+ routes its live guide to its profile selection screen after the load, so the screen shows while the video wait runs. The watch the wait races
     * reads it, the first wait is abandoned, the pass chooses the first profile and loads the guide back, and the second wait resolves the tune with the page
     * never reloaded.
     */
    const info = t.mock.method(LOG, "info", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const clock = new TestClock();
    const site = makeScreenSite(PARAMOUNT_HOME_URL);
    const { page, videoWaits } = makeTunePage([ pendUntilAborted, resolveNow ], site);
    const pending = initializePlayback(page, makeTuneProfile(), { requestedUrl: PARAMOUNT_URL }, makeDeps(clock));

    await finish(clock);

    const result = await pending;

    assert.equal(result.context, page, "the tune completes on the page the pass loaded back");
    assert.deepEqual(events, [ "pick", "goto" ], "the first profile is chosen and the guide loaded back, with no reload and no classification");
    assert.equal(site.address, PARAMOUNT_URL, "the page is back on the guide the tune loaded");
    assert.equal(videoWaits.length, 2, "the wait runs once more after the pass");
    assert.deepEqual(phases, [ "tuneSetup", "videoWait", "postReload" ], "the second wait runs under the postReload poll");
    assert.deepEqual(info.mock.calls.filter((call) => call.arguments[0] === PICKER_CHOSE_LINE).map((call) => call.arguments[1]), ["Paramount+"],
      "the choice is logged once, naming the service");
    assert.equal(clock.pending, 0, "no timer is left on the clock");
  });

  test("ends the tune on the pass's error when the screen clears onto a locked profile, before any classification", async (t) => {

    // A pick that lands on the PIN prompt meets a fact no reload or diagnosis can change, and the classifier could read the prompt as a sign-in wall.
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", () => undefined);

    const clock = new TestClock();
    const { page, videoWaits } = makeTunePage([pendUntilAborted], makeScreenSite(PARAMOUNT_PIN_URL));
    const rejection = assert.rejects(initializePlayback(page, makeTuneProfile(), { requestedUrl: PARAMOUNT_URL }, makeDeps(clock)),
      { constructor: ProfilePickerError, message: PARAMOUNT_STAYED_OPEN }, "the pass's error, carrying its warning, ends the tune");

    await finish(clock);
    await rejection;

    assert.deepEqual(events, ["pick"], "the first profile is chosen, and the page is never classified, loaded back or reloaded");
    assert.equal(videoWaits.length, 1, "no second wait runs");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === PARAMOUNT_STAYED_OPEN).length, 1, "the warning is written once");
    assert.equal(clock.pending, 0, "no timer is left on the clock");
  });

  test("ends a tune under its stream on the pass's error after one wait when the screen stays past a 5 second Video Timeout", async (t) => {

    /* Under its stream the pass's waits on the screen keep their own ceilings whatever the Video Timeout, so a screen that stays after its first profile's
     * press fails the pass on its warning. The tune ends on that error after the one wait, which is the failure a tune on a cached link keeps its link for,
     * rather than waiting again on a screen no wait can pass.
     */
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const videoTimeout = CONFIG.streaming.videoTimeout;
    const stream = new AbortController();

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", () => undefined);

    CONFIG.streaming.videoTimeout = 5000;
    registerAbortController("screen-stream", stream);
    t.after(() => {

      CONFIG.streaming.videoTimeout = videoTimeout;
      unregisterAbortController("screen-stream");
    });

    const clock = new TestClock();
    const { page, videoWaits } = makeTunePage([pendUntilAborted], makeScreenSite(PARAMOUNT_PICKER_URL));
    const rejection = assert.rejects(runWithStreamContext({ streamId: "screen-stream" }, async () => initializePlayback(page, makeTuneProfile(),
      { requestedUrl: PARAMOUNT_URL }, makeDeps(clock))), { constructor: ProfilePickerError, message: PARAMOUNT_STAYED_OPEN },
    "the pass's error, carrying its warning, ends the tune");

    await finish(clock);
    await rejection;

    assert.deepEqual(events, ["pick"], "the first profile is chosen, and the page is never classified, loaded back or reloaded");
    assert.equal(videoWaits.length, 1, "no second wait runs");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === PARAMOUNT_STAYED_OPEN).length, 1, "the warning is written once");
    assert.equal(clock.pending, 0, "no timer is left on the clock");
  });

  test("bounds the pass's load back at the navigation timeout, then waits once more", async (t) => {

    // A load back that never settles holds the tune only until the navigation timeout: the load's ceiling, armed on the tune's clock, gives up there, the pass
    // answers as passed, and the second wait, which decides whether the page loaded, runs.
    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const clock = new TestClock();
    const site = makeScreenSite(PARAMOUNT_HOME_URL, false);
    const { page, videoWaits } = makeTunePage([ pendUntilAborted, resolveNow ], site);
    const pending = initializePlayback(page, makeTuneProfile(), { requestedUrl: PARAMOUNT_URL }, makeDeps(clock));
    let settled = false;

    void pending.then(() => { settled = true; }, () => { settled = true; });
    await finish(clock);

    // The tune is read as settled before it is awaited, so a load back bounded on any clock but the tune's fails this row by name rather than holding it open.
    assert.ok(settled, "the tune settles once the tune's clock is drained, with nothing left waiting on another clock");

    const result = await pending;

    assert.equal(result.context, page, "the tune completes once the bound lapses");
    assert.deepEqual(events, [ "pick", "goto" ], "the load back was issued once, with no reload");
    assert.equal(site.address, PARAMOUNT_HOME_URL, "the load back never landed");
    assert.ok(clock.requested.includes(CONFIG.streaming.navigationTimeout), "the load back was bounded at the navigation timeout on the tune's clock");
    assert.ok(clock.now() >= CONFIG.streaming.navigationTimeout, "and the tune waited the bound out");
    assert.equal(videoWaits.length, 2, "the wait runs once more after the lapse");
    assert.equal(clock.pending, 0, "no timer is left on the clock");
  });
});

describe("initializePlayback - a channel tune's player page", () => {

  beforeEach(async () => {

    classifyResult = { kind: "unknown" };
    events = [];
    phases = [];

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  /**
   * Starts a tune whose video wait resolves at once, on a page that sits at the path given.
   * @param path - The path the page sits on.
   * @param provider - The provider the lookup answers.
   * @param overrides - What the row's profile states, the selector tune's by default.
   * @param options - How the tune reached the page, its direct URL route by default.
   * @returns The tune, the clock the row drains so the tune can finish, and each domain the provider lookup was asked for.
   */
  function tuneOn(path: string, provider: ProviderModule, overrides: Partial<ResolvedSiteProfile> = SELECTOR,
    options: Parameters<typeof initializePlayback>[2] = { skipChannelSelection: true }): { clock: TestClock; domains: string[]; page: Page; tune: Promise<TuneResult> } {

    const clock = new TestClock();
    const address = "https://www.stub-first-tune.test" + path;
    const { page } = makeTunePage([resolveNow], { address, landing: address, loadSettles: true, screen: "" });
    const domains: string[] = [];
    const deps = { ...makeDeps(clock), getProviderForDomain: (domain: string): ProviderModule => {

      domains.push(domain);

      return provider;
    } };

    return { clock, domains, page, tune: initializePlayback(page, makeTuneProfile(overrides), options, deps) };
  }

  /**
   * Runs a tune the check should pass, reading that it completes on its page with no warning from the check.
   * @param t - The row's test context.
   * @param tuneArgs - The tune's path, provider, profile and route. See tuneOn.
   */
  async function assertTunePasses(t: TestContext, ...tuneArgs: Parameters<typeof tuneOn>): Promise<void> {

    t.mock.method(LOG, "debug", () => undefined);

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const { clock, page, tune } = tuneOn(...tuneArgs);

    await finish(clock);

    assert.equal((await tune).context, page, "the tune completes");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === PLAYER_LINE).length, 0, "with no warning");
  }

  for(const [ route, options ] of [ [ "direct URL", { skipChannelSelection: true } ], [ "guide", { requestedUrl: STUB_URL } ] ] as const) {

    test("fails a selector tune through its " + route + " whose ready video stands off the player page, warning once and playing nothing", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => undefined);
      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { clock, tune } = tuneOn("/dashboard/home", PATTERNED, SELECTOR, options);
      const rejection = assert.rejects(tune, { constructor: TuneFailureError, message: PLAYER_FAILURE, reason: { kind: "playerPage" } },
        "the tune fails on the player page's own error, typed");

      await finish(clock);
      await rejection;

      assert.deepEqual(warn.mock.calls.filter((call) => call.arguments[0] === PLAYER_LINE).map((call) => call.arguments.slice(1)), [["Stub TV"]],
        "the warning is written once");
      assert.deepEqual(events, [], "with no diagnosis of a page whose video is ready, and no reload");
      assert.equal(debug.mock.calls.filter((call) => String(call.arguments[1]).startsWith("Playback ensured")).length, 0, "and the playback step never runs");
    });
  }

  test("counts the failure against a direct URL, which earns the tune its retry through the guide", async (t) => {

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const { clock, tune } = tuneOn("/dashboard/home", PATTERNED);
    const failure = tune.then(() => null, (error: unknown) => error);

    await finish(clock);

    // A strategy with no provider behind it reaches no lineup store, so the row reads the retention policy's verdict alone.
    assert.equal(invalidateDirectUrl(makeTuneProfile({ channelSelection: { strategy: "tileClick" }, channelSelector: "ESPN" }), await failure), true,
      "the policy reads the failure as evidence");
  });

  test("passes a selector tune whose ready video stands on the player page", async (t) => {

    await assertTunePasses(t, "/1/asset/abc/watch", PATTERNED);
  });

  test("passes a selector tune whose player address carries a query, because the check reads the path alone", async (t) => {

    await assertTunePasses(t, "/1/asset/abc/watch?x=1", PATTERNED);
  });

  test("asks the provider lookup for the page's own domain", async (t) => {

    t.mock.method(LOG, "debug", () => undefined);

    const { clock, domains, tune } = tuneOn("/1/asset/abc/watch", PATTERNED);

    await finish(clock);
    await tune;

    assert.deepEqual(domains, ["stub-first-tune.test"], "a lookup keyed on anything else would turn the check off");
  });

  test("leaves a tune with no selector alone, whatever page of the site it asked for", async (t) => {

    await assertTunePasses(t, "/dashboard/home", PATTERNED, {}, {});
  });

  test("leaves a selector tune alone when its provider declares no player page", async (t) => {

    await assertTunePasses(t, "/dashboard/home", { ...STUB_TV, signIn: makeSignIn(STUB_TV) } as ProviderModule);
  });
});

describe("initializePlayback - a stream limit screen during the video wait", () => {

  // The sentence the row provider's limit screen renders, and a provider that declares it.
  const LIMIT_TEXT = "You can only stream video in one browser tab at a time";
  const LIMITED = { ...STUB_TV, signIn: makeSignIn(STUB_TV), streamLimit: { known: 1, screenText: LIMIT_TEXT } } as ProviderModule;

  beforeEach(async () => {

    classifyResult = { kind: "unknown" };
    events = [];
    phases = [];

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  /**
   * Starts a guide tune whose first video wait pends until it is abandoned, on a site whose provider the row names.
   * @param provider - The provider every lookup answers.
   * @returns The clock, the site the page plays, the page's video waits, and the tune's failure with the clock's time when it failed.
   */
  function tuneLimited(provider: ProviderModule): { clock: TestClock; failed: Promise<{ at: number; error: unknown }>; site: TuneSite; videoWaits: unknown[] } {

    const clock = new TestClock();
    const site: TuneSite = { address: STUB_URL, landing: STUB_URL, limitShown: false, loadSettles: true, screen: "" };
    const { page, videoWaits } = makeTunePage([pendUntilAborted], site);
    const deps = { ...makeDeps(clock), ...providerLookups(provider) };
    const failed = initializePlayback(page, makeTuneProfile(), { requestedUrl: STUB_URL }, deps).then(() => ({ at: -1, error: null as unknown }),
      (error: unknown) => ({ at: clock.now(), error }));

    return { clock, failed, site, videoWaits };
  }

  test("ends the video wait within a cadence of the screen showing, on the limit's own error, with no diagnosis and no reload", async (t) => {

    t.mock.method(LOG, "debug", () => undefined);

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const { clock, failed, site, videoWaits } = tuneLimited(LIMITED);

    clock.schedule(() => { site.limitShown = true; }, 1000);
    await finish(clock);

    const { at, error } = await failed;

    assert.ok(error instanceof StreamLimitError, "the tune fails on the limit's error");
    assert.equal(error.message, "Tune failed: Stub TV is at its stream limit.", "naming the service");
    assert.ok((at >= 1000) && (at <= 1250), "within one cadence of the screen showing, rather than at the end of the video wait");
    assert.deepEqual(events, [], "the page is never classified or reloaded");
    assert.equal(videoWaits.length, 1, "no second wait runs");
    assert.equal(warn.mock.callCount(), 0, "and the tune writes no line of its own");
    assert.equal(clock.pending, 0, "no timer is left on the clock");
  });

  test("a provider that declares no screen costs the video wait no read of one", async (t) => {

    t.mock.method(LOG, "debug", () => undefined);

    const { clock, failed, site } = tuneLimited({ ...STUB_TV, signIn: makeSignIn(STUB_TV) } as ProviderModule);

    clock.schedule(() => { site.limitShown = true; }, 1000);
    await finish(clock);
    await failed;

    assert.equal(site.limitReads ?? 0, 0, "the page was never read for a screen its provider does not declare");
  });

  test("ends a tune whose playable video is optional on the limit's own error when the screen stands as the wait lapses, keeping no channel", async (t) => {

    // A tune whose playable video is optional keeps its selection's channel through a lapse only on a page nothing explains, and a limit screen explains it, so
    // the tune fails on the limit rather than resolving with the lapse, and the blocked-page classifier never runs past the screen.
    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const clock = new TestClock();
    const site: TuneSite = { address: STUB_URL, landing: STUB_URL, limitShown: true, loadSettles: true, screen: "" };
    const { page } = makeTunePage([lapseAfterTimeout(clock)], site);
    const deps = { ...makeDeps(clock), ...providerLookups(LIMITED) };
    const outcome = await initializePlayback(page, makeTuneProfile(), { playableVideoOptional: true, requestedUrl: STUB_URL }, deps).then((result) => result as unknown,
      (error: unknown) => error);

    assert.ok(outcome instanceof StreamLimitError, "the tune fails on the limit's error rather than keeping its channel");
    assert.ok((site.limitReads ?? 0) >= 1, "the page was read for the screen");
    assert.deepEqual(events, [], "the page is never classified or reloaded");
  });
});

describe("initializePlayback - a tune whose playable video is optional", () => {

  // The format string of the debug line a lapse the tune keeps its channel through writes, in place of the readiness warning.
  const OPTIONAL_LAPSE_LINE = "The video did not become playable within %s (%s), and the tune keeps the channel its selection reached.";

  beforeEach(async () => {

    classifyResult = { kind: "unknown" };
    events = [];
    phases = [];

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("ends at the channel its selection reached when the wait lapses on a page nothing blocks", async (t) => {

    // The native refresh needs the channel's manifest rather than its picture, and a player can idle with the channel's playlist already loaded. A lapse on a page
    // the classification does not recognize therefore keeps the selection's channel: no readiness warning, no reload, no playback step, the lapse at debug.
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const clock = new TestClock();
    const { page } = makeTunePage([lapseAfterTimeout(clock)]);
    const deps = { ...makeDeps(clock), selectChannel: async (): Promise<ChannelSelectorResult> => ({ directTune: true, success: true }) };
    const debugLines = (prefix: string): number => debug.mock.calls.filter((call) => String(call.arguments[1]).startsWith(prefix)).length;

    const result = await initializePlayback(page, makeTuneProfile(), { playableVideoOptional: true, requestedUrl: STUB_URL }, deps);

    assert.deepEqual(result, { context: page, directTune: true, playableLapsed: true }, "the tune resolves with the selection's direct-tune flag and the lapse");
    assert.deepEqual(readinessLines(warn.mock.calls), [], "no readiness warning is written");
    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === OPTIONAL_LAPSE_LINE).map((call) => call.arguments.slice(2)),
      [[ formatProseDuration(VIDEO_TIMEOUT), ELEMENT_PHRASE ]], "the lapse is written once at debug, naming the timeout and the phase");
    assert.deepEqual(events, ["classify"], "the page is classified and never reloaded");
    assert.equal(debugLines("Video ready"), 0, "no video is reported ready");
    assert.equal(debugLines("Playback ensured"), 0, "and playback is not ensured");
  });

  test("still fails a lapse on a sign-in wall when its playable video is optional", async (t) => {

    // The classification runs ahead of the option, so a page that shows why the video did not play still fails the tune with that page's actionable error.
    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "debug", () => undefined);

    classifyResult = { evidence: "a login form is present at stub-first-tune.test/signin", kind: "authWall" };

    const clock = new TestClock();
    const { page } = makeTunePage([lapseAfterTimeout(clock)]);

    await assert.rejects(initializePlayback(page, makeTuneProfile(), { playableVideoOptional: true, requestedUrl: STUB_URL }, makeDeps(clock)),
      { constructor: TuneFailureError, message: /needs you to log in/, reason: { kind: "signIn" } }, "the wall's actionable error is thrown, typed");

    assert.deepEqual(events, ["classify"], "the page is classified and never reloaded");
  });

  test("applies the player-path check to a tolerated lapse", async (t) => {

    // A lapse the tune keeps its channel through still answers for the page it stands on: a selector tune whose page sits off its provider's player path fails
    // exactly as a tune whose video played there would.
    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const address = "https://www.stub-first-tune.test/dashboard/home";
    const { page } = makeTunePage([lapseAfterTimeout(clock)], { address, landing: address, loadSettles: true, screen: "" });
    const deps = { ...makeDeps(clock), ...providerLookups(PATTERNED) };

    await assert.rejects(initializePlayback(page, makeTuneProfile(SELECTOR), { playableVideoOptional: true, requestedUrl: STUB_URL }, deps),
      { constructor: TuneFailureError, message: PLAYER_FAILURE, reason: { kind: "playerPage" } }, "the tune fails on the player page's own error, typed");
  });
});

describe("firstTuneReloadFits", () => {

  // The second pass on a profile with no iframe search: the reload under its ceiling, the second wait under the video timeout, and the playback allowance.
  const fit = { iframe: false, iframeInitDelayMs: 1500, iframeWaitMs: 11000, reloadCeilingMs: 10000, videoTimeoutMs: 11000 };

  test("fits a second pass that ends exactly at the bound and refuses one a millisecond past it", () => {

    const secondPass = 10000 + 11000 + POST_RELOAD_ALLOWANCE_MS;

    assert.equal(firstTuneReloadFits({ ...fit, boundMs: 45000, elapsedMs: 45000 - secondPass }), true, "a second pass ending at the bound fits");
    assert.equal(firstTuneReloadFits({ ...fit, boundMs: 45000, elapsedMs: 45001 - secondPass }), false, "one ending a millisecond past it does not");
  });

  test("counts the iframe search, a second video timeout and the init delay, where the profile has one", () => {

    const secondPass = 10000 + 11000 + 1500 + 11000 + POST_RELOAD_ALLOWANCE_MS;

    assert.equal(firstTuneReloadFits({ ...fit, boundMs: 45000, elapsedMs: 45000 - secondPass, iframe: true }), true, "the iframe search fits at the bound");
    assert.equal(firstTuneReloadFits({ ...fit, boundMs: 45000, elapsedMs: 45001 - secondPass, iframe: true }), false, "and not a millisecond past it");
  });

  test("counts the iframe wait at its own timeout, apart from the readiness wait's", () => {

    const secondPass = 10000 + 12000 + 1500 + 11000 + POST_RELOAD_ALLOWANCE_MS;
    const iframeFit = { ...fit, iframe: true, iframeWaitMs: 12000 };

    assert.equal(firstTuneReloadFits({ ...iframeFit, boundMs: 45000, elapsedMs: 45000 - secondPass }), true, "the longer iframe wait fits at the bound");
    assert.equal(firstTuneReloadFits({ ...iframeFit, boundMs: 45000, elapsedMs: 45001 - secondPass }), false, "and not a millisecond past it");
  });
});
