/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * playback.guideRetry.test.ts: Unit tests for the single in-tune selection retry in initializePlayback. A channel selection that failed because the guide surface
 * never rendered gets one reload and one more attempt; a selection that failed on a guide that did render gets none, because re-reading the same rendered guide
 * would fail the same way and spend the tune's budget doing it. A selection that failed on a site declaring a profile selection screen passes the screen first:
 * a pass that answered it selects once more in place of the reload, and a screen the pass could not answer ends the tune on its error. The later blocks follow the tune's
 * clock past the selection: the video-context search runs on the clock the deps carry, and the click-to-play wait runs on the shared page wait.
 *
 * The rows drive initializePlayback through its VideoTuneDeps injection point, exactly as blockedTune.test.ts does, with a page stub that records what it was
 * asked to do. Two bounds are deliberate. Every profile here names a NON-guideGrid strategy except the narrowing row, which keeps these tests sensitive to the
 * typed signal rather than to any particular strategy name. And no row runs the tune to completion: the playback tail drives fullscreen sequencing and real
 * delays, so a row that needs the retry's success to be accepted asserts it through the step AFTER selection - a tune that reaches the video wait is a tune whose
 * selection was taken as successful, and a tune whose selection ultimately failed never gets there.
 */

import type { ChannelSelectionStrategy, ChannelSelectorResult, ProviderModule, ResolvedSiteProfile } from "../../types/index.ts";
import { EvaluateTimeoutError, LOG, extractDomain, formatProseDuration, registerAbortController, runWithStreamContext, unregisterAbortController } from
  "../../utils/index.ts";
import { TestClock, drainClock, settle, waitUntil } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { isDocumentReadinessRead, makeDocumentResponse, makeFakePage, settleOnMockTimers } from "../../testing.helpers.ts";
import type { BlockedPageClassification } from "../signIn/blockedPage.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "../page/profilePicker.ts";
import { TuneFailureError } from "./tuneFailure.ts";
import type { VideoTuneDeps } from "./playback.ts";
import assert from "node:assert/strict";
import { documentReloadCeilingMs } from "../page/navigation.ts";
import { initializePlayback } from "./playback.ts";
import { isCaptureInfrastructureError } from "../../streaming/recovery/recovery.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { resolveSignInSubject } from "../../config/services/services.ts";
import { systemClock } from "homebridge-plugin-utils";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

// The teardown for the health store establishment each describe below holds, assigned by that describe's setup.
let disposeHealthStore: () => Promise<void>;

// The selection results each successive selectChannel call returns, and the page operations the stub recorded. Reset per row.
let selectResults: ChannelSelectorResult[] = [];
let selectCalls = 0;
let pageEvents: string[] = [];

// The failure the video wait raises once selection has been accepted. Reaching it is the signal that the tune got past selection.
const VIDEO_WAIT_FAILURE = "the video wait is where this row stops";

// The Disney+ addresses the profile selection screen rows run on: the live page the tune loaded, the screen the site routes to in its place, a locked profile's
// PIN prompt and the home page a pick lands on.
const DISNEY_URL = "https://www.disneyplus.com/browse/live";
const DISNEY_PICKER_URL = "https://www.disneyplus.com/profiles/select";
const DISNEY_PIN_URL = "https://www.disneyplus.com/enter-pin";
const DISNEY_HOME_URL = "https://www.disneyplus.com/home";

// The name the first profile's tile reads as.
const PROFILE_NAME = "Alex";

// The warning a screen that cleared onto a locked profile's route writes and raises, in Disney+'s name.
const DISNEY_STAYED_OPEN = "Disney+'s profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked " +
  "profile the first one in your Disney+ account, or click any Disney+ channel's login icon in the channel table and choose another profile.";

/* The injected tune collaborators. Only selection and the overlay poll are reached: with no requested URL supplied, every failure path rethrows its own error
 * rather than routing through the blocked-page diagnosis, so the classifier, the resolver and the provider lookups stay unused. The profile selection screen
 * rows supply a requested URL, and with it a classifier and a clock of their own.
 */
const deps: VideoTuneDeps = {

  classifyBlockedPage: async (): Promise<never> => { throw new Error("The classifier is not reached without a requested URL."); },
  clock: systemClock,
  getDomainConfig: (): undefined => undefined,
  getProviderForDomain: (): undefined => undefined,
  getProviderForSignIn: (): undefined => undefined,
  resolveSignInSubject,
  selectChannel: async (): Promise<ChannelSelectorResult> => {

    const result = selectResults[selectCalls] ?? { reason: "no scripted result", success: false };

    selectCalls++;
    pageEvents.push("select");

    return result;
  },
  startOverlayHandling: async (): Promise<void> => { /* The poll is not under test here. */ }
};

// A routed profile selection screen a row's page sits on when its selection runs.
interface ScreenRoute {

  // Where a pointer click on the screen's first profile lands the page.
  readonly landing: string;

  // The screen's address, where the page starts and where the first profile's tile reads.
  readonly screen: string;
}

/**
 * Builds the page stub the rows run against. The mute is an evaluate, the reload and the document load are each their own call, and the video wait rejects so the
 * tune stops at a step the rows can name - each recorded in order, which is what makes "reloaded once, then muted, then selected again" an observed sequence
 * rather than three separate counts. The calls a provider's own route makes on its way into its site are answered without being recorded, because the route's
 * internals are its own suite's subject and the rows here read only the retry's shape: the Hulu route's profile probe answers an account never prompted, its
 * pointer click's two page functions answer a laid-out link, its Live link wait and frame wait resolve, the page wait's read of the document's readiness
 * finds a parsed document, and the video wait is told from the link wait by its selector. A row that plays a routed profile selection screen starts the page
 * on it: the first profile's tile reads while the page is there, and a pointer click there records the pick and lands the page where the route says. A
 * document load moves the page to the address it loaded, and a load that settles its network is answered at once. A row can hold every load and reload open,
 * or fail each, in place of answering it.
 * @param route - The routed screen the page starts on, when the row plays one.
 * @param loads - How the page answers its loads and reloads: at once, never, or with a failure.
 * @returns A stub page.
 */
function makeStubPage(route?: ScreenRoute, loads: "answer" | "fail" | "hold" = "answer"): Page {

  let address = route?.screen ?? "https://www.stub-guide-retry.test/guide";

  // A held load never settles, and a failed one fails as a navigation the browser aborted.
  const unanswered = async (): Promise<never> => (loads === "hold") ? Promise.withResolvers<never>().promise : Promise.reject(new Error("net::ERR_ABORTED"));

  return {

    evaluate: async (pageFunction: { name?: string; toString: () => string }): Promise<unknown> => {

      // The page wait's read of the document's readiness finds a parsed document, and is none of the row's page events.
      if(isDocumentReadinessRead(pageFunction)) {

        return "complete";
      }

      switch(pageFunction.name) {

        case "locateSelectorCoordinate":

          return { x: 640, y: 40 };

        case "isSelectorAtPoint":

          return true;

        case "readProfilePickerOverlay":

          return { present: false };

        case "readProfilePickerTile":

          return (address === route?.screen) ? PROFILE_NAME : null;

        default:

          break;
      }

      pageEvents.push("mute");

      return undefined;
    },
    // The strategy's page preparation registers its new-document script before each load, which the stub accepts at once.
    evaluateOnNewDocument: async (): Promise<unknown> => ({ identifier: "script" }),
    goto: async (url: string): Promise<unknown> => {

      pageEvents.push("goto");

      if(loads !== "answer") {

        return unanswered();
      }

      address = url;

      return makeDocumentResponse(200);
    },
    isClosed: (): boolean => false,

    // A document load and a reload wait through the page wait, which listens to the page while it runs; the stub delivers no events, so a load answers when its
    // goto or reload does.
    mainFrame: (): unknown => ({ url: (): string => address }),
    mouse: {

      click: async (): Promise<void> => {

        if(route?.screen === address) {

          pageEvents.push("pick");
          address = route.landing;
        }
      }
    },
    off: (): void => { /* The stub delivers no page events. */ },
    on: (): void => { /* The stub delivers no page events. */ },
    reload: async (): Promise<unknown> => {

      pageEvents.push("reload");

      return (loads === "answer") ? null : unanswered();
    },
    url: (): string => address,
    waitForFrame: async (): Promise<unknown> => undefined,
    waitForNetworkIdle: async (): Promise<void> => { /* The network settles at once. */ },
    waitForSelector: async (selector: string): Promise<unknown> => {

      if(selector === "a[href=\"/live\"]") {

        return {};
      }

      throw new Error(VIDEO_WAIT_FAILURE);
    }
  } as unknown as Page;
}

/**
 * Builds a profile naming a provider strategy. Spectrum's is the default because the retry decision must not depend on which strategy a profile names, and a row
 * driving a strategy other than guideGrid can only pass on the strength of the typed signal.
 * @param strategy - The channel-selection strategy name to declare.
 * @returns The resolved profile.
 */
function makeGuideProfile(strategy: ChannelSelectionStrategy = "spectrumGrid"): ResolvedSiteProfile {

  return makeProfile({ channelSelection: { strategy }, channelSelector: "ESPN" });
}

/**
 * Builds the collaborators a profile selection screen row runs on: the shared ones over the row's clock, with a classifier that records its call in the page
 * events and reads the page as unknown, so a failure the diagnosis reaches rethrows as it was raised.
 * @param clock - The row's virtual clock.
 * @returns The deps.
 */
function makeScreenDeps(clock: TestClock): VideoTuneDeps {

  return {

    ...deps,
    classifyBlockedPage: async (): Promise<BlockedPageClassification> => {

      pageEvents.push("classify");

      return { kind: "unknown" };
    },
    clock
  };
}

describe("initializePlayback - the guide-unavailable retry", () => {

  beforeEach(async () => {

    pageEvents = [];
    selectCalls = 0;
    selectResults = [];

    // Establish the health store on a clock of its own, so any debounced health timer these paths schedule arms on virtual time rather than against a real data
    // directory after a row ends.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("reloads, re-mutes, and re-runs selection once when the guide never rendered", async () => {

    /* The incident this slot answers, at tune time: the rail or grid simply was not there. One reload, one re-mute, one more selection - and the retry's success
     * is accepted, which the tune reaching the video wait is what proves.
     */
    selectResults = [ { guideUnavailable: true, reason: "Spectrum guide grid did not load.", success: false }, { success: true } ];

    await assert.rejects(initializePlayback(makeStubPage(), makeGuideProfile(), {}, deps), { message: VIDEO_WAIT_FAILURE },
      "the tune moved past selection and stopped at the video wait");

    assert.equal(selectCalls, 2, "selection ran exactly twice");
    assert.deepEqual(pageEvents, [ "mute", "select", "reload", "mute", "select" ],
      "the tune muted, selected, reloaded, re-muted the reloaded page's autoplay, and selected again");
  });

  test("fails the tune when the retry finds no guide either", async () => {

    // One retry, not a loop. A guide that is still absent after a reload is a standing problem, and a second reload would only spend more of the establishment
    // budget arriving at the same answer.
    selectResults = [

      { guideUnavailable: true, reason: "Spectrum guide grid did not load.", success: false },
      { guideUnavailable: true, reason: "Spectrum guide grid did not load again.", success: false }
    ];

    await assert.rejects(initializePlayback(makeStubPage(), makeGuideProfile(), {}, deps),
      { message: "Channel selection failed: Spectrum guide grid did not load again." }, "the tune fails carrying the retry's own reason");

    assert.equal(selectCalls, 2, "selection ran exactly twice");
    assert.equal(pageEvents.filter((event) => event === "reload").length, 1, "the page was reloaded exactly once");
  });

  test("never reloads for a failure on a guide that did render", async () => {

    /* The negative half, and the reason the flag exists at all. A channel name that is not in a rendered lineup will not be there after a reload either, and the
     * reload plus a second selection is time the tune does not have. This row can only pass on the absence of the typed signal, because the strategy it names is
     * not one a strategy-keyed retry would have covered anyway.
     */
    selectResults = [{ reason: "Channel \"ESPN\" not found in Spectrum guide.", success: false }];

    await assert.rejects(initializePlayback(makeStubPage(), makeGuideProfile(), {}, deps),
      { message: "Channel selection failed: Channel \"ESPN\" not found in Spectrum guide." }, "the tune fails on the first attempt's reason");

    assert.equal(selectCalls, 1, "selection ran once");
    assert.deepEqual(pageEvents, [ "mute", "select" ], "nothing was reloaded");
  });

  test("fails a tune whose selection failed on a caught error with that error as the failure's cause", async () => {

    // The strategy states its failure in the reason for the log and hands back the error it caught, so the tune's failure reads what that error is, a time limit
    // of PrismCast's own here, by its type rather than from the reason's text.
    const lapse = new EvaluateTimeoutError(15000);

    selectResults = [{ cause: lapse, reason: "Failed to switch Xfinity channel: " + lapse.message, success: false }];

    await assert.rejects(initializePlayback(makeStubPage(), makeGuideProfile(), {}, deps), (error: unknown) => {

      assert.ok(error instanceof Error);
      assert.equal(error.message, "Channel selection failed: Failed to switch Xfinity channel: " + lapse.message, "the failure states the strategy's reason");
      assert.equal(error.cause, lapse, "and carries the error the strategy caught as its cause");
      assert.ok(isCaptureInfrastructureError(error), "so it reads as the time limit it carries");

      return true;
    }, "the tune fails on the selection");
  });

  test("declines a guide-grid failure that carries no guide-unavailable signal", async () => {

    /* The narrowing, asserted at the coordinator rather than by the absence of a provider's own wrapper. A guideGrid provider whose channel is simply not in the
     * rendered lineup gets no second attempt from this slot: it is the typed signal that decides, not the strategy the profile names. A blanket retry keyed on the
     * strategy would spend a full second selection here to fail at the same missing name.
     */
    selectResults = [{ reason: "Channel \"ESPN\" not found in the Hulu guide.", success: false }];

    await assert.rejects(initializePlayback(makeStubPage(), makeGuideProfile("guideGrid"), {}, deps),
      { message: "Channel selection failed: Channel \"ESPN\" not found in the Hulu guide." }, "a rendered-guide failure fails on its first attempt");

    assert.equal(selectCalls, 1, "the coordinator declined to re-run selection");
    assert.deepEqual(pageEvents, [ "mute", "select" ], "nothing was reloaded");
  });

  test("answers a selection the guide lists as outside the plan with the plan's refusal, reloading nothing and reaching no classifier", async (t) => {

    /* The guide said why the channel will not play: it lists the channel as outside the account's plan. So the tune answers the plan's refusal naming the
     * provider whose page it stands on, found by the page's domain as the player-page check finds it, rather than reloading a guide that rendered or reading the
     * page for a wall. The classifier records its call, so a diagnosis that ran would show in the page events.
     */
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const domains: string[] = [];
    const page = makeStubPage();
    const planDeps: VideoTuneDeps = {

      ...deps,
      classifyBlockedPage: async (): Promise<BlockedPageClassification> => {

        pageEvents.push("classify");

        return { kind: "unknown" };
      },
      getProviderForDomain: (domain: string): ProviderModule => {

        domains.push(domain);

        return { label: "Case Networks" } as ProviderModule;
      }
    };

    selectResults = [{ outsidePlan: true, reason: "Channel ESPN is outside the TV provider plan Case Networks is linked through.", success: false }];

    await assert.rejects(initializePlayback(page, makeGuideProfile(), { requestedUrl: page.url() }, planDeps), (error: unknown) => {

      assert.ok(error instanceof TuneFailureError, "the refusal is typed");
      assert.equal(error.message, "Tune failed: Case Networks is linked, but your TV provider's plan doesn't include this channel.", "naming the provider");
      assert.deepEqual(error.reason, { kind: "refused", phrase: "is linked, but your TV provider's plan doesn't include this channel" },
        "a refusal carrying the plan's phrase");

      return true;
    }, "the tune fails on the plan's refusal");

    assert.deepEqual(domains, [extractDomain(page.url())], "the provider was looked up once, by the page's domain");
    assert.deepEqual(pageEvents, [ "mute", "select" ], "nothing was reloaded, selected again or classified");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "The tune failed because %s %s.", "Case Networks",
      "is linked, but your TV provider's plan doesn't include this channel" ]], "and it warned once");
  });

  test("re-enters through the strategy's own route rather than reloading, for a profile whose provider owns its navigation", async () => {

    /* A reload asks the browser for the page's current URL, which for a provider that cannot be reached at that URL is the one request its route exists to
     * avoid - and the retry would spend the tune's single second attempt on it. So the retry goes back through the same entry a fresh navigation takes: the
     * provider's route loads its hub and clicks through to the guide, which the stub answers, so what the row observes is a document load filling the retry's
     * slot and the second selection running after it.
     */
    selectResults = [ { guideUnavailable: true, reason: "Hulu guide grid did not load.", success: false }, { success: true } ];

    await assert.rejects(initializePlayback(makeStubPage(), makeGuideProfile("guideGrid"), {}, deps), { message: VIDEO_WAIT_FAILURE },
      "the tune moved past selection and stopped at the video wait");

    assert.equal(selectCalls, 2, "selection ran exactly twice");
    assert.deepEqual(pageEvents, [ "mute", "select", "goto", "mute", "select" ], "the retry loaded a document where a plain profile would have reloaded");
    assert.equal(pageEvents.filter((event) => event === "reload").length, 0, "and never asked the browser to reload the failing URL");
  });

  test("goes on with the page as it stands when the reload gives up at the navigation timeout, warning once", async (t) => {

    /* A reload that never finishes is waited on up to the navigation timeout, the ceiling the first tune's reload forecast reads, and the player may well be
     * present on the page as it stands, so the tune warns and selects again. The stub raises no page events, so the reload's page wait runs to its ceiling on
     * the runner's mock timers.
     */
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const warn = t.mock.method(LOG, "warn", () => undefined);

    selectResults = [ { guideUnavailable: true, reason: "Spectrum guide grid did not load.", success: false }, { success: true } ];

    await assert.rejects(settleOnMockTimers(initializePlayback(makeStubPage(undefined, "hold"), makeGuideProfile(), {}, deps), { stepMs: 500, timers: t.mock.timers }),
      { message: VIDEO_WAIT_FAILURE }, "the tune moved past selection and stopped at the video wait");

    const reloadWarnings = warn.mock.calls.filter((call) => call.arguments[0] === "Page reload stopped waiting: %s.").map((call) => String(call.arguments[1]));

    assert.deepEqual(pageEvents, [ "mute", "select", "reload", "mute", "select" ], "the tune reloaded once and selected again on the page as it stood");
    assert.equal(reloadWarnings.length, 1, "with one warning");
    assert.ok(reloadWarnings[0]?.startsWith("The wait for the page to reload reached its " +
      formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit"), "naming the reload's give-up at the navigation timeout");
  });

  test("bounds a provider route's reload at the navigation timeout too, going on as a plain reload does when it gives up", async (t) => {

    // HBO Max re-enters through its navigator, whose load takes the reload's ceiling rather than the default one, and whose give-up the tune goes on past.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const warn = t.mock.method(LOG, "warn", () => undefined);

    selectResults = [ { guideUnavailable: true, reason: "HBO channel rail not found on /channels.", success: false }, { success: true } ];

    await assert.rejects(settleOnMockTimers(initializePlayback(makeStubPage(undefined, "hold"), makeGuideProfile("hboGrid"), {}, deps),
      { stepMs: 500, timers: t.mock.timers }), { message: VIDEO_WAIT_FAILURE }, "the tune moved past selection and stopped at the video wait");

    const reloadWarnings = warn.mock.calls.filter((call) => call.arguments[0] === "Page reload stopped waiting: %s.").map((call) => String(call.arguments[1]));

    assert.deepEqual(pageEvents, [ "mute", "select", "goto", "mute", "select" ], "the route loaded once in the reload's place and selection ran again");
    assert.equal(reloadWarnings.length, 1, "with one warning");
    assert.match(reloadWarnings[0] ?? "", new RegExp("to load reached its " + formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit"),
      "naming the route's load given up at the navigation timeout");
  });

  test("reloads a network-idle profile to its main frame's DOMContentLoaded and then its settle, where a load of that profile ends", async (t) => {

    /* A network-idle page may hold its load event back while its connections stay busy, so its reload ends where its load does: at the main frame's own
     * DOMContentLoaded, then one bounded settle. The page double holds the reload itself open, so only that readiness lets the tune select again. The page
     * wait's timers sit on the runner's mock timers, which the row never moves, so no give-up can stand in for the readiness.
     */
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    selectResults = [ { guideUnavailable: true, reason: "Thumbnail row did not load.", success: false }, { success: true } ];

    const fake = makeFakePage({ onEvaluate: (call) => { call.resolve(undefined); }, onReload: () => { pageEvents.push("reload"); },
      onWaitForNetworkIdle: (call) => { pageEvents.push("settle"); call.resolve(undefined); },
      onWaitForSelector: (call) => { call.reject(new Error(VIDEO_WAIT_FAILURE)); } });
    const profile = makeProfile({ channelSelection: { strategy: "thumbnailRow" }, channelSelector: "ESPN", waitForNetworkIdle: true });
    let outcome: unknown = "pending";

    initializePlayback(fake.page, profile, {}, deps).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });

    for(let turn = 0; (turn < 50) && !pageEvents.includes("reload"); turn++) {

      // eslint-disable-next-line no-await-in-loop -- Each turn lets the tune run up to its next page call before the events are read again.
      await settle();
    }

    assert.deepEqual(pageEvents, [ "select", "reload" ], "precondition: the guide retry reloaded the page, the reload held open");

    fake.commitNavigation();
    fake.reportLifecycle("domcontentloaded");

    for(let turn = 0; (turn < 50) && (outcome === "pending"); turn++) {

      // eslint-disable-next-line no-await-in-loop -- Each turn lets the tune run up to its next page call before the outcome is read again.
      await settle();
    }

    assert.deepEqual(pageEvents, [ "select", "reload", "settle", "select" ],
      "the reload ended at the main frame's DOMContentLoaded and one settle, and selection ran again");
    assert.equal((outcome as Error).message, VIDEO_WAIT_FAILURE, "and the tune went on to the video wait");
  });

  test("fails the tune on a reload that fails other than by giving up", async () => {

    // Only a give-up is a page worth going on with; a reload the browser aborted leaves the tune with its own failure.
    selectResults = [ { guideUnavailable: true, reason: "Spectrum guide grid did not load.", success: false }, { success: true } ];

    await assert.rejects(initializePlayback(makeStubPage(undefined, "fail"), makeGuideProfile(), {}, deps), { message: "net::ERR_ABORTED" },
      "the reload's own failure leaves the tune");

    assert.deepEqual(pageEvents, [ "mute", "select", "reload" ], "with no second selection");
  });

  test("goes on with the page as it stands when Hulu's re-entry never shows its Live link, its route given up at the reload's ceiling on the tune's clock",
    async (t) => {

      /* A reload hands Hulu's route the reload's ceiling and the tune's clock, and the route runs inside them, so its link wait gives up as the ceiling arrives on
       * the tune's own clock. A reload whose route gave up on a wait goes on as a reload's own give-up does, warning once with the route's lapse, and the tune
       * selects again on the hub as it stands. The tune runs on a virtual clock no other timer shares, so only the tune's clock can end the link's wait.
       */
      const warn = t.mock.method(LOG, "warn", () => undefined);
      const clock = new TestClock();
      const page = Object.assign(makeStubPage(), { waitForSelector: async (selector: string): Promise<unknown> => (selector === "a[href=\"/live\"]") ?
        Promise.withResolvers<never>().promise : Promise.reject(new Error(VIDEO_WAIT_FAILURE)) });
      const reloadWarnings = (): string[] => warn.mock.calls.filter((call) => call.arguments[0] === "Page reload stopped waiting: %s.")
        .map((call) => String(call.arguments[1]));
      let outcome: unknown = "pending";

      selectResults = [ { guideUnavailable: true, reason: "Hulu guide grid did not load.", success: false }, { success: true } ];

      initializePlayback(page, makeGuideProfile("guideGrid"), {}, { ...deps, clock }).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });

      await waitUntil(() => pageEvents.includes("goto") && (clock.pending > 0), { description: "the reloaded route to arm its link wait on the tune's clock" });
      clock.advance(documentReloadCeilingMs() - 1);
      await settle();

      assert.deepEqual(reloadWarnings(), [], "the route holds its link wait up to the reload's ceiling");

      clock.advance(1);
      await waitUntil(() => outcome !== "pending", { description: "the tune to settle" });

      assert.deepEqual(reloadWarnings(), ["Hulu's Live TV hub did not route to the live guide: The wait for Hulu's Live link reached its " +
        formatProseDuration(documentReloadCeilingMs(), { beforeNoun: true }) + " limit; the page showed no activity"],
      "where the route gave up and the reload warned once with its lapse, which names the one limit that ended it");
      assert.deepEqual(pageEvents, [ "mute", "select", "goto", "mute", "select" ], "after the route's one hub load, selecting again on the hub as it stood");
      assert.equal((outcome as Error).message, VIDEO_WAIT_FAILURE, "and the tune went on to the video wait");
    });

  test("leaves on the stream's own reason, with no warning or reload, when the tune's stream ended its guide wait", async (t) => {

    // A guide wait the stream ended answers as a guide that never rendered, but the stream's end says nothing about the page, so the retry would only reload a
    // page nobody is waiting on and fail its second selection at once. The stream ends as termination ends it, its controller aborted and then unregistered.
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const stream = new AbortController();
    const streamDeps: VideoTuneDeps = { ...deps, selectChannel: async (): Promise<ChannelSelectorResult> => {

      selectCalls++;
      pageEvents.push("select");
      stream.abort();
      unregisterAbortController("guide-retry-stream");

      return { guideUnavailable: true, reason: "Spectrum guide grid did not load.", success: false };
    } };

    registerAbortController("guide-retry-stream", stream);
    t.after(() => { unregisterAbortController("guide-retry-stream"); });

    await assert.rejects(runWithStreamContext({ streamId: "guide-retry-stream" }, async () => initializePlayback(makeStubPage(), makeGuideProfile(), {}, streamDeps)),
      { name: "AbortError" }, "the tune leaves on the stream's own reason");

    assert.deepEqual(pageEvents, [ "mute", "select" ], "with no reload and no second selection");
    assert.equal(warn.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Channel selection failed because the guide did not render")).length, 0,
      "and no guide-retry warning");
  });
});

describe("initializePlayback - a profile selection screen after a failed selection", () => {

  beforeEach(async () => {

    pageEvents = [];
    selectCalls = 0;
    selectResults = [];

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("passes the screen in place of the reload, then mutes and selects once more", async (t) => {

    /* Disney+ routes to its profile selection screen in the guide's place, so the selection fails, here carrying the guide-unavailable signal a reload would
     * answer. The pass answers the screen first: it chooses the first profile and loads the requested page back, and the second selection runs there with no
     * reload. The tune reaching the video wait, whose failure the row's classifier reads as unknown, proves the second selection was taken.
     */
    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", () => undefined);

    selectResults = [ { guideUnavailable: true, reason: "Disney+ live tiles did not render.", success: false }, { success: true } ];

    const clock = new TestClock();
    const rejection = assert.rejects(initializePlayback(makeStubPage({ landing: DISNEY_HOME_URL, screen: DISNEY_PICKER_URL }), makeGuideProfile("tileClick"),
      { requestedUrl: DISNEY_URL }, makeScreenDeps(clock)), { message: VIDEO_WAIT_FAILURE }, "the tune moved past selection and stopped at the video wait");

    await drainClock(clock);
    await rejection;

    assert.equal(selectCalls, 2, "selection ran exactly twice");
    assert.deepEqual(pageEvents, [ "mute", "select", "pick", "goto", "mute", "select", "classify" ],
      "the pass chose the first profile and loaded the page back, the tune muted and selected again with no reload, and only the video wait was classified");
  });

  test("runs no guide retry after a pass, even when the second selection finds no guide either", async (t) => {

    // The pass's second selection takes the guide retry's place rather than preceding it, so a second failure that would earn a reload is diagnosed as it
    // stands.
    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", () => undefined);

    selectResults = [

      { guideUnavailable: true, reason: "Disney+ live tiles did not render.", success: false },
      { guideUnavailable: true, reason: "Disney+ live tiles did not render again.", success: false }
    ];

    const clock = new TestClock();
    const rejection = assert.rejects(initializePlayback(makeStubPage({ landing: DISNEY_HOME_URL, screen: DISNEY_PICKER_URL }), makeGuideProfile("tileClick"),
      { requestedUrl: DISNEY_URL }, makeScreenDeps(clock)), { message: "Channel selection failed: Disney+ live tiles did not render again." },
    "the tune fails on the second reason");

    await drainClock(clock);
    await rejection;

    assert.equal(selectCalls, 2, "selection ran exactly twice");
    assert.deepEqual(pageEvents, [ "mute", "select", "pick", "goto", "mute", "select", "classify" ], "the second failure was diagnosed, and nothing was reloaded");
  });

  test("leaves on the stream's reason, with no guide retry, when the stream stops as the screen clears onto the return address", async (t) => {

    /* Disney+ routes to its profile selection screen in the guide's place, and here a pick lands the page back on the address the tune loaded. A stream that
     * stops during the read finding the screen cleared there leaves the pass answering absent, as a pass whose stream stopped does, so the failed selection
     * meets the guide retry with its stream ended. The stream ends as termination ends it, its controller aborted and then unregistered, so only a check
     * holding the signal from the tune's start reads the stop.
     */
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const stream = new AbortController();
    const streamId = "guide-retry-screen-stream";
    const page = makeStubPage({ landing: DISNEY_URL, screen: DISNEY_PICKER_URL });
    const readAddress = page.url.bind(page);

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", () => undefined);

    // The first read of the page's address that finds it on the return address, which is the pass's read of the screen clearing, stops the stream.
    Object.assign(page, { url: (): string => {

      const address = readAddress();

      if((address === DISNEY_URL) && !stream.signal.aborted) {

        stream.abort();
        unregisterAbortController(streamId);
      }

      return address;
    } });

    selectResults = [{ guideUnavailable: true, reason: "Disney+ live tiles did not render.", success: false }];

    registerAbortController(streamId, stream);
    t.after(() => { unregisterAbortController(streamId); });

    const clock = new TestClock();
    const rejection = assert.rejects(runWithStreamContext({ streamId }, async () => initializePlayback(page, makeGuideProfile("tileClick"),
      { requestedUrl: DISNEY_URL }, makeScreenDeps(clock))), (error: unknown) => error === stream.signal.reason, "the tune leaves on the stream's reason");

    await drainClock(clock);
    await rejection;

    assert.ok(stream.signal.aborted, "precondition: the stream stopped as the screen cleared");
    assert.deepEqual(pageEvents, [ "mute", "select", "pick" ], "the pass chose the first profile, and nothing was reloaded, selected again or classified");
    assert.equal(warn.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Channel selection failed because the guide did not render")).length, 0,
      "and no guide-retry warning");
  });

  test("ends the tune on the pass's error when the screen clears onto a locked profile, with no reload or diagnosis", async (t) => {

    // The guide-unavailable signal would earn a reload and the failure a diagnosis, but a locked profile is a fact neither can change.
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", () => undefined);

    selectResults = [{ guideUnavailable: true, reason: "Disney+ live tiles did not render.", success: false }];

    const clock = new TestClock();
    const rejection = assert.rejects(initializePlayback(makeStubPage({ landing: DISNEY_PIN_URL, screen: DISNEY_PICKER_URL }), makeGuideProfile("tileClick"),
      { requestedUrl: DISNEY_URL }, makeScreenDeps(clock)), { constructor: ProfilePickerError, message: DISNEY_STAYED_OPEN },
    "the pass's error, carrying its warning, ends the tune");

    await drainClock(clock);
    await rejection;

    assert.equal(selectCalls, 1, "selection ran once");
    assert.deepEqual(pageEvents, [ "mute", "select", "pick" ], "the pass chose the first profile, and nothing was reloaded, loaded back or classified");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === DISNEY_STAYED_OPEN).length, 1, "the warning is written once");
  });

  test("ends a tune under its stream on the pass's error when the screen stays past a 5 second Video Timeout, with no reload or guide retry", async (t) => {

    /* Under its stream the pass's waits on the screen keep their own ceilings whatever the Video Timeout, so a screen that stays after its first profile's
     * press fails the pass on its warning. The guide-unavailable signal would earn the guide retry, whose reload meets the same screen, so the tune ends on the
     * pass's error instead, with no retry warning naming a guide that never rendered.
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

    selectResults = [{ guideUnavailable: true, reason: "Disney+ live tiles did not render.", success: false }];

    const clock = new TestClock();
    const rejection = assert.rejects(runWithStreamContext({ streamId: "screen-stream" }, async () => initializePlayback(makeStubPage({ landing: DISNEY_PICKER_URL,
      screen: DISNEY_PICKER_URL }), makeGuideProfile("tileClick"), { requestedUrl: DISNEY_URL }, makeScreenDeps(clock))),
    { constructor: ProfilePickerError, message: DISNEY_STAYED_OPEN }, "the pass's error, carrying its warning, ends the tune");

    await drainClock(clock);
    await rejection;

    assert.equal(selectCalls, 1, "selection ran once");
    assert.deepEqual(pageEvents, [ "mute", "select", "pick" ], "the pass chose the first profile, and nothing was reloaded, loaded back or classified");
    assert.equal(warn.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Channel selection failed because the guide did not render")).length, 0,
      "no guide-retry warning");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === DISNEY_STAYED_OPEN).length, 1, "the pass's warning is written once");
  });

  test("lets a profile screen's error the selection raised leave the tune with no pass, retry or diagnosis", async () => {

    /* A strategy or a navigator that met the screen itself raises the pass's error, which the selection call passes up. The page still sits on the screen, so
     * a pass run here would pick, and a reload or a diagnosis would record itself: none does.
     */
    const screenError = new ProfilePickerError(DISNEY_STAYED_OPEN);
    const clock = new TestClock();
    const raising: VideoTuneDeps = {

      ...makeScreenDeps(clock),
      selectChannel: async (): Promise<ChannelSelectorResult> => {

        selectCalls++;
        pageEvents.push("select");

        throw screenError;
      }
    };

    const rejection = assert.rejects(initializePlayback(makeStubPage({ landing: DISNEY_HOME_URL, screen: DISNEY_PICKER_URL }), makeGuideProfile("tileClick"),
      { requestedUrl: DISNEY_URL }, raising), (error: unknown) => error === screenError, "the selection's error leaves the tune by reference");

    // The clock is drained so a pass that ran here would finish its click and record itself rather than hold the row open.
    await drainClock(clock);
    await rejection;

    assert.equal(selectCalls, 1, "selection ran once");
    assert.deepEqual(pageEvents, [ "mute", "select" ], "no pass, reload or diagnosis ran");
  });
});

describe("initializePlayback - the tune's clock reaches the video-context search", () => {

  beforeEach(async () => {

    pageEvents = [];
    selectCalls = 0;
    selectResults = [];

    // Establish the health store on a clock of its own, so any debounced health timer these paths schedule arms on virtual time rather than against a real data
    // directory after a row ends.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  test("parks the search's cadence on the clock the deps carry and falls back to the main page at the ceiling", async (t) => {

    /* The search is the one tune step whose pacing a row can observe end to end: an iframe-handling profile sends it scanning, a frame list holding only the main
     * frame makes every scan a miss, and the ceiling is the configured iframe delay. Driving it through a TestClock in the deps is what proves the orchestrator's
     * clock reaches the search rather than the search reaching for the system clock - a global timer would leave this clock empty and the drain would step nothing.
     */
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const clock = new TestClock();

    // A sentinel main frame: page.frames() answers only this, and page.mainFrame() answers the same object, so every scan skips it and finds no video anywhere.
    // The iframe wait, the search and the video wait run through the shared page wait, which listens to the page while it runs; the stub delivers no events.
    const mainFrame = {};

    const page = {

      evaluate: async (): Promise<unknown> => undefined,
      frames: (): unknown[] => [mainFrame],
      isClosed: (): boolean => false,
      mainFrame: (): unknown => mainFrame,
      off: (): void => { /* The stub delivers no page events. */ },
      on: (): void => { /* The stub delivers no page events. */ },
      url: (): string => "https://www.stub-guide-retry.test/embedded",
      waitForSelector: async (selector: string): Promise<unknown> => {

        // The iframe wait ahead of the search resolves; the readiness wait that follows the fallback is where this row stops.
        if(selector === "video") {

          throw new Error(VIDEO_WAIT_FAILURE);
        }

        return {};
      }
    } as unknown as Page;

    const running = initializePlayback(page, makeProfile({ needsIframeHandling: true }), { skipChannelSelection: true }, { ...deps, clock });
    const rejection = assert.rejects(running, { message: VIDEO_WAIT_FAILURE }, "the tune moved past the search and stopped at the video wait");

    await settle();
    assert.ok(clock.requested.includes(200), "the first cadence is parked on the injected clock, not on a global timer");
    assert.ok(clock.requested.includes(CONFIG.playback.iframeInitDelay), "and so is the search's window, the page wait's own timers on the same clock");

    await drainClock(clock);
    await rejection;

    /* The search scans once and then once per cadence until its window, the iframe delay, ends it: Math.ceil(iframeInitDelay / 200) cadences of 200 ms each,
     * the last of them cut short by the window.
     */
    const cadences = Math.ceil(CONFIG.playback.iframeInitDelay / 200);

    assert.equal(clock.requested.filter((ms) => ms === 200).length, cadences, "every cadence the iframe window afforded was registered on the injected clock");
    assert.equal(clock.pending, 0, "nothing stayed registered on the clock once the search ended");

    const messages = debug.mock.calls.map((call) => String(call.arguments[1]));

    assert.ok(messages.some((m) => m.includes("falling back to the main page context")), "the search reported its fallback to the main page");
  });
});

describe("initializePlayback - the click-to-play wait on the shared page wait", () => {

  // The format string of the warning a click-to-play target that never appears writes, before the tune goes on to its video wait.
  const CLICK_WARNING = "Could not click %s to initiate playback: %s.";

  // The stream the stream-end row runs under.
  const CLICK_STREAM = "click-to-play-stream";

  beforeEach(async () => {

    disposeHealthStore = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  /**
   * Starts a click-to-play tune whose click target never appears and whose video wait rejects, on the row's clock.
   * @param clock - The row's virtual clock.
   * @param streamId - The stream the tune runs under, when the row names one.
   * @returns The tune's outcome reader.
   */
  function startTune(clock: TestClock, streamId?: string): () => unknown {

    const fake = makeFakePage({

      clock,
      documentReadyState: "complete",
      onEvaluate: (call): void => { call.resolve(undefined); },
      onWaitForSelector: (call): void => {

        if(call.args[0] === "video") {

          call.reject(new Error(VIDEO_WAIT_FAILURE));
        }
      }
    });
    const tune = async (): Promise<unknown> => initializePlayback(fake.page, makeProfile({ clickSelector: "button.play", clickToPlay: true }),
      { skipChannelSelection: true }, { ...deps, clock });
    let outcome: unknown = "pending";

    ((streamId === undefined) ? tune() : runWithStreamContext({ streamId }, tune)).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });

    return (): unknown => outcome;
  }

  test("holds the click target's wait for the video timeout on the tune's clock, then warns it could not click and goes on to the video wait", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const outcome = startTune(clock);

    await settle();
    clock.advance(CONFIG.streaming.videoTimeout - 1);
    await settle();

    assert.equal(outcome(), "pending", "the click target's wait holds for the video timeout");

    clock.advance(1);
    await settle();

    const clickWarnings = warn.mock.calls.filter((call) => call.arguments[0] === CLICK_WARNING);

    assert.equal((outcome() as Error).message, VIDEO_WAIT_FAILURE, "then the tune goes on to its video wait");
    assert.equal(clickWarnings.length, 1, "having warned once that it could not click");
    assert.equal(clickWarnings.at(0)?.arguments[1], "button.play", "naming the target");
    assert.match(String(clickWarnings.at(0)?.arguments[2]), /the click-to-play target button\.play reached its \d+ second limit/, "and the page wait's give-up");
  });

  test("ends the click target's wait at once when the stream ends, and the tune ends with the stream", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const stream = new AbortController();

    registerAbortController(CLICK_STREAM, stream);
    t.after(() => { unregisterAbortController(CLICK_STREAM); });

    const clock = new TestClock();
    const outcome = startTune(clock, CLICK_STREAM);

    await settle();
    clock.advance(1000);
    stream.abort(new Error("The stream ended."));
    await settle();

    assert.equal((outcome() as Error).message, "The stream ended.", "the tune ends with the stream's reason");
    assert.equal(clock.now(), 1000, "at once, well ahead of the video timeout");
    assert.equal(warn.mock.calls.find((call) => call.arguments[0] === CLICK_WARNING)?.arguments[2], "The stream ended",
      "the click step's own answer, its warning, carrying the stream's reason as the warning formats it");
  });

  test("waits for the click target in the frame the video context found, while the wait watches the page around it", async (t) => {

    /* An iframe profile's video context is the player's frame, and its click-to-play target renders there. The page never shows the target and the frame shows
     * it at once, so a wait that read the page would hold to the video timeout and warn, while the frame's wait lets the tune click and go on without the
     * clock moving. The frame search finds the frame on its first scan.
     */
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const frameEvents: string[] = [];
    const mainFrame = {};
    const playerFrame = {

      click: async (selector: string): Promise<void> => { frameEvents.push("click " + selector); },
      evaluate: async (): Promise<unknown> => true,
      page: (): Page => page,
      waitForSelector: async (selector: string): Promise<unknown> => {

        frameEvents.push("wait " + selector);

        if(selector === "video") {

          throw new Error(VIDEO_WAIT_FAILURE);
        }

        return {};
      }
    };
    const page = {

      evaluate: async (): Promise<unknown> => undefined,
      frames: (): unknown[] => [ mainFrame, playerFrame ],
      isClosed: (): boolean => false,
      mainFrame: (): unknown => mainFrame,
      off: (): void => { /* The stub delivers no page events. */ },
      on: (): void => { /* The stub delivers no page events. */ },
      url: (): string => "https://www.stub-guide-retry.test/embedded",
      waitForSelector: async (selector: string): Promise<unknown> => (selector === "iframe") ? {} : Promise.withResolvers<never>().promise
    } as unknown as Page;
    const profile = makeProfile({ clickSelector: "button.play", clickToPlay: true, needsIframeHandling: true });
    let outcome: unknown = "pending";

    initializePlayback(page, profile, { skipChannelSelection: true }, { ...deps, clock }).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });

    for(let turn = 0; (turn < 50) && (outcome === "pending"); turn++) {

      // eslint-disable-next-line no-await-in-loop -- Each turn lets the tune run up to its next page call before the outcome is read again.
      await settle();
    }

    assert.equal((outcome as Error).message, VIDEO_WAIT_FAILURE, "the tune clicked through to its video wait without the clock moving");
    assert.deepEqual(frameEvents.filter((event) => event.endsWith("button.play")), [ "wait button.play", "click button.play" ],
      "the target was waited for and clicked in the player's frame");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === CLICK_WARNING).length, 0, "with no warning that it could not click");
  });
});
