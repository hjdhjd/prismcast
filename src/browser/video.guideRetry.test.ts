/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.guideRetry.test.ts: Unit tests for the single in-tune selection retry in initializePlayback. A channel selection that failed because the guide surface
 * never rendered gets one reload and one more attempt; a selection that failed on a guide that did render gets none, because re-reading the same rendered guide
 * would fail the same way and spend the tune's budget doing it. A selection that failed on a site declaring a profile selection screen passes the screen first:
 * a pass that answered it selects once more in place of the reload, and a screen the pass could not answer ends the tune on its error.
 *
 * The rows drive initializePlayback through its VideoTuneDeps injection point, exactly as video.diagnosis.test.ts does, with a page stub that records what it was
 * asked to do. Two bounds are deliberate. Every profile here names a NON-guideGrid strategy except the narrowing row, which keeps these tests sensitive to the
 * typed signal rather than to any particular strategy name. And no row runs the tune to completion: the playback tail drives fullscreen sequencing and real
 * delays, so a row that needs the retry's success to be accepted asserts it through the step AFTER selection - a tune that reaches the video wait is a tune whose
 * selection was taken as successful, and a tune whose selection ultimately failed never gets there.
 */
import type { ChannelSelectionStrategy, ChannelSelectorResult, ResolvedSiteProfile } from "../types/index.ts";
import { TestClock, drainClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import type { BlockedPageClassification } from "./blockedPage.ts";
import { CONFIG } from "../config/index.ts";
import { LOG } from "../utils/index.ts";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "./profilePicker.ts";
import type { VideoTuneDeps } from "./video.ts";
import assert from "node:assert/strict";
import { initializePlayback } from "./video.ts";
import { makeDocumentResponse } from "../testing.helpers.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { systemClock } from "homebridge-plugin-utils";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";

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
const DISNEY_PICKER_URL = "https://www.disneyplus.com/select-profile";
const DISNEY_PIN_URL = "https://www.disneyplus.com/enter-pin";
const DISNEY_HOME_URL = "https://www.disneyplus.com/home";

// The name the first profile's tile reads as.
const PROFILE_NAME = "Alex";

// The warning a screen that cleared onto a locked profile's route writes and raises, in Disney+'s name.
const DISNEY_STAYED_OPEN = "Disney+'s profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked " +
  "profile the first one in your Disney+ account, or click any Disney+ channel's login icon in the channel table and choose another profile.";

/* The injected tune collaborators. Only selection and the overlay poll are reached: with no requested URL supplied, every failure path rethrows its own error
 * rather than routing through the blocked-page diagnosis, so the classifier and provider lookup stay unused. The profile selection screen rows supply a requested
 * URL, and with it a classifier and a clock of their own.
 */
const deps: VideoTuneDeps = {

  classifyBlockedPage: async (): Promise<never> => { throw new Error("The classifier is not reached without a requested URL."); },
  clock: systemClock,
  getProvidersForDomain: (): never[] => [],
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
 * pointer click's two page functions answer a laid-out link, its Live link wait and frame wait resolve, and the video wait is told from the link wait by its
 * selector. A row that plays a routed profile selection screen starts the page on it: the first profile's tile reads while the page is there, and a pointer
 * click there records the pick and lands the page where the route says. A document load moves the page to the address it loaded.
 * @param route - The routed screen the page starts on, when the row plays one.
 * @returns A stub page.
 */
function makeStubPage(route?: ScreenRoute): Page {

  let address = route?.screen ?? "https://www.stub-guide-retry.test/guide";

  return {

    evaluate: async (pageFunction: { name?: string; toString: () => string }): Promise<unknown> => {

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
    goto: async (url: string): Promise<unknown> => {

      pageEvents.push("goto");
      address = url;

      return makeDocumentResponse(200);
    },
    isClosed: (): boolean => false,
    mouse: {

      click: async (): Promise<void> => {

        if(route?.screen === address) {

          pageEvents.push("pick");
          address = route.landing;
        }
      }
    },
    reload: async (): Promise<unknown> => {

      pageEvents.push("reload");

      return null;
    },
    url: (): string => address,
    waitForFrame: async (): Promise<unknown> => undefined,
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

    await assert.rejects(initializePlayback(makeStubPage(), makeGuideProfile(), {}, deps), (error: unknown) => (error as Error).message === VIDEO_WAIT_FAILURE,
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
      (error: unknown) => (error as Error).message === "Channel selection failed: Spectrum guide grid did not load again.",
      "the tune fails carrying the retry's own reason");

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
      (error: unknown) => (error as Error).message === "Channel selection failed: Channel \"ESPN\" not found in Spectrum guide.",
      "the tune fails on the first attempt's reason");

    assert.equal(selectCalls, 1, "selection ran once");
    assert.deepEqual(pageEvents, [ "mute", "select" ], "nothing was reloaded");
  });

  test("declines a guide-grid failure that carries no guide-unavailable signal", async () => {

    /* The narrowing, asserted at the coordinator rather than by the absence of a provider's own wrapper. A guideGrid provider whose channel is simply not in the
     * rendered lineup gets no second attempt from this slot: it is the typed signal that decides, not the strategy the profile names. A blanket retry keyed on the
     * strategy would spend a full second selection here to fail at the same missing name.
     */
    selectResults = [{ reason: "Channel \"ESPN\" not found in the Hulu guide.", success: false }];

    await assert.rejects(initializePlayback(makeStubPage(), makeGuideProfile("guideGrid"), {}, deps),
      (error: unknown) => (error as Error).message === "Channel selection failed: Channel \"ESPN\" not found in the Hulu guide.",
      "a rendered-guide failure fails on its first attempt");

    assert.equal(selectCalls, 1, "the coordinator declined to re-run selection");
    assert.deepEqual(pageEvents, [ "mute", "select" ], "nothing was reloaded");
  });

  test("re-enters through the strategy's own route rather than reloading, for a profile whose provider owns its navigation", async () => {

    /* A reload asks the browser for the page's current URL, which for a provider that cannot be reached at that URL is the one request its route exists to
     * avoid - and the retry would spend the tune's single second attempt on it. So the retry goes back through the same entry a fresh navigation takes: the
     * provider's route loads its hub and clicks through to the guide, which the stub answers, so what the row observes is a document load filling the retry's
     * slot and the second selection running after it.
     */
    selectResults = [ { guideUnavailable: true, reason: "Hulu guide grid did not load.", success: false }, { success: true } ];

    await assert.rejects(initializePlayback(makeStubPage(), makeGuideProfile("guideGrid"), {}, deps),
      (error: unknown) => (error as Error).message === VIDEO_WAIT_FAILURE, "the tune moved past selection and stopped at the video wait");

    assert.equal(selectCalls, 2, "selection ran exactly twice");
    assert.deepEqual(pageEvents, [ "mute", "select", "goto", "mute", "select" ], "the retry loaded a document where a plain profile would have reloaded");
    assert.equal(pageEvents.filter((event) => event === "reload").length, 0, "and never asked the browser to reload the failing URL");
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
      { requestedUrl: DISNEY_URL }, makeScreenDeps(clock)), (error: unknown) => (error as Error).message === VIDEO_WAIT_FAILURE,
    "the tune moved past selection and stopped at the video wait");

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
      { requestedUrl: DISNEY_URL }, makeScreenDeps(clock)),
    (error: unknown) => (error as Error).message === "Channel selection failed: Disney+ live tiles did not render again.", "the tune fails on the second reason");

    await drainClock(clock);
    await rejection;

    assert.equal(selectCalls, 2, "selection ran exactly twice");
    assert.deepEqual(pageEvents, [ "mute", "select", "pick", "goto", "mute", "select", "classify" ], "the second failure was diagnosed, and nothing was reloaded");
  });

  test("ends the tune on the pass's error when the screen clears onto a locked profile, with no reload or diagnosis", async (t) => {

    // The guide-unavailable signal would earn a reload and the failure a diagnosis, but a locked profile is a fact neither can change.
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "info", () => undefined);

    selectResults = [{ guideUnavailable: true, reason: "Disney+ live tiles did not render.", success: false }];

    const clock = new TestClock();
    const rejection = assert.rejects(initializePlayback(makeStubPage({ landing: DISNEY_PIN_URL, screen: DISNEY_PICKER_URL }), makeGuideProfile("tileClick"),
      { requestedUrl: DISNEY_URL }, makeScreenDeps(clock)), (error: unknown) => (error instanceof ProfilePickerError) && (error.message === DISNEY_STAYED_OPEN),
    "the pass's error, carrying its warning, ends the tune");

    await drainClock(clock);
    await rejection;

    assert.equal(selectCalls, 1, "selection ran once");
    assert.deepEqual(pageEvents, [ "mute", "select", "pick" ], "the pass chose the first profile, and nothing was reloaded, loaded back or classified");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === DISNEY_STAYED_OPEN).length, 1, "the warning is written once");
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
    const mainFrame = {};

    const page = {

      evaluate: async (): Promise<unknown> => undefined,
      frames: (): unknown[] => [mainFrame],
      isClosed: (): boolean => false,
      mainFrame: (): unknown => mainFrame,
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
    const rejection = assert.rejects(running, (error: unknown) => (error as Error).message === VIDEO_WAIT_FAILURE,
      "the tune moved past the search and stopped at the video wait");

    await settle();
    assert.equal(clock.pending, 1, "the first cadence is parked on the injected clock, not on a global timer");

    await drainClock(clock);
    await rejection;

    /* The window affords one scan plus one per cadence: the ceiling is checked only after a scan, so the search keeps asking until a scan lands at or past
     * iframeInitDelay. That is Math.ceil(iframeInitDelay / 200) cadences of 200 ms each, and one more scan than that.
     */
    const cadences = Math.ceil(CONFIG.playback.iframeInitDelay / 200);

    assert.deepEqual(clock.requested, Array.from({ length: cadences }, () => 200), "every cadence the iframe window afforded was registered on the injected clock");
    assert.equal(clock.pending, 0, "nothing stayed registered on the clock once the search ended");

    const messages = debug.mock.calls.map((call) => String(call.arguments[1]));

    assert.ok(messages.some((m) => m.includes("falling back to the main page context")), "the search reported its fallback to the main page");
  });
});
