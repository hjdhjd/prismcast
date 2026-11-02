/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.staticCapture.test.ts: Unit tests asserting contracts of createPageWithCapture: that it launches a bounded staticCapture overlay poll for static-capture profiles
 * and only for those; that it brings the browser window on screen, emulates the capture surface, and installs the activation heal before it acquires capture, with the
 * fullscreen watch after the heal on a profile that requests the video's fullscreen and the stream page's event logging after them, re-affirming that surface once the
 * capture is acquired; that its open carries the stream's signal, so a stream ended while the open waits for its turn adopts no page and a replacement whose stream
 * ends mid-turn has the page closed by its own unwind; and that the capture it acquires runs at the stream's settings, its bitrates and bitrate mode, its frame rate
 * on both bounds, its keyframe interval and its shed bound, whatever the running configuration holds. createPageWithCapture composes on the browser boundary through
 * its CreatePageWithCaptureDeps collaborators, so the test drives it with a stub browser (no Chrome launch), a recording acquisition answering with a PassThrough
 * capture stream (no capture extension), a recording overlay poll, a recording window sync, a recording surface emulation, and recording surface re-affirmation steps,
 * while the real pipeline runs everything else. The stub page is shaped so the static branch completes: injectVideoSelector uses only evaluateOnNewDocument (a no-op
 * here), createCaptureSession merely wraps the injected PassThrough, and skipManifestInterception avoids the CDP interceptor, leaving the static branch (page.goto then
 * the staticCapture poll) as the only pipeline the call exercises. The remaining browser calls (registerManagedPage, unregisterManagedPage) run real: they mutate an
 * in-process page set, so they are inert against the stub.
 */
import type { Browser, CDPSession, Page } from "puppeteer-core";
import type { CaptureStream, CaptureStreamOptions } from "../browser/tabCapture.ts";
import { beforeEach, describe, test } from "node:test";
import { CONFIG } from "../config/index.ts";
import type { CreatePageWithCaptureDeps } from "./setup.ts";
import { DOCUMENT_LOAD_CEILING_MS } from "../browser/navigation.ts";
import type { OpenSharedWindowTabContext } from "../browser/tabSelection.ts";
import { PassThrough } from "node:stream";
import type { PixelSize } from "../types/index.ts";
import type { StartOverlayHandlingOptions } from "../browser/consent.ts";
import type { VideoClock } from "../capture/index.ts";
import assert from "node:assert/strict";
import { createPageWithCapture } from "./setup.ts";
import { getCaptureCodecString } from "./codec.ts";
import { isPageWaitError } from "../browser/pageWait.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import { settle } from "homebridge-plugin-utils/testing";
import { waitWithSignal } from "homebridge-plugin-utils";

// The overlay-handling options recorded by the injected startOverlayHandling, in call order, so the test can assert the phase and the absence of an abort signal for
// the static poll.
let overlayCalls: StartOverlayHandlingOptions[] = [];

// The URLs the stub page navigated to, so a regression that dropped the goto surfaces (the poll only makes sense after the capture page has loaded its content).
let pageGotos: string[] = [];

// The injected collaborator calls the establishment makes, in order, so the ordering assertion can read where the window sync lands relative to capture acquisition.
let depsCalls: string[] = [];

// The page argument each window sync received, in call order. The pass at the top of the establishment has no page yet; the pass that closes it hands over the page
// it just built.
let syncPages: (Page | undefined)[] = [];

// The page each capture-surface emulation received, in call order, so the assertion can check the density step landed on the very page the establishment went on to
// capture rather than on some other page, and the surface each emulation was handed, so a row can read that the page is declared at the stream's surface.
let surfacePages: Page[] = [];
let declaredSurfaces: PixelSize[] = [];

// The capture surface the rows that do not measure it establish at.
const SURFACE: PixelSize = { height: 1080, width: 1920 };

// The stream's termination signal every establishment is handed. No row here terminates its stream, so it never aborts.
const STREAM_SIGNAL = new AbortController().signal;

// The page each activation-hook install and each surface re-affirmation received, in call order, so the assertion can check both landed on the establishment's own page.
let healPages: Page[] = [];
let reaffirmPages: Page[] = [];

// The page each fullscreen-watch install received, in call order, so a row can check the watch landed on the establishment's own page.
let watchPages: Page[] = [];

// The page each event-logging install received, in call order, so a row can check the logging landed on the establishment's own page.
let loggedPages: Page[] = [];

// The context each routed open was asked for, so a row can read that the capture page is opened through the tab-selection executor with the window-topology
// answers that executor cannot resolve for itself, rather than created wherever Chrome would place it.
let openContexts: OpenSharedWindowTabContext[] = [];

// The options each capture acquisition was asked for, in call order, so the constraint row reads the bounds the track is held to exactly as acquisition received
// them.
let acquiredOptions: CaptureStreamOptions[] = [];

/* A minimal Page for the static-capture pipeline. goto records and resolves. evaluate rejects: injectVideoSelector never calls it (it uses evaluateOnNewDocument),
 * and nothing else on the success path measures the page. For the non-static control, channel selection succeeds as a no-op under the default "none" strategy,
 * and the tune path then fails fast in video-context resolution or playback setup, which need the live DOM the stub lacks, so no staticCapture poll is recorded.
 * That path also fires video.ts's own overlay poll through the real consent module (not this file's injected recorder); the poll's tick-error taxonomy reads
 * page.browser().connected, so the stub reports a disconnected browser to resolve the tick to "stop" and let the fire-and-forget poll settle cleanly rather than
 * leaving a rejected promise pending after the test.
 */
function makeStubPage(): Page {

  return {

    browser: (): Browser => ({ connected: false } as unknown as Browser),
    createCDPSession: async (): Promise<CDPSession> => ({ send: async (): Promise<unknown> => ({}) } as unknown as CDPSession),
    evaluate: async (): Promise<never> => { throw new Error("The stub page has no live DOM to evaluate against."); },
    evaluateOnNewDocument: async (): Promise<void> => { /* The injected video-selector helper needs no real document on a stub. */ },
    goto: async (url: string): Promise<void> => { pageGotos.push(url); },
    isClosed: (): boolean => false,

    // A document load waits through the page wait, which listens to the page while it runs; the stub delivers no events, so a load answers when its goto
    // does.
    mainFrame: (): unknown => ({ url: (): string => "https://static.test/" }),
    off: (): void => { /* The stub delivers no page events. */ },
    on: (): void => { /* The stub delivers no page events. */ },
    setBypassCSP: async (): Promise<void> => { /* Nothing to bypass on a stub. */ }
  } as unknown as Page;
}

/* The injected browser-boundary collaborators: getCurrentBrowser hands back a stub browser whose newPage throws, so a regression that creates the page directly on the
 * browser fails loudly (no Chrome), openSharedWindowTab records the context it was asked for and returns the recording stub page, acquireCaptureStream records the
 * options it was asked for and yields a real PassThrough so the real createCaptureSession has a stream to own (no extension protocol), startOverlayHandling records each
 * poll's phase and abort signal in place of a live poll, syncWindowVisibility records the window passes in place of CDP traffic, emulateCaptureSurface records the
 * density step and the surface it was handed and answers with that surface, and installActivationHeal, installFullscreenWatch, installStreamPageLogging and
 * reaffirmCaptureSurface record the activation heal, the fullscreen watch, the page's event logging and the surface re-affirmation rather than performing them.
 * createPageWithCapture defaults every one of these to the real functions; substituting them here is what keeps the call off a live browser, and recording the
 * acquisition alongside the rest is what makes their order observable.
 */
const deps: CreatePageWithCaptureDeps = {

  // The acquisition hands back a real PassThrough carrying the two capture controls, so createCaptureSession owns a genuine stream and destroys a real one.
  acquireCaptureStream: async (_page: Page, options: CaptureStreamOptions): Promise<CaptureStream> => {

    depsCalls.push("acquireCaptureStream");
    acquiredOptions.push(options);

    return Object.assign(new PassThrough(), { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }),
      lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }), startSkewMs: Promise.resolve(0),
      stop: async (): Promise<void> => undefined, stopped: Promise.withResolvers<undefined>().promise,
      videoClock: Promise.resolve<VideoClock>({ latencyMs: 0, method: "bridge" }) });
  },

  // The acquisition these rows record always succeeds, so no verdict is ever asked for; the stub answers with none.
  awaitCaptureVerdict: async (): Promise<null> => null,
  emulateCaptureSurface: async (page: Page, surface: PixelSize): Promise<PixelSize> => {

    depsCalls.push("emulateCaptureSurface");
    surfacePages.push(page);
    declaredSurfaces.push(surface);

    return surface;
  },
  getCurrentBrowser: async (): Promise<Browser> => ({

    newPage: async (): Promise<Page> => {

      throw new Error("The capture page is opened through the tab-selection executor, never created directly on the browser.");
    }
  } as unknown as Browser),
  installActivationHeal: async (page: Page): Promise<void> => {

    depsCalls.push("installActivationHeal");
    healPages.push(page);
  },
  installFullscreenWatch: async (page: Page): Promise<void> => {

    depsCalls.push("installFullscreenWatch");
    watchPages.push(page);
  },
  installStreamPageLogging: (page: Page): void => {

    depsCalls.push("installStreamPageLogging");
    loggedPages.push(page);
  },
  openSharedWindowTab: async (_browser: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

    depsCalls.push("openSharedWindowTab");
    openContexts.push(context);

    return makeStubPage();
  },
  reaffirmCaptureSurface: async (page: Page): Promise<void> => {

    depsCalls.push("reaffirmCaptureSurface");
    reaffirmPages.push(page);
  },
  startOverlayHandling: async (_page: Page, _profile: unknown, options: StartOverlayHandlingOptions): Promise<void> => { overlayCalls.push(options); },
  syncWindowVisibility: async (page?: Page): Promise<void> => {

    depsCalls.push("syncWindowVisibility");
    syncPages.push(page);
  }
};

beforeEach(() => {

  acquiredOptions = [];
  declaredSurfaces = [];
  depsCalls = [];
  healPages = [];
  loggedPages = [];
  openContexts = [];
  overlayCalls = [];
  pageGotos = [];
  reaffirmPages = [];
  surfacePages = [];
  syncPages = [];
  watchPages = [];
});

describe("createPageWithCapture - static-capture overlay poll", () => {

  test("launches exactly one staticCapture-phase poll with no abort signal for a static-capture profile", async () => {

    /* Traced path: the static branch (profile.staticCapture true) navigates once with page.goto and then fire-and-forgets startOverlayHandling with phase
     * staticCapture. The checks that would fail against a static branch that issued a bare goto with no poll: exactly one recorded call, its phase, and a signal
     * of undefined - the static poll has no abort owner (its bounded window is the terminator), so passing a controller signal would be the wrong shape.
     */
    const profile = makeProfile({ staticCapture: true });

    const result = await createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile, settings: makeStreamSettings(), signal: STREAM_SIGNAL,
      skipManifestInterception: true, surface: SURFACE, url: "https://static.example/page" }, deps);

    // Release the capture session the successful call transferred to us so its PassThrough does not linger past the test.
    result.captureSession.dispose();

    assert.deepEqual(pageGotos, ["https://static.example/page"], "the static capture navigates to the requested URL once");
    assert.equal(overlayCalls.length, 1, "exactly one overlay poll is launched for the static capture");

    const call = overlayCalls[0];

    assert.ok(call, "the overlay poll was recorded");
    assert.equal(call.phase, "staticCapture", "the static capture runs the poll under the staticCapture phase");
    assert.equal(call.signal, undefined, "the static poll carries no abort signal - its bounded window is the terminator");
  });

  test("launches no staticCapture-phase poll for a non-static profile (the deciding field)", async () => {

    // The complementary control: a non-static profile takes the tune path, which fails fast against the stub page in video-context resolution or playback setup
    // (the stub has no live DOM), not in channel selection, which the default "none" strategy skips. So no startOverlayHandling call is recorded through the
    // injected collaborators - and specifically none under the staticCapture phase. The tune path's own overlay poll runs through video.ts's real collaborators,
    // not this test's injected collaborators, so it never reaches overlayCalls. If the static poll were launched unconditionally rather than gated on
    // profile.staticCapture, this run would record a staticCapture call regardless. The recorded navigation is what proves the run reached the branch point at
    // all: a failure before it would also leave the static poll unlaunched, and would satisfy the last assertion for the wrong reason.
    const profile = makeProfile({ staticCapture: false });

    await assert.rejects(createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile, settings: makeStreamSettings(), signal: STREAM_SIGNAL,
      skipManifestInterception: true, surface: SURFACE, url: "https://tune.example/live" }, deps), Error, "the tune path fails against the stub page");

    assert.deepEqual(pageGotos, ["https://tune.example/live"], "the tune path reached its navigation of the requested URL");
    assert.equal(overlayCalls.filter((call) => call.phase === "staticCapture").length, 0, "no staticCapture poll runs for a non-static profile");
  });
});

describe("createPageWithCapture - the static capture's load", () => {

  test("holds a page still loading past the navigation timeout and fails the capture with the give-up at the shared load's default ceiling", async (t) => {

    /* The static capture loads through the shared load under its default ceiling, so a page still loading holds the establishment past the navigation timeout.
     * The row sets the stall window past that ceiling, so the ceiling alone ends the load, and the give-up leaves the establishment as it is, with no overlay poll
     * launched for a page that never loaded.
     */
    const videoTimeout = CONFIG.streaming.videoTimeout;

    CONFIG.streaming.videoTimeout = DOCUMENT_LOAD_CEILING_MS * 2;
    t.after(() => { CONFIG.streaming.videoTimeout = videoTimeout; });
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const listenedEvents: string[] = [];
    const loading = Promise.withResolvers<undefined>();
    const heldDeps: CreatePageWithCaptureDeps = { ...deps, openSharedWindowTab: async (): Promise<Page> => Object.assign(makeStubPage(), {

      // The failed establishment closes its page on the way out.
      close: async (): Promise<void> => { /* Nothing to close on a stub. */ },
      goto: async (url: string): Promise<never> => {

        pageGotos.push(url);
        loading.resolve(undefined);

        return new Promise<never>(() => { /* The page never finishes loading. */ });
      },

      // A load ending at an earlier readiness listens for the page's DOMContentLoaded, so the events the load listens for tell which readiness it ends at.
      on: (event: string): void => { listenedEvents.push(event); }
    }) };

    let outcome: unknown = "pending";

    void createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile: makeProfile({ staticCapture: true }), settings: makeStreamSettings(),
      signal: STREAM_SIGNAL, skipManifestInterception: true, surface: SURFACE, url: "https://static.example/page" }, heldDeps)
      .then((value) => { outcome = value; }, (error: unknown) => { outcome = error; });

    await loading.promise;
    t.mock.timers.tick(DOCUMENT_LOAD_CEILING_MS - 1);
    await settle(10);

    assert.equal(outcome, "pending", "the page still loading holds the capture past the navigation timeout");
    assert.ok(!listenedEvents.includes("domcontentloaded"), "its load waiting for the load event, as a static capture's goto does, listening for no earlier readiness");

    t.mock.timers.tick(1);
    await settle(10);

    assert.ok(isPageWaitError(outcome) && (outcome.kind === "ceiling") && (outcome.elapsedMs === DOCUMENT_LOAD_CEILING_MS),
      "and the capture fails with the load's give-up at the default ceiling");
    assert.equal(overlayCalls.length, 0, "with no overlay poll launched");
  });
});

describe("createPageWithCapture - window visibility ordering", () => {

  test("brings the window on screen before acquiring capture, and hands the established page to the closing pass", async () => {

    /* Tab capture consumes the compositor's output for the shared window, and that output is only composed for capture to read while the window is presented - so
     * the sync has to land before the acquisition, never alongside or after it. The capture surface is emulated in the same window, between the two: the page has to
     * carry the stream's surface and the display's density before capture acquires it, or the track is acquired against a surface nobody declared. The recorded
     * call order is the assertion: moving either step below capture acquisition reorders these entries and fails here. The closing entry is the pass that ends the
     * establishment, which carries the page it just built so the executor can use that tab's CDP session rather than hunting for an open page.
     *
     * The surface re-affirmation steps bracket capture acquisition for a reason of their own. Whatever the establishment did with the selection - the open's
     * give-back, a fullscreen sequence on the tune path - the re-issue that follows acquisition is what leaves the capture composing the emulated surface rather
     * than the window's fitted view of the page. The activation heal is installed before all of that, so the page carries its focus listener from its first
     * document onward. The static branch this test drives reaches both, which is what makes the assertion valid here.
     */
    const profile = makeProfile({ staticCapture: true });

    const result = await createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile, settings: makeStreamSettings(), signal: STREAM_SIGNAL,
      skipManifestInterception: true, surface: SURFACE, url: "https://static.example/page" }, deps);

    // Release the capture session the successful call transferred to us so its PassThrough does not linger past the test.
    result.captureSession.dispose();

    assert.deepEqual(depsCalls,

      [ "openSharedWindowTab", "emulateCaptureSurface", "installActivationHeal", "installStreamPageLogging", "acquireCaptureStream", "reaffirmCaptureSurface",
        "syncWindowVisibility" ],
      "the page is opened through the selection executor, the surface emulated, the activation heal and the page's event logging installed, capture acquired, " +
      "the surface re-affirmed, and the window sync closes the establishment");
    assert.equal(syncPages.length, 1, "the window is settled once, after the establishment, never ahead of the capture page's existence");
    assert.equal(syncPages[0], result.page, "the closing pass receives the page the establishment built");
    assert.equal(surfacePages[0], result.page, "the surface is emulated on the very page the establishment captured and handed back");
    assert.equal(healPages[0], result.page, "the activation heal is installed on that same page");
    assert.deepEqual(loggedPages, [result.page], "and the page's event logging once, on that same page");
    assert.equal(reaffirmPages[0], result.page, "the closing re-affirmation is issued against that same page");
    assert.equal(openContexts.length, 1, "exactly one open, routed through the tab-selection executor rather than created on the browser");
    assert.equal(typeof openContexts[0]?.deps.resolveCarrier, "function", "the call site supplies the carrier resolver the executor cannot reach for itself");
    assert.equal(typeof openContexts[0]?.deps.confirmPlacement, "function", "and the placement confirmation beside it");
  });

  test("installs the fullscreen watch right after the activation heal, on that page, for a profile that requests the video's fullscreen", async () => {

    /* Only a page whose sequence requests the video's fullscreen has a fullscreen for the monitor to restore, so only such a page carries the watch, and it
     * carries it from its first document onward, installed beside the activation heal and before capture is acquired. The row above, on a profile without the
     * flag, reads the same order with no watch in it.
     */
    const profile = makeProfile({ staticCapture: true, useRequestFullscreen: true });

    const result = await createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile, settings: makeStreamSettings(), signal: STREAM_SIGNAL,
      skipManifestInterception: true, surface: SURFACE, url: "https://static.example/page" }, deps);

    // Release the capture session the successful call transferred to us so its PassThrough does not linger past the test.
    result.captureSession.dispose();

    assert.deepEqual(depsCalls, [ "openSharedWindowTab", "emulateCaptureSurface", "installActivationHeal", "installFullscreenWatch", "installStreamPageLogging",
      "acquireCaptureStream", "reaffirmCaptureSurface", "syncWindowVisibility" ], "the fullscreen watch follows the activation heal, ahead of capture acquisition");
    assert.deepEqual(watchPages, [result.page], "and it is installed once, on the page the establishment captured and handed back");
  });
});

describe("createPageWithCapture - the open's cancellation", () => {

  test("hands its open the stream's own signal, on a first tune and on a tab replacement alike", async () => {

    // The open is the one step that waits on the tab-selection executor's turn, so it carries the stream's signal whichever establishment it serves.
    for(const tabReplacement of [ false, true ]) {

      const { signal } = new AbortController();

      openContexts = [];

      // eslint-disable-next-line no-await-in-loop -- Each establishment is its own and has to settle before the next one opens.
      const result = await createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile: makeProfile({ staticCapture: true }),
        settings: makeStreamSettings(), signal, skipManifestInterception: true, surface: SURFACE, tabReplacement, url: "https://static.example/page" }, deps);

      // Release the capture session the successful call transferred to us so its PassThrough does not linger past the test.
      result.captureSession.dispose();

      assert.equal(openContexts[0]?.signal, signal, "the open carries the stream's signal on " + (tabReplacement ? "a tab replacement" : "a first tune"));
    }
  });

  test("fails with the stream's reason, having adopted no page, when the stream ends while its open waits for its turn", async () => {

    // The open stands for the executor's answer to a caller that aborts before its turn: it settles at the abort with the signal's reason and hands over no
    // page, so nothing after the open in the establishment runs.
    const controller = new AbortController();
    const reason = new Error("The stream was terminated.");
    const waitingDeps: CreatePageWithCaptureDeps = {

      ...deps,
      openSharedWindowTab: async (_browser: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

        depsCalls.push("openSharedWindowTab");
        openContexts.push(context);

        if(!context.signal) {

          throw new Error("The open was handed no signal.");
        }

        return waitWithSignal(Promise.withResolvers<Page>().promise, context.signal);
      }
    };

    const establishing = createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile: makeProfile({ staticCapture: true }),
      settings: makeStreamSettings(), signal: controller.signal, skipManifestInterception: true, surface: SURFACE, url: "https://static.example/page" }, waitingDeps);

    await settle();
    controller.abort(reason);

    await assert.rejects(establishing, (error: unknown) => error === reason, "the establishment fails with the stream's own reason");
    assert.deepEqual(depsCalls, ["openSharedWindowTab"], "and nothing after the open ran: no page was emulated, healed or captured");
  });

  test("closes the page an open hands over after the stream ended mid-turn, through the replacement's own unwind", async () => {

    /* An open whose turn began before the abort runs to its end and hands its page over, so the establishment adopts that page, and a replacement's tune, which
     * ends on its stream's termination, unwinds the establishment and closes the page with it.
     */
    const controller = new AbortController();
    const reason = new Error("The stream was terminated.");
    const page = makeStubPage();

    let closes = 0;

    Object.assign(page, { close: async (): Promise<void> => { closes++; } });

    const lateDeps: CreatePageWithCaptureDeps = {

      ...deps,
      openSharedWindowTab: async (_browser: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

        openContexts.push(context);

        // The stream ends while the turn runs, so the turn still hands over the page it opened.
        controller.abort(reason);

        return page;
      }
    };

    await assert.rejects(createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile: makeProfile({ staticCapture: true }),
      settings: makeStreamSettings(), signal: controller.signal, skipManifestInterception: true, surface: SURFACE, tabReplacement: true,
      url: "https://static.example/page" }, lateDeps), (error: unknown) => error === reason, "the replacement's tune ends with the stream's reason");

    assert.equal(openContexts[0]?.signal, controller.signal, "precondition: the open carried the stream's signal");
    assert.equal(closes, 1, "and the establishment's unwind closed the page the open handed over, once");
  });
});

describe("createPageWithCapture - the stream's capture settings", () => {

  test("holds the capture track to the stream's frame rate on both bounds", async () => {

    /* Both frame-rate bounds hold the stream's rate, so the track is held to that rate rather than to a band around it. The row's stream runs at 30 because a
     * constraint holding the rate on one bound only would hand acquisition a 30 floor under a higher ceiling, and tab capture would deliver the ceiling. The
     * running configuration is assigned another rate as the negative control, so a bound that read the configuration differs from the stream's. The bounds are
     * read from the options acquisition itself received.
     */
    const settings = makeStreamSettings({ frameRate: 30 });
    const originalFrameRate = CONFIG.streaming.frameRate;

    CONFIG.streaming.frameRate = 60;

    try {

      const result = await createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile: makeProfile({ staticCapture: true }), settings,
        signal: STREAM_SIGNAL, skipManifestInterception: true, surface: SURFACE, url: "https://static.example/page" }, deps);

      // Release the capture session the successful call transferred to us so its PassThrough does not linger past the test.
      result.captureSession.dispose();

      const constraints = acquiredOptions[0]?.videoConstraints.mandatory;

      assert.equal(acquiredOptions.length, 1, "exactly one capture acquisition");
      assert.ok(constraints, "the acquisition received its constraints");
      assert.equal(constraints.maxFrameRate, settings.frameRate, "the frame-rate ceiling is the stream's rate");
      assert.equal(constraints.minFrameRate, settings.frameRate, "and the floor is that same rate");
    } finally {

      CONFIG.streaming.frameRate = originalFrameRate;
    }
  });

  test("carries the stream's bitrates, bitrate mode and frame rate into the capture options while the running configuration holds other values", async () => {

    /* A tab replacement establishes a capture for a stream that is already running, so every rate the capture is acquired at is the stream's own, the bitrate
     * mode the one its entry carries. The running configuration is assigned values apart from the stream's as the negative control, so an option that read the
     * configuration differs from the stream's, and the mode is handed in as the stream's carried decision, constant, which the request names as it is handed on
     * any host rather than resolving it again.
     */
    const settings = makeStreamSettings({ audioBitsPerSecond: 96000, frameRate: 50, videoBitrateMode: "constant", videoBitsPerSecond: 3000000 });
    const original = { audio: CONFIG.streaming.audioBitsPerSecond, frameRate: CONFIG.streaming.frameRate, mode: CONFIG.streaming.videoBitrateMode,
      video: CONFIG.streaming.videoBitsPerSecond };

    CONFIG.streaming.audioBitsPerSecond = 192000;
    CONFIG.streaming.frameRate = 30;
    CONFIG.streaming.videoBitrateMode = "variable";
    CONFIG.streaming.videoBitsPerSecond = 6000000;

    try {

      const result = await createPageWithCapture({ bitrateMode: "constant", codecString: "avc1.64002A", profile: makeProfile({ staticCapture: true }), settings,
        signal: STREAM_SIGNAL, skipManifestInterception: true, surface: SURFACE, url: "https://static.example/page" }, deps);

      // Release the capture session the successful call transferred to us so its PassThrough does not linger past the test.
      result.captureSession.dispose();

      const options = acquiredOptions[0];

      assert.ok(options, "the acquisition received its options");
      assert.equal(options.audioBitsPerSecond, settings.audioBitsPerSecond, "the audio bitrate is the stream's");
      assert.equal(options.videoBitsPerSecond, settings.videoBitsPerSecond, "the video bitrate is the stream's");
      assert.equal(options.bitrateMode, "constant", "the bitrate mode is the one the stream's entry carries");
      assert.equal(options.videoConstraints.mandatory.maxFrameRate, settings.frameRate, "the frame-rate ceiling is the stream's");
      assert.equal(options.videoConstraints.mandatory.minFrameRate, settings.frameRate, "and so is the floor");
    } finally {

      CONFIG.streaming.audioBitsPerSecond = original.audio;
      CONFIG.streaming.frameRate = original.frameRate;
      CONFIG.streaming.videoBitrateMode = original.mode;
      CONFIG.streaming.videoBitsPerSecond = original.video;
    }
  });

  test("derives the capture's keyframe interval from the stream's segment duration and its shed bound from the stream's frame rate", async () => {

    /* The encoder marks a keyframe once per segment duration of media time and sheds frames past half a second of queue depth, both read from the stream's own
     * settings. The running configuration holds values apart from the stream's as the negative control, the stream's six seconds are not the readiness probe's
     * one, and 45 frames a second puts half a second between two whole frames, so an option read elsewhere or a fixed bound differs.
     */
    const settings = makeStreamSettings({ frameRate: 45, segmentDuration: 6 });
    const original = { frameRate: CONFIG.streaming.frameRate, segmentDuration: CONFIG.hls.segmentDuration };

    CONFIG.streaming.frameRate = 60;
    CONFIG.hls.segmentDuration = 2;

    try {

      const result = await createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile: makeProfile({ staticCapture: true }), settings,
        signal: STREAM_SIGNAL, skipManifestInterception: true, surface: SURFACE, url: "https://static.example/page" }, deps);

      // Release the capture session the successful call transferred to us so its PassThrough does not linger past the test.
      result.captureSession.dispose();

      const options = acquiredOptions[0];

      assert.ok(options, "the acquisition received its options");
      assert.equal(options.keyFrameIntervalUs, 6000000, "the keyframe interval is the stream's segment duration in microseconds");
      assert.equal(options.shedBoundFrames, 23, "the shed bound is half the stream's frame rate, rounded");
    } finally {

      CONFIG.streaming.frameRate = original.frameRate;
      CONFIG.hls.segmentDuration = original.segmentDuration;
    }
  });

  test("declares the stream's surface, holds the track to it, and acquires at the stream's codec while the running configuration holds others", async () => {

    /* The surface and the codec are the stream's own, decided when it registered, so a capture - its first or a tab replacement's - is declared, constrained and
     * encoded at them. The surface is a fitted size no preset has and the running preset is 4K, the codec is hevc while the allowlist holds the baseline alone,
     * so a declaration, a bound or a codec string that read the running configuration differs from the stream's.
     */
    const surface: PixelSize = { height: 576, width: 1024 };
    const settings = makeStreamSettings();
    const codecString = getCaptureCodecString("hevc", { ...surface, bitrate: settings.videoBitsPerSecond, frameRate: settings.frameRate });
    const original = { codecs: CONFIG.streaming.captureCodecs, preset: CONFIG.streaming.qualityPreset };

    CONFIG.streaming.captureCodecs = ["h264"];
    CONFIG.streaming.qualityPreset = "4k";

    try {

      const result = await createPageWithCapture({ bitrateMode: "variable", codecString, profile: makeProfile({ staticCapture: true }), settings, signal: STREAM_SIGNAL,
        skipManifestInterception: true, surface, url: "https://static.example/page" }, deps);

      // Release the capture session the successful call transferred to us so its PassThrough does not linger past the test.
      result.captureSession.dispose();

      const options = acquiredOptions[0];

      assert.deepEqual(declaredSurfaces, [surface], "the page is declared once, at the stream's surface");
      assert.ok(options, "the acquisition received its options");
      assert.equal(options.codec, codecString, "the capture is acquired at the stream's codec");
      assert.deepEqual([ options.videoConstraints.mandatory.minWidth, options.videoConstraints.mandatory.maxWidth ], [ 1024, 1024 ], "the width is held to the surface");
      assert.deepEqual([ options.videoConstraints.mandatory.minHeight, options.videoConstraints.mandatory.maxHeight ], [ 576, 576 ], "and so is the height");
    } finally {

      CONFIG.streaming.captureCodecs = original.codecs;
      CONFIG.streaming.qualityPreset = original.preset;
    }
  });
});
