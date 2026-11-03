/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.captureEnd.test.ts: Setup-tier tests for the race a tab replacement's tune runs against its deaths. createPageWithCapture composes, for a replacement
 * only, the stream's termination signal with the fresh capture session's end signal and waits on its tune under the composite, so a replacement whose recording
 * dies mid-tune, or whose stream is terminated mid-tune, fails the moment one lands rather than spending the rest of its navigation and readiness wait on a
 * capture nothing will use. The rows assert the following. The replacement rejects with the death's own reason, its page closed and its capture destroyed,
 * whichever establishment branch its profile takes. The catch answers that reason before any blame, so the persisted direct watch URL the tune navigated to is
 * retained and no failure is handed to the capture verdict. And a first tune takes no race at all: its recording dying mid-tune leaves the tune to run to its
 * navigation's own failure.
 *
 * The rig is setup.directUrlFallback.test.ts's: the CreatePageWithCaptureDeps collaborators over a stub page and a plain Readable capture, the HBO strategy for a
 * live direct-URL decision path, and the persisted lineup store pointed at a temp data directory. The stub page's navigation holds until the page is closed,
 * when it rejects as Puppeteer's does on a closed target, or until a row rejects it, and the capture's recording completes when a row settles it, so a row ends
 * the tune at the instant it chooses and reads what the establishment did with that end. Every row asserts that no rejection went unhandled, because a tune the
 * race abandons goes on settling in the background against the closed page.
 *
 * The rig also reads the ad SDK's retry hold, whose registration the same establishment runs: it is registered when the navigation starts, on a first tune and on
 * a replacement alike, and a page that refuses it leaves the tune to go on.
 */
import type { Browser, Page } from "puppeteer-core";
import type { Nullable, PixelSize, ResolvedSiteProfile } from "../types/index.ts";
import { after, before, beforeEach, describe, test } from "node:test";
import { assertNoUnhandledRejections, registeredScript } from "../testing.helpers.ts";
import { getPersistedWatchUrl, persistProviderLineup } from "../config/providerLineups.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { CONFIG } from "../config/index.ts";
import type { CaptureStream } from "../browser/tabCapture.ts";
import type { CreatePageWithCaptureDeps } from "./setup.ts";
import { Readable } from "node:stream";
import type { VideoClock } from "../capture/index.ts";
import assert from "node:assert/strict";
import { createPageWithCapture } from "./setup.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../config/paths.ts";
import { installAdRetryHold } from "../browser/adRetryHold.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import os from "node:os";
import path from "node:path";
import { settleProviderLineupWrites } from "../config/providerLineups.helpers.ts";

// The HBO Max guide URL and the channel the persisted lineup names, the provider whose strategy publishes the direct-URL resolve and invalidate hooks, so the
// hint is resolved and judged for real.
const GUIDE_URL = "https://play.hbomax.com/channels";
const PERSISTED_WATCH_URL = "https://play.hbomax.com/channel/watch/persisted-hint";

// The capture surface every establishment is handed and the surface stub answers with. No row reads it; the options require one.
const SURFACE: PixelSize = { height: 1080, width: 1920 };

// The error a stub navigation rejects with once its page is closed, in the words Puppeteer's closed target uses, so the navigation's retry reads it as a closed
// page and stops.
const TARGET_CLOSED = "Protocol error (Page.navigate): Target closed.";

// The stub page a case's establishment opened and the controls over its pending navigation, whose targets gotoUrls records.
interface StubPage {

  readonly closed: () => boolean;
  readonly page: Page;
  readonly rejectNavigation: (error: Error) => void;
}

// The page and the capture the current case's establishment acquired, the hook the stub navigation runs once it has recorded its target, the navigation targets,
// the text of each script registered on a new document and of the one the stub page refuses, and the count of failures handed to the capture verdict.
let capture: Nullable<Readable> = null;
let gotoUrls: string[] = [];
let newDocumentScripts: string[] = [];
let onNavigate: () => void = (): void => { /* Most rows act from the hook; this default records only. */ };
let recording = Promise.withResolvers<undefined>();
let refusedScript: Nullable<string> = null;
let stub: Nullable<StubPage> = null;
let verdictCalls = 0;

/**
 * Builds a stub page whose navigation records its target, runs the case's hook, and then holds until the page is closed or the case rejects it. The close rejects
 * a pending navigation with the closed-target error and reads the page closed from then on. A new-document registration records its script's text, unless it is
 * the text the case refuses. The remaining members are the ones createPageWithCapture and its disposer touch on the way to the navigation.
 * @returns The stub page and its controls.
 */
function makeStubPage(): StubPage {

  let closed = false;
  let navigation: Nullable<PromiseWithResolvers<undefined>> = null;

  const page = {

    close: async (): Promise<void> => {

      closed = true;
      navigation?.reject(new Error(TARGET_CLOSED));
    },
    evaluate: async (): Promise<unknown> => undefined,
    evaluateOnNewDocument: async (script: unknown): Promise<void> => {

      if(String(script) === refusedScript) {

        throw new Error(TARGET_CLOSED);
      }

      newDocumentScripts.push(String(script));
    },
    goto: async (url: string): Promise<undefined> => {

      gotoUrls.push(url);
      navigation = Promise.withResolvers<undefined>();
      onNavigate();

      return navigation.promise;
    },
    isClosed: (): boolean => closed,

    // A document load waits through the page wait, which listens to the page while it runs; the stub delivers no events, so a load answers when its goto
    // does.
    mainFrame: (): unknown => ({ url: (): string => GUIDE_URL }),
    off: (): void => { /* The stub delivers no page events. */ },
    on: (): void => { /* The stub delivers no page events. */ },
    setBypassCSP: async (): Promise<void> => { /* Nothing to bypass on a stub. */ },
    url: (): string => GUIDE_URL
  } as unknown as Page;

  return {

    closed: (): boolean => closed,
    page,
    rejectNavigation: (error: Error): void => { navigation?.reject(error); }
  };
}

// The injected browser-boundary collaborators. The acquisition hands back a plain Readable whose recording completes when the case settles it, and the page is the
// case's stub, each kept where the rows can read it.
const deps: CreatePageWithCaptureDeps = {

  acquireCaptureStream: async (): Promise<CaptureStream> => {

    capture = Object.assign(new Readable({ read: (): void => { /* Nothing is read from the stub capture. */ } }),
      { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }), startSkewMs: Promise.resolve(0), stop: async (): Promise<void> => undefined,
        stopped: recording.promise, videoClock: Promise.resolve<VideoClock>({ latencyMs: 0, method: "bridge" }) });

    return capture as unknown as CaptureStream;
  },

  // A failure handed on past acquisition is started and never waited on, so the stub answers with no verdict and counts each hand-off.
  awaitCaptureVerdict: async (): Promise<null> => {

    verdictCalls++;

    return null;
  },
  emulateCaptureSurface: async (): Promise<PixelSize> => SURFACE,
  getCurrentBrowser: async (): Promise<Browser> => ({} as unknown as Browser),
  installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
  installFullscreenWatch: async (): Promise<void> => { /* The fullscreen watch is not what this path measures. */ },
  installStreamPageLogging: (): void => { /* The page's event logging is not what this path measures. */ },
  openSharedWindowTab: async (): Promise<Page> => {

    stub = makeStubPage();

    return stub.page;
  },
  reaffirmCaptureSurface: async (): Promise<void> => { /* A tune that never completes never reaches the re-affirmation. */ },
  startOverlayHandling: async (): Promise<void> => { /* No overlay poll matters on a tune that never completes. */ },
  syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
};

/**
 * Builds the establishment options for one case: the HBO strategy, so the persisted hint is resolved and navigated to, unless the case states its own profile.
 * @param overrides - Per-case option overrides: the profile, the stream's signal, and whether the establishment is a replacement.
 * @returns The options for createPageWithCapture.
 */
function makeOptions(overrides: { profile?: ResolvedSiteProfile; signal?: AbortSignal; tabReplacement?: boolean } = {}): Parameters<typeof createPageWithCapture>[0] {

  const profile: ResolvedSiteProfile = makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector: "HBO" });

  return { bitrateMode: "variable", codecString: "avc1.64002A", profile, settings: makeStreamSettings(), signal: new AbortController().signal,
    skipManifestInterception: true, surface: SURFACE, url: GUIDE_URL, ...overrides };
}

/**
 * Reads whether a promise has settled, without waiting on it.
 * @param promise - The promise to watch.
 * @returns A reader that answers true once the promise has fulfilled or rejected.
 */
function watchSettlement(promise: Promise<unknown>): () => boolean {

  let settled = false;

  void promise.then(() => { settled = true; }, () => { settled = true; });

  return (): boolean => settled;
}

let dir: string;
let originalNavigationRetries: number;

before(async () => {

  originalNavigationRetries = CONFIG.streaming.maxNavigationRetries;

  // A single navigation attempt keeps a navigation's own failure immediate rather than spending the retry ladder's backoff sleeps on a stub.
  CONFIG.streaming.maxNavigationRetries = 1;

  // Point the persisted lineup store at a temp directory so seeding a hint writes nothing into a real data directory.
  dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-capture-end-"));
  initializeDataDir(dir);
});

after(async () => {

  CONFIG.streaming.maxNavigationRetries = originalNavigationRetries;

  // A row that evicts the persisted hint leaves the eviction's lineup write running unawaited, as the tune-failure path does, so it can still be in flight here.
  // The removal follows the settle rather than racing that write, which could land inside the removal and leave the directory behind.
  await settleProviderLineupWrites();
  await rm(dir, { force: true, recursive: true });
});

beforeEach(async () => {

  capture = null;
  gotoUrls = [];
  newDocumentScripts = [];
  onNavigate = (): void => { /* Most rows act from the hook; this default records only. */ };
  recording = Promise.withResolvers<undefined>();
  refusedScript = null;
  stub = null;
  verdictCalls = 0;

  // Reseed the hint each case, so a case that let the coordinator evict it cannot leave the next one reading a retention it did not earn.
  await persistProviderLineup("hbomax", [{ channelSelector: "HBO", name: "HBO", watchUrl: PERSISTED_WATCH_URL }]);
});

describe("createPageWithCapture - a replacement's tune races its deaths", () => {

  test("rejects with the recording's end once the fresh recording completes mid-tune, closing the page, destroying the capture and keeping the hint", async () => {

    /* The death the race exists for: the fresh recording completes while the replacement navigates. The session aborts its end signal, the wait on the tune
     * rejects with that reason at once, and the stack's disposal closes the page under the navigation, which the abandoned tune then dies on. The reason is
     * evidence about neither the URL nor the browser, so the hint the tune navigated to stays persisted and no verdict is asked for. The settlement read is what
     * holds the fail-fast: with the tune's race removed, the navigation's own timeout ends the tune with every other assertion here still true.
     */
    const restore = assertNoUnhandledRejections();
    const navigated = Promise.withResolvers<undefined>();

    onNavigate = (): void => {

      recording.resolve(undefined);
      navigated.resolve(undefined);
    };

    const establishment = createPageWithCapture(makeOptions({ tabReplacement: true }), deps);
    const settled = watchSettlement(establishment);

    // The navigation has begun and the recording has ended, and a macrotask lets every continuation the end released run before the establishment is read.
    await navigated.promise;
    await immediate();

    assert.equal(settled(), true, "the replacement fails the moment its recording's end lands");

    await assert.rejects(establishment, { constructor: Error, message: "The capture's recording ended on its own." },
      "the replacement fails with the recording's end as its reason");

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "precondition: the tune was navigating to the persisted hint when the recording ended");
    assert.equal(stub?.closed(), true, "the replacement's page is closed");
    assert.equal(capture?.destroyed, true, "and its capture destroyed");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), PERSISTED_WATCH_URL, "the persisted hint is retained");
    assert.equal(verdictCalls, 0, "and no failure was handed to the capture verdict");

    await immediate();
    restore();
  });

  test("rejects with the stream signal's reason once the stream is terminated mid-tune, keeping the hint", async () => {

    // The other death: the stream the replacement is for is terminated while it tunes. The wait rejects with the termination's own reason, which the catch
    // answers ahead of the blame and the hand-off as it does the recording's end. The settlement read is what holds the fail-fast: with the tune's race removed,
    // the navigation's own timeout ends the tune with every other assertion here still true.
    const restore = assertNoUnhandledRejections();
    const navigated = Promise.withResolvers<undefined>();
    const stream = new AbortController();

    onNavigate = (): void => {

      stream.abort();
      navigated.resolve(undefined);
    };

    const establishment = createPageWithCapture(makeOptions({ signal: stream.signal, tabReplacement: true }), deps);
    const settled = watchSettlement(establishment);

    // The navigation has begun and the stream has been terminated, and a macrotask lets every continuation the abort released run before the establishment is read.
    await navigated.promise;
    await immediate();

    assert.equal(settled(), true, "the replacement fails the moment its stream's termination lands");

    await assert.rejects(establishment, (error: unknown) => error === stream.signal.reason, "the replacement fails with the termination's reason");

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "precondition: the tune was navigating to the persisted hint when the stream was terminated");
    assert.equal(stub?.closed(), true, "the replacement's page is closed");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), PERSISTED_WATCH_URL, "the persisted hint is retained");
    assert.equal(verdictCalls, 0, "and no failure was handed to the capture verdict");

    await immediate();
    restore();
  });

  test("rejects the same way for a static-capture profile whose recording completes mid-goto", async () => {

    // The static branch runs inside the same tune, so its one navigation is raced as the channel tune's is. The settlement read is what holds the fail-fast:
    // with the tune's race removed, the stub's goto holds until the runner's timeout cancels the row, and the read fails it at once instead.
    const restore = assertNoUnhandledRejections();
    const navigated = Promise.withResolvers<undefined>();

    onNavigate = (): void => {

      recording.resolve(undefined);
      navigated.resolve(undefined);
    };

    const establishment = createPageWithCapture(makeOptions({ profile: makeProfile({ staticCapture: true }), tabReplacement: true }), deps);
    const settled = watchSettlement(establishment);

    // The goto has begun and the recording has ended, and a macrotask lets every continuation the end released run before the establishment is read.
    await navigated.promise;
    await immediate();

    assert.equal(settled(), true, "the static replacement fails the moment its recording's end lands");

    await assert.rejects(establishment, { constructor: Error, message: "The capture's recording ended on its own." },
      "the static replacement fails with the recording's end as its reason");

    assert.deepEqual(gotoUrls, [GUIDE_URL], "precondition: the static branch was navigating when the recording ended");
    assert.equal(stub?.closed(), true, "the replacement's page is closed");
    assert.equal(capture?.destroyed, true, "and its capture destroyed");
    assert.equal(verdictCalls, 0, "and no failure was handed to the capture verdict");

    await immediate();
    restore();
  });
});

describe("createPageWithCapture - the ad SDK's retry hold", () => {

  for(const tabReplacement of [ false, true ]) {

    test("registers ahead of the navigation on " + (tabReplacement ? "a tab replacement" : "a first tune"), async () => {

      const hold = String(await registeredScript(installAdRetryHold));
      const restore = assertNoUnhandledRejections();
      const navigated = Promise.withResolvers<boolean>();

      onNavigate = (): void => { navigated.resolve(newDocumentScripts.includes(hold)); };

      const establishment = createPageWithCapture(makeOptions({ tabReplacement }), deps);

      assert.equal(await navigated.promise, true, "the hold is registered when the navigation starts");

      stub?.rejectNavigation(new Error("Navigation refused."));

      await assert.rejects(establishment);
      await immediate();
      restore();
    });
  }

  test("reaches the navigation when the page refuses the hold's registration", async () => {

    refusedScript = String(await registeredScript(installAdRetryHold));

    const restore = assertNoUnhandledRejections();
    const navigated = Promise.withResolvers<undefined>();

    onNavigate = (): void => { navigated.resolve(undefined); };

    const establishment = createPageWithCapture(makeOptions(), deps);

    await navigated.promise;

    assert.equal(newDocumentScripts.includes(refusedScript), false, "precondition: the page refused the hold");

    stub?.rejectNavigation(new Error("Navigation refused."));

    await assert.rejects(establishment);
    await immediate();
    restore();
  });
});

describe("createPageWithCapture - a first tune takes no race", () => {

  test("runs to its navigation's own failure when its recording completes mid-tune", async () => {

    /* A first tune's dead capture is answered when its segmenter attaches, with no health mark, so the establishment takes no race and its tune runs on. The
     * row ends the recording mid-navigation, reads the establishment still pending afterwards, and then fails the navigation, which is the failure the tune
     * reports.
     */
    const restore = assertNoUnhandledRejections();
    const navigated = Promise.withResolvers<undefined>();

    onNavigate = (): void => {

      recording.resolve(undefined);
      navigated.resolve(undefined);
    };

    const establishment = createPageWithCapture(makeOptions(), deps);
    const settled = watchSettlement(establishment);

    // The navigation has begun and the recording has ended, and a macrotask lets every continuation the end released run before the establishment is read.
    await navigated.promise;
    await immediate();

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "precondition: the tune is navigating");
    assert.equal(capture?.destroyed, false, "precondition: nothing has torn the capture down");
    assert.equal(settled(), false, "the recording's end does not end a first tune");

    stub?.rejectNavigation(new Error("navigation refused"));

    await assert.rejects(establishment, (error: unknown) => {

      assert.ok(error instanceof Error);
      assert.ok(error.message.includes("navigation refused"));
      assert.ok(!error.message.includes("recording ended"));

      return true;
    }, "the tune fails on its navigation's own failure");

    await immediate();
    restore();
  });
});
