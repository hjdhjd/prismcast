/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.classification.test.ts: Setup-tier tests for how a capture-infrastructure failure from each of the establishment's failure phases reaches the client.
 *
 * A failure from any phase leaves createPageWithCapture through its one hand-off to the capture verdict, and each rethrow point can quietly lose a phase: a rethrow
 * that converts the error takes its signature with it. So every phase is driven here, each with a failure the classifier recognises, by its type for a time limit
 * of PrismCast's own and by its text for Chrome's, and each is read through setupStream's status mapping - the 503 that tells Channels DVR to back off rather
 * than the 500 it would retry straight into. What is asserted here is that the failure survives the rethrows with its signature intact and reaches that mapping
 * as a 503. The hand-off answers with no verdict unless a row scripts one, so no row waits on a probe, and it records each failure it is handed, so the rows
 * assert which failures were handed off and that each was handed off once. The stub page counts its navigations, so the site-failure row asserts that its
 * failure came from the one navigation the establishment made.
 *
 * Whether a setup failure is logged is read from the stream's own state, so the log rows stop the stream, or leave it live, around failures whose wording
 * would have read either way, and assert the error line from that state alone. A URL the validator refuses is answered before any phase runs, with its own
 * status and reason, and its row reads that no tab opened.
 *
 * The hand-off's own contract has rows of its own: a failure at a page-setup step ahead of the capture lock is handed off like any other, a re-entry's failure is
 * handed off once, by the re-entry's own failure, and the failures the establishment answers itself - a refusal whose verdict it waited on, the stream's own
 * termination, a replacement's capture end and a direct watch URL's failure - are handed off by no one.
 *
 * A browser whose capture system failed a launch gate reaches the same mapping by its type rather than by its wording, so its row's message carries no signature
 * the pattern list recognises and the 503 can come only from the type.
 *
 * A channel the probe cache holds as DRM tunes with no manifest interceptor for the cache's day of the collaborators' clock, which its rows read by the CDP
 * sessions the stub page is asked for: only the interceptor's install asks for one, and the stub opens none, so an install goes on without its observer in
 * every row.
 *
 * Everything runs through the CreatePageWithCaptureDeps collaborators the sibling setup-tier suites use, so no Chrome and no CDP are involved: the launch gate
 * fails by rejecting the browser acquisition, the page-setup steps by rejecting the tab open or the CSP bypass, the acquisition phase by rejecting the capture
 * acquisition, and the establishment phase by rejecting the navigation that follows a successful acquisition. The one Puppeteer value in play is its own protocol
 * timeout, driven with no Chrome.
 */

import type { Browser, Page } from "puppeteer-core";
import { DirectUrlEstablishmentError, StreamSetupError } from "./setupFailure.ts";
import { EvaluateTimeoutError, LOG, TimeLimitError, formatError, getAbortController } from "../../utils/index.ts";
import type { Nullable, PixelSize, ResolvedSiteProfile } from "../../types/index.ts";
import { TestClock, advanceUntil, settleUntil } from "homebridge-plugin-utils/testing";
import { after, before, beforeEach, describe, test } from "node:test";
import { assertNoUnhandledRejections, driveProtocolTimeout, makeCaptureStreamDouble } from "../../testing.helpers.ts";
import { clearProbeCache, probeManifest } from "../../native/probe.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE } from "../../types/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { CaptureLaunchError } from "../../browser/chrome/browserAdapter.ts";
import type { CaptureProbeOutcome } from "./captureProbe.ts";
import type { CaptureStream } from "../../capture/index.ts";
import type { CreatePageWithCaptureDeps } from "./pageCapture.ts";
import type { ProbeCacheIdentity } from "../../native/probe.ts";
import { StreamLimitError } from "../../browser/page/streamLimit.ts";
import type { StreamSetupOptions } from "./setup.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createPageWithCapture } from "./pageCapture.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../../config/paths.ts";
import { initializeUserChannels } from "../../config/channels/store/loadedChannels.ts";
import { isPageWaitError } from "../../browser/page/pageWait.ts";
import { loadHealthState } from "../../config/services/health/healthFile.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { markSignInNeedsLogin } from "../../config/services/health/signInHealth.ts";
import os from "node:os";
import path from "node:path";
import { persistProviderLineup } from "../../config/services/providerLineups.ts";
import { registerStreamController } from "../registry.helpers.ts";
import { settleProviderLineupWrites } from "../../config/services/providerLineups.helpers.ts";
import { setupStream } from "./setup.ts";
import { systemClock } from "homebridge-plugin-utils";

// A URL whose domain the profile layer already maps, so profile resolution settles locally instead of following redirects to discover a destination domain.
const STREAM_URL = "https://play.hbomax.com/channels";

// The probe-cache identity every case streams under. A stamp no classification was ever stored against means the cache lookup misses and nothing about encryption
// influences the path under test.
const PROBE_IDENTITY: ProbeCacheIdentity = { key: "classification-case", stamp: "classification-stamp" };

// The stream's start instant, which setup takes from the pending entry. A fixed instant, because no row here completes a tune whose monitor would report it.
const STREAM_START_TIME = 1700000000000;

// The stream's monotonic start, which setup takes from the pending entry beside its start instant, fixed for the same reason.
const STREAM_START_MONOTONIC = 0;

// The stream id every setupStream row registers its termination controller under.
const STREAM_ID = "classification-test";

// The capture surface every establishment is handed and the surface stub answers with.
const SURFACE: PixelSize = { height: 1080, width: 1920 };

// The persisted watch URL the direct-URL row's establishment resolves and navigates to, for the channel HBO's lineup names.
const PERSISTED_WATCH_URL = "https://play.hbomax.com/channel/watch/persisted-hint";

// The error a held navigation rejects with once its page is closed, in the words Puppeteer's closed target uses.
const TARGET_CLOSED = "Protocol error (Page.navigate): Target closed.";

// What the browser acquisition, the capture acquisition and the navigation do for the current case. A case sets exactly one of them to fail, which is what makes
// the phase the row names the phase the failure actually came from.
let browserFailure: Error | null = null;
let acquisitionFailure: Error | null = null;
let navigationFailure: Error | null = null;

// The failures the capture acquisition raises in turn ahead of the standing one, for the rows whose establishment acquires twice: a refusal and its retry.
let acquisitionQueue: Error[] = [];

// What the stub page's CSP bypass raises, and what the tab open raises, for the rows whose failure lands ahead of the capture lock.
let bypassFailure: Nullable<Error> = null;
let openFailure: Nullable<() => Error> = null;

// How many of the case's pages report themselves closed when their capture turn is granted, the shape a browser crash during the turn wait leaves.
let closedPages = 0;

// When set, a navigation holds until its page is closed, and this runs once it has begun, which is where the capture-end row ends the recording.
let onHeldNavigation: Nullable<() => void> = null;

// The capture's recording, which completes when a row settles it, ending the capture session the establishment built over it.
let recording = Promise.withResolvers<undefined>();

// How many times, and with what, the case's establishments handed a failure to the capture verdict, and the verdict the hand-off answers with.
let handedOff: unknown[] = [];
let verdictAnswer: Nullable<CaptureProbeOutcome> = null;
let verdictCalls = 0;

// How many navigations the case's stub pages were asked for.
let navigations = 0;

// How many CDP sessions the case's stub pages were asked for, which only the manifest interceptor's install asks a tune's page for on these paths.
let cdpSessionAsks = 0;

/**
 * Builds a stub page whose navigation is counted and raises the case's establishment failure, or holds until the page is closed when the case asks it to, and
 * which answers the handful of other members the failing path touches. The first pages a case marks closed report themselves closed from the start.
 * @returns A stub page.
 */
function makeStubPage(): Page {

  let closed = closedPages > 0;
  let navigation: Nullable<PromiseWithResolvers<undefined>> = null;

  if(closed) {

    closedPages--;
  }

  return {

    close: async (): Promise<void> => {

      closed = true;
      navigation?.reject(new Error(TARGET_CLOSED));
    },

    // The stub opens no CDP session, which the interceptor's install reads as an observer it could not attach, so a tune that installs one goes on without it.
    createCDPSession: async (): Promise<never> => {

      cdpSessionAsks++;

      throw new Error("The stub page opens no CDP session.");
    },
    evaluate: async (): Promise<unknown> => undefined,
    evaluateOnNewDocument: async (): Promise<void> => { /* The injected video-selector helper needs no real document on a stub. */ },
    goto: async (): Promise<undefined> => {

      navigations++;

      if(navigationFailure) {

        throw navigationFailure;
      }

      if(onHeldNavigation) {

        navigation = Promise.withResolvers<undefined>();
        onHeldNavigation();

        return navigation.promise;
      }

      return undefined;
    },
    isClosed: (): boolean => closed,

    // A document load waits through the page wait, which listens to the page while it runs; the stub delivers no events, so a load answers when its goto
    // does.
    mainFrame: (): unknown => ({ url: (): string => STREAM_URL }),
    off: (): void => { /* The stub delivers no page events. */ },
    on: (): void => { /* The stub delivers no page events. */ },
    setBypassCSP: async (): Promise<void> => {

      if(bypassFailure) {

        throw bypassFailure;
      }
    },
    url: (): string => STREAM_URL
  } as unknown as Page;
}

const deps: CreatePageWithCaptureDeps = {

  acquireCaptureStream: async (): Promise<CaptureStream> => {

    const queued = acquisitionQueue.shift();

    if(queued) {

      throw queued;
    }

    if(acquisitionFailure) {

      throw acquisitionFailure;
    }

    return makeCaptureStreamDouble({ stopped: recording.promise });
  },

  // What these rows read is the status code each phase's failure produces and what was handed off, so the verdict records each failure and answers with the
  // case's scripted verdict, none unless a refusal row asks for one, and no case waits on a probe.
  awaitCaptureVerdict: async (error: unknown): Promise<Nullable<CaptureProbeOutcome>> => {

    verdictCalls++;
    handedOff.push(error);

    return verdictAnswer;
  },
  clock: systemClock,
  emulateCaptureSurface: async (): Promise<PixelSize> => ({ height: 1080, width: 1920 }),
  getCurrentBrowser: async (): Promise<Browser> => {

    if(browserFailure) {

      throw browserFailure;
    }

    return { newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser;
  },
  installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
  installStreamPageLogging: (): void => { /* The page's event logging is not what this path measures. */ },
  openSharedWindowTab: async (): Promise<Page> => {

    if(openFailure) {

      throw openFailure();
    }

    return makeStubPage();
  },
  reaffirmCaptureSurface: async (): Promise<void> => { /* A failing establishment never reaches the re-affirmation. */ },
  startOverlayHandling: async (): Promise<void> => { /* No overlay poll matters on a failing establishment. */ },
  syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
};

/**
 * Runs a tune that is expected to fail, and hands back the setup error it produced. The tune runs under its stream's own registered controller, which a row
 * aborts to stop the stream and which is released when the tune ends.
 * @param overrides - The stream options a row changes, such as the profile its page loads under. The tune runs a static capture unless a row says otherwise.
 * @param tuneDeps - The collaborators the tune runs through, the suite's own unless a row hands them a clock of its own.
 * @returns The StreamSetupError the tune raised.
 */
async function runFailingTune(overrides: Partial<StreamSetupOptions> = {}, tuneDeps: CreatePageWithCaptureDeps = deps): Promise<StreamSetupError> {

  using stream = registerStreamController(STREAM_ID);

  try {

    await setupStream({ bitrateMode: "variable", codecString: "avc1.64002A", numericStreamId: 9401, probeIdentity: PROBE_IDENTITY,
      settings: makeStreamSettings(), signal: stream.controller.signal, startMonotonic: STREAM_START_MONOTONIC, startTime: STREAM_START_TIME, staticCapture: true,
      streamId: STREAM_ID, surface: SURFACE, url: STREAM_URL, ...overrides },
    (): void => { /* No circuit break on these paths. */ }, tuneDeps);
  } catch(error) {

    assert.ok(error instanceof StreamSetupError, "the tune failed as a setup error");

    return error;
  }

  throw new Error("The tune was expected to fail and did not.");
}

let dir: string;
let originalNavigationRetries: number;
let restoreError: () => void;

before(async () => {

  originalNavigationRetries = CONFIG.streaming.maxNavigationRetries;

  // A single navigation attempt keeps the failure immediate rather than spending the retry ladder's backoff sleeps on a stub that will never succeed.
  CONFIG.streaming.maxNavigationRetries = 1;

  // Every row drives a genuine setup failure, whose error line is expected and not what they measure.
  const original = LOG.error.bind(LOG);

  LOG.error = (): void => { /* The failure line is expected on every path. */ };
  restoreError = (): void => { LOG.error = original; };

  dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-classification-"));
  initializeDataDir(dir);
});

after(async () => {

  CONFIG.streaming.maxNavigationRetries = originalNavigationRetries;
  restoreError();

  // A row that evicts the persisted hint leaves the eviction's lineup write running unawaited, as the tune-failure path does, so it can still be in flight here.
  // The removal follows the settle rather than racing that write, which could land inside the removal and leave the directory behind.
  await settleProviderLineupWrites();
  await rm(dir, { force: true, recursive: true });
});

beforeEach(async () => {

  browserFailure = null;
  acquisitionFailure = null;
  acquisitionQueue = [];
  bypassFailure = null;
  cdpSessionAsks = 0;
  closedPages = 0;
  handedOff = [];
  navigationFailure = null;
  navigations = 0;
  onHeldNavigation = null;
  openFailure = null;
  recording = Promise.withResolvers<undefined>();
  verdictAnswer = null;
  verdictCalls = 0;

  // Reseed the direct-URL row's hint each case, because a case that reaches the coordinator's eviction removes it.
  await persistProviderLineup("hbomax", [{ channelSelector: "HBO", name: "HBO", watchUrl: PERSISTED_WATCH_URL }]);
});

describe("setupStream - capture-infrastructure classification across each establishment phase", () => {

  test("an acquisition-phase capture failure is classified and reaches the client as a back-off", async () => {

    // The acquisition phase: Chrome refusing the capture start itself. The 503 is what Channels DVR reads as "wait and retry" rather
    // than as a broken channel it should keep hammering.
    acquisitionFailure = new Error("Cannot capture a tab with an active stream.");

    const error = await runFailingTune();

    assert.equal(error.statusCode, 503, "a capture-infrastructure failure backs the client off");
  });

  test("an establishment-phase capture failure is classified too, and reaches the client the same way", async () => {

    /* The phase that is easiest to lose. The playback-initialization safety net surfaces here, past acquisition, as a TimeLimitError the classifier reads by its
     * type - but this failure travels through each rethrow point before any caller sees it. The row goes red if a rethrow converts the error into something the
     * classifier does not recognise, so the failure no longer reaches setupStream's status mapping as a 503.
     */
    navigationFailure = new TimeLimitError("Playback initialization timed out after 45 seconds.");

    const error = await runFailingTune();

    assert.equal(error.statusCode, 503, "an establishment-phase capture-infrastructure failure backs the client off the same way");
    assert.equal(verdictCalls, 1, "and the establishment catch handed the failure to the capture verdict once");
  });

  test("a site failure that is not capture infrastructure still reaches the client as a plain error", async () => {

    // The control that keeps the rows above from being satisfied by a path that answers 503 to everything. A site that simply will not load is the channel's
    // problem, not the capture system's, and the client should see it as such. The hand-off is unconditional, because the verdict does its own filtering. The
    // navigation count is what ties the 500 to the site, because a failure raised before the page was reached answers 500 as well.
    navigationFailure = new Error("The site returned an unexpected page.");

    const error = await runFailingTune();

    assert.equal(error.statusCode, 500, "a site-specific failure is not a capture-infrastructure back-off");
    assert.equal(verdictCalls, 1, "and the establishment catch still handed it to the capture verdict once");
    assert.equal(navigations, 1, "after the one navigation the establishment made, so the failure is the site's own");
  });

  test("a channel URL the validator refuses answers 400 with the validator's reason and one error line, before any tab opens", async (t) => {

    const errorLine = t.mock.method(LOG, "error", () => { /* Read below. */ });
    const url = "ftp://refused.example.test/live";
    let opened = 0;

    // A tab open fails this tune another way, so a 400 can come only from the check setup makes before any tab opens.
    openFailure = (): Error => {

      opened++;

      return new Error("No tab opens for a URL the validator refuses.");
    };

    // The channel names its profile, which settles the profile from the channel alone, with no redirect probe of the URL ahead of the check.
    const error = await runFailingTune({ channel: { name: "Refused", profile: "staticPage", url }, channelName: "refused", url });

    assert.equal(error.statusCode, 400, "the refused URL answers 400");
    assert.equal(error.userMessage, "URL must be a web address.", "with the validator's reason");
    assert.deepEqual(errorLine.mock.calls.map((call) => call.arguments), [[ "Invalid URL requested: %s - %s.", url, "URL must be a web address." ]],
      "and one error line naming the URL and the reason");
    assert.equal(opened, 0, "and no tab is opened for it");
  });

  test("a navigate step whose page wait gives up leaves with the navigate lapse, backs the client off and hands the capture verdict its failure", async (t) => {

    /* The plain load's page shows no progress, so its page wait gives up as stalled inside the one attempt this suite allows. The step leaves with the navigate
     * lapse stating the give-up it carries as its cause, and the lapse is a TimeLimitError, which the classification reads as capture infrastructure by its type.
     * The navigation timeout is raised past the stall window, so the stall rather than the ladder's deadline ends the attempt. The step and its load run on the
     * clock the tune's collaborators carry, a test clock the row walks from deadline to deadline once the load has begun.
     */
    const navigationTimeout = CONFIG.streaming.navigationTimeout;

    CONFIG.streaming.navigationTimeout = 12000;
    t.after(() => { CONFIG.streaming.navigationTimeout = navigationTimeout; });

    onHeldNavigation = (): void => { /* The load holds until its page is closed, showing no progress. */ };

    const clock = new TestClock(STREAM_START_TIME);
    const tune = runFailingTune({ profileOverride: "standard", staticCapture: false }, { ...deps, clock });
    let settled = false;

    void tune.then(() => { settled = true; }, () => { settled = true; });

    await settleUntil(() => navigations === 1, { description: "the tune's load to begin" });
    await advanceUntil(clock, () => settled, { description: "the tune to fail" });

    const error = await tune;
    const lapse = error.cause as Error;

    assert.equal(error.statusCode, 503, "the give-up backs the client off");
    assert.ok(lapse instanceof TimeLimitError, "through the navigate lapse, a time limit of PrismCast's own");
    assert.equal(lapse.message, formatError(lapse.cause) + ".", "stating the page wait's give-up alone, which names the limit its wait held");
    assert.ok(isPageWaitError(lapse.cause) && (lapse.cause.kind === "stalled"), "carrying the page wait's give-up as its cause");
    assert.deepEqual(handedOff, [lapse], "the lapse was handed to the capture verdict once");
    assert.equal(navigations, 1, "after the one navigation the attempt made");
  });

  test("a failure on a stream that was stopped while it tuned logs no error line, whatever its wording", async (t) => {

    // The stream is stopped as its page is set up, and the step under way then fails with a cancellation, a closed target or a detached frame, the open's double
    // standing in for that step. Nobody is waiting on a stopped stream's failure, so the stream's own state keeps the line quiet whichever words the failure carries.
    const error = t.mock.method(LOG, "error", () => { /* Read below. */ });
    const failures: Nullable<Error>[] = [ null, new Error("Protocol error (Target.createTarget): Target closed."), new Error("Navigating frame was detached") ];

    for(const failure of failures) {

      openFailure = (): Error => {

        const controller = getAbortController(STREAM_ID);

        controller?.abort();

        return failure ?? (controller?.signal.reason as Error);
      };

      // eslint-disable-next-line no-await-in-loop -- Each failure runs its own tune in turn.
      await runFailingTune();
    }

    assert.equal(error.mock.callCount(), 0, "no failure on a stopped stream wrote the setup failure line");
  });

  test("a failure on a stream still live logs its error line, whatever its wording", async (t) => {

    // A swapped player frame, a redirect's destroyed context, an aborted request and a session a crash closed all fail a stream nobody stopped, so each is
    // logged, though their words name a detached frame, a destroyed context, an abort or a closed session.
    const error = t.mock.method(LOG, "error", () => { /* Read below. */ });
    const failures = [ new Error("Navigating frame was detached"), new Error("Execution context was destroyed, most likely because of a navigation."),
      new Error("net::ERR_ABORTED at " + STREAM_URL), new Error("Protocol error (Page.navigate): Session closed. Most likely the page has been closed.") ];

    for(const failure of failures) {

      navigationFailure = failure;

      // eslint-disable-next-line no-await-in-loop -- Each failure runs its own tune in turn.
      await runFailingTune();
    }

    assert.deepEqual(error.mock.calls.map((call) => call.arguments), failures.map((failure) => [ "Stream setup failed for %s: %s.", STREAM_URL,
      formatError(failure) ]), "each failure on a live stream wrote the setup failure line once, with its own words");
  });

  test("a stream limit backs the client off with the limit's own message, writing no error line and leading with no sign-in guidance", async (t) => {

    /* The service plays no more streams for the account, which is no failure of the channel or of its sign-in. The row marks the sign-in subject of the source the tune
     * tries, the site abc.com, needs-login, so a failure that read the guidance would lead with it, as the control failure on the same state does.
     */
    const errorLine = t.mock.method(LOG, "error", () => { /* Read below. */ });

    await initializeUserChannels();
    await loadHealthState(null, new TestClock(STREAM_START_TIME));
    markSignInNeedsLogin({ domain: "abc.com", kind: "site" });

    const limitError = new StreamLimitError("HBO Max");

    navigationFailure = limitError;

    const limited = await runFailingTune({ channelName: "abc", sourceKey: "abc" });

    assert.equal(limited.statusCode, 503, "the limit backs the client off");
    assert.equal(limited.cause, limitError, "carrying the limit as its cause");
    assert.equal(limited.message, "Tune failed: HBO Max is at its stream limit.", "naming the limit");
    assert.equal(limited.userMessage, "HBO Max is at its stream limit. Try again once a stream on it ends.", "and telling the client when to try again");
    assert.equal(errorLine.mock.callCount(), 0, "with no error line");

    navigationFailure = new Error("The site returned an unexpected page.");

    const control = await runFailingTune({ channelName: "abc", sourceKey: "abc" });

    assert.match(control.userMessage, /^HBO Max needs login\./, "the control failure on the same state leads with the guidance");
    assert.equal(errorLine.mock.callCount(), 1, "and writes its error line");
  });

  test("a launch-gate failure reaches the client as a back-off by its type, with its cause kept", async () => {

    /* The browser launched but its capture probe found no working capture, so the acquisition of a browser for this tune rejects with the gate's error. Its
     * message names a probe detail no pattern recognises, so only the type can earn the 503, and the setup error carries the gate's error as its cause.
     */
    const launchError = new CaptureLaunchError("Capture system verification failed after 3 attempts: The page reported no video dimensions.");

    browserFailure = launchError;

    const error = await runFailingTune();

    assert.equal(error.statusCode, 503, "a launch-gate failure backs the client off");
    assert.equal(error.cause, launchError, "and the setup error keeps the gate's error as its cause");
  });
});

describe("createPageWithCapture - the one hand-off to the capture verdict", () => {

  /**
   * Builds the options for an establishment driven directly rather than through setupStream.
   * @param overrides - The profile, the stream's signal and whether the establishment is a replacement.
   * @returns The options for createPageWithCapture.
   */
  function makeOptions(overrides: { profile: ResolvedSiteProfile; tabReplacement?: boolean }): Parameters<typeof createPageWithCapture>[0] {

    return { bitrateMode: "variable", codecString: "avc1.64002A", settings: makeStreamSettings(), signal: new AbortController().signal,
      skipManifestInterception: true, surface: SURFACE, url: STREAM_URL, ...overrides };
  }

  test("a tab open that runs past its evaluate bound is handed to the verdict once and backs the client off", async () => {

    // The open runs ahead of the capture lock, where no catch of the establishment's own sits, so the one hand-off as the failure leaves is what reaches it.
    const lapse = new EvaluateTimeoutError(15000);

    openFailure = (): Error => lapse;

    const error = await runFailingTune();

    assert.equal(error.statusCode, 503, "the bound's lapse reads as capture infrastructure");
    assert.deepEqual(handedOff, [lapse], "and was handed to the capture verdict once");
  });

  test("a protocol timeout at the CSP bypass, raised by Puppeteer itself, is handed to the verdict once and backs the client off", async () => {

    const lapse = await driveProtocolTimeout("Page.setBypassCSP");

    bypassFailure = lapse;

    const error = await runFailingTune();

    assert.equal(error.statusCode, 503, "the protocol timeout reads as capture infrastructure");
    assert.deepEqual(handedOff, [lapse], "and was handed to the capture verdict once");
  });

  test("a closed-page re-entry's own failure is handed off once", async () => {

    // The first page reads closed at its capture turn, so the establishment re-enters on a fresh page, whose capture start then fails. The re-entry runs inside
    // the establishment, so its failure leaves through the one hand-off once rather than through a hand-off of its own as well.
    closedPages = 1;
    acquisitionFailure = new Error("Cannot capture a tab with an active stream.");

    await runFailingTune();

    assert.deepEqual(handedOff, [acquisitionFailure], "the re-entry's failure was handed off once");
  });

  test("a refusal retry's own failure is handed off once, after the refusal whose verdict it waited on", async (t) => {

    // The refusal's verdict answers captured, so the establishment retries once, and the retry's capture start fails another way. The refusal reached the verdict
    // as the wait the retry turns on, and the retry's failure reaches it once more, as its own.
    t.mock.method(LOG, "info", () => undefined);

    const refusal = new Error(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE);
    const retryFailure = new Error("Cannot capture a tab with an active stream.");

    acquisitionQueue = [ refusal, retryFailure ];
    verdictAnswer = { kind: "captured" };

    await runFailingTune();

    assert.deepEqual(handedOff, [ refusal, retryFailure ], "the refusal once, as the verdict it waited on, then the retry's failure once");
  });

  test("a refusal rethrown after its verdict decided nothing takes no second hand-off", async () => {

    // A verdict that decides nothing leaves no second establishment to start from, so the refusal leaves as the tune's failure, already answered by its verdict.
    const refusal = new Error(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE);

    acquisitionQueue = [refusal];

    const error = await runFailingTune();

    assert.equal(error.cause, refusal, "precondition: the refusal is the tune's failure");
    assert.deepEqual(handedOff, [refusal], "handed off once, as the verdict the establishment waited on");
  });

  test("a failure that is the stream's own termination is handed off by no one", async () => {

    // The stream is terminated as its page is set up, and the failure carries the termination's reason, as the establishment's own read of its signal throws it, the
    // open's double standing in for that read. The reason is no evidence about the browser.
    let reason: unknown;

    openFailure = (): Error => {

      const controller = getAbortController(STREAM_ID);

      controller?.abort();
      reason = controller?.signal.reason;

      return reason as Error;
    };

    const error = await runFailingTune();

    assert.ok((reason !== undefined) && (error.cause === reason), "precondition: the tune failed with the termination's reason");
    assert.deepEqual(handedOff, [], "and nothing was handed to the capture verdict");
  });

  test("a replacement's tune ended by its capture's end is handed off by no one", async () => {

    // The capture's end names its recording, a signature the classifier would read as a fault of the browser, so the establishment answers it itself.
    const restore = assertNoUnhandledRejections();

    onHeldNavigation = (): void => { recording.resolve(undefined); };

    await assert.rejects(createPageWithCapture(makeOptions({ profile: makeProfile({ staticCapture: true }), tabReplacement: true }), deps),
      { constructor: Error, message: "The capture's recording ended on its own." }, "precondition: the capture's end ended the tune");

    assert.deepEqual(handedOff, [], "and nothing was handed to the capture verdict");

    await immediate();
    restore();
  });

  test("a direct watch URL's failure is handed off by no one, since it asks for another attempt", async () => {

    // The navigation to the persisted hint fails on evidence against it, so the establishment leaves typed for setupStream's guide attempt, which hands off its own.
    navigationFailure = new Error("navigation refused");

    await assert.rejects(createPageWithCapture(makeOptions({ profile: makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector: "HBO" }) }), deps),
      DirectUrlEstablishmentError, "precondition: the failure left typed");

    assert.deepEqual(handedOff, [], "and nothing was handed to the capture verdict");
  });
});

describe("setupStream - a channel the probe cache holds as DRM skips the manifest interceptor for the cache's day", () => {

  /* setupStream reads the probe cache on its collaborators' clock before it opens a tab, and a channel the cache holds as DRM tunes with no manifest interceptor,
   * which would watch for a playlist native streaming cannot use. Each row classifies the channel as DRM through a probe on the row's clock, the clock the tune's
   * collaborators carry, steps the time of day, and runs a tune that fails at its navigation at the cache's last millisecond and another one millisecond past it:
   * the first installs no interceptor and asks its page for no CDP session, and the second, past the entry's day, installs one, which asks.
   */

  // Mirrors PROBE_CACHE_TTL in probe.ts, a day, which is private to the module.
  const PROBE_CACHE_TTL_MS = 24 * 60 * 60 * 1000;

  // An hour, the step of the time of day each row takes.
  const WALL_STEP_MS = 3600000;

  // The identity the rows' channel streams under, and the playlist its seeding probe classifies as DRM.
  const DRM_IDENTITY: ProbeCacheIdentity = { key: "drm-skip-case", stamp: "drm-skip-stamp" };
  const DRM_PLAYLIST_URL = "https://cdn.test/drm-skip.m3u8";

  /**
   * Seeds the cache on a fresh clock, steps its time of day, and counts the CDP sessions the tunes at the cache's last millisecond and one past it ask for.
   * @param t - The row's context, whose mock answers the seeding probe's fetch.
   * @param stepMs - The step of the time of day, forward when positive.
   */
  async function readSkipDay(t: TestContext, stepMs: number): Promise<void> {

    const playlist = "#EXTM3U\n#EXT-X-TARGETDURATION:6\n#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"skd://x\"\n#EXTINF:6,\nseg0.ts\n";

    t.mock.method(globalThis, "fetch", async (): Promise<Response> => new Response(playlist, { status: 200 }));

    const clock = new TestClock(STREAM_START_TIME);

    clearProbeCache(DRM_IDENTITY.key);

    const seeded = await probeManifest(DRM_PLAYLIST_URL, DRM_IDENTITY, { clock });

    assert.equal(seeded?.encryption, "drm", "precondition: the seeding probe classified the channel as DRM");

    clock.stepWall(stepMs);
    clock.advance(PROBE_CACHE_TTL_MS);
    navigationFailure = new Error("The site returned an unexpected page.");

    await runFailingTune({ probeIdentity: DRM_IDENTITY }, { ...deps, clock });

    assert.equal(navigations, 1, "precondition: the tune reached its navigation, past the interceptor's install");
    assert.equal(cdpSessionAsks, 0, "a tune at the cache's last millisecond installs no interceptor");

    clock.advance(1);

    await runFailingTune({ probeIdentity: DRM_IDENTITY }, { ...deps, clock });

    assert.equal(cdpSessionAsks, 1, "a tune one millisecond past the cache's day installs one");
  }

  test("a DRM channel skips the interceptor for the cache's day and installs it one millisecond past when the time of day steps forward an hour", async (t) => {

    await readSkipDay(t, WALL_STEP_MS);
  });

  test("a DRM channel skips the interceptor for the cache's day and installs it one millisecond past when the time of day steps back an hour", async (t) => {

    await readSkipDay(t, -WALL_STEP_MS);
  });
});
