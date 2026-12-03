/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.walk.test.ts: Tests for a channel tune's walk over its sources. A tune that fails before its first video tries the channel's next source on the same stream:
 * one registration, one reservation and one stop signal across its attempts, each attempt reading its own source for everything its setup is handed, and every step
 * after setup returns reading the source that played. The walk ends on a failure the next source would meet as well, on its last source, and at a boundary between
 * attempts: the stream ended, login mode, a shutdown, or no client left. A limit on a service that holds one stream ends, once in a walk, PrismCast's own stream
 * there whose client has left, and the walk tries that source again, while a service holding as many of PrismCast's streams as it allows is tried after the rest
 * and every other limit a walk meets is learned. An attempt that shows no video a delay past its capture's acquisition gets a head start, the next source on
 * another service tuning beside it, and whichever plays first keeps the stream. And the walk is held to a time limit from the stream's start, a one-shot
 * on the injected clock that fires the stream's stop signal and ends the stream as failed, which never outlives the walk. A source whose failure is its own, one
 * that marks the channel and moves the walk on, is tried last by the channel's next tunes until it plays under the binding it failed on, and every row starts
 * with that memory empty. A stream ended while its relay starts answers as ended, with nothing reported for it, and the blocking route answers a stream ended
 * during its setup with a 404.
 *
 * Most rows drive the real registration, walk, segmenter attachment and marks through initializeStream and completeStreamSetup, with the setup collaborator, the
 * clock, the native coordinator and the tab replacement's collaborators substituted at their InitializeStreamDeps port, so no Chrome is involved: the substituted
 * setup records what each attempt was handed and answers as the row scripts it. Some rows reach a tune through what meets it from outside while it runs: a
 * request on another route joining its registration, the stream-management route stopping it, and the HDHomeRun tuner states naming it. The composed rows at the
 * end run the real setupStream under scripted browser-boundary collaborators, as its own suites do, so the real navigation and the real status composition run
 * beneath the walk. Every row unwinds what its registration registered.
 */
import type { Browser, HTTPResponse, Page } from "puppeteer-core";
import { BrowserUnavailableError, CaptureLaunchError, setGracefulShutdown } from "../browser/index.ts";
import type { CreatePageWithCaptureDeps, CreatePageWithCaptureResult, StreamSetupOptions, StreamSetupResult, TabReplacementHandlerFactory } from "./setup.ts";
import type { FMP4SegmenterResult, SegmenterContinuity } from "./fmp4Segmenter.ts";
import type { HealthEvent, SourceDelivery } from "../config/health.ts";
import type { InitializeStreamDeps, TuneSources } from "./hls.ts";
import { LOG, TimeLimitError, extractDomain, getAbortController, getAbortSignal, resolvePrerollFFmpegPath,
  unregisterAbortController } from "../utils/index.ts";
import type { MonitorCallbacks, MonitorDeps, StreamEndKind } from "./monitor.ts";
import type { Nullable, PixelSize, ResolvedChannel, ResolvedSiteProfile, SignInSubject } from "../types/index.ts";
import { PageClosedRetriesExhaustedError, StreamSetupError, labelTuneSource, setupStream } from "./setup.ts";
import { STREAM_END_REASONS, monitorPlaybackHealth } from "./monitor.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { capturingLog, flushMicrotasks, makeAfterSetupDeps, makeCaptureStreamDouble, makeFakePage, makePageResponse, makePlayedSetupResult } from "../testing.helpers.ts";
import { cleanupIdleStreams, completeStreamSetup, ensureChannelStream, handleHLSPlaylist, initializeStream, joinChannelStream, registerPendingStream,
  serviceStreamReader, validateChannel } from "./hls.ts";
import { clearLoginState, setLoginDeps, startLoginMode } from "../browser/login.ts";
import { deleteChannelStreamId, getChannelStreamId, terminateStream } from "./lifecycle.ts";
import { emitStreamHealthChanged, getStreamStatus, projectSourceAttempts } from "./statusEmitter.ts";
import { findPlayedAttempt, getAllStreams, getStream, getStreamCount, getStreamSegmenter, isCaptureIdentity, isHardwareAccelerated, listStreamPages,
  makePendingCaptureIdentity, onStreamRegistered, registerStream, unregisterStream } from "./registry.ts";
import { flushHealthStateNow, getHealthSnapshot, getLearnedSize, getSignInState, listDeliveredSizeSources, loadHealthState, markSignInNeedsLogin,
  markSourceFailed, readSourceDelivery, subscribeToHealth } from "../config/health.ts";
import { getDemotionReasons, getFirstSource, getRecentFailurePhrase, getResolvedChannel, getSourceDomain, isUntrackedSource, readTuneWalk,
  setChannelSources, setServiceOrder } from "../config/services.ts";
import { initializeUserChannels, mutateChannels } from "../config/userChannels.ts";
import { makeExpressStub, makeReqRes } from "../routes/express.helpers.ts";
import { makeNativeIdentity, makeRegistryEntry } from "./registry.helpers.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { readDemotionKeys, readStreamLimit, recordSourceFailure, resetSourceDemotion, setServiceStreamReader, subscribeToDemotion } from "../config/demotion.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureImpairment } from "../browser/index.ts";
import type { CaptureStream } from "../capture/index.ts";
import { CaptureTurnTimeoutError } from "./captureLock.ts";
import type { DemotionEvent } from "../config/demotion.ts";
import type { Express } from "express";
import type { ManifestInterceptorHandle } from "../browser/manifestInterceptor.ts";
import type { MonitorHandle } from "./recovery.ts";
import type { NativeProxy } from "../native/proxy.ts";
import type { NativeStreamResult } from "../native/index.ts";
import { StreamLimitError } from "../browser/streamLimit.ts";
import type { StreamRegistryEntry } from "./registry.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import { TuneFailureError } from "../browser/tuneFailure.ts";
import assert from "node:assert/strict";
import { buildChannelMap } from "../hdhr/channelMap.ts";
import { buildProbeCacheStamp } from "../native/probe.ts";
import { captureCodecName } from "./codec.ts";
import { createRecoveryMetrics } from "./recovery.ts";
import { getPresetViewportFor } from "../config/presets.ts";
import { getTunerStates } from "../hdhr/tunerState.ts";
import { handleMpegTsStream } from "./mpegts.ts";
import { initializeDataDir } from "../config/paths.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import os from "node:os";
import path from "node:path";
import { readChannelRecord } from "../routes/config/channels/table.ts";
import { resolveProfile } from "../config/profiles.ts";
import { setupStreamsEndpoint } from "../routes/streams.ts";
import { systemClock } from "homebridge-plugin-utils";
import { useStreamsOnClock } from "./streamClock.helpers.ts";
import { watchTuneLink } from "../browser/linkReading.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's walk fails is tried last by every later tune in the process, which would
// move the next row's walk. A describe whose rows read the memory's window puts it on the walk's clock as well.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

// The channel the scripted rows tune. With the row's list saved its walk is its own website, then Hulu, then YouTube TV.
const CHANNEL = "abc";

// The list every walking row saves, under which the channel's walk names its website, then Hulu, then YouTube TV.
const LIST = [ "hulu", "yttv" ];

// How long a tune's walk and a failover walk may run, a copy of hls.ts's setup ceiling, which the module does not export.
const SETUP_CEILING_MS = 300000;

// A page that answers what a stream's termination asks of its page, whether it is open and its close, for a row that ends a stream holding one.
const OPEN_PAGE = { close: async (): Promise<void> => undefined, isClosed: (): boolean => false } as unknown as Page;

// What each attempt's setup was handed, in order, and the unwinding each played attempt owes.
let handed: StreamSetupOptions[] = [];
let unwinds: (() => void)[] = [];

/**
 * How a scripted attempt answers: it plays, it fails with the given error, or it runs the row's moment first and then answers.
 */
type Answer = Error | "play" | { readonly answer: Error | "play"; readonly during: (options: StreamSetupOptions) => Promise<void> | void };

/**
 * Builds the result a played attempt answers with through the shared double, and registers its unwinding with the row's.
 * @param options - What the attempt's setup was handed.
 * @param clock - The row's clock, on which the result's capture delivers its sound.
 * @param cleanups - Counts the result's cleanup calls, when a row reads them.
 * @returns The setup result.
 */
function playedResult(options: StreamSetupOptions, clock: TestClock, cleanups?: { count: number }): StreamSetupResult {

  const { result, unwind } = makePlayedSetupResult(options, { cleanups, clock });

  unwinds.push(unwind);

  return result;
}

/**
 * Builds the collaborators a row's tune reaches: a setup that records its options and answers each attempt as the row scripts it, the attempt past the script's end
 * playing, the row's clock, and the collaborators after setup.
 * @param answers - How each attempt answers, in order.
 * @param clock - The clock the walk reads and arms its time limit on.
 * @returns The substituted collaborators.
 */
function makeDeps(answers: readonly Answer[], clock: TestClock): InitializeStreamDeps {

  return {

    ...makeAfterSetupDeps(clock),
    clock,
    setupStream: async (options: StreamSetupOptions): Promise<StreamSetupResult> => {

      const step = answers[handed.length] ?? "play";

      handed.push(options);

      const answer = (typeof step === "object") && !(step instanceof Error) ? step : { answer: step, during: (): void => { /* Nothing happens during it. */ } };

      await answer.during(options);

      if(answer.answer instanceof Error) {

        throw answer.answer;
      }

      return playedResult(options, clock);
    }
  };
}

/**
 * Builds a setup failure the walk tries the next source on, a tune that did not start playing.
 * @returns The failure.
 */
function unplayed(): StreamSetupError {

  return new StreamSetupError("Stream error.", 500, "Failed to start stream.", { cause: new Error("navigation refused") });
}

/**
 * Builds a setup failure whose cause the walk reads, as setupStream shapes each.
 * @param cause - The failure's cause.
 * @param statusCode - The failure's status.
 * @returns The failure.
 */
function failedWith(cause: Error, statusCode = 500): StreamSetupError {

  return new StreamSetupError("Stream error.", statusCode, "Failed to start stream.", { cause });
}

/**
 * Reads the fallback warnings a row's log mock recorded.
 * @param warn - The warn mock.
 * @returns Each fallback warning's arguments.
 */
function fallbackLines(warn: { mock: { calls: { arguments: unknown[] }[] } }): unknown[][] {

  return warn.mock.calls.filter((call) => call.arguments[0] === "Falling back to %s for %s: %s %s.").map((call) => call.arguments);
}

/**
 * Reads how a source's last establishment delivered, under the binding and the source's domain a tune of it reads.
 * @param sourceKey - The source's key.
 * @returns The delivery, or null when the source has not established.
 */
function deliveryOf(sourceKey: string): Nullable<SourceDelivery> {

  const channel = getResolvedChannel(sourceKey);

  assert.ok(channel, "precondition: the source resolves to a channel");

  return readSourceDelivery(sourceKey, { channel, domain: getSourceDomain(sourceKey) });
}

/**
 * Drives the real login-mode flag true through the production login override, as the login suite does.
 */
async function beginLoginMode(): Promise<void> {

  const page = { close: async (): Promise<void> => undefined, goto: async (): Promise<void> => undefined, isClosed: (): boolean => false, off: (): void => undefined,
    on: (): void => undefined } as unknown as Page;

  setLoginDeps({

    getBrowserInstance: (): Browser => ({ connected: true, newPage: async (): Promise<Page> => page }) as unknown as Browser,
    openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
    prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
    restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
    syncWindowVisibility: async (): Promise<void> => { /* Not exercised here. */ }
  });

  await startLoginMode("https://www.stub-login.test/login");
}

describe("completeStreamSetup - the walk over a channel's sources", () => {

  let clock: TestClock;
  let dir: string;
  let restoreStreams: () => void;

  beforeEach(async () => {

    handed = [];
    unwinds = [];
    clock = new TestClock(Date.now());

    // Stream delivery reads the walk's clock, so a request a row sends stamps the stream on the timeline the walk's client terms read.
    restoreStreams = useStreamsOnClock(clock);
    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-walk-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    await loadHealthState(null, new TestClock(1700000000000));
    setServiceOrder(LIST);

    // The memory reads the walk's clock, so a row that advances the walk's time moves a recent failure's window with it, and it reads the streams PrismCast holds
    // on each service through the production reader the composition root registers, so a service at its limit is tried last as it is in production.
    resetSourceDemotion(clock);
    setServiceStreamReader(serviceStreamReader);
  });

  afterEach(async () => {

    restoreStreams();

    for(const unwind of unwinds) {

      unwind();
    }

    for(const options of handed) {

      if(getStream(options.numericStreamId)) {

        unregisterAbortController(options.streamId);
        unregisterStream(options.numericStreamId);
      }
    }

    deleteChannelStreamId(CHANNEL);
    clearLoginState();
    setGracefulShutdown(false);
    setChannelSources({});
    setServiceOrder([]);
    await flushHealthStateNow();
    initializeDataDir(os.tmpdir());
    await rm(dir, { force: true, recursive: true });
  });

  /**
   * Validates the channel and tunes it through the blocking path, as a route does, answering each attempt as the row scripts it.
   * @param answers - How each attempt answers.
   * @param options - The tune's starter predicate, fallback setting and profile override, when the row sets them.
   * @param options.clientWaiting - Whether the blocking starter still waits.
   * @param options.fallbackOff - Whether the request turned fallback off.
   * @param options.profileOverride - The request's profile override.
   * @returns The tune's stream id, or the failure it threw.
   */
  async function tune(answers: readonly Answer[], options: { clientWaiting?: () => boolean; fallbackOff?: boolean; profileOverride?: string } = {}): Promise<{
    error?: unknown; streamId?: Nullable<number>; }> {

    const validation = validateChannel(CHANNEL, { fallbackOff: options.fallbackOff, profileOverride: options.profileOverride });

    assert.ok(validation.valid, "precondition: the channel validates");

    try {

      return { streamId: await initializeStream({ channelName: CHANNEL, clientAddress: null, clientWaiting: options.clientWaiting,
        fallbackOff: options.fallbackOff, profileOverride: options.profileOverride, sources: validation.sources }, makeDeps(answers, clock)) };
    } catch(error) {

      return { error };
    }
  }

  test("with no list saved a failed tune tries its one source and writes no fallback line", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    setServiceOrder([]);

    const failure = unplayed();
    const { error } = await tune([failure]);

    assert.equal(handed.length, 1, "one source is tried, as the walk with no list is its head alone");
    assert.equal(error, failure, "and its failure is the tune's");
    assert.deepEqual(fallbackLines(warn), [], "with no fallback line");
    assert.equal(readChannelRecord(CHANNEL)?.status, "failed", "and the source reads failed, as with no walk");
  });

  test("a failed source falls back to the next, which every step after setup reads, with one warning naming the source tried and the one that failed", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const events: HealthEvent["status"][] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.status); });

    try {

      // The stream's URL as the second attempt runs, before the setup that plays fills the entry in.
      let urlDuring: string | undefined;

      const { streamId } = await tune([ unplayed(), { answer: "play", during: (options): void => { urlDuring = getStream(options.numericStreamId)?.url; } } ]);
      const hulu = getResolvedChannel("abc-hulu");
      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the walk's second source played");
      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc", "abc-hulu" ], "the first source failed and the second was tried");
      assert.deepEqual(fallbackLines(warn), [[ "Falling back to %s for %s: %s %s.", "Hulu", "ABC", "ABC.com", "did not start playing" ]],
        "one warning names the source tried next, the channel, the source that failed and why");
      assert.equal(handed[1]?.url, "https://www.hulu.com/live", "the second attempt tunes its own source's URL");
      assert.equal(handed[1].probeIdentity.stamp, buildProbeCacheStamp({ channelSelector: hulu?.channelSelector, profile: hulu?.profile, url: handed[1].url }),
        "under the probe stamp its own source's binding derives");
      assert.equal(urlDuring, handed[1].url, "and the stream's URL is the attempt's from its start");
      assert.equal(entry.url, handed[1].url, "and the source that played once it has");
      assert.deepEqual(entry.sourceAttempts.map(({ key, outcome }) => ({ key, kind: outcome?.kind })), [ { key: "abc", kind: "next" },
        { key: "abc-hulu", kind: "played" } ], "the stream records each attempt, the first failed and the second played");
      assert.equal(readChannelRecord(CHANNEL)?.source, "abc-hulu", "the channel's record names the source that played, the source it last tuned");
      assert.equal(readChannelRecord(CHANNEL)?.status, "success");
      assert.deepEqual([ getHealthSnapshot().sources[CHANNEL]?.outcome, getHealthSnapshot().sources["abc-hulu"]?.outcome ], [ "failed", "played" ],
        "each attempt wrote its own result, the website's failure and Hulu's play");
      assert.equal(getSignInState({ id: "hulu", kind: "signIn" })?.status, "verified", "the sign-in that played is verified");
      assert.equal(getSignInState({ domain: "abc.com", kind: "site" }), null, "and the site that failed proved nothing");
      assert.deepEqual(events, [ "failed", "success", undefined ], "the tune emits one health event per attempt, the failure as it settled and then the play, " +
        "and one for the delivery the play's establishment recorded, which records no tune's status");
    } finally {

      unsubscribe();
    }
  });

  test("a channel website's play verifies its site on a confirmed reading of the site's own answers, and on a logged-out reading or none verifies nothing",
    async (t) => {

      t.mock.method(LOG, "warn", () => undefined);

      // ABC's website, the walk's first source, a channel website whose subject is the site.
      const site: SignInSubject = { domain: "abc.com", kind: "site" };

      /**
       * Tunes the channel through a setup that plays at once, standing in for the establishment's watch: the played page carries the tune's reading, handed the
       * site's answer, if any, before the setup answers. The stream ends once its play is recorded, so the next tune starts its own.
       * @param answer - The site's answer the tune read, or null for none.
       * @returns The subject the play's health event verified, or null when it verified none.
       */
      const playWith = async (answer: Nullable<HTTPResponse>): Promise<Nullable<SignInSubject> | undefined> => {

        const deps: InitializeStreamDeps = {

          ...makeDeps([], clock),
          setupStream: async (options: StreamSetupOptions): Promise<StreamSetupResult> => {

            const fake = makeFakePage({ clock });
            const result = playedResult(options, clock);

            handed.push(options);
            Object.assign(result.page, { off: fake.page.off.bind(fake.page), on: fake.page.on.bind(fake.page) });

            const watch = watchTuneLink(result.page, clock);

            if(answer !== null) {

              fake.emit("response", answer);
              await flushMicrotasks();
            }

            watch.stop();

            return result;
          }
        };
        const validation = validateChannel(CHANNEL);
        const plays: HealthEvent[] = [];
        const unsubscribe = subscribeToHealth((event) => {

          if(event.status === "success") {

            plays.push(event);
          }
        });

        assert.ok(validation.valid, "precondition: the channel validates");

        try {

          const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources }, deps);

          assert.equal(handed.at(-1)?.sourceKey, "abc", "precondition: the website's own source played");
          terminateStream(streamId ?? 0, CHANNEL, "the row is done with it");
        } finally {

          unsubscribe();
        }

        assert.equal(plays.length, 1, "precondition: the play is recorded once");

        return plays[0]?.subject;
      };

      const regular = makePageResponse({ body: JSON.stringify({ profiles: { CaseProvider: { notAfter: clock.now() + 86400000, notBefore: clock.now(),
        type: "regular" } } }), url: "https://sp.auth.adobe.com/api/v2/CASEREQ/profiles" });
      const authorized = makePageResponse({ body: JSON.stringify({ decisions: [{ authorized: true, mvpd: "CaseProvider" }] }), method: "POST",
        url: "https://sp.auth.adobe.com/api/v2/CASEREQ/decisions/authorize/CaseProvider" });
      const empty = makePageResponse({ body: JSON.stringify({ profiles: {} }), url: "https://sp.auth.adobe.com/api/v2/CASEREQ/profiles" });

      assert.deepEqual(await playWith(regular), site, "a confirmed profile answer verifies the site at its play");
      assert.deepEqual(await playWith(authorized), site, "and so does an authorized decision on Adobe's REST authorize path, the family ABC's own answers come in");
      assert.equal(await playWith(empty), null, "a logged-out reading verifies nothing");
      assert.equal(await playWith(null), null, "and a tune that read no answer verifies nothing");
      assert.equal(getSignInState(site)?.status, "verified", "the confirmed plays left the site verified");
    });

  test("a walk whose second source plays builds its tab replacement on that source's URL", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    // The URL each replacement establishment was handed. Each fails, so the replacement leaves the stream as it was.
    const establishments: string[] = [];
    const deps: InitializeStreamDeps = {

      ...makeDeps([unplayed()], clock),
      tabReplacement: {

        clock,
        createPageWithCapture: async ({ url }): Promise<never> => {

          establishments.push(url);

          throw new Error("The replacement's establishment is read for its URL alone.");
        },
        unregisterManagedPage: (): void => { /* A failed replacement releases no page. */ }
      }
    };
    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources }, deps);
    const [ first, second ] = handed;

    assert.ok(getStream(streamId ?? 0) && first && second?.onTabReplacementFactory, "precondition: the walk's second source played");
    assert.notEqual(second.url, first.url, "precondition: each attempt tuned its own source's URL");

    const replace = second.onTabReplacementFactory(second.numericStreamId, second.streamId, makeProfile());

    assert.equal(await replace(), null, "a replacement after the tune answers its failed establishment");
    assert.deepEqual(establishments, [second.url], "and tunes the source that played");
  });

  test("a walk whose second source plays hands the native relay that source's URL", async () => {

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    // The URL each native attempt was handed. Each finds the manifest not viable, so the stream goes on to capture as such a stream does.
    const relayed: string[] = [];
    const scripted = makeDeps([unplayed()], clock);
    const deps: InitializeStreamDeps = {

      ...scripted,
      attemptNativeStreaming: async ({ url }): Promise<null> => {

        relayed.push(url);

        return null;
      },

      // The setup that plays hands back an interception, as a page whose manifest the interceptor caught does, so the native attempt runs.
      setupStream: async (options, onSourceFailed): Promise<StreamSetupResult> => ({ ...(await scripted.setupStream(options, onSourceFailed)),
        manifestInterception: { promise: Promise.withResolvers<null>().promise } as unknown as ManifestInterceptorHandle })
    };
    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources }, deps);
    const [ first, second ] = handed;

    assert.ok(getStream(streamId ?? 0) && first && second, "precondition: the walk's second source played");
    assert.notEqual(second.url, first.url, "precondition: each attempt tuned its own source's URL");
    assert.deepEqual(relayed, [second.url], "the native attempt is handed the URL of the source that played");
  });

  test("a stream ended while its relay starts is answered as ended, with no Streaming line, no success mark and no status left behind", async (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    const scripted = makeDeps([], clock);
    const relay: NativeProxy = { ...makeNativeIdentity().nativeProxy, start: (): void => { /* The relay stores nothing a row reads. */ } };
    const deps: InitializeStreamDeps = {

      ...scripted,
      attemptNativeStreaming: async (): Promise<NativeStreamResult> => ({ bandwidth: 0, codec: "H264", container: "ts", frameRate: null, hasAudio: false,
        proxy: relay, resolution: null }),

      // The setup that plays hands back an interception, so the native attempt runs, and a page whose audio suppression ends the stream, as a request that ends
      // the stream can while its relay starts.
      setupStream: async (options, onSourceFailed): Promise<StreamSetupResult> => {

        const result = await scripted.setupStream(options, onSourceFailed);
        const page = { close: async (): Promise<void> => undefined, evaluateOnNewDocument: async (): Promise<void> => {

          terminateStream(options.numericStreamId, CHANNEL, "test ending");
        }, isClosed: (): boolean => false } as unknown as Page;

        return { ...result, manifestInterception: { promise: Promise.withResolvers<null>().promise } as unknown as ManifestInterceptorHandle, page };
      }
    };
    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources }, deps);
    const [attempt] = handed;

    assert.ok(attempt, "precondition: the tune's one source was tried");
    assert.equal(streamId, null, "the tune answers that its stream ended");
    assert.equal(info.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Streaming ")).length, 0, "with no Streaming line");
    assert.equal(readChannelRecord(CHANNEL)?.status, undefined, "no success mark");
    assert.equal(getStreamStatus(attempt.numericStreamId), undefined, "and no status left behind");
  });

  test("the blocking route answers a stream that ends during its setup with the 404 a stream terminated otherwise hears, leaving no request open", async () => {

    /* The blocking route sets up on the default collaborators, so no row reaches its relay's start without Chrome. A registration subscriber that ends the stream
     * as it registers is the reachable stand-in for that window: the setup answers null for a stream already ended, as it does for one ended while its relay
     * starts (the row above), and the route reads every null alike. No production path ends a stream inside its own registration, and the registration writes
     * the channel's mapping after its subscribers run, which the suite's cleanup deletes.
     */
    const stop = onStreamRegistered(() => {

      const registered = getAllStreams().at(-1);

      if(registered) {

        terminateStream(registered.id, CHANNEL, "test ending");
      }
    });

    try {

      const { req, res, send, status } = makeReqRes({ ip: "192.168.1.73", params: { name: CHANNEL } });

      await handleHLSPlaylist(req, res);

      assert.equal(status.mock.calls[0]?.arguments[0], 404, "the blocking route answers the stream as ended");
      assert.equal(send.mock.calls[0]?.arguments[0], "Stream not found.");
    } finally {

      stop();
    }
  });

  test("every attempt runs on the stream's one registration, reservation, stop signal and start, and the first status lists each attempt's record", async () => {

    const { streamId } = await tune([unplayed()]);
    const [ first, second ] = handed;
    const entry = getStream(streamId ?? 0);

    assert.ok(first && second && entry, "precondition: the first attempt failed and the second played");
    assert.equal(second.numericStreamId, first.numericStreamId, "one stream id");
    assert.equal(second.streamId, first.streamId, "one string id");
    assert.equal(second.startTime, first.startTime, "and one start, which the tune time and the time limit read");
    assert.equal(getStreamCount(), 1, "the stream holds one slot");
    assert.notEqual(second.signal, first.signal, "each attempt runs on a signal of its own");
    assert.deepEqual([ first.signal.aborted, second.signal.aborted ], [ false, false ], "precondition: neither is aborted");

    getAbortController(first.streamId)?.abort();

    assert.deepEqual([ first.signal.aborted, second.signal.aborted ], [ true, true ], "and each follows the stream's one stop signal");
    assert.deepEqual(getStreamStatus(entry.id)?.sourceAttempts, [ { durationMs: entry.sourceAttempts[0]?.durationMs, icon: entry.sourceAttempts[0]?.icon,
      label: "ABC.com", phrase: "did not start playing", settledAt: entry.sourceAttempts[0]?.settledAt }, { durationMs: entry.sourceAttempts[1]?.durationMs,
      icon: entry.sourceAttempts[1]?.icon, label: entry.sourceAttempts[1]?.label, phrase: null, settledAt: entry.sourceAttempts[1]?.settledAt } ],
    "so the stream's first status lists each attempt's record, by its label, its icon and what it did");
  });

  /* An attempt's duration is a difference of the walk clock's monotonic readings, its start against its settle, so a step of the time of day while it tunes moves
   * the time of day its record settles at and never how long it took. The figure is read once the attempt plays, a reading rather than a window, so the row
   * reads it whole: the span the clock advanced while the attempt tuned.
   */
  for(const [ direction, stepMs ] of ([ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const)) {

    test("an attempt that plays reads its duration as the span it tuned for when the time of day steps " + direction + " an hour while it tunes", async () => {

      const { streamId } = await tune([{ answer: "play", during: (): void => { clock.stepWall(stepMs); clock.advance(12000); } }]);
      const entry = getStream(streamId ?? 0);
      const record = entry?.sourceAttempts[0];

      assert.ok(entry && record, "precondition: the attempt played and the stream holds its record");
      assert.equal(record.durationMs, 12000, "the record's duration is the span the attempt tuned for, which the step left alone");
      assert.equal(record.settledAt, clock.now(), "and the record settled at the clock's time of day");
      assert.equal(getStreamStatus(entry.id)?.sourceAttempts[0]?.durationMs, 12000, "the stream's status carries the same duration");
    });
  }

  test("the stream's first status carries the seconds the stream has run as its setup finishes, counted on the walk's clock", async () => {

    // The registration reads the stream's monotonic start from the walk's clock, which the attempt that plays moves 5 seconds on before its setup returns.
    const { streamId } = await tune([{ answer: "play", during: (): void => { clock.advance(5000); } }]);

    assert.equal(getStreamStatus(streamId ?? 0)?.duration, 5, "the first status counts the 5 seconds the stream has run on the walk's clock");
  });

  test("every attempt is handed one owner hand-off, which ends the stream on an ending no source fixes with its reason and one status, and writes nothing once it " +
    "has", async (t) => {

    const log = capturingLog();
    const error = t.mock.method(LOG, "error", () => undefined);

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    // The hand-off each attempt's setup is handed, in order. The setup that plays answers with a result its stream's termination can end.
    const callbacks: MonitorCallbacks["onSourceFailed"][] = [];
    const scripted = makeDeps([unplayed()], clock);
    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources },
      { ...scripted, setupStream: async (options, onSourceFailed): Promise<StreamSetupResult> => {

        callbacks.push(onSourceFailed);

        return scripted.setupStream(options, onSourceFailed);
      } });
    const [ first, second ] = callbacks;

    assert.ok(getStream(streamId ?? 0) && first && second, "precondition: the walk's second source played");
    assert.equal(second, first, "every attempt is handed the one hand-off");

    // The system status reads the process's memory once per emit, at the call, so a spy set once the tune has returned counts the hand-off's own emits.
    const memoryReads = t.mock.method(process, "memoryUsage");
    const summaries = (): { message: string; streamId?: string }[] => log.lines().filter(({ level, message }) => (level === "info") &&
      message.startsWith("Stream ended after"));

    first("tabUnresponsive");

    assert.equal(getStream(streamId ?? 0), undefined, "an ending no other source fixes ends the stream");
    assert.deepEqual(summaries().map(({ message, streamId: id }) => ({ id, reason: message.endsWith("(" + STREAM_END_REASONS.tabUnresponsive + ").") })),
      [{ id: handed[0]?.streamId, reason: true }], "with one termination summary, for the stream the hand-off was built for and naming the ending's reason");
    assert.deepEqual(error.mock.calls.map((call) => call.arguments), [[ "No other source can take over %s - terminating stream.", "ABC" ]],
      "under the owner's line");
    assert.equal(memoryReads.mock.callCount(), 1, "and one system status");

    first("breakerTripped");

    assert.equal(summaries().length, 1, "a call once the stream has ended writes no second summary");
    assert.equal(error.mock.callCount(), 1, "and no second owner's line");
    assert.equal(memoryReads.mock.callCount(), 1, "and emits no second status");
  });

  test("a request on each route arriving while a tune is still setting up joins its registration, starting no tune of its own", async (t) => {

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "error", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const held = Promise.withResolvers<StreamSetupResult>();
    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    // The first tune holds in its setup, and each later request is made in the same frame, so a lookup that ran ahead of the registration would start a tune of
    // its own.
    const first = initializeStream({ channelName: CHANNEL, clientAddress: null, clientWaiting: (): boolean => true,
      sources: validation.sources }, { ...makeAfterSetupDeps(clock), clock, setupStream: async (options): Promise<StreamSetupResult> => {

      handed.push(options);

      return held.promise;
    } }).catch((error: unknown) => error);
    const blocking = makeReqRes({ ip: "192.168.1.70", params: { name: CHANNEL } });
    const mpegTs = makeReqRes({ ip: "192.168.1.71", params: { name: CHANNEL } });
    const joined = ensureChannelStream(CHANNEL, blocking.req, blocking.res);
    const served = handleMpegTsStream(mpegTs.req, mpegTs.res);

    try {

      await flushMicrotasks();

      assert.equal(await joined, handed[0]?.numericStreamId, "the blocking route's request is answered with the first tune's stream");
      assert.equal(handed.length, 1, "one setup is handed, so neither request started a tune");
      assert.equal(getStreamCount(), 1, "one stream is registered");
      assert.equal(mpegTs.flushHeaders.mock.callCount(), 0, "and the MPEG-TS request waits on that stream, flushing none of the headers a new tune flushes");
    } finally {

      held.reject(unplayed());
      await first;
      await served;
    }

    assert.equal(mpegTs.status.mock.calls[0]?.arguments[0], 500, "the MPEG-TS request hears the failure the first tune ended on");
  });

  test("each attempt is told whether its replacement closes first by its own source's service", async () => {

    // DirecTV declares that an account holds one stream and Hulu declares no limit, so an attempt on each reads its own provider.
    setChannelSources({ [CHANNEL]: { first: [ "abc-directv", "abc-hulu" ] } });
    setServiceOrder([ "directv", "hulu" ]);

    await tune([unplayed()]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey).slice(0, 2), [ "abc-directv", "abc-hulu" ], "precondition: DirecTV then Hulu");
    assert.deepEqual(handed.map(({ replacementClosesFirst }) => replacementClosesFirst).slice(0, 2), [ true, false ], "each attempt reads its own source");
  });

  test("each failure the walk stops on ends it at that source with no fallback line", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const stops: readonly [string, unknown][] = [
      [ "a browser refusal", failedWith(new BrowserUnavailableError(5), 503) ],
      [ "a capture turn that lapsed", failedWith(new CaptureTurnTimeoutError(), 503) ],
      [ "a failed launch gate", failedWith(new CaptureLaunchError("Capture system verification failed."), 503) ],
      [ "a page found closed at every capture turn", failedWith(new PageClosedRetriesExhaustedError(), 503) ],
      [ "a failure setupStream did not shape", new Error("Unexpected.") ]
    ];

    for(const [ label, failure ] of stops) {

      handed = [];

      // eslint-disable-next-line no-await-in-loop -- each failure tunes its own stream, one after another.
      const { error } = await tune([failure as Error]);

      assert.equal(handed.length, 1, label + " stops the walk at its first source");
      assert.equal(error, failure, label + " is the tune's failure");
    }

    assert.deepEqual(fallbackLines(warn), [], "and no failure the walk stops on writes a fallback line");
  });

  test("a walk every source fails throws its last failure and writes a failed result per attempt, the channel's record naming the source tried last", async () => {

    const events: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.channelKey + "=" + String(event.status)); });

    try {

      const last = new StreamSetupError("Tune verification failed: wrong channel.", 502, "Tune verification failed for ABC.");
      const { error } = await tune([ unplayed(), unplayed(), last ]);

      assert.equal(handed.length, 3, "every source is tried");
      assert.equal(error, last, "the walk answers with its last failure, so a waiting client hears that status");
      assert.equal(readChannelRecord(CHANNEL)?.status, "failed", "the channel reads Last tune failed");
      assert.equal(readChannelRecord(CHANNEL)?.source, "abc-yttv", "naming the source tried last");
      assert.deepEqual(handed.map(({ sourceKey }) => getHealthSnapshot().sources[sourceKey ?? ""]?.outcome), [ "failed", "failed", "failed" ],
        "each attempt counted against its source");
      assert.deepEqual(events, [ "abc=failed", "abc=failed", "abc=failed" ], "with one failure event per attempt as it settled");
      assert.equal(getChannelStreamId(CHANNEL), undefined, "and the stream is gone");
    } finally {

      unsubscribe();
    }
  });

  test("a failed walk writes one event per attempt, naming its source and no domain, and ends its stream with one summary naming why and one status", async (t) => {

    const log = capturingLog();

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    // The system status reads the process's memory once per emit, at the call, so a call-through spy counts the emits the walk's end makes.
    const memoryReads = t.mock.method(process, "memoryUsage");
    const events: Pick<HealthEvent, "source" | "status" | "subject">[] = [];
    const unsubscribe = subscribeToHealth(({ source, status, subject }) => { events.push({ source, status, subject }); });

    t.after(unsubscribe);

    await tune([ unplayed(), unplayed(), unplayed() ]);

    const summaries = log.lines().filter(({ level, message }) => (level === "info") && message.startsWith("Stream ended after"));

    assert.equal(handed.length, 3, "precondition: every source failed");
    assert.deepEqual(events, handed.map(({ sourceKey }) => ({ source: sourceKey, status: "failed", subject: null })),
      "each failure event names its source and moves no subject");
    assert.deepEqual(summaries.map(({ message, streamId }) => ({ setupFailed: message.endsWith("(setup failed)."), streamId })),
      [{ setupFailed: true, streamId: handed[0]?.streamId }], "the stream ends with one termination summary, which says its setup failed");
    assert.equal(memoryReads.mock.callCount(), 1, "and one system status");
  });

  test("an ad-hoc tune that fails marks nothing, filing no health event and no sign-in state", async () => {

    const events: HealthEvent["status"][] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.status); });

    try {

      await assert.rejects(initializeStream({ channelName: "play-walktest", clientAddress: null, url: "https://adhoc.example.test/live" },
        makeDeps([unplayed()], clock)), StreamSetupError);

      assert.equal(handed.length, 1, "precondition: the tune made its one attempt");
      assert.equal(handed[0]?.sourceKey, undefined, "on its URL, with no source");
      assert.deepEqual(events, [], "an ad-hoc failure files no health event");
      assert.equal(getSignInState({ domain: "example.test", kind: "site" }), null, "and no state for its site");
    } finally {

      unsubscribe();
    }
  });

  test("an attempt whose navigation ran out of time falls back, though setup answers the lapse with a 503", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    // setupStream answers a navigation that ran out of time with a 503 carrying the lapse as its cause, the status setup.classification.test.ts reads for it.
    const { streamId } = await tune([failedWith(new TimeLimitError("The page did not finish loading within 10 seconds."), 503)]);

    assert.equal(handed.length, 2, "the walk tries the next source, a lapse of the attempt's own bound saying nothing of the next source's");
    assert.ok(getStream(streamId ?? 0), "which plays");
    assert.equal(fallbackLines(warn).length, 1, "with one fallback line");
  });

  test("a walk each of whose sources meets a limit writes an excused result per attempt and no recent failure, learns each limit and reads failed", async () => {

    const events: HealthEvent["status"][] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.status); });

    try {

      const limit = (): StreamSetupError => failedWith(new StreamLimitError("Stub TV"), 503);

      await tune([ limit(), limit(), limit() ]);

      assert.equal(handed.length, 3, "a limit tries the next source");
      assert.deepEqual(handed.map(({ sourceKey }) => getHealthSnapshot().sources[sourceKey ?? ""]?.outcome), [ "excused", "excused", "excused" ],
        "each attempt wrote an excused result, counting against no source");
      assert.deepEqual(handed.map(({ sourceKey }) => getRecentFailurePhrase(sourceKey ?? "")), [ null, null, null ], "and recorded no recent failure");
      assert.ok(handed.every(({ url }) => readStreamLimit(extractDomain(url)) !== null), "while each service's limit is learned");
      assert.deepEqual(events, [ "failed", "failed", "failed" ], "one event per attempt");
      assert.equal(readChannelRecord(CHANNEL)?.status, "failed", "and the channel's tune reads failed");
    } finally {

      unsubscribe();
    }
  });

  test("a stream terminated during an attempt stops the walk before its next source, with no fallback line and no controller left", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const failure = unplayed();
    const { error } = await tune([{ answer: failure, during: (options): void => { terminateStream(options.numericStreamId, CHANNEL, "test stop"); } }]);

    assert.equal(handed.length, 1, "no second source is tried for a stream that ended");
    assert.equal(error, failure, "the attempt's failure is the walk's");
    assert.deepEqual(fallbackLines(warn), [], "with no fallback line");
    assert.equal(getAbortController(handed[0]?.streamId ?? ""), undefined, "and the stream's controller is gone with it");
    assert.equal(getHealthSnapshot().sources[CHANNEL], undefined, "the attempt the stream's end aborted wrote no result");
  });

  test("the stream-management route's stop during an attempt ends the stream and its walk, with no second attempt and no controller left", async () => {

    const stub = makeExpressStub();
    let answer: Awaited<ReturnType<typeof stub.invoke>> | undefined;

    setupStreamsEndpoint(stub.app as Express, clock);

    await tune([{ answer: unplayed(), during: async (options): Promise<void> => {

      answer = await stub.invoke("delete", "/streams/:id", { params: { id: String(options.numericStreamId) } });
    } }]);

    assert.ok(answer, "precondition: the route answered during the attempt");
    assert.equal(answer.statusCode, 200, "the route answers the stop");
    assert.deepEqual(answer.body, { message: "Stream terminated.", streamId: handed[0]?.numericStreamId, success: true }, "naming the stream it ended");
    assert.equal(handed.length, 1, "the walk tries no second source for the stream the route ended");
    assert.equal(getAbortController(handed[0]?.streamId ?? ""), undefined, "and the stream's controller is gone with it");
  });

  test("login mode begun during an attempt stops the walk and answers what a request hears in login mode", async () => {

    const { error } = await tune([{ answer: unplayed(), during: async (): Promise<void> => { await beginLoginMode(); } }]);

    assert.equal(handed.length, 1, "no second source is tried during login");
    assert.ok(error instanceof StreamSetupError, "the walk answers a setup failure");
    assert.equal(error.statusCode, 503);
    assert.equal(error.userMessage, "Please finish logging in before starting new streams.");
  });

  test("a shutdown begun during an attempt stops the walk", async () => {

    const failure = unplayed();
    const { error } = await tune([{ answer: failure, during: (): void => { setGracefulShutdown(true); } }]);

    assert.equal(handed.length, 1, "no second source is tried while PrismCast shuts down");
    assert.equal(error, failure);
  });

  /**
   * Leaves the stream's last access a full idle window before the walk's clock, as a stream nobody has requested since its registration reads.
   * @param options - What the attempt's setup was handed.
   */
  function staleStamp(options: StreamSetupOptions): void {

    const entry = getStream(options.numericStreamId);

    assert.ok(entry, "precondition: the stream is registered");

    entry.info.lastPlaylistRequest = clock.monotonic() - CONFIG.hls.idleTimeout;
  }

  test("a stream with no client left stops the walk, and one with a stamp inside the idle window walks on", async () => {

    await tune([{ answer: unplayed(), during: staleStamp }]);

    assert.equal(handed.length, 1, "a stream nobody requested within the idle window stops");

    handed = [];
    deleteChannelStreamId(CHANNEL);

    await tune([unplayed()]);

    assert.equal(handed.length, 2, "the control: a stream requested within the window tries its next source");
  });

  /* The walk reads a stream's client terms on the monotonic readings its registration stamped and its failed attempt settles at, so a step of the time of day
   * during an attempt neither stops a walk whose client is there nor walks on for one that left. The boundary is read on demand, so its two points sit a
   * millisecond apart: a millisecond short of the idle timeout the walk tries its next source, and at it the walk stops.
   */
  for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

    test("a walk stops for no client at the idle timeout from the stream's registration and walks on short of it when the time of day steps " + direction +
      " an hour", async () => {

      const failAfter = (spanMs: number): Answer => ({ answer: unplayed(), during: (): void => { clock.stepWall(stepMs); clock.advance(spanMs); } });

      await tune([failAfter(CONFIG.hls.idleTimeout - 1)]);

      assert.equal(handed.length, 2, "a millisecond short of the idle timeout the walk tries its next source");

      handed = [];
      deleteChannelStreamId(CHANNEL);

      await tune([failAfter(CONFIG.hls.idleTimeout)]);

      assert.equal(handed.length, 1, "and at it the walk stops");
    });
  }

  test("a blocking starter still waiting keeps the walk going, and one that left stops it", async () => {

    let waiting = true;

    await tune([{ answer: unplayed(), during: staleStamp }], { clientWaiting: (): boolean => waiting });

    assert.equal(handed.length, 2, "a starter still waiting is a client, whatever the stamp");

    handed = [];
    deleteChannelStreamId(CHANNEL);

    // The starter is there as the walk begins and leaves during the attempt, so the boundary reads its request as it stands then.
    await tune([{ answer: unplayed(), during: (options): void => { staleStamp(options); waiting = false; } }], { clientWaiting: (): boolean => waiting });

    assert.equal(handed.length, 1, "a starter that left during the attempt stops the walk");
  });

  test("a pretuned stream walks on with a stale stamp and no starter, having no client to lose", async () => {

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    await initializeStream({ channelName: CHANNEL, clientAddress: null, preTuned: true, sources: validation.sources },
      makeDeps([{ answer: unplayed(), during: staleStamp }], clock));

    assert.equal(handed.length, 2, "the pretune tries its next source");
  });

  test("a playlist request arriving on a stream still setting up stamps its access and keeps the walk going, and hears only the walk's last failure", async () => {

    const parked = Promise.withResolvers<ReturnType<typeof makeReqRes>>();
    let sendsBeforeTheEnd: number | undefined;
    const last = new StreamSetupError("Tune verification failed: wrong channel.", 502, "Tune verification failed for ABC.");

    const { error } = await tune([ {

      answer: unplayed(),
      during: async (options): Promise<void> => {

        // Nobody has asked since the registration, and then a client does, whose arrival stamps the stream while its request waits on the setup.
        staleStamp(options);

        const reqRes = makeReqRes({ ip: "192.168.1.70", params: { name: CHANNEL } });

        void handleHLSPlaylist(reqRes.req, reqRes.res);
        await flushMicrotasks();
        parked.resolve(reqRes);
      }
    }, { answer: unplayed(), during: async (): Promise<void> => { sendsBeforeTheEnd = (await parked.promise).send.mock.callCount(); } }, last ]);

    const { send, status } = await parked.promise;

    await flushMicrotasks();

    assert.equal(handed.length, 3, "the arriving request's stamp reads as a client, so every source is tried");
    assert.equal(error, last, "precondition: the walk ended on its last failure");
    assert.equal(sendsBeforeTheEnd, 0, "the parked request is not answered between attempts");
    assert.equal(send.mock.callCount(), 1, "it is answered once, at the walk's end");
    assert.equal(status.mock.calls[0]?.arguments[0], 502, "with the walk's last failure's status");
  });

  test("a playlist request arriving on a pretuned stream still setting up leaves its pretune flag, which the first served playlist clears", async () => {

    const validation = validateChannel(CHANNEL);
    let preTunedWhileParked: boolean | undefined;

    assert.ok(validation.valid, "precondition: the channel validates");

    await initializeStream({ channelName: CHANNEL, clientAddress: null, preTuned: true, sources: validation.sources }, makeDeps([ {

      answer: unplayed(),
      during: async (options): Promise<void> => {

        const { req, res } = makeReqRes({ ip: "192.168.1.71", params: { name: CHANNEL } });

        void handleHLSPlaylist(req, res);
        await flushMicrotasks();
        preTunedWhileParked = getStream(options.numericStreamId)?.preTuned;
      }
    }, unplayed(), unplayed() ], clock)).catch(() => undefined);

    assert.equal(preTunedWhileParked, true, "the arrival alone stamps the stream and leaves the flag");
  });

  test("a profile override tunes the walk's first source alone", async () => {

    await tune([unplayed()], { profileOverride: "standard" });

    const [attempt] = handed;
    const website = getResolvedChannel(CHANNEL);

    assert.equal(handed.length, 1, "a profile chosen for one source's site says nothing about another's");
    assert.ok(attempt && website, "precondition: the website was tried");
    assert.equal(attempt.probeIdentity.stamp, buildProbeCacheStamp({ channelSelector: website.channelSelector, profile: "standard", url: website.url }),
      "under the probe stamp of the binding the override tunes");
  });

  /**
   * Turns automatic ranking on for the row and fails the website twice under its own binding and domain, which lowers its band to failing and writes nothing
   * to the demotion memory, so the ranking alone walks Hulu first while the head of the rank stays the website.
   * @param t - The row's context, which restores the switch.
   */
  function rankPastTheWebsite(t: TestContext): void {

    const automaticRanking = CONFIG.channels.automaticRanking;
    const channel = getResolvedChannel(CHANNEL);

    assert.ok(channel, "precondition: the website resolves");
    CONFIG.channels.automaticRanking = true;
    t.after(() => { CONFIG.channels.automaticRanking = automaticRanking; });

    const failed = { channel, domain: getSourceDomain(CHANNEL), source: CHANNEL };

    markSourceFailed(CHANNEL, failed, "failed");
    markSourceFailed(CHANNEL, failed, "failed");

    const { first, ranked, walk } = readTuneWalk(CHANNEL);

    assert.deepEqual({ first, head: walk[0], ranked }, { first: CHANNEL, head: "abc-hulu", ranked: true },
      "precondition: the ranking walks Hulu first, the head of the rank still the website");
  }

  test("a fallback-off tune under automatic ranking tries the head of the rank alone, though the ranking walks another source first", async (t) => {

    rankPastTheWebsite(t);
    assert.deepEqual(getDemotionReasons(CHANNEL), [], "precondition: no reason holds the website back, so the ranking alone moves the walk");

    await tune([unplayed()], { fallbackOff: true });

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [CHANNEL], "fallback off holds the tune to the source the user ranked first");
  });

  test("a profile override under automatic ranking tunes the head of the rank alone, though the ranking walks another source first", async (t) => {

    rankPastTheWebsite(t);
    assert.deepEqual(getDemotionReasons(CHANNEL), [], "precondition: no reason holds the website back, so the ranking alone moves the walk");

    await tune([unplayed()], { profileOverride: "standard" });

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [CHANNEL], "a profile chosen for the head's site tunes the head the user ranked first");
  });

  test("the sources are read once, so a list saved during an attempt moves no later attempt", async () => {

    await tune([{ answer: unplayed(), during: (): void => { setServiceOrder([ "yttv", "hulu" ]); } }]);

    assert.equal(handed[1]?.sourceKey, "abc-hulu", "the second attempt is the second source the walk read at validation");
  });

  /**
   * Reads the sources the channel's next tune walks, as a route's validation reads them.
   * @returns The source keys in the order the tune tries them.
   */
  function nextWalk(): string[] {

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    return validation.sources.map(({ key }) => key);
  }

  /**
   * Records a recent failure of a source under the binding a tune of it reads, as a walk that failed it would.
   * @param sourceKey - The source's key.
   */
  function failRecently(sourceKey: string): void {

    const channel = getResolvedChannel(sourceKey);

    assert.ok(channel, "precondition: the source resolves");
    recordSourceFailure({ channel, phrase: "did not start playing", sourceKey });
  }

  test("a source that fails for its own reason is tried last by the next tune, so a fallback that played on Hulu starts the next tune there", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    await tune([ unplayed(), "play" ]);

    assert.equal(getRecentFailurePhrase(CHANNEL), "did not start playing", "the source that failed is remembered with its phrase");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ], "the next tune tries Hulu first and the failed website after every other source");
    assert.equal(getFirstSource(CHANNEL), CHANNEL, "while the head of the rank stays the website");
  });

  test("a channel the TV provider's plan refuses on the website falls back naming the refusal, counts against the website and marks no site", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const phrase = "is linked, but your TV provider's plan doesn't include this channel";

    await tune([ failedWith(new TuneFailureError({ kind: "refused", phrase }, "Tune failed: ABC.com " + phrase + ".")), "play" ]);

    assert.deepEqual(fallbackLines(warn), [[ "Falling back to %s for %s: %s %s.", "Hulu", "ABC", "ABC.com", phrase ]], "the fallback line names the refusal");
    assert.equal(getRecentFailurePhrase(CHANNEL), phrase, "the website is remembered with the refusal");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "failed", "and holds a failed result");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ], "so the next tune tries it after every other source, as a tune that did not play");
    assert.deepEqual(getHealthSnapshot().sites, {}, "and no site is marked");
  });

  test("a source that plays has its recent failure cleared, while the sources that failed before it are tried last", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);
    failRecently(CHANNEL);

    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ], "precondition: the website is tried last");

    await tune([ unplayed(), unplayed(), "play" ]);

    assert.equal(handed[2]?.sourceKey, CHANNEL, "the website played last");
    assert.equal(getRecentFailurePhrase(CHANNEL), null, "and its failure is cleared");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ], "so the next tune starts on it again, the two that failed after it in their own order");
  });

  test("a source that failed under its stored binding and then plays under a profile override is still tried last by the next ordinary tune", async () => {

    assert.notEqual(getResolvedChannel(CHANNEL)?.profile, "standard", "precondition: the override names another profile than the stored one");
    failRecently(CHANNEL);

    await tune(["play"], { profileOverride: "standard" });

    assert.equal(handed[0]?.sourceKey, CHANNEL, "precondition: the override tuned the head of the rank, which played");
    assert.equal(getRecentFailurePhrase(CHANNEL), "did not start playing", "the play under the override says nothing of the stored binding, whose failure stands");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ], "so the next tune without the override still tries the website last");
  });

  test("a browser refusal records no recent failure and an excused result, so the next tune starts where this one did, its tune reading failed", async () => {

    await tune([failedWith(new BrowserUnavailableError(5), 503)]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the refusal is the browser's");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "excused", "the source tried holds an excused result");
    assert.equal(readChannelRecord(CHANNEL)?.status, "failed", "which the channel's tune reads as failed");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ]);
  });

  test("a capture failure records no recent failure and an excused result, since the next source meets the same browser", async () => {

    await tune([failedWith(new CaptureLaunchError("Capture system verification failed."), 503)]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the capture failure is the browser's");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "excused", "the source tried holds one excused result, counting against it nothing");
    assert.equal(readChannelRecord(CHANNEL)?.status, "failed", "which the channel's tune reads as failed");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ]);
  });

  test("a stream limit records no recent failure, since the service is busy rather than the source failing, and is tried last for its limit instead", async () => {

    await tune([ failedWith(new StreamLimitError("Stub TV"), 503), "play" ]);

    assert.equal(handed.length, 2, "precondition: the limit fell back");
    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the limit records no recent failure");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "excused", "and an excused result");
    assert.deepEqual(getDemotionReasons(CHANNEL), ["atLimit"], "the limit, met with no stream held there, holds the source back for its service alone");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ]);
  });

  test("a local network outage ends the walk at its first attempt with no recent failure and one excused result, since every source would meet it", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const outage = failedWith(new Error("net::ERR_INTERNET_DISCONNECTED at https://stub.example/live"));
    const { error } = await tune([ outage, "play" ]);

    assert.equal(handed.length, 1, "the walk tries no second source");
    assert.equal(error, outage, "and the outage is the tune's failure");
    assert.deepEqual(fallbackLines(warn), [], "with no fallback line");
    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the outage counts against no source");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "excused", "the source tried holds an excused result");
    assert.equal(getHealthSnapshot().sources["abc-hulu"], undefined, "and no other source holds one");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ], "so the next tune starts where this one did");
  });

  test("a failed name lookup tries the next source, the source it failed on writing no recent failure and an excused result", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    await tune([ failedWith(new Error("net::ERR_NAME_RESOLUTION_FAILED at https://stub.example/live")), "play" ]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ CHANNEL, "abc-hulu" ], "the walk tries the next source, whose site may resolve");
    assert.equal(fallbackLines(warn)[0]?.[4], "did not start playing", "its fallback line naming the first as one that did not start playing");
    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the failed lookup counts against no source");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "excused", "the source it failed on holds an excused result");
    assert.equal(getHealthSnapshot().sources["abc-hulu"]?.outcome, "played", "and the next source its play");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ], "so the next tune starts where this one did");
  });

  test("a command the browser never answered tries the next source, the source it failed on writing no recent failure and an excused result", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const timeout = Object.assign(new Error("Runtime.callFunctionOn timed out. Increase the 'protocolTimeout' setting in launch/connect calls for a higher " +
      "timeout if needed."), { name: "ProtocolError" });

    await tune([ failedWith(timeout, 503), "play" ]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ CHANNEL, "abc-hulu" ], "the walk tries the next source");
    assert.equal(fallbackLines(warn)[0]?.[4], "did not start playing", "its fallback line naming the first as one that did not start playing");
    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the unanswered command counts against no source");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "excused", "the source it failed on holds an excused result");
    assert.equal(getHealthSnapshot().sources["abc-hulu"]?.outcome, "played", "and the next source its play");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ], "so the next tune starts where this one did");
  });

  test("a failure of a stream terminated during its attempt records no recent failure, the ending being the stream's", async () => {

    await tune([{ answer: unplayed(), during: (options): void => { terminateStream(options.numericStreamId, CHANNEL, "test stop"); } }]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the failure was the termination's");
    assert.equal(getHealthSnapshot().sources[CHANNEL], undefined, "and wrote no result");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ]);
  });

  test("a failure under login mode records no recent failure, since a login may be what the source was showing", async () => {

    await tune([{ answer: unplayed(), during: async (): Promise<void> => { await beginLoginMode(); } }]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the failure met login mode");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "excused", "so it wrote an excused result");

    clearLoginState();

    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ]);
  });

  test("a sign-in wall whose site the attempt marked records no recent failure, the source tried last until the login instead", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    const wall = failedWith(new TuneFailureError({ kind: "signIn" }, "Tune failed: ABC.com needs you to log in (a login form is present)."));

    await tune([ { answer: wall, during: (): void => { markSignInNeedsLogin({ domain: "abc.com", kind: "site" }); } }, "play" ]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the wall's mark holds the source, so no failure is recorded");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "excused", "and its result is excused");
    assert.deepEqual(getDemotionReasons(CHANNEL), ["needsLogin"], "it is held back for its login alone");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ], "and the next tune tries it last");
  });

  test("a sign-in wall on a tracked source that marked nothing is tried last as a recent failure", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    await tune([ failedWith(new TuneFailureError({ kind: "signIn" }, "Tune failed: ABC.com needs you to log in (a login form is present).")), "play" ]);

    assert.equal(getSignInState({ domain: "abc.com", kind: "site" }), null, "precondition: the wall marked no site");
    assert.deepEqual(getDemotionReasons(CHANNEL), ["failedRecently"], "the wall is recorded as the source's own failure");
    assert.equal(getRecentFailurePhrase(CHANNEL), "needs login", "named by its phrase");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "failed", "with a failed result");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ]);
  });

  test("a sign-in wall on a source no login is tracked for is tried last as a recent failure, though it marked its site", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.mine-site.test/live" };
    });

    const validation = validateChannel("mine");
    const site: SignInSubject = { domain: "mine-site.test", kind: "site" };
    const wall = failedWith(new TuneFailureError({ kind: "signIn" }, "Tune failed: Mine needs you to log in (a login form is present)."));

    assert.ok(validation.valid && isUntrackedSource("mine"), "precondition: the user's own channel on its website validates, with no login tracked for it");

    await assert.rejects(initializeStream({ channelName: "mine", clientAddress: null, sources: validation.sources },
      makeDeps([{ answer: wall, during: (): void => { markSignInNeedsLogin(site); } }], clock)), StreamSetupError);

    assert.equal(getSignInState(site)?.status, "needsLogin", "precondition: the wall marked its site");
    assert.deepEqual(getDemotionReasons("mine"), ["failedRecently"], "no login reason holds the source, so the wall is recorded as its own failure");
    deleteChannelStreamId("mine");
  });

  test("a failure under a profile override stands for the override alone, so the next ordinary tune starts where it would have", async () => {

    assert.notEqual(getResolvedChannel(CHANNEL)?.profile, "standard", "precondition: the override names another profile than the stored one");

    await tune([unplayed()], { profileOverride: "standard" });

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the stored binding reads no failure");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "failed", "the failure is the source's result under the override's binding");
    assert.equal(readChannelRecord(CHANNEL), null, "which the stored binding reads as none");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ], "and the next tune without the override starts on the website");
  });

  test("under a demoted head the channel's record names the source it last tuned, the play's and then a failed walk's last", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);
    failRecently(CHANNEL);

    await tune(["play"]);

    assert.equal(handed[0]?.sourceKey, "abc-hulu", "precondition: the tune started past the demoted head");

    const played = readChannelRecord(CHANNEL);

    assert.deepEqual({ source: played?.source, status: played?.status }, { source: "abc-hulu", status: "success" },
      "the record names Hulu, the source that played past the demoted head");

    const ended = getChannelStreamId(CHANNEL);

    assert.ok(ended !== undefined, "precondition: the tune's stream is registered");
    terminateStream(ended, CHANNEL, "test stop");
    handed = [];

    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ], "precondition: the website is still tried last");

    await tune([ unplayed(), unplayed(), unplayed() ]);

    assert.equal(readChannelRecord(CHANNEL)?.status, "failed", "a walk that fails reads failed");
    assert.equal(readChannelRecord(CHANNEL)?.source, CHANNEL, "naming the source it tried last, the demoted head");
  });

  /**
   * Builds the collaborators of a tune whose source plays and then fails: the attempt at the given place plays, and reading its capture session then throws.
   * @param answers - How each attempt answers, in order.
   * @param options - The attempt that plays and what reading its capture session throws.
   * @param options.failure - What the read throws.
   * @param options.played - The attempt that plays, counted from one.
   * @returns The substituted collaborators.
   */
  function throwAfterPlay(answers: readonly Answer[], { failure, played }: { readonly failure: Error; readonly played: number }): InitializeStreamDeps {

    const deps = makeDeps(answers, clock);

    return { ...deps, setupStream: async (options, onSourceFailed): Promise<StreamSetupResult> => {

      const result = await deps.setupStream(options, onSourceFailed);

      // The capture session is read as the entry is filled, the first step after setup returns, so a throw there is a failure of the source that played.
      return (handed.length === played) ? Object.defineProperty({ ...result }, "captureSession", { get: (): never => { throw failure; } }) : result;
    } };
  }

  test("a throw after the source that played returned writes its result on that source, which the channel's record names", async () => {

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    await assert.rejects(initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources },
      throwAfterPlay([unplayed()], { failure: new Error("The page is gone."), played: 2 })), /The page is gone/);

    assert.equal(readChannelRecord(CHANNEL)?.status, "failed", "the tune failed");
    assert.equal(readChannelRecord(CHANNEL)?.source, "abc-hulu", "naming the source that played, as a tune that plays and then fails always has");
    assert.equal(getHealthSnapshot().sources["abc-hulu"]?.outcome, "excused", "an unexpected error counting against no source, under the binding it played on");
  });

  test("a throw after the source that played returned that counts against the source writes a failed result on it, which the channel's record " +
    "names", async () => {

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    const failure = unplayed();

    await assert.rejects(initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources },
      throwAfterPlay([unplayed()], { failure, played: 2 })), (error: unknown): boolean => (error === failure));

    assert.equal(readChannelRecord(CHANNEL)?.status, "failed", "the tune failed");
    assert.equal(readChannelRecord(CHANNEL)?.source, "abc-hulu", "naming the source that played");
    assert.equal(getHealthSnapshot().sources["abc-hulu"]?.outcome, "failed", "a failure the counting rule marks, written on the source that played");
  });

  test("a throw after a play under a profile override writes the played source's failure under the override's binding, which the stored binding " +
    "reads as none", async () => {

    assert.notEqual(getResolvedChannel(CHANNEL)?.profile, "standard", "precondition: the override names another profile than the stored one");

    const validation = validateChannel(CHANNEL, { profileOverride: "standard" });

    assert.ok(validation.valid, "precondition: the channel validates");

    await assert.rejects(initializeStream({ channelName: CHANNEL, clientAddress: null, profileOverride: "standard", sources: validation.sources },
      throwAfterPlay([], { failure: unplayed(), played: 1 })), StreamSetupError);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [CHANNEL], "precondition: the override tuned the website alone, which played");

    // The snapshot is read before the record, because a read under the stored binding deletes an entry kept under another.
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "failed", "the throw is the website's failure under the override's binding");
    assert.equal(readChannelRecord(CHANNEL), null, "which the stored binding reads as none");
  });

  test("a walk that falls back keeps its stream under the channel's own key, its tuner slot naming the channel from its registration on", async () => {

    const lineup = buildChannelMap().find(({ key }) => key === CHANNEL);
    const named = { channelName: lineup?.name, channelNumber: lineup?.number };
    const slots: unknown[] = [];

    // What the stream's tuner slot names, read while each attempt runs and once the walk has played.
    const readSlot = (): void => {

      const slot = getTunerStates().find(({ active }) => active);

      slots.push({ channelName: slot?.channelName, channelNumber: slot?.channelNumber });
    };

    const { streamId } = await tune([ { answer: unplayed(), during: readSlot }, { answer: "play", during: readSlot } ]);
    const entry = getStream(streamId ?? 0);

    readSlot();

    assert.ok(entry, "precondition: the walk's second source played");
    assert.equal(lineup?.name, "ABC", "precondition: the lineup names the channel");
    assert.equal(getChannelStreamId(CHANNEL), streamId, "the stream is mapped under the channel's own key");
    assert.equal(getChannelStreamId("abc-hulu"), undefined, "and under none of the source that played");
    assert.equal(entry.info.storeKey, CHANNEL, "its store key the channel's own");
    assert.deepEqual(slots, [ named, named, named ], "and its tuner slot names the channel and its number through each attempt and once it plays");
  });

  test("each attempt's recorder files a delivered size under its own source, so only the source that played learns it", async (t) => {

    t.mock.method(LOG, "info", () => undefined);

    await tune([unplayed()]);

    const [ first, second ] = handed;

    assert.ok(first?.onDeliveredSize && second?.onDeliveredSize, "precondition: each attempt was handed a recorder");

    // The preset's own size, which fits the preset's surface alone, so the recorder's ask for its source's fitted variants wants none and encodes nothing.
    const size = getPresetViewportFor(CONFIG.streaming.qualityPreset);

    second.onDeliveredSize({ kind: "learned", size });

    // The ask resolves the preroll encoder before it reads the source, so the row waits on that resolution, which the ask shares, before it ends.
    await resolvePrerollFFmpegPath();
    await flushMicrotasks();

    assert.deepEqual(listDeliveredSizeSources(), ["abc-hulu"], "the second attempt's recorder files under its own source alone");
    assert.deepEqual(getLearnedSize("abc-hulu", getSourceDomain("abc-hulu")), size, "and its own domain");
  });

  test("an establishment that captures records its source's delivery as a capture, and the source its walk failed records none", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    const { streamId } = await tune([unplayed()]);

    assert.equal(getStream(streamId ?? 0)?.identity.mode, "capture", "precondition: the walk's second source plays captured");
    assert.deepEqual(deliveryOf("abc-hulu"), { at: 1700000000000, bandwidth: null, frameRate: null, mode: "capture", size: null },
      "the source that played records a capture, its size and rate waiting on its first minute");
    assert.equal(deliveryOf(CHANNEL), null, "and the source that failed records no delivery");
  });

  test("an establishment that relays records the size, frame rate and bandwidth the relay's manifest declares", async () => {

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    const scripted = makeDeps([], clock);
    const relay: NativeProxy = { ...makeNativeIdentity().nativeProxy, start: (): void => { /* The relay stores nothing a row reads. */ } };
    const deps: InitializeStreamDeps = {

      ...scripted,
      attemptNativeStreaming: async (): Promise<NativeStreamResult> => ({ bandwidth: 6000000, codec: "H264", container: "ts", frameRate: 59.94, hasAudio: false,
        proxy: relay, resolution: "1920x1080" }),

      // The setup that plays hands back an interception, as a page whose manifest the interceptor caught does, so the native attempt runs.
      setupStream: async (options, onSourceFailed): Promise<StreamSetupResult> => ({ ...(await scripted.setupStream(options, onSourceFailed)),
        manifestInterception: { promise: Promise.withResolvers<null>().promise } as unknown as ManifestInterceptorHandle })
    };
    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources }, deps);

    assert.equal(getStream(streamId ?? 0)?.identity.mode, "native", "precondition: the stream relays");
    assert.deepEqual(deliveryOf(CHANNEL), { at: 1700000000000, bandwidth: 6000000, frameRate: 59.94, mode: "native", size: { height: 1080, width: 1920 } },
      "the source records the relay's declared size, frame rate and bandwidth");
  });

  test("a walk that falls back to a provider whose tune check withholds the login mark marks no sign-in there", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    // With YouTube TV first, amcthrillers falls back to its Sling source. Sling's validateTune vouches only for a paid channel it has read, and its cache holds none
    // here, so a tune there proves no login, as hls.sourceKey.test.ts reads it for a tune that begins on Sling.
    setServiceOrder([ "yttv", "sling" ]);

    const validation = validateChannel("amcthrillers");

    assert.ok(validation.valid, "precondition: the channel validates");
    assert.deepEqual(validation.sources.map(({ key }) => key), [ "amcthrillers-yttv", "amcthrillers" ], "precondition: YouTube TV, then Sling");

    const streamId = await initializeStream({ channelName: "amcthrillers", clientAddress: null, sources: validation.sources },
      makeDeps([unplayed()], clock));

    try {

      assert.ok(getStream(streamId ?? 0), "precondition: the Sling source played");
      assert.equal(readChannelRecord("amcthrillers")?.status, "success", "the tune succeeded");
      assert.equal(getSignInState({ id: "sling", kind: "signIn" }), null, "and its tune on Sling proved no login");
    } finally {

      deleteChannelStreamId("amcthrillers");
    }
  });

  test("a stream ended as its winning attempt returns answers null and releases the setup", async () => {

    const cleanups = { count: 0 };
    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources },
      { ...makeAfterSetupDeps(clock), clock, setupStream: async (options) => {

        handed.push(options);
        terminateStream(options.numericStreamId, CHANNEL, "test stop");

        return playedResult(options, clock, cleanups);
      } });

    await flushMicrotasks();

    assert.equal(streamId, null, "the tune answers no stream rather than a failure");
    assert.equal(cleanups.count, 1, "and the setup it produced is released once");
  });

  test("a winner whose recording ended before its segmenter attached answers null, marking nothing and adding no stream, with its end's one status", async (t) => {

    t.mock.method(LOG, "error", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    // The system status reads the process's memory once per emit, at the call, so a call-through spy counts the emits the setup's end makes.
    const memoryReads = t.mock.method(process, "memoryUsage");
    const events: HealthEvent["status"][] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.status); });

    t.after(unsubscribe);

    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, sources: validation.sources },
      { ...makeAfterSetupDeps(clock), clock, setupStream: async (options): Promise<StreamSetupResult> => {

        handed.push(options);

        // The recording fails before setup returns, so the session the entry is filled with reads ended at the attach.
        const stream = makeCaptureStreamDouble({ clock });
        const { result, unwind } = makePlayedSetupResult(options, { stream });

        unwinds.push(unwind);
        stream.emit("error", new Error("The recording ended."));

        return result;
      } });

    assert.equal(streamId, null, "the tune answers no stream");
    assert.equal(getStream(handed[0]?.numericStreamId ?? 0), undefined, "having ended it");
    assert.deepEqual(events, [], "with no health event, so the source that played is marked neither way");
    assert.equal(getStreamStatus(handed[0]?.numericStreamId ?? 0), undefined, "no stream-added status");
    assert.equal(memoryReads.mock.callCount(), 1, "and the one system status its end emits");
  });

  /* The same-service reclaim. DirecTV declares that an account holds one stream, and a reclaim row ranks DirecTV first, then Hulu, and registers another stream on
   * DirecTV's domain for the walk to find at the limit, by default an established capture stream whose last request is the given age. The registered reader counts
   * that stream when the row's tune validates, so DirecTV is at its limit and the walk tries Hulu and the website first: each answers a failure, and DirecTV, tried
   * last, meets the limit, where the reclaim runs.
   */
  const DIRECTV_URL = "https://stream.directv.com";

  // DirecTV's domain, which the memory keys the service's limit by.
  const DIRECTV_DOMAIN = extractDomain(DIRECTV_URL);

  // How long ago a stream a viewer left made its last request: past the reclaim's window at the default segment duration, and inside the idle window, so the
  // idle sweep has not ended it yet.
  const LEFT_MS = 10000;

  // The reclaim's window in target durations, the value NO_CLIENT_TARGET_DURATIONS holds.
  const WINDOW_DURATIONS = 3;

  /**
   * Builds the failure a tune at DirecTV's limit screen answers, as setupStream shapes it.
   * @returns The failure.
   */
  function atLimit(): StreamSetupError {

    return failedWith(new StreamLimitError(labelTuneSource({ url: DIRECTV_URL }, "abc-directv")), 503);
  }

  /**
   * Saves the order a reclaim row ranks: DirecTV first, then Hulu.
   */
  function rankDirecTVFirst(): void {

    setChannelSources({ [CHANNEL]: { first: [ "abc-directv", "abc-hulu" ] } });
    setServiceOrder([ "directv", "hulu" ]);
  }

  /**
   * Registers another stream for the walk to find at the limit, unregistered when the row unwinds.
   * @param ageMs - How long before the row's instant the stream's last request was.
   * @param overrides - What the row changes on the stream.
   * @returns The registered stream.
   */
  function registerPeer(ageMs: number, overrides: Partial<StreamRegistryEntry> = {}): StreamRegistryEntry {

    const peer = makeRegistryEntry({ page: OPEN_PAGE, url: DIRECTV_URL, ...overrides });

    peer.info.lastPlaylistRequest = clock.monotonic() - ageMs;
    registerStream(peer);
    unwinds.push(() => { unregisterStream(peer.id); });

    return peer;
  }

  /**
   * Reads the reclaim lines a row's info mock recorded.
   * @param info - The info mock.
   * @returns The id of each stream a reclaim ended.
   */
  function reclaimLines(info: { mock: { calls: { arguments: unknown[] }[] } }): unknown[] {

    return info.mock.calls.filter((call) => call.arguments[0] === "Reclaiming idle stream %s (%s) to free capacity.").map((call) => call.arguments[1]);
  }

  // The sources a reclaim row's walk tries ahead of DirecTV, and the fallback lines it writes as each fails and it moves on, the last of them to DirecTV.
  const AHEAD_OF_DIRECTV = [ "abc-hulu", "abc" ];
  const FALLBACKS_TO_DIRECTV = [ [ "Falling back to %s for %s: %s %s.", "ABC.com", "ABC", "Hulu", "did not start playing" ],
    [ "Falling back to %s for %s: %s %s.", labelTuneSource({ url: DIRECTV_URL }, "abc-directv"), "ABC", "ABC.com", "did not start playing" ] ];

  /**
   * Builds the failures the sources a reclaim row's walk tries ahead of DirecTV answer, one each.
   * @returns The failures.
   */
  function failAhead(): StreamSetupError[] {

    return AHEAD_OF_DIRECTV.map(() => unplayed());
  }

  test("a DirecTV-first tune beside an idle DirecTV stream starts on Hulu, since PrismCast holds DirecTV's one stream, and ends no stream", async (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);

    rankDirecTVFirst();

    const peer = registerPeer(LEFT_MS);

    await tune(["play"]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), ["abc-hulu"], "the tune starts on Hulu, DirecTV tried last while its one stream is held");
    assert.ok(getStream(peer.id), "with the idle stream still running");
    assert.deepEqual(reclaimLines(info), [], "and no reclaim line");
  });

  test("a DirecTV-first tune beside a DirecTV stream still setting up starts on DirecTV, since a pending stream holds no slot", async () => {

    rankDirecTVFirst();
    registerPeer(LEFT_MS, { page: null });

    await tune(["play"]);

    assert.equal(handed[0]?.sourceKey, "abc-directv", "a stream with no page yet is not counted, so DirecTV is not at its limit");
  });

  test("an ad-hoc tune that meets a service's limit with no stream held there sends that service last for a channel's next tune", async () => {

    rankDirecTVFirst();

    await assert.rejects(initializeStream({ channelName: "play-walktest", clientAddress: null, url: DIRECTV_URL + "/watch/adhoc" }, makeDeps([atLimit()], clock)),
      StreamSetupError);

    assert.equal(handed.length, 1, "precondition: the tune made its one attempt");
    assert.equal(handed[0]?.sourceKey, undefined, "precondition: the tune was ad-hoc");
    assert.equal(readStreamLimit(DIRECTV_DOMAIN), "heldNone", "the limit is learned as a held-none mark");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc", "abc-directv" ], "so a DirecTV-first channel's next tune tries DirecTV last");
  });

  test("a limit on another service after a reclaim, with no stream held there, records that service's held-none mark", async (t) => {

    t.mock.method(LOG, "info", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);
    rankDirecTVFirst();
    registerPeer(LEFT_MS);
    failRecently("abc-hulu");

    assert.deepEqual(nextWalk(), [ "abc", "abc-directv", "abc-hulu" ], "precondition: DirecTV and the failed Hulu are tried last, in their rank order");

    await tune([ unplayed(), atLimit(), unplayed(), failedWith(new StreamLimitError("Hulu"), 503) ]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc", "abc-directv", "abc-directv", "abc-hulu" ], "precondition: Hulu's limit follows the reclaim");
    assert.equal(readStreamLimit(extractDomain("https://www.hulu.com/live")), "heldNone", "Hulu, holding no stream of PrismCast's, is tried last for its window");
    assert.equal(readStreamLimit(DIRECTV_DOMAIN), null, "while DirecTV, whose limit the reclaim answered, records nothing");
  });

  test("a stream that plays on DirecTV sends DirecTV last for the next tune until it ends, its establishment and its end each publishing the turn", async () => {

    rankDirecTVFirst();

    const events: DemotionEvent[] = [];
    const unsubscribe = subscribeToDemotion((event) => { events.push(event); });

    try {

      const { streamId } = await tune(["play"]);

      assert.equal(handed[0]?.sourceKey, "abc-directv", "precondition: with no stream held there the tune starts on DirecTV, which plays");
      assert.deepEqual(events, [{ domain: DIRECTV_DOMAIN }], "the establishment turns DirecTV's reading on");
      assert.deepEqual(nextWalk(), [ "abc-hulu", "abc", "abc-directv" ], "so a channel change starts on the next source");

      terminateStream(streamId ?? 0, CHANNEL, "test stop");

      assert.deepEqual(events, [ { domain: DIRECTV_DOMAIN }, { domain: DIRECTV_DOMAIN } ], "and the stream's end turns it off");
      assert.deepEqual(nextWalk(), [ "abc-directv", "abc-hulu", "abc" ], "so the next tune starts on DirecTV again");
    } finally {

      unsubscribe();
    }
  });

  test("a limit on a one-stream service ends PrismCast's own idle stream there and tries the same source again, with no fallback line", async (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    rankDirecTVFirst();

    const peer = registerPeer(LEFT_MS);
    const { streamId } = await tune([ ...failAhead(), atLimit() ]);
    const entry = getStream(streamId ?? 0);

    assert.ok(entry, "the retried source played");
    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ ...AHEAD_OF_DIRECTV, "abc-directv", "abc-directv" ], "DirecTV, tried last, is tried again");
    assert.equal(getStream(peer.id), undefined, "after the stream holding it is ended");
    assert.deepEqual(reclaimLines(info), [peer.id], "with the reclaim's one line");
    assert.deepEqual(fallbackLines(warn), FALLBACKS_TO_DIRECTV, "and the retry is no fallback, so the fallback lines are the walk's moves to DirecTV");
    assert.deepEqual(entry.sourceAttempts.map(({ key, outcome }) => ({ key, kind: outcome?.kind })), [ { key: "abc-hulu", kind: "next" },
      { key: "abc", kind: "next" }, { key: "abc-directv", kind: "played" } ], "the stream's record holds no row for the attempt the retry tried again");
    assert.deepEqual(getStreamStatus(entry.id)?.sourceAttempts.map(({ phrase }) => phrase !== null), [ true, true, false ],
      "so the retry lists no failed row of its own, the status listing the walk's fallbacks and then the attempt that played");

    terminateStream(entry.id, CHANNEL, "test stop");

    assert.deepEqual(readDemotionKeys().domains, [], "and the limit the reclaim answered recorded nothing, so with its stream ended nothing is held for DirecTV");
  });

  test("a second limit after a reclaim ends the walk on that limit, ending no other stream", async (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    rankDirecTVFirst();

    const first = registerPeer(LEFT_MS);
    const second = registerPeer(LEFT_MS);
    const { error } = await tune([ ...failAhead(), atLimit(), atLimit() ]);

    assert.ok(error instanceof StreamSetupError, "the walk ends on the second limit, DirecTV being its last source");
    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ ...AHEAD_OF_DIRECTV, "abc-directv", "abc-directv" ], "DirecTV is tried twice, after the rest");
    assert.equal(getStream(first.id), undefined, "the first limit ends one stream");
    assert.ok(getStream(second.id), "and the second ends none, a walk reclaiming once");
    assert.deepEqual(reclaimLines(info), [first.id]);
    assert.deepEqual(fallbackLines(warn), FALLBACKS_TO_DIRECTV, "the fallback lines are the walk's moves to DirecTV, and the second limit writes none");
  });

  test("a second limit after a reclaim with no stream left there records no held-none mark, since the ended stream's slot may not have freed yet", async (t) => {

    t.mock.method(LOG, "info", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);
    rankDirecTVFirst();
    registerPeer(LEFT_MS);

    const { error } = await tune([ ...failAhead(), atLimit(), atLimit() ]);

    assert.ok(error instanceof StreamSetupError, "precondition: the walk ends on the second limit");
    assert.equal(handed.length, AHEAD_OF_DIRECTV.length + 2, "precondition: DirecTV was tried again after the reclaim");
    assert.equal(readStreamLimit(DIRECTV_DOMAIN), null, "no held-none mark sends DirecTV last for the next tunes");
    assert.deepEqual(readDemotionKeys().domains, [], "and the memory holds nothing for it");
  });

  test("a limit met beside a stream with its client records the one stream PrismCast held there as the service's learned limit", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);
    rankDirecTVFirst();

    const peer = registerPeer(0);

    await tune([ ...failAhead(), atLimit() ]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ ...AHEAD_OF_DIRECTV, "abc-directv" ], "precondition: DirecTV, tried last, meets its limit");
    assert.ok(getStream(peer.id), "and the stream with its client runs on");
    assert.equal(readStreamLimit(DIRECTV_DOMAIN), "full", "the one stream PrismCast holds there reaches the limit it learned");

    terminateStream(peer.id, "test-peer", "test stop");

    assert.equal(readStreamLimit(DIRECTV_DOMAIN), null, "with that stream ended DirecTV reads below its limit");
    assert.deepEqual(readDemotionKeys().domains, [DIRECTV_DOMAIN], "while the memory keeps the limit it learned");
  });

  /* A tune at a one-stream service's limit reads PrismCast's stream there against the monotonic reading its limit attempt settles at, on the timeline the
   * stream's last request was stamped on, so a step of the time of day neither ends a stream whose client is there nor keeps one whose client left. The window is
   * read on demand, so its two points sit a millisecond apart: three of the stream's target durations from its last request, a millisecond short of which the
   * stream keeps its client, and at which the tune ends it and tries the source again. The demotion memory is cleared between the row's two tunes, so the second
   * walks the first one's order.
   */
  for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

    test("a limit on a one-stream service ends PrismCast's idle stream there at its no-client window and keeps it short of the window when the time of day " +
      "steps " + direction + " an hour", async (t) => {

      t.mock.method(LOG, "info", () => undefined);
      t.mock.method(LOG, "warn", () => undefined);
      rankDirecTVFirst();

      const peer = registerPeer(0);
      const windowMs = 3 * peer.settings.segmentDuration * 1000;
      const limitAfter = (spanMs: number): Answer => ({ answer: atLimit(), during: (): void => { clock.stepWall(stepMs); clock.advance(spanMs); } });

      await tune([ ...failAhead(), limitAfter(windowMs - 1) ]);

      assert.ok(getStream(peer.id), "a millisecond short of the window the stream there keeps its client");

      handed = [];
      deleteChannelStreamId(CHANNEL);
      resetSourceDemotion(clock);
      setServiceStreamReader(serviceStreamReader);

      await tune([ ...failAhead(), limitAfter(1) ]);

      assert.equal(getStream(peer.id), undefined, "and at it the tune ends the stream");
      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ ...AHEAD_OF_DIRECTV, "abc-directv", "abc-directv" ], "and tries DirecTV again");
    });
  }

  test("a limit ends no stream with a client, still setting up or on another service, the walk ending on it as its last source", async (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);

    t.mock.method(LOG, "warn", () => undefined);
    rankDirecTVFirst();

    const peers = {

      live: registerPeer(0),
      mpegTs: registerPeer(LEFT_MS, { mpegTsClientCount: 1 }),
      otherService: registerPeer(LEFT_MS, { url: "https://www.hulu.com/live" }),
      pending: registerPeer(LEFT_MS, { page: null }),
      preTuned: registerPeer(LEFT_MS, { preTuned: true })
    };

    await tune([ ...failAhead(), atLimit() ]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ ...AHEAD_OF_DIRECTV, "abc-directv" ], "DirecTV, tried last, meets the limit");
    assert.deepEqual(Object.entries(peers).filter(([ , peer ]) => !getStream(peer.id)).map(([name]) => name), [], "with every other stream still running");
    assert.deepEqual(reclaimLines(info), [], "and no reclaim line");
  });

  test("another failure on a one-stream service, and a limit on a service that declares none, end no stream", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);
    setChannelSources({ [CHANNEL]: { first: [ "abc-directv", "abc-hulu", "abc-yttv" ] } });
    setServiceOrder([ "directv", "hulu", "yttv" ]);

    const directv = registerPeer(LEFT_MS);
    const hulu = registerPeer(LEFT_MS, { url: "https://www.hulu.com/live" });

    await tune([ failedWith(new StreamLimitError("Hulu"), 503), unplayed(), unplayed(), unplayed() ]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-hulu", "abc-yttv", "abc", "abc-directv" ], "each failure falls back, DirecTV tried last");
    assert.ok(getStream(directv.id) && getStream(hulu.id), "with the stream left on each service still running");
  });

  test("a stream whose last request is a millisecond inside the reclaim's window is kept, and one a whole window old is ended", async (t) => {

    t.mock.method(LOG, "info", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);
    rankDirecTVFirst();

    const windowMs = WINDOW_DURATIONS * makeStreamSettings().segmentDuration * 1000;
    const inside = registerPeer(windowMs - 1);
    const past = registerPeer(windowMs);

    await tune([ ...failAhead(), atLimit() ]);

    assert.ok(getStream(inside.id), "a request inside the window is a client that stayed");
    assert.equal(getStream(past.id), undefined, "and none for the whole window is one that left");
  });

  test("a native stream's window is measured in its proxy's target durations", async (t) => {

    t.mock.method(LOG, "info", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);
    rankDirecTVFirst();

    // A proxy whose manifest's target duration is longer than the capture segment duration, so its window reaches past a capture stream's.
    const targetDurationSec = makeStreamSettings().segmentDuration * 3;
    const windowMs = WINDOW_DURATIONS * targetDurationSec * 1000;
    const inert = makeNativeIdentity();
    const identity = makeNativeIdentity({ nativeProxy: { ...inert.nativeProxy, getTargetDuration: (): number => targetDurationSec } });
    const inside = registerPeer(windowMs - 1, { identity });
    const past = registerPeer(windowMs, { identity });

    await tune([ ...failAhead(), atLimit() ]);

    assert.ok(getStream(inside.id), "a native stream idle a millisecond inside its proxy's window keeps its client, though a capture stream that idle would not");
    assert.equal(getStream(past.id), undefined, "and one idle for the whole window is ended");
  });

  test("a walk a boundary stops at a limit ends no other stream", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);
    rankDirecTVFirst();

    const peer = registerPeer(LEFT_MS);
    const { error } = await tune([ ...failAhead(),
      { answer: atLimit(), during: (options): void => { terminateStream(options.numericStreamId, CHANNEL, "test stop"); } } ]);

    assert.ok(error instanceof StreamSetupError, "the walk ends at the limit with the stream gone");
    assert.equal(handed.length, AHEAD_OF_DIRECTV.length + 1, "with no retry of DirecTV, where the limit met it");
    assert.ok(getStream(peer.id), "and the stream it would have ended still running");
  });

  /**
   * Writes a second DirecTV source for the channel, a user variant on another DirecTV URL, which the groups keep as a source of its own because its binding differs
   * from the catalog variant's, and ranks the channel's sources in the given order.
   * @param first - The sources the channel names first.
   */
  async function addSecondDirecTV(first: readonly string[]): Promise<void> {

    await mutateChannels((data) => {

      data.channels["abc-mine"] = { canonicalKey: CHANNEL, url: DIRECTV_URL + "/watch/abc" };
    });
    setChannelSources({ [CHANNEL]: { first: [...first] } });
    setServiceOrder([ "directv", "hulu" ]);
  }

  test("a limit moves the walk's later source on the same service behind the rest, so its fallback line names the source the walk tries", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    await addSecondDirecTV([ "abc-directv", "abc-mine", "abc-hulu" ]);

    assert.deepEqual(nextWalk(), [ "abc-directv", "abc-mine", "abc-hulu", "abc" ], "precondition: the second DirecTV source follows the first");

    await tune([ atLimit(), unplayed(), "play" ]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu", "abc" ],
      "the walk tries Hulu and the website ahead of the second DirecTV source");
    assert.equal(fallbackLines(warn)[0]?.[1], "Hulu", "and the limit's fallback line names Hulu");
  });

  test("a sign-in wall moves the walk's later source on the same service behind the rest", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);
    await addSecondDirecTV([ "abc-directv", "abc-mine", "abc-hulu" ]);

    const wall = failedWith(new TuneFailureError({ kind: "signIn" }, "Tune failed: DirecTV needs you to log in (a login form is present)."));

    await tune([ wall, unplayed(), "play" ]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu", "abc" ],
      "the walk tries Hulu and the website ahead of the second DirecTV source");
  });

  test("a limit a reclaim answers still retries its own source next, the later source on that service moved behind the rest", async (t) => {

    t.mock.method(LOG, "info", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);
    await addSecondDirecTV([ "abc-directv", "abc-mine", "abc-hulu" ]);
    registerPeer(LEFT_MS);
    failRecently("abc-hulu");

    assert.deepEqual(nextWalk(), [ "abc", "abc-directv", "abc-mine", "abc-hulu" ], "precondition: DirecTV and the failed Hulu are tried last, in their rank order");

    await tune([ unplayed(), atLimit(), "play" ]);

    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc", "abc-directv", "abc-directv" ], "the reclaim's retry of DirecTV comes next and plays");
  });

  test("a second limit after a reclaim moves the walk on to the second DirecTV source, ending no other stream", async (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    await addSecondDirecTV([ "abc-directv", "abc-mine", "abc-hulu" ]);

    const first = registerPeer(LEFT_MS);
    const second = registerPeer(LEFT_MS);

    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc", "abc-directv", "abc-mine" ], "precondition: the DirecTV sources are tried last, in their rank order");

    const { streamId } = await tune([ ...failAhead(), atLimit(), atLimit(), "play" ]);

    assert.ok(getStream(streamId ?? 0), "the walk plays on the source after the second limit");
    assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ ...AHEAD_OF_DIRECTV, "abc-directv", "abc-directv", "abc-mine" ],
      "DirecTV is tried again, then the second DirecTV source");
    assert.deepEqual(reclaimLines(info), [first.id], "the first limit ends one stream");
    assert.ok(getStream(second.id), "and the second ends none");
    assert.equal(fallbackLines(warn).at(-1)?.[4], "is at its stream limit", "the move past the second limit is a fallback naming the limit");
  });

  test("a tune at the concurrent stream limit hands no setup, and one a slot below it walks every attempt on its one reservation", async (t) => {

    const limit = CONFIG.streaming.maxConcurrentStreams;

    CONFIG.streaming.maxConcurrentStreams = 2;
    t.after(() => { CONFIG.streaming.maxConcurrentStreams = limit; });

    // Each stream holding a slot has a live client, so no reclaim frees one.
    registerPeer(0);

    const peer = registerPeer(0);
    const { error } = await tune([]);

    assert.ok((error instanceof StreamSetupError) && (error.statusCode === 503), "at the limit the tune is refused with the limit's 503");
    assert.equal(handed.length, 0, "before any setup is handed");

    unregisterStream(peer.id);

    const { streamId } = await tune([unplayed()]);

    assert.equal(handed.length, 2, "a slot below the limit, the walk's second attempt runs on the reservation its registration made");
    assert.ok(getStream(streamId ?? 0), "and plays");
  });

  /* A switch to the channel's next source mid-stream. Each row tunes the channel through the blocking path over a setup double that keeps the owner's hand-off
   * every attempt is handed, which the row calls as a monitor giving up on its source calls it, and that records each result it answers with and each result a
   * walk released. The failover walk the hand-off starts runs on the row's clock, and the row lets it run to its end before reading the entry, the record, the
   * demotion memory, the health store and the lines the switch writes. With the row's list saved, a stream that plays the website moves to Hulu, then YouTube TV.
   */
  describe("a switch to the channel's next source mid-stream", () => {

    // The mark of a browser that cannot start captures.
    const IMPAIRED: CaptureImpairment = { reason: "The capture probe did not answer.", since: 0 };

    // The switch's warning, and the owner's line for a stream no other source can take over.
    const SWITCH_LINE = "Switching to %s for %s mid-stream: %s %s.";
    const OWNER_LINE = "No other source can take over %s - terminating stream.";

    // The owner's hand-off the walk's setups were handed, the results the double answered with, in order, and the source of each result a walk released.
    let handoff: Nullable<MonitorCallbacks["onSourceFailed"]>;

    // The stream a client polls while a row drives its monitors, its access stamped at every step, or null when no client polls.
    let polled: Nullable<StreamRegistryEntry>;
    let released: (string | undefined)[];
    let results: StreamSetupResult[];

    beforeEach(() => {

      handoff = null;
      polled = null;
      released = [];
      results = [];
    });

    /**
     * What a switch row changes in the double: the attempts whose capture ends before their setup returns, whether the browser reads impaired, and the result an
     * attempt answers with in place of the played one.
     */
    interface SwitchScript {

      readonly endsCaptureOf?: readonly number[];
      readonly impaired?: () => boolean;
      readonly result?: (options: StreamSetupOptions, played: StreamSetupResult, onSourceFailed: MonitorCallbacks["onSourceFailed"]) => StreamSetupResult;
    }

    /**
     * Builds the collaborators a switch row's tune reaches: the walk's scripted setup, keeping the hand-off and recording each result and its release.
     * @param answers - How each attempt answers, the failover walk's candidates after the tune's attempts.
     * @param script - What the row changes in the double.
     * @returns The substituted collaborators.
     */
    function makeSwitchDeps(answers: readonly Answer[], script: SwitchScript = {}): InitializeStreamDeps {

      const scripted = makeDeps(answers, clock);

      return {

        ...scripted,
        getCaptureImpairment: (): Nullable<CaptureImpairment> => ((script.impaired?.() ?? false) ? IMPAIRED : null),
        setupStream: async (options, onSourceFailed): Promise<StreamSetupResult> => {

          const index = handed.length;

          handoff = onSourceFailed;

          const played = await scripted.setupStream(options, onSourceFailed);
          const answered = script.result?.(options, played, onSourceFailed) ?? played;
          const result = { ...answered, cleanup: async (): Promise<void> => {

            released.push(options.sourceKey);
            await answered.cleanup();
          } };

          // A recording that ends before its setup returns, its session reading ended once its stream's error has reached it.
          if(script.endsCaptureOf?.includes(index)) {

            result.captureSession.fault(new Error("The recording ended."));
            await new Promise<void>((resolve) => { setImmediate(resolve); });
          }

          results.push(result);

          return result;
        }
      };
    }

    /**
     * Tunes the channel through the blocking path over a switch row's collaborators.
     * @param deps - The collaborators.
     * @param options - The tune's pretune flag and profile override, when the row sets them.
     * @param options.preTuned - Whether the stream is pretuned.
     * @param options.profileOverride - The request's profile override.
     * @returns The stream's entry.
     */
    async function tuneStream(deps: InitializeStreamDeps, options: { preTuned?: boolean; profileOverride?: string } = {}): Promise<StreamRegistryEntry> {

      const validation = validateChannel(CHANNEL, { profileOverride: options.profileOverride });

      assert.ok(validation.valid, "precondition: the channel validates");

      const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, preTuned: options.preTuned,
        profileOverride: options.profileOverride, sources: validation.sources }, deps);
      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "precondition: the tune played");

      return entry;
    }

    /**
     * Lets every continuation and every immediate queued so far run, a few rounds over, so a failover walk's candidates and its switch have run.
     */
    async function settleTurns(): Promise<void> {

      for(let round = 0; round < 5; round++) {

        // Sequential by definition: each round drains what the one before it released.
        // eslint-disable-next-line no-await-in-loop
        await new Promise<void>((resolve) => { setImmediate(resolve); });
      }
    }

    /**
     * Hands the stream's owner an ending, as a monitor giving up on its source does, and lets the failover walk it starts run.
     * @param ending - The ending.
     */
    async function giveUp(ending: StreamEndKind): Promise<void> {

      assert.ok(handoff, "precondition: the walk handed its setups the owner's hand-off");
      handoff(ending);

      await settleTurns();
    }

    /**
     * Seeds a stream's outgoing capture with a segmenter whose continuity carries the given index, the numbering a switch reads at its splice.
     * @param entry - The stream's entry.
     * @param index - The index the outgoing segmenter has reached.
     */
    function seedOutgoingIndex(entry: StreamRegistryEntry, index: number): void {

      const session = isCaptureIdentity(entry) ? entry.identity.captureSession : null;

      assert.ok(session, "precondition: the stream holds a capture");

      const segmenter = { getContinuitySnapshot: (): SegmenterContinuity => ({ startingSegmentIndex: index }), getSegmentIndex: (): number => index,
        stop: (): void => undefined } as unknown as FMP4SegmenterResult;

      Object.defineProperty(session, "segmenter", { get: (): FMP4SegmenterResult => segmenter });
    }

    /**
     * Reads the lines a level's mock recorded with the given format.
     * @param mock - The level's mock.
     * @param format - The line's format.
     * @returns Each such line's arguments.
     */
    function linesOf(mock: { mock: { calls: { arguments: unknown[] }[] } }, format: string): unknown[][] {

      return mock.mock.calls.filter((call) => call.arguments[0] === format).map((call) => call.arguments);
    }

    test("a fixable ending moves the stream to the next source in place, its page, capture, numbering, monitor, URL, probe identity and records, demoting the source " +
      "it left, recording its ending and the candidate's play, and writing one warning", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const error = t.mock.method(LOG, "error", () => undefined);
      const entry = await tuneStream(makeSwitchDeps([]));
      const [first] = results;
      const health = readChannelRecord(CHANNEL);

      assert.ok(first, "precondition: the website played");
      assert.equal(health?.source, CHANNEL, "precondition: the channel's record names the website");
      seedOutgoingIndex(entry, 42);

      await giveUp("tabStayedStuck");

      const [ , candidate ] = results;

      assert.ok(candidate, "a candidate's setup ran");
      assert.equal(handed[1]?.sourceKey, "abc-hulu", "the candidate is the channel's next source");
      assert.deepEqual([ handed[1].bitrateMode, handed[1].codecString, handed[1].settings, handed[1].surface ], [ entry.bitrateMode, entry.codecString,
        entry.settings, entry.surface ], "tuned at the entry's bitrate mode, codec, settings and surface");
      assert.equal(entry.fallbackOff, false, "the entry's fallback setting unchanged");
      assert.equal(entry.page, candidate.page, "the stream plays the candidate's page");
      assert.ok(first.page.isClosed(), "and the page it left is closed");
      assert.equal(isCaptureIdentity(entry) ? entry.identity.captureSession : null, candidate.captureSession, "on the candidate's capture");
      assert.ok(first.captureSession.disposed, "the capture it left disposed");
      assert.equal(getStreamSegmenter(entry)?.getSegmentIndex(), 42, "its numbering continuing from the segmenter it left");
      assert.equal(entry.monitor, candidate.monitor, "under the candidate's monitor");
      assert.equal(entry.url, handed[1].url, "at the candidate's URL");
      assert.equal(entry.probeIdentity, candidate.probeIdentity, "and its probe identity");
      assert.deepEqual(entry.sourceAttempts.map(({ failover, key, outcome }) => ({ failover, key, outcome })), [
        { failover: false, key: CHANNEL, outcome: { kind: "failedMidStream", phrase: "stayed stuck through its tab replacements" } },
        { failover: true, key: "abc-hulu", outcome: { kind: "played" } } ], "the record settles the website as failed mid-stream and the candidate as played");
      assert.deepEqual(getStreamStatus(entry.id)?.sourceAttempts.map(({ failedMidStream, label, phrase }) => ({ failedMidStream, label, phrase })), [
        { failedMidStream: true, label: "ABC.com", phrase: "stayed stuck through its tab replacements" }, { failedMidStream: undefined, label: "Hulu", phrase: null } ],
      "the stream's status marks the row of the source it switched from");
      assert.equal(getRecentFailurePhrase(CHANNEL), "stayed stuck through its tab replacements", "the website is tried last for a while, under the ending's phrase");
      assert.deepEqual([ getHealthSnapshot().sources[CHANNEL]?.outcome, getHealthSnapshot().sources["abc-hulu"]?.outcome ], [ "ended", "played" ],
        "the source it left counts an ended result and the candidate its play");
      assert.equal(readChannelRecord(CHANNEL)?.source, "abc-hulu", "so the channel's record names the source the stream plays");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", "ABC.com", "stayed stuck through its tab replacements" ]],
        "one warning names the next source, the channel, the source left and why");
      assert.deepEqual(linesOf(error, OWNER_LINE), [], "and no owner's line, the stream moving on");
      assert.deepEqual(entry.failover?.order.map(({ key }) => key), ["abc-yttv"], "the stream may still move to YouTube TV");
      assert.equal(entry.failover.phase.kind, "idle", "and waits on no walk");
    });

    test("the switched stream's status carries the seconds the stream has run at the switch, counted on the walk's clock", async (t) => {

      // The registration reads the stream's monotonic start from the walk's clock, and the stream plays 5 seconds on it before its source gives up.
      t.mock.method(LOG, "warn", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([]));

      assert.equal(getStreamStatus(entry.id)?.duration, 0, "precondition: the first status counts no time");

      clock.advance(5000);
      await giveUp("tabStayedStuck");

      assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the stream moved to Hulu");
      assert.equal(getStreamStatus(entry.id)?.duration, 5, "the switch's status counts the 5 seconds the stream has run on the walk's clock");
    });

    test("the switched stream's status keeps the issue and recovery figure the stream's status carried at the switch", async (t) => {

      // The status the outgoing source's monitor last sent names an issue and how long its recovery took, and the switch moves neither.
      t.mock.method(LOG, "warn", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([]));
      const stored = getStreamStatus(entry.id);
      const issue = { lastIssueTime: clock.now(), lastIssueType: "segment staleness", lastRecoveryDurationMs: 24000 };

      assert.ok(stored, "precondition: the stream has a status");

      emitStreamHealthChanged({ ...stored, ...issue });
      await giveUp("tabStayedStuck");

      const switched = getStreamStatus(entry.id);

      assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the stream moved to Hulu");
      assert.deepEqual({ lastIssueTime: switched?.lastIssueTime, lastIssueType: switched?.lastIssueType, lastRecoveryDurationMs: switched?.lastRecoveryDurationMs },
        issue, "the switch's status keeps the issue and its figure");
    });

    test("a switch records no delivery for the source it moves to, and the source it left keeps the one its establishment recorded", async (t) => {

      t.mock.method(LOG, "warn", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([]));

      assert.equal(deliveryOf(CHANNEL)?.mode, "capture", "precondition: the website's establishment recorded its delivery");

      await giveUp("tabStayedStuck");

      assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the stream moved to Hulu");
      assert.equal(deliveryOf("abc-hulu"), null, "the switch records no delivery for Hulu, which always captures");
      assert.equal(deliveryOf(CHANNEL)?.mode, "capture", "and the website keeps the delivery its establishment recorded");
    });

    test("an ending no other source fixes ends the stream under the owner's line and the ending's reason, tuning nothing", async (t) => {

      const log = capturingLog();
      const error = t.mock.method(LOG, "error", () => undefined);

      t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

      const entry = await tuneStream(makeSwitchDeps([]));

      await giveUp("captureStalled");

      assert.equal(getStream(entry.id), undefined, "the stream ends");
      assert.equal(handed.length, 1, "with no candidate tuned");
      assert.deepEqual(linesOf(error, OWNER_LINE), [[ OWNER_LINE, "ABC" ]], "under the owner's line");
      assert.ok(log.lines().some(({ message }) => message.endsWith("(" + STREAM_END_REASONS.captureStalled + ").")), "and the ending's reason");
    });

    /* A failover reads the stream's client terms on the monotonic reading its decision is made at, on the timeline the stream's access was stamped on as its
     * setup completed, so a step of the time of day neither stops a failover whose client is there nor moves a stream whose client left. The boundary is read on
     * demand, at each ending, so its two points sit a millisecond apart: short of the idle timeout the ending moves the stream to its next source, and at it the
     * next ending stops the failover with a candidate still in the order, the stream ending.
     */
    for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

      test("a failover moves a stream short of the idle timeout from its last access and stops for no client at it when the time of day steps " + direction +
        " an hour", async (t) => {

        t.mock.method(LOG, "error", () => undefined);
        t.mock.method(LOG, "warn", () => undefined);

        const entry = await tuneStream(makeSwitchDeps([]));

        clock.stepWall(stepMs);
        clock.advance(CONFIG.hls.idleTimeout - 1);
        await giveUp("tabStayedStuck");

        assert.equal(handed.length, 2, "short of the idle timeout the ending moves the stream to its next source");
        assert.ok(getStream(entry.id), "which plays on");

        clock.advance(1);
        await giveUp("tabStayedStuck");

        assert.equal(getStream(entry.id), undefined, "and at it the failover stops, the stream ending");
        assert.equal(handed.length, 2, "with the candidate left in its order tuned for no one");
      });
    }

    test("an impaired browser, fallback turned off, a profile override and a single source each end the stream on a fixable ending under the owner's line", async (t) => {

      const error = t.mock.method(LOG, "error", () => undefined);

      // The browser cannot start a capture.
      const impaired = await tuneStream(makeSwitchDeps([], { impaired: (): boolean => true }));

      await giveUp("tabStayedStuck");

      assert.equal(getStream(impaired.id), undefined, "a stream on an impaired browser ends");
      assert.equal(handed.length, 1, "with no candidate tuned");

      // A fallback-off request took the pretune, as a takeover turns the flag on.
      handed = [];

      const fallbackOff = await tuneStream(makeSwitchDeps([]));

      fallbackOff.fallbackOff = true;
      await giveUp("breakerTripped");

      assert.equal(getStream(fallbackOff.id), undefined, "a stream whose fallback is off ends");
      assert.equal(handed.length, 1, "with no candidate tuned");

      // A profile override tunes the head alone, and a list with no later source holds none.
      handed = [];

      const overridden = await tuneStream(makeSwitchDeps([]), { profileOverride: "standard" });

      assert.equal(overridden.failover, null, "precondition: an override holds no later source");
      await giveUp("videoNotFound");

      assert.equal(getStream(overridden.id), undefined, "a stream tuned under an override ends");
      assert.equal(handed.length, 1, "with no candidate tuned");

      handed = [];
      setServiceOrder([]);

      const single = await tuneStream(makeSwitchDeps([]));

      assert.equal(single.failover, null, "precondition: a single source holds no later source");
      await giveUp("replacementFailed");

      assert.equal(getStream(single.id), undefined, "and a single-source stream ends");
      assert.equal(handed.length, 1, "with no candidate tuned");
      assert.equal(linesOf(error, OWNER_LINE).length, 4, "each under the owner's line");
    });

    test("a candidate skips the struggling service and tries no source twice, and a later failover from another service tries the source it passed over", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);

      await addSecondDirecTV([ "abc-directv", "abc-mine", "abc-hulu" ]);

      assert.deepEqual(nextWalk(), [ "abc-directv", "abc-mine", "abc-hulu", "abc" ], "precondition: the second DirecTV source follows the first");

      const entry = await tuneStream(makeSwitchDeps([]));

      await giveUp("breakerTripped");

      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu" ],
        "the stream moves off DirecTV to Hulu, passing the second DirecTV source");
      assert.deepEqual(entry.failover?.order.map(({ key }) => key), [ "abc-mine", CHANNEL ], "the second DirecTV source stays in the order");

      await giveUp("breakerTripped");

      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu", "abc-mine" ],
        "and a failover from Hulu tries it, no source twice");
      assert.equal(linesOf(warn, SWITCH_LINE).length, 2, "one warning for each switch");
    });

    test("a failover walk whose candidates each fail ends the stream with the ending's reason, each candidate's record marked as a failover's", async (t) => {

      const log = capturingLog();
      const error = t.mock.method(LOG, "error", () => undefined);

      t.mock.method(LOG, "withStreamId", log.logger.withStreamId);
      t.mock.method(LOG, "warn", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([ "play", unplayed(), unplayed() ]));

      await giveUp("breakerTripped");

      assert.equal(getStream(entry.id), undefined, "the stream ends");
      const settled = [ { failover: false, key: CHANNEL, kind: "played" }, { failover: true, key: "abc-hulu", kind: "next" },
        { failover: true, key: "abc-yttv", kind: "next" } ];

      assert.deepEqual(entry.sourceAttempts.map(({ failover, key, outcome }) => ({ failover, key, kind: outcome?.kind })), settled,
        "each candidate settles failed, marked as a failover's");
      assert.deepEqual(linesOf(error, OWNER_LINE), [[ OWNER_LINE, "ABC" ]], "under one owner's line");
      assert.ok(log.lines().some(({ message }) => message.endsWith("(" + STREAM_END_REASONS.breakerTripped + ").")), "and the ending's reason");
    });

    test("a fixable ending given up with no source left records an ended result and a recent failure against the source the stream played, each candidate " +
      "counting its own failure", async (t) => {

      t.mock.method(LOG, "error", () => undefined);
      t.mock.method(LOG, "warn", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([ "play", unplayed(), unplayed() ]));

      await giveUp("breakerTripped");

      assert.equal(getStream(entry.id), undefined, "precondition: no candidate played and the stream ended");
      assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "ended", "the source the stream played counts its ending");
      assert.equal(getRecentFailurePhrase(CHANNEL), "kept failing its recovery", "and is tried last for a while under the ending's phrase");
      assert.deepEqual([ getHealthSnapshot().sources["abc-hulu"]?.outcome, getHealthSnapshot().sources["abc-yttv"]?.outcome ], [ "failed", "failed" ],
        "each candidate counting its own failure");
    });

    test("a fixable ending on a single-source stream, which holds no failover, records an ended result and a recent failure against its source", async (t) => {

      t.mock.method(LOG, "error", () => undefined);
      setServiceOrder([]);

      const entry = await tuneStream(makeSwitchDeps([]));

      assert.equal(entry.failover, null, "precondition: a single source holds no later source");
      await giveUp("replacementFailed");

      assert.equal(getStream(entry.id), undefined, "precondition: the stream ended");
      assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "ended", "the source counts its ending");
      assert.equal(getRecentFailurePhrase(CHANNEL), "could not replace its tab", "and is tried last for a while under the ending's phrase");
    });

    test("a fixable ending given up on a browser that can start no capture records nothing against the source, the browser having ended the stream", async (t) => {

      t.mock.method(LOG, "error", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([], { impaired: (): boolean => true }));

      await giveUp("tabStayedStuck");

      assert.equal(getStream(entry.id), undefined, "precondition: the stream ended");
      assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "played", "the source keeps the play its tune recorded");
      assert.equal(getRecentFailurePhrase(CHANNEL), null, "and no recent failure");
    });

    test("a fixable ending given up while login mode stops the failover records nothing against the source, a login perhaps what it showed", async (t) => {

      t.mock.method(LOG, "error", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([]));

      try {

        await beginLoginMode();
        await giveUp("tabStayedStuck");

        assert.equal(getStream(entry.id), undefined, "precondition: login mode stopped the failover and the stream ended");
        assert.equal(handed.length, 1, "with no candidate tuned");
        assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "played", "the source keeps the play its tune recorded");
        assert.equal(getRecentFailurePhrase(CHANNEL), null, "and no recent failure");
      } finally {

        clearLoginState();
      }
    });

    test("a stream terminated while its failover tunes establishes nothing, the candidate that returns released", async (t) => {

      t.mock.method(LOG, "error", () => undefined);

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: (): void => { terminateStream(entry.id, CHANNEL, "test ending"); } } ]));

      await giveUp("tabStayedStuck");

      assert.equal(getStream(entry.id), undefined, "the stream ended");
      assert.deepEqual(released, ["abc-hulu"], "and the candidate's setup is released");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [], "with no switch");
    });

    test("a candidate that returns after the browser is marked impaired is released and the stream ends, tuning no further candidate", async (t) => {

      const error = t.mock.method(LOG, "error", () => undefined);
      let impaired = false;
      const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: (): void => { impaired = true; } } ],
        { impaired: (): boolean => impaired }));

      await giveUp("tabStayedStuck");

      assert.equal(getStream(entry.id), undefined, "the stream ends");
      assert.deepEqual(released, ["abc-hulu"], "the candidate released");
      assert.equal(handed.length, 2, "and no further candidate tuned");
      assert.deepEqual(linesOf(error, OWNER_LINE), [[ OWNER_LINE, "ABC" ]], "under the owner's line");
    });

    test("a candidate whose capture ended before the switch settles as a tune that did not start playing, counting nothing against its source, and the walk " +
      "tries the next", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const entry = await tuneStream(makeSwitchDeps([], { endsCaptureOf: [1] }));

      await giveUp("breakerTripped");

      const outcome = entry.sourceAttempts[1]?.outcome;

      assert.deepEqual(released, ["abc-hulu"], "the candidate whose capture ended is released");
      assert.ok((outcome?.kind === "next") && (outcome.phrase === "did not start playing"), "and settles as a tune that did not start playing");
      assert.equal(getHealthSnapshot().sources["abc-hulu"], undefined, "its source holding no result, the failure being the capture's ending");
      assert.equal(getRecentFailurePhrase("abc-hulu"), null, "and no recent failure");
      assert.equal(entry.page, results[2]?.page, "the stream moves to the next candidate");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "YouTube TV", "ABC", "ABC.com", "kept failing its recovery" ]], "with its one warning");
    });

    test("a candidate still tuning at the failover's ceiling settles as the limit's failure, its late return released, and the stream ends under the owner's " +
      "line with no limit line", async (t) => {

      const error = t.mock.method(LOG, "error", () => undefined);
      const held = Promise.withResolvers<undefined>();
      const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: async (): Promise<void> => { await held.promise; } } ]));

      await giveUp("tabStayedStuck");

      const record = entry.sourceAttempts[1];

      assert.ok(record, "precondition: the candidate's attempt is recorded");
      assert.deepEqual({ outcome: record.outcome }, { outcome: null }, "precondition: and still tuning");

      clock.advance(SETUP_CEILING_MS);
      await settleTurns();

      assert.equal(getStream(entry.id), undefined, "the stream ends at the ceiling");
      assert.notEqual(record.outcome, null, "the candidate settled");
      assert.equal(record.settledAt, clock.now(), "at the ceiling");
      assert.equal(getRecentFailurePhrase("abc-hulu"), null, "with no recent failure");
      assert.deepEqual(error.mock.calls.map((call) => call.arguments[0]), [OWNER_LINE], "under the owner's line alone, no limit line");

      held.resolve(undefined);
      await settleTurns();

      assert.deepEqual(released, ["abc-hulu"], "and its late return is released");
    });

    test("a stream its failover walk switched plays its new source on past the walk's ceiling, the source's attempt never aborted", async () => {

      const entry = await tuneStream(makeSwitchDeps([]));

      await giveUp("tabStayedStuck");

      const candidate = handed[1];

      assert.ok(candidate && getStream(entry.id) && (entry.url === candidate.url), "precondition: the walk switched the stream to its next source");

      clock.advance(SETUP_CEILING_MS);
      await settleTurns();

      assert.equal(candidate.signal.aborted, false, "the walk's ceiling, disposed at the switch, aborts nothing");
    });

    test("a failover walk a termination ends leaves no timer on the clock once its candidate answers", async () => {

      const held = Promise.withResolvers<undefined>();
      const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: async (): Promise<void> => { await held.promise; } } ]));
      const idle = clock.pending;

      await giveUp("tabStayedStuck");

      assert.equal(clock.pending, idle + 1, "precondition: the walk arms its ceiling");

      terminateStream(entry.id, CHANNEL, "test stop");
      held.resolve(undefined);
      await settleTurns();

      assert.equal(clock.pending, idle, "the walk the termination ended leaves no timer");
    });

    test("a close-first source whose round's last attempt met only its own slot switches with no recent failure, and one whose last attempt failed otherwise " +
      "is demoted", async (t) => {

      t.mock.method(LOG, "warn", () => undefined);
      t.mock.method(LOG, "debug", () => undefined);
      rankDirecTVFirst();

      // Each replacement attempt answers as the row scripts it: a limit screen, or an establishment that fails for another reason.
      const replacements: Error[] = [];
      const deps: InitializeStreamDeps = { ...makeSwitchDeps([]), tabReplacement: { clock, createPageWithCapture: async (): Promise<never> => {

        throw replacements.shift() ?? new Error("The replacement's establishment failed.");
      }, unregisterManagedPage: (): void => undefined } };

      /**
       * Runs a close-first replacement round of the stream's playing attempt, each of its attempts answering as given, as the monitor runs one.
       * @param entry - The stream's entry.
       * @param answers - The failure each attempt meets.
       */
      async function failRound(entry: StreamRegistryEntry, answers: readonly Error[]): Promise<void> {

        const factory = handed.at(-1)?.onTabReplacementFactory;

        assert.ok(factory, "precondition: the playing attempt builds its replacement handler");

        const replace = factory(entry.id, entry.streamIdStr, makeProfile());

        for(const answer of answers) {

          replacements.push(answer);

          // Sequential by definition: a round's attempts run one after the other.
          // eslint-disable-next-line no-await-in-loop
          assert.equal(await replace(), null, "each attempt fails");
        }
      }

      const ownSlot = await tuneStream(deps);

      assert.equal(handed[0]?.sourceKey, "abc-directv", "precondition: the stream plays DirecTV, which closes its tab first");
      await failRound(ownSlot, [ new Error("The tune failed."), new StreamLimitError("DirecTV") ]);
      await giveUp("replacementFailed");

      assert.equal(ownSlot.sourceAttempts[0]?.outcome?.kind, "failedMidStream", "the stream moves off DirecTV");
      assert.equal(getRecentFailurePhrase("abc-directv"), null, "with no recent failure, its round's last answer the closed tab's own slot");
      assert.equal(getHealthSnapshot().sources["abc-directv"]?.outcome, "played", "and no ended result");
      assert.equal(readStreamLimit(DIRECTV_DOMAIN), null, "and no limit mark");

      terminateStream(ownSlot.id, CHANNEL, "test ending");
      handed = [];

      const failed = await tuneStream(deps);

      await failRound(failed, [ new StreamLimitError("DirecTV"), new Error("The tune failed.") ]);
      await giveUp("replacementFailed");

      assert.equal(getRecentFailurePhrase("abc-directv"), "could not replace its tab",
        "a round whose last answer failed otherwise demotes the source, the note overwritten");
      assert.equal(getHealthSnapshot().sources["abc-directv"]?.outcome, "ended", "and counts an ended result");
    });

    test("a fallback-off takeover of a pretune holding an ending ends the stream and its walk and starts the request's own tune", async (t) => {

      t.mock.method(LOG, "error", () => undefined);

      const held = Promise.withResolvers<undefined>();
      const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: async (): Promise<void> => { await held.promise; } } ]),
        { preTuned: true });

      await giveUp("tabStayedStuck");

      assert.equal(entry.failover?.phase.kind, "tuning", "precondition: the pretune holds its ending while the candidate tunes");

      const { res } = makeReqRes();

      assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), undefined, "the request starts its own tune");
      assert.equal(getStream(entry.id), undefined, "the pretune ends");
      assert.equal(handed[1]?.signal.aborted, true, "and its termination ends the walk's candidate");

      held.resolve(undefined);
      await settleTurns();

      assert.deepEqual(released, ["abc-hulu"], "whose late return is released");
    });

    test("a fallback-off request takes a switched pretune once the source it plays heads the channel's rank, reading the source it plays", async () => {

      const entry = await tuneStream(makeSwitchDeps([]), { preTuned: true });

      await giveUp("videoNeverReady");

      assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the pretune plays Hulu");
      setChannelSources({ [CHANNEL]: { first: ["abc-hulu"] } });

      const { res } = makeReqRes();

      assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), entry.id, "the request takes the stream");
      assert.equal(entry.fallbackOff, true, "turning its fallback off");
    });

    test("a fallback-off request under automatic ranking takes a pretune that plays the head of the rank, though the ranking walks another source " +
      "first", async (t) => {

      const entry = await tuneStream(makeSwitchDeps([]), { preTuned: true });

      assert.equal(findPlayedAttempt(entry)?.key, CHANNEL, "precondition: the pretune plays the website, tuned with ranking off");
      rankPastTheWebsite(t);
      assert.deepEqual(getDemotionReasons(CHANNEL), [], "precondition: no reason holds the website back, so the ranking alone moves the walk");

      const { res } = makeReqRes();

      assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), entry.id, "the request takes the stream, which plays the source the user ranked first");
      assert.equal(entry.fallbackOff, true, "turning its fallback off");
    });

    test("a fallback-off request under automatic ranking ends a pretune switched to the source the ranking walks first, and starts its own tune", async (t) => {

      const entry = await tuneStream(makeSwitchDeps([]), { preTuned: true });

      await giveUp("videoNeverReady");

      assert.equal(findPlayedAttempt(entry)?.key, "abc-hulu", "precondition: the pretune plays Hulu");
      rankPastTheWebsite(t);

      const { res } = makeReqRes();

      assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), undefined, "the request starts its own tune");
      assert.equal(getStream(entry.id), undefined, "the pretune ends, its source not the one the user ranked first");
    });

    test("a relay whose capture fallback gave the source up switches with its relay state released and the entry's codec on its label", async (t) => {

      t.mock.method(LOG, "warn", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([]));

      // The identity and the playlist state a relay leaves once its capture fallback round gave the source up: the pending capture shape, holding no session.
      entry.identity = makePendingCaptureIdentity();
      entry.hls.hasAudio = true;
      entry.hls.audioPlaylist = "#EXTM3U";
      entry.hls.videoPlaylist = "#EXTM3U";

      await giveUp("replacementFailed");

      assert.equal(entry.page, results[1]?.page, "the stream moves to the candidate");
      assert.deepEqual([ entry.hls.hasAudio, entry.hls.audioPlaylist, entry.hls.videoPlaylist ], [ false, "", "" ], "with the relay's playlist state released");
      assert.equal(entry.identity.captureCodec, captureCodecName(entry.codec), "and the entry's codec on the capture's label");
      assert.equal(isHardwareAccelerated(entry), true, "beside the candidate encoder's acceleration");
    });

    test("a close-first source's failed round switches with its numbering carried on from its disposed capture", async (t) => {

      t.mock.method(LOG, "warn", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([]));
      const [first] = results;

      assert.ok(first, "precondition: the website played");
      seedOutgoingIndex(entry, 77);

      // A close-first round released the capture and closed the tab before its tunes, keeping the session's segmenter.
      first.captureSession.dispose();
      await first.page.close();

      await giveUp("replacementFailed");

      assert.equal(getStreamSegmenter(entry)?.getSegmentIndex(), 77, "the candidate's numbering continues from the disposed capture's segmenter");
    });

    test("a dying Chrome's refusal ends the failover walk, and the stream ends under the ending's reason", async (t) => {

      const log = capturingLog();

      t.mock.method(LOG, "withStreamId", log.logger.withStreamId);
      t.mock.method(LOG, "error", () => undefined);

      const entry = await tuneStream(makeSwitchDeps([ "play", failedWith(new BrowserUnavailableError(5), 503) ]));

      await giveUp("replacementFailed");

      assert.equal(getStream(entry.id), undefined, "the stream ends");
      assert.equal(handed.length, 2, "the refusal stopping the walk at its first candidate");
      assert.equal(getHealthSnapshot().sources[handed[1]?.sourceKey ?? ""], undefined, "a failover candidate's refusal writes no result, excused being a tune's");
      assert.ok(log.lines().some(({ message }) => message.endsWith("(" + STREAM_END_REASONS.replacementFailed + ").")), "under the ending's reason");
    });

    test("a limit screen's ending moves the stream under the tune's limit phrase, recording no recent failure for the source it left", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const entry = await tuneStream(makeSwitchDeps([]));

      await giveUp("streamLimit");

      assert.equal(entry.page, results[1]?.page, "the stream moves to the next source");
      assert.deepEqual(entry.sourceAttempts[0]?.outcome, { kind: "failedMidStream", phrase: "is at its stream limit" },
        "the source it left settles failed mid-stream under the phrase a tune names a limit by");
      assert.equal(getRecentFailurePhrase(CHANNEL), null, "with no recent failure, the limit being the service's");
      assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "played", "and no ended result, the play its tune recorded standing");
      assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", "ABC.com", "is at its stream limit" ]], "under its one warning");
    });

    test("a page navigation's limit screen ends the source only with the stream's peers held, learned with the peers alone, and learns nothing at none",
      async () => {

        const entry = await tuneStream(makeSwitchDeps([]));
        const answer = handed[0]?.onStreamLimit;
        const domain = extractDomain(entry.url);

        assert.ok(answer, "precondition: the playing attempt's setup is handed the owner's answer");
        assert.equal(answer(), false, "with no peer held there the limit ends nothing");
        assert.equal(readStreamLimit(domain), null, "learning no limit");
        assert.deepEqual(readDemotionKeys().domains, [], "and recording no mark");

        const peer = registerPeer(0, { url: entry.url });

        assert.equal(answer(), true, "with a peer held there the limit ends the source");

        // The learned limit is the one peer, the stream's own slot left out, so with the peer gone the stream alone still fills it.
        unregisterStream(peer.id);

        assert.equal(readStreamLimit(domain), "full", "the limit learned with the peer alone");
      });

    test("a limit screen's ending on a stream that may not move ends it under the owner's line and the limit's reason, recording nothing against its " +
      "source", async (t) => {

      const log = capturingLog();
      const error = t.mock.method(LOG, "error", () => undefined);

      t.mock.method(LOG, "withStreamId", log.logger.withStreamId);
      setServiceOrder([]);

      const entry = await tuneStream(makeSwitchDeps([]));

      assert.equal(entry.failover, null, "precondition: a single source holds no later source");
      await giveUp("streamLimit");

      assert.equal(getStream(entry.id), undefined, "the stream ends");
      assert.equal(handed.length, 1, "with no candidate tuned");
      assert.deepEqual(linesOf(error, OWNER_LINE), [[ OWNER_LINE, "ABC" ]], "under the owner's line");
      assert.ok(log.lines().some(({ message }) => message.endsWith("(" + STREAM_END_REASONS.streamLimit + ").")), "and the limit's reason");
      assert.deepEqual([ getHealthSnapshot().sources[CHANNEL]?.outcome, getRecentFailurePhrase(CHANNEL) ], [ "played", null ],
        "the limit being the service's, the source keeps the play its tune recorded and no recent failure");
    });

    test("a switched stream's monitor starts its breaker and stuck tally afresh from a source one short of each end, and counts into the stream's metrics", async (t) => {

      const messages: string[] = [];

      t.mock.method(LOG, "info", (message: string) => { messages.push(message); });
      t.mock.method(LOG, "warn", (message: string) => { messages.push(message); });
      t.mock.method(LOG, "error", (message: string) => { messages.push(message); });
      t.mock.method(LOG, "debug", () => undefined);

      const threshold = CONFIG.recovery.circuitBreakerThreshold;

      CONFIG.recovery.circuitBreakerThreshold = 2;
      t.after(() => { CONFIG.recovery.circuitBreakerThreshold = threshold; });

      // Every attempt's result carries a real monitor on a page that never answers, handed the attempt's own owner hand-off and the metrics its setup was handed.
      const deps = makeSwitchDeps([], { result: (options, played, onSourceFailed): StreamSetupResult => {

        const fake = makeFakePage({ clock });
        const page = Object.assign(fake.page, { close: async (): Promise<void> => { fake.setClosed(true); } });
        const monitor = monitorPlaybackHealth(page, page, makeProfile(), options.url, options.streamId, { channelName: "ABC", metrics: options.metrics,
          numericStreamId: options.numericStreamId, serviceName: "Stub", settings: options.settings, startMonotonic: options.startMonotonic,
          startTime: options.startTime }, { onSourceFailed, onTabReplacement: async (): Promise<null> => null }, makeMonitorDeps());

        t.after(() => { monitor.dispose(); });

        return { ...played, monitor, page };
      } });
      const entry = await tuneStream(deps);
      const metrics = entry.monitor?.getMetrics();

      assert.ok(metrics, "precondition: the source's monitor keeps the stream's metrics");

      // A client polls the stream's playlist throughout, so the stream keeps its client by the terms a failover reads.
      polled = entry;

      // The source's first stuck round counts once on the breaker and once on the stuck tally, each one short of its end, and its second trips the breaker.
      await driveHungTab();
      await advanceMonitors(GRACE_MS);
      await driveStrike(false);
      await settleTurns();

      assert.equal(messages.filter((message) => message === "Recovery exhausted (%s) - giving up on this source.").length, 1, "the source's breaker gives it up");
      assert.equal(messages.filter((message) => message === SWITCH_LINE).length, 1, "and the stream moves to the next source");
      assert.equal(entry.monitor, results[1]?.monitor, "under the candidate's monitor");
      assert.equal(entry.monitor.getMetrics(), metrics, "which counts into the stream's recovery metrics");
      assert.equal(metrics.currentRecoveryMethod, null, "with no pending recovery carried");
      assert.ok(metrics.tabReplacementAttempts > 0, "and the source's recoveries counted");

      // The candidate's first stuck round trips no breaker and ends no source.
      await driveHungTab();

      assert.ok(getStream(entry.id), "the stream plays on");
      assert.equal(messages.filter((message) => message.endsWith("giving up on this source.")).length, 1, "the candidate's monitor giving nothing up");
      assert.equal(messages.filter((message) => message === OWNER_LINE).length, 0, "and the owner ending nothing");
    });

    // The monitor's tick step, its grace window after a failed round, and the evaluate wrapper's default bound and the probe a timeout streak arms.
    const TICK_MS = makeStreamSettings().monitorInterval;
    const GRACE_MS = 10000;
    const EVALUATE_BOUND_MS = 15000;
    const PROBE_MS = 2000;

    /**
     * Builds the deps of an unmarked browser for a real monitor on the row's clock.
     * @returns The dependency set.
     */
    function makeMonitorDeps(): MonitorDeps {

      return { clock, getCaptureImpairment: (): null => null, syncWindowVisibility: async (): Promise<void> => undefined };
    }

    /**
     * Advances the row's clock in tick-sized steps, letting each tick's work settle before the next.
     * @param totalMs - How much time to advance.
     */
    async function advanceMonitors(totalMs: number): Promise<void> {

      for(let remaining = totalMs; remaining > 0; remaining -= TICK_MS) {

        clock.advance(Math.min(TICK_MS, remaining));

        if(polled) {

          polled.info.lastPlaylistRequest = clock.monotonic();
        }

        // Sequential by definition: each step must let the work it caused settle before the next step fires.
        // eslint-disable-next-line no-await-in-loop
        await flushMicrotasks();
      }
    }

    /**
     * Drives one evaluate timeout strike against a page that does not answer: the first of a streak lapses at the full bound, every later one at the probe.
     * @param first - Whether the strike opens the streak.
     */
    async function driveStrike(first: boolean): Promise<void> {

      await advanceMonitors(TICK_MS);
      await advanceMonitors(first ? EVALUATE_BOUND_MS : PROBE_MS);
    }

    /**
     * Drives the strikes that take a tab past its timeout streak, which fires the unresponsive tab's replacement round.
     */
    async function driveHungTab(): Promise<void> {

      await driveStrike(true);
      await driveStrike(false);
      await driveStrike(false);
      await settleTurns();
    }

    describe("the early start, the race and the held tab", () => {

      // The phrase a switch the background tab won names the source it left by.
      const RACE_PHRASE = "stayed stuck after a tab replacement";

      // The source a stream plays, as each status names its row.
      const SOURCE_LABEL = "ABC.com";

      // The monitor's segment staleness timeout, a copy of its closure-scoped constant.
      const STALENESS_MS = 20000;

      /**
       * A monitor as the race reads it: whether its delivery window is open, which the row sets, the stall answer of each hold armed on it, how many of its
       * holds were disposed, and how many times it was disposed.
       */
      interface RacedMonitor {

        disposals: number;
        readonly handle: MonitorHandle;
        holdsDisposed: number;
        open: boolean;
        readonly stalls: (() => void)[];
      }

      // Each attempt's monitor, in the order the attempts' setups returned, as the results are.
      let monitors: RacedMonitor[];

      beforeEach(() => {

        monitors = [];
      });

      /**
       * Builds a monitor the race reads, its window closed until the row opens it.
       * @returns The monitor.
       */
      function makeRacedMonitor(): RacedMonitor {

        const metrics = createRecoveryMetrics();
        const state = { disposals: 0, holdsDisposed: 0, open: false, stalls: [] as (() => void)[] };
        const dispose = (): void => { state.disposals++; };
        const handle: MonitorHandle = {

          deliveryWindowOpen: (): boolean => state.open,
          dispose,
          getMetrics: () => metrics,
          holdReadyTab: (onStall): Disposable => {

            state.stalls.push(onStall);

            return { [Symbol.dispose]: (): void => { state.holdsDisposed++; } };
          },
          [Symbol.dispose]: dispose
        };

        return Object.assign(state, { handle });
      }

      /**
       * Releases a result as setup's own release does, disposing its monitor and capture and closing its page.
       * @param played - The result.
       * @returns The result with that release.
       */
      function withRelease(played: StreamSetupResult): StreamSetupResult {

        return { ...played, cleanup: async (): Promise<void> => {

          played.monitor.dispose();
          played.captureSession.dispose();
          await played.page.close();
        } };
      }

      /**
       * Answers each attempt's setup with a monitor the race reads and setup's own release, the source's profile capturing a static page when the row says so.
       * @param options - The script's options.
       * @param options.staticSource - Whether the channel's own website captures a static page.
       * @returns The script.
       */
      function racedScript({ staticSource = false }: { staticSource?: boolean } = {}): SwitchScript {

        return { result: (options, played): StreamSetupResult => {

          const raced = makeRacedMonitor();

          monitors.push(raced);

          return withRelease({ ...played, monitor: raced.handle, profile: (staticSource && (options.sourceKey === CHANNEL)) ?
            { ...played.profile, staticCapture: true } : played.profile });
        } };
      }

      /**
       * Builds an attempt that tunes until the row lets it return.
       * @param gate - The gate the row resolves.
       * @returns The attempt's answer.
       */
      function heldUntil(gate: PromiseWithResolvers<undefined>): Answer {

        return { answer: "play", during: async (): Promise<void> => { await gate.promise; } };
      }

      /**
       * Hands the stream's owner the word a monitor gives when the source struggles, or recovered, and lets what it starts run.
       * @param word - Which word.
       */
      async function tell(word: "onSourceRecovered" | "onSourceStruggling"): Promise<void> {

        const handOff = handed[0]?.[word];

        assert.ok(handOff, "precondition: the walk handed its setups the owner's hand-offs");
        handOff();

        await settleTurns();
      }

      /**
       * Tunes a stream whose next source's tab becomes ready while the source's window is open, so the stream holds it.
       * @param options - The tune's pretune flag.
       * @param options.preTuned - Whether the stream is pretuned.
       * @returns The stream's entry, the source's monitor, and the held tab's monitor.
       */
      async function holdNextSource(options: { preTuned?: boolean } = {}): Promise<{ entry: StreamRegistryEntry; held: RacedMonitor; source: RacedMonitor }> {

        const entry = await tuneStream(makeSwitchDeps([], racedScript()), options);
        const [source] = monitors;

        assert.ok(source, "precondition: the source's monitor is the race's");
        source.open = true;

        await tell("onSourceStruggling");

        const [ , held ] = monitors;

        assert.ok(held, "precondition: the next source's tab became ready");
        assert.equal(entry.failover?.phase.kind, "holding", "precondition: and is held beside the source");

        return { entry, held, source };
      }

      /**
       * Reads whether a held tab was released as setup's own release does: its page closed, its capture disposed, its monitor disposed.
       * @param index - The tab's result index.
       * @returns True when each was released.
       */
      function releasedTab(index: number): boolean {

        const result = results[index];

        return (result !== undefined) && result.page.isClosed() && result.captureSession.disposed && ((monitors[index]?.disposals ?? 0) > 0);
      }

      test("a tab held beside the stream stands past the failover walk's ceiling, its attempt never aborted", async () => {

        await holdNextSource();

        const candidate = handed[1];

        assert.ok(candidate, "precondition: the next source's attempt was handed");

        clock.advance(SETUP_CEILING_MS);
        await settleTurns();

        assert.equal(candidate.signal.aborted, false, "the walk's ceiling, disposed at the hold, aborts nothing");
      });

      test("a failover walk the source's recovery ended leaves no timer on the clock once its candidate answers", async () => {

        const gate = Promise.withResolvers<undefined>();
        const entry = await tuneStream(makeSwitchDeps([ "play", heldUntil(gate) ], racedScript()));
        const idle = clock.pending;

        await tell("onSourceStruggling");

        assert.equal(clock.pending, idle + 1, "precondition: the walk arms its ceiling");

        await tell("onSourceRecovered");
        gate.resolve(undefined);
        await settleTurns();

        assert.equal(entry.failover?.phase.kind, "idle", "precondition: the recovery ended the walk");
        assert.equal(clock.pending, idle, "and the walk its owner ended leaves no timer");
      });

      test("a candidate whose walk the source's recovery ended settles nothing though the ceiling lapses before its setup unwinds, its source left in " +
        "the order for the next struggle", async () => {

        const gate = Promise.withResolvers<undefined>();
        const entry = await tuneStream(makeSwitchDeps([ "play", heldUntil(gate) ], racedScript()));

        await tell("onSourceStruggling");

        assert.equal(entry.sourceAttempts[1]?.outcome, null, "precondition: the next source's attempt is recorded and still tuning");

        await tell("onSourceRecovered");

        assert.equal(entry.failover?.phase.kind, "idle", "precondition: the recovery ended the walk");

        clock.advance(SETUP_CEILING_MS);
        await settleTurns();

        assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [CHANNEL], "the candidate lists no row");
        assert.deepEqual(entry.failover.order.map(({ key }) => key), [ "abc-hulu", "abc-yttv" ], "and its source stays in the order, untried");
        assert.equal(getRecentFailurePhrase("abc-hulu"), null, "with no recent failure");

        gate.resolve(undefined);
        await settleTurns();

        assert.deepEqual(released, ["abc-hulu"], "and its late return is released");
      });

      test("a background tab that plays before the second replacement delivers takes the stream under the race's phrase, the replacement in flight " +
        "discarded", async (t) => {

        const warn = t.mock.method(LOG, "warn", () => undefined);
        const error = t.mock.method(LOG, "error", () => undefined);
        const candidate = Promise.withResolvers<undefined>();
        const replacementTune = Promise.withResolvers<undefined>();

        t.mock.method(LOG, "info", () => undefined);
        t.mock.method(LOG, "debug", () => undefined);

        // The replacement capture the source's second round tunes, once its tune returns.
        const replaced: { fresh: Nullable<StreamSetupResult> } = { fresh: null };

        const deps: InitializeStreamDeps = { ...makeSwitchDeps([ "play", heldUntil(candidate) ], racedScript()), tabReplacement: { clock,
          createPageWithCapture: async (): Promise<CreatePageWithCaptureResult> => {

            await replacementTune.promise;

            const options = handed[0];

            assert.ok(options, "precondition: the source's setup was handed its options");
            const fresh = makePlayedSetupResult(options, { clock }).result;

            replaced.fresh = fresh;

            return { captureSession: fresh.captureSession, context: fresh.page, directTune: false, manifestInterception: null, page: fresh.page };
          }, unregisterManagedPage: (): void => undefined } };
        const entry = await tuneStream(deps);
        const [source] = monitors;

        assert.ok(source, "precondition: the source's monitor is the race's");

        await tell("onSourceStruggling");

        assert.equal(handed[1]?.sourceKey, "abc-hulu", "the struggling source starts the next source's tune");
        assert.equal(entry.failover?.phase.kind, "tuning", "holding no ending");

        // The source's second replacement round starts its tune.
        const factory = handed[0]?.onTabReplacementFactory;

        assert.ok(factory, "precondition: the source's attempt builds its replacement handler");

        const replacing = factory(entry.id, entry.streamIdStr, makeProfile())();

        await settleTurns();
        candidate.resolve(undefined);
        await settleTurns();

        assert.equal(entry.page, results[1]?.page, "the background tab takes the stream");
        assert.equal(source.disposals, 1, "the source's monitor is disposed at the switch");
        assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, RACE_PHRASE ]], "under the race's phrase");
        assert.deepEqual(linesOf(error, OWNER_LINE), [], "with no owner's line");
        assert.deepEqual(entry.sourceAttempts.map(({ key, outcome }) => ({ key, outcome })), [
          { key: CHANNEL, outcome: { kind: "failedMidStream", phrase: RACE_PHRASE } }, { key: "abc-hulu", outcome: { kind: "played" } } ],
        "the record settles the source as failed mid-stream and the background tab as played");
        assert.equal(getRecentFailurePhrase(CHANNEL), RACE_PHRASE, "the source is tried last for a while");

        replacementTune.resolve(undefined);

        assert.equal(await replacing, null, "the replacement's tune returning after the switch is discarded");
        assert.ok(replaced.fresh?.captureSession.disposed && replaced.fresh.page.isClosed(), "its fresh capture disposed and its page closed");
        assert.equal(entry.page, results[1]?.page, "and the stream stays on the background tab");
      });

      test("a second replacement that delivers first holds the background tab beside the stream, which closes with no row listing it once the window " +
        "holds", async (t) => {

        const warn = t.mock.method(LOG, "warn", () => undefined);
        const { entry, held, source } = await holdNextSource();

        assert.equal(entry.page, results[0]?.page, "the stream stays on its source");
        assert.equal(source.stalls.length, 1, "whose monitor arms its hold for the held tab");
        assert.equal(held.disposals, 0, "and the held tab's monitor runs beside it");
        assert.deepEqual(projectSourceAttempts(entry.sourceAttempts).map(({ label }) => label), [SOURCE_LABEL], "the held tab lists no row");

        await tell("onSourceRecovered");

        assert.equal(entry.failover?.phase.kind, "idle", "the held window releases the background tab");
        assert.ok(releasedTab(1), "closing its page and disposing its capture and monitor");
        assert.equal(source.holdsDisposed, 1, "and disarming the hold");
        assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [CHANNEL], "its record dropped");
        assert.deepEqual(entry.failover.order.map(({ key }) => key), [ "abc-hulu", "abc-yttv" ], "and its source left untried");
        assert.equal(getRecentFailurePhrase("abc-hulu"), null, "with no recent failure");
        assert.equal(entry.page, results[0]?.page, "the stream playing on its source");
        assert.deepEqual(linesOf(warn, SWITCH_LINE), [], "with no switch");
      });

      test("a second replacement that delivers first and then fails at an ending moves the stream to the held tab at that ending, tuning nothing more", async (t) => {

        const warn = t.mock.method(LOG, "warn", () => undefined);
        const { entry, source } = await holdNextSource();

        await giveUp("tabStayedStuck");

        assert.equal(entry.page, results[1]?.page, "the stream moves to the held tab");
        assert.equal(handed.length, 2, "with no tune of its own");
        assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, "stayed stuck through its tab replacements" ]],
          "under the ending's phrase");
        assert.ok(source.holdsDisposed >= 1, "the hold disarmed");
        assert.equal(entry.failover?.phase.kind, "idle", "and the failover idle");
      });

      test("a second replacement that delivers first and then freezes moves the stream to the held tab at the freeze under the race's phrase, giving " +
        "nothing up", async (t) => {

        const warn = t.mock.method(LOG, "warn", () => undefined);
        const error = t.mock.method(LOG, "error", () => undefined);
        const { entry, source } = await holdNextSource();

        source.stalls[0]?.();
        await settleTurns();

        assert.equal(entry.page, results[1]?.page, "the hold's freeze moves the stream to the held tab");
        assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, RACE_PHRASE ]], "under the race's phrase");
        assert.equal(error.mock.calls.length, 0, "with no error line");
        assert.equal(source.disposals, 1, "the source's monitor disposed");
        assert.equal(entry.sourceAttempts[0]?.outcome?.kind, "failedMidStream", "and its source settled as failed mid-stream");
      });

      test("a source capturing a static page switches to the background tab at once, whatever its window reads", async (t) => {

        const warn = t.mock.method(LOG, "warn", () => undefined);
        const entry = await tuneStream(makeSwitchDeps([], racedScript({ staticSource: true })));
        const [source] = monitors;

        assert.ok(source, "precondition: the source's monitor is the race's");
        assert.equal(entry.failover?.playing.staticCapture, true, "precondition: the source captures a static page");
        source.open = true;

        await tell("onSourceStruggling");

        assert.equal(entry.page, results[1]?.page, "the stream moves to the background tab");
        assert.equal(source.stalls.length, 0, "holding nothing beside the source");
        assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, RACE_PHRASE ]], "under the race's phrase");
      });

      test("a held tab whose capture ended by the source's ending is released, counting nothing against its source, and the walk resumes at the next " +
        "candidate under that ending", async (t) => {

        const warn = t.mock.method(LOG, "warn", () => undefined);
        const { entry } = await holdNextSource();

        results[1]?.captureSession.fault(new Error("The recording ended."));
        await settleTurns();
        await giveUp("breakerTripped");

        const outcome = entry.sourceAttempts[1]?.outcome;

        assert.ok(released.includes("abc-hulu"), "the held tab is released");
        assert.ok((outcome?.kind === "next") && (outcome.phrase === "did not start playing"), "and settles as a tune that did not start playing");
        assert.deepEqual([ getHealthSnapshot().sources["abc-hulu"], getRecentFailurePhrase("abc-hulu") ], [ undefined, null ],
          "its source holding no result and no recent failure, the failure being the capture's ending");
        assert.equal(handed[2]?.sourceKey, "abc-yttv", "the walk resumes at the next candidate");
        assert.equal(entry.page, results[2]?.page, "which takes the stream");
        assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "YouTube TV", "ABC", SOURCE_LABEL, "kept failing its recovery" ]],
          "under the ending's phrase");
      });

      test("a source whose window holds while the walk still tunes aborts the walk, the outrun candidate settling nothing", async (t) => {

        const warn = t.mock.method(LOG, "warn", () => undefined);
        const entry = await tuneStream(makeSwitchDeps([ "play", { answer: "play", during: async (options): Promise<void> => {

          await new Promise<never>((_resolve, reject) => {

            options.signal.addEventListener("abort", () => { reject(unplayed()); }, { once: true });
          });
        } } ], racedScript()));

        await tell("onSourceStruggling");

        assert.equal(entry.failover?.phase.kind, "tuning", "precondition: the next source tunes");

        await tell("onSourceRecovered");

        assert.equal(handed[1]?.signal.aborted, true, "the source's recovery aborts the background tune");
        assert.equal(entry.failover.phase.kind, "idle", "and returns the failover to idle");
        assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [CHANNEL], "the outrun candidate lists no record");
        assert.equal(getRecentFailurePhrase("abc-hulu"), null, "records no recent failure");
        assert.deepEqual(entry.failover.order.map(({ key }) => key), [ "abc-hulu", "abc-yttv" ], "and stays untried");
        assert.deepEqual(fallbackLines(warn), [], "with no fallback line");
        assert.ok(getStream(entry.id), "the stream playing on");
      });

      test("a source that recovers and later struggles again has its candidate tried again with no row listing the first try, a second hold arming " +
        "afresh", async (t) => {

        t.mock.method(LOG, "warn", () => undefined);

        const { entry, source } = await holdNextSource();

        await tell("onSourceRecovered");

        assert.ok(releasedTab(1), "precondition: the first hold released its tab");

        await tell("onSourceStruggling");

        assert.equal(handed[2]?.sourceKey, "abc-hulu", "the second struggle tries the candidate again");
        assert.equal(entry.failover?.phase.kind, "holding", "and holds its tab");
        assert.equal(source.stalls.length, 2, "a second hold armed");
        assert.equal(source.holdsDisposed, 1, "the first disarmed");
        assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [ CHANNEL, "abc-hulu" ], "one record for the candidate");

        source.stalls[1]?.();
        await settleTurns();

        assert.deepEqual(projectSourceAttempts(entry.sourceAttempts).map(({ label, phrase }) => ({ label, phrase })), [ { label: SOURCE_LABEL, phrase: RACE_PHRASE },
          { label: "Hulu", phrase: null } ], "and the rows list the switch alone");
      });

      test("an ending while the walk tunes holds the stream for the walk, which then switches under that ending", async (t) => {

        const warn = t.mock.method(LOG, "warn", () => undefined);
        const error = t.mock.method(LOG, "error", () => undefined);
        const candidate = Promise.withResolvers<undefined>();
        const entry = await tuneStream(makeSwitchDeps([ "play", heldUntil(candidate) ], racedScript()));
        const [source] = monitors;

        assert.ok(source, "precondition: the source's monitor is the race's");
        source.open = true;

        await tell("onSourceStruggling");
        await giveUp("tabStayedStuck");

        assert.ok(getStream(entry.id), "the stream waits on the walk");
        assert.equal(handed.length, 2, "tuning nothing more");
        assert.deepEqual(linesOf(error, OWNER_LINE), [], "and ending nothing");

        candidate.resolve(undefined);
        await settleTurns();

        assert.equal(entry.page, results[1]?.page, "the walk's candidate takes the stream");
        assert.equal(source.stalls.length, 0, "beside a source given up, holding nothing");
        assert.deepEqual(linesOf(warn, SWITCH_LINE), [[ SWITCH_LINE, "Hulu", "ABC", SOURCE_LABEL, "stayed stuck through its tab replacements" ]],
          "under the ending's phrase");
      });

      test("a termination, the idle sweep and a fallback-off takeover's termination while a tab is held each release the held tab", async (t) => {

        t.mock.method(LOG, "warn", () => undefined);
        t.mock.method(LOG, "error", () => undefined);

        const terminated = await holdNextSource();

        terminateStream(terminated.entry.id, CHANNEL, "test ending");
        await settleTurns();

        assert.ok(releasedTab(1), "a termination releases the held tab");

        handed = [];
        monitors = [];
        results = [];

        const swept = await holdNextSource();

        swept.entry.info.lastPlaylistRequest = 0;
        cleanupIdleStreams();
        await settleTurns();

        assert.equal(getStream(swept.entry.id), undefined, "precondition: the idle sweep ended the stream");
        assert.ok(releasedTab(1), "and the sweep releases the held tab");

        handed = [];
        monitors = [];
        results = [];

        const taken = await holdNextSource({ preTuned: true });
        const { res } = makeReqRes();

        setChannelSources({ [CHANNEL]: { first: ["abc-hulu"] } });

        assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, res), undefined, "precondition: the request ends the pretune to start its own tune");
        await settleTurns();

        assert.equal(getStream(taken.entry.id), undefined, "the pretune ends");
        assert.ok(releasedTab(1), "and its termination releases the held tab");
      });

      test("a fallback-off takeover of a pretune ends a walk holding no ending and takes the stream, and releases a held tab", async () => {

        const candidate = Promise.withResolvers<undefined>();
        const tuning = await tuneStream(makeSwitchDeps([ "play", heldUntil(candidate) ], racedScript()), { preTuned: true });

        await tell("onSourceStruggling");

        assert.equal(tuning.failover?.phase.kind, "tuning", "precondition: the walk tunes with no ending held");
        assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, makeReqRes().res), tuning.id, "the request takes the stream");
        assert.equal(tuning.fallbackOff, true, "turning its fallback off");
        assert.equal(handed[1]?.signal.aborted, true, "and ending the walk");
        assert.equal(tuning.failover.phase.kind, "idle", "its failover idle");

        candidate.resolve(undefined);
        await settleTurns();

        assert.deepEqual(released, ["abc-hulu"], "the walk's late return released");
        assert.equal(tuning.page, results[0]?.page, "the stream playing on its source");

        terminateStream(tuning.id, CHANNEL, "test ending");
        handed = [];
        monitors = [];
        results = [];

        const holding = await holdNextSource({ preTuned: true });

        assert.equal(joinChannelStream(CHANNEL, { fallbackOff: true }, makeReqRes().res), holding.entry.id, "a request takes a stream holding a tab");
        assert.ok(releasedTab(1), "releasing the held tab");
        assert.equal(holding.entry.failover?.phase.kind, "idle", "its failover idle");
        assert.equal(holding.entry.page, results[0]?.page, "the stream playing on its source");
      });

      test("a walk whose candidates each fail with no ending held leaves the stream playing, each candidate's row marked as a failover's", async (t) => {

        t.mock.method(LOG, "warn", () => undefined);

        const error = t.mock.method(LOG, "error", () => undefined);
        const entry = await tuneStream(makeSwitchDeps([ "play", unplayed(), unplayed() ], racedScript()));

        await tell("onSourceStruggling");

        assert.ok(getStream(entry.id), "the stream plays on");
        assert.equal(entry.failover?.phase.kind, "idle", "its failover idle");
        assert.deepEqual(entry.failover.order, [], "with no candidate left untried");
        assert.deepEqual(linesOf(error, OWNER_LINE), [], "and no owner's line");
        assert.deepEqual(projectSourceAttempts(entry.sourceAttempts).map(({ failover, label, phrase }) => ({ failover, label, played: phrase === null })), [
          { failover: undefined, label: SOURCE_LABEL, played: true }, { failover: true, label: "Hulu", played: false },
          { failover: true, label: "YouTube TV", played: false } ], "each candidate's row is marked as a failover's");
      });

      /**
       * Advances the row's clock tick by tick, a client polling the stream throughout, and lets each tick's work settle before the next.
       * @param totalMs - How much time to advance.
       */
      async function advanceTicks(totalMs: number): Promise<void> {

        for(let remaining = totalMs; remaining > 0; remaining -= TICK_MS) {

          clock.advance(Math.min(TICK_MS, remaining));

          if(polled) {

            polled.info.lastPlaylistRequest = clock.monotonic();
          }

          // Sequential by definition: each step must let the work it caused settle before the next step fires.
          // eslint-disable-next-line no-await-in-loop
          await settleTurns();
        }
      }

      test("a source's own capture that resumes after a failed stuck round holds the background tab beside it, released once its window holds", async (t) => {

        t.mock.method(LOG, "info", () => undefined);
        t.mock.method(LOG, "warn", () => undefined);
        t.mock.method(LOG, "error", () => undefined);
        t.mock.method(LOG, "debug", () => undefined);

        const candidate = Promise.withResolvers<undefined>();

        let index = 1;
        let playhead = 0;

        const segmenter = { getContinuitySnapshot: (): SegmenterContinuity => ({ startingSegmentIndex: index }), getSegmentIndex: (): number => index,
          stop: (): void => undefined } as unknown as FMP4SegmenterResult;

        // The source's attempt carries a real monitor on a page whose video plays on every read, handed the owner's hand-offs, whose replacements each fail.
        const deps = makeSwitchDeps([ "play", heldUntil(candidate) ], { result: (options, played, onSourceFailed): StreamSetupResult => {

          if(options.sourceKey !== CHANNEL) {

            return withRelease(played);
          }

          const fake = makeFakePage({ clock, onEvaluate: (call): void => {

            call.resolve({ currentTime: ++playhead, ended: false, error: false, muted: false, networkState: 1, paused: false, readyState: 2, videoHeight: 0,
              videoWidth: 0, volume: 1 });
          } });
          const page = Object.assign(fake.page, { close: async (): Promise<void> => { fake.setClosed(true); } });
          const monitor = monitorPlaybackHealth(page, page, makeProfile(), options.url, options.streamId, { channelName: "ABC", metrics: options.metrics,
            numericStreamId: options.numericStreamId, serviceName: "Stub", settings: options.settings, startMonotonic: options.startMonotonic,
            startTime: options.startTime }, { onSourceFailed, onSourceRecovered: options.onSourceRecovered, onSourceStruggling: options.onSourceStruggling,
            onTabReplacement: async (): Promise<null> => null }, makeMonitorDeps());

          t.after(() => { monitor.dispose(); });

          return { ...played, monitor, page };
        } });
        const entry = await tuneStream(deps);
        const session = isCaptureIdentity(entry) ? entry.identity.captureSession : null;

        assert.ok(session, "precondition: the stream holds a capture");
        Object.defineProperty(session, "segmenter", { get: (): FMP4SegmenterResult => segmenter });
        polled = entry;

        // The frozen index's staleness round fails on the page still open, a stuck round short of the end.
        await advanceTicks(STALENESS_MS + (TICK_MS * 2));

        assert.equal(handed[1]?.sourceKey, "abc-hulu", "the struggling source starts the next source's tune");

        index++;
        await advanceTicks(TICK_MS);

        assert.equal(entry.monitor?.deliveryWindowOpen(), true, "precondition: the source's own resumed capture opened its window");

        candidate.resolve(undefined);
        await settleTurns();

        assert.equal(entry.failover?.phase.kind, "holding", "the background tab ready inside that window is held");
        assert.equal(entry.page, results[0]?.page, "beside the source the stream still plays");

        // The phase as each tick leaves it, read through a call, since the ticks move it.
        const phase = (): string | undefined => entry.failover?.phase.kind;

        for(let tick = 0; (tick < ((STALENESS_MS / TICK_MS) + 4)) && (phase() === "holding"); tick++) {

          index++;

          // Sequential by definition: each segment is read on its own tick.
          // eslint-disable-next-line no-await-in-loop
          await advanceTicks(TICK_MS);
        }

        assert.equal(entry.failover.phase.kind, "idle", "the resumed capture's held window releases the background tab");
        assert.ok(results[1]?.page.isClosed() && results[1].captureSession.disposed, "closing its page and disposing its capture");
        assert.deepEqual(entry.sourceAttempts.map(({ key }) => key), [CHANNEL], "its record dropped");
        assert.equal(entry.page, results[0]?.page, "and the stream plays on its source");
      });
    });
  });

  describe("a head start beside a slow tune", () => {

    // How long an attempt may show no video past its capture's acquisition before the walk tunes a head start beside it, a copy of the walk's delay.
    const HEAD_START_MS = 17000;

    /**
     * An attempt the row settles by hand. It tells its capture's acquisition when the row says, and it rejects with the stream's stop once its signal aborts, as
     * a real setup does, unless the row's double ignores its signal, as a step that takes no signal does.
     */
    interface HeldTune {

      // Tells the walk the attempt's capture was acquired, as its establishment does once the capture lock resolves.
      readonly acquire: () => void;

      // Settles the attempt with a failure.
      readonly fail: (error: Error) => void;

      // What the attempt's setup was handed.
      readonly options: StreamSetupOptions;

      // Settles the attempt as played.
      readonly play: () => void;
    }

    // Each attempt as its setup began, the capture starts the double reports waiting for the lock, the source of each result a walk released, and the owner's
    // hand-off the walk handed its setups.
    let tunes: HeldTune[];
    let waiters: number;
    let released: (string | undefined)[];
    let handoff: Nullable<MonitorCallbacks["onSourceFailed"]>;

    beforeEach(() => {

      tunes = [];
      waiters = 0;
      released = [];
      handoff = null;
    });

    /**
     * Builds the collaborators a head-start row's tune reaches: a setup whose every attempt the row settles by hand, each result recording its release, the waiter
     * count the row sets, and the collaborators after setup.
     * @param ignoresSignal - Whether an attempt ignores its signal, so an attempt the walk lets go can still return late.
     * @returns The substituted collaborators.
     */
    function makeHeadStartDeps(ignoresSignal = false): InitializeStreamDeps {

      return {

        ...makeAfterSetupDeps(clock),
        clock,
        countCaptureWaiters: (): number => waiters,
        setupStream: async (options: StreamSetupOptions, onSourceFailed: MonitorCallbacks["onSourceFailed"]): Promise<StreamSetupResult> => {

          handed.push(options);
          handoff = onSourceFailed;

          const settled = Promise.withResolvers<StreamSetupResult>();

          tunes.push({ acquire: (): void => { options.onCaptureAcquired?.(); }, fail: settled.reject, options, play: (): void => {

            const result = playedResult(options, clock);

            settled.resolve({ ...result, cleanup: async (): Promise<void> => {

              released.push(options.sourceKey);
              await result.cleanup();
            } });
          } });

          if(!ignoresSignal) {

            options.signal.addEventListener("abort", () => { settled.reject(failedWith(new DOMException("This operation was aborted", "AbortError"))); },
              { once: true });
          }

          return settled.promise;
        }
      };
    }

    /**
     * Validates the channel and starts its tune through the blocking path, its starter waiting throughout, as the time limit's rows start theirs.
     * @param deps - The collaborators.
     * @returns The tune's stream id, or the failure it threw.
     */
    async function startTune(deps: InitializeStreamDeps): Promise<{ error?: unknown; streamId?: Nullable<number> }> {

      const validation = validateChannel(CHANNEL);

      assert.ok(validation.valid, "precondition: the channel validates");

      try {

        return { streamId: await initializeStream({ channelName: CHANNEL, clientAddress: null, clientWaiting: (): boolean => true,
          sources: validation.sources }, deps) };
      } catch(error) {

        return { error };
      }
    }

    /**
     * Tells the walk's first attempt's acquisition and lets the delay run out, the attempt still unsettled, so its head start falls due.
     */
    async function lapseHeadStart(): Promise<void> {

      await flushMicrotasks();
      tunes[0]?.acquire();
      clock.advance(HEAD_START_MS);
      await flushMicrotasks();
    }

    /**
     * Reads a stream's record of its attempts, each by its source and how it settled.
     * @param entry - The stream's entry.
     * @returns Each record's key and outcome kind, in order.
     */
    function records(entry: StreamRegistryEntry): { key: string; kind: string | undefined }[] {

      return entry.sourceAttempts.map(({ key, outcome }) => ({ key, kind: outcome?.kind }));
    }

    test("a head start comes due its delay past the attempt's capture acquisition and not before, so a late acquisition takes it that much later", async () => {

      const outcome = startTune(makeHeadStartDeps());

      await flushMicrotasks();

      // The attempt waits on the capture lock before it acquires, so the delay from its start runs out before the delay from its acquisition does.
      clock.advance(5000);
      tunes[0]?.acquire();
      clock.advance(HEAD_START_MS - 1);
      await flushMicrotasks();

      assert.equal(tunes.length, 1, "no head start opens short of the delay from the acquisition, though the delay from the attempt's start has passed");

      clock.advance(1);
      await flushMicrotasks();

      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ CHANNEL, "abc-hulu" ], "the head start tunes the next source the delay past the acquisition");

      tunes[1]?.play();

      const { streamId } = await outcome;

      assert.ok(getStream(streamId ?? 0), "and the stream plays");
    });

    test("a head start due while another capture waits for the lock opens none, the lapse read once", async () => {

      const outcome = startTune(makeHeadStartDeps());

      waiters = 1;
      await lapseHeadStart();

      assert.equal(tunes.length, 1, "no head start opens while another capture waits for the lock");

      waiters = 0;
      clock.advance(HEAD_START_MS);
      await flushMicrotasks();

      assert.equal(tunes.length, 1, "and the attempt takes none once the queue drains");

      tunes[0]?.play();

      const { streamId } = await outcome;

      assert.ok(getStream(streamId ?? 0), "the slow attempt plays alone");
    });

    test("a slow attempt that plays first wins, and the head start it outran is let go alone, its record dropped and its late return released", async () => {

      const outcome = startTune(makeHeadStartDeps(true));

      await lapseHeadStart();

      assert.equal(tunes[1]?.options.sourceKey, "abc-hulu", "precondition: the head start tunes Hulu beside the slow attempt");

      tunes[0]?.play();

      const { streamId } = await outcome;
      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the slow attempt plays");
      assert.equal(entry.url, tunes[0]?.options.url, "on its own URL");
      assert.ok(tunes[1].options.signal.aborted, "the head start's tune is aborted through its own controller");
      assert.equal(tunes[0]?.options.signal.aborted, false, "and the winner's signal stands");
      assert.deepEqual(records(entry), [{ key: CHANNEL, kind: "played" }], "the head start's record is dropped, so it lists no row");
      assert.deepEqual(entry.failover?.order.map(({ key }) => key), [ "abc-hulu", "abc-yttv" ], "and its source stays untried, in the stream's failover order");

      tunes[1].play();
      await flushMicrotasks();

      assert.deepEqual(released, ["abc-hulu"], "the head start's late return is released");
      assert.equal(getHealthSnapshot().sources["abc-hulu"], undefined, "and the attempt let go wrote no result");
      assert.ok(getStream(entry.id), "with the stream still playing");
    });

    test("a head start the walk let go of that fails later has its late failure noted at debug", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => undefined);
      const outcome = startTune(makeHeadStartDeps(true));

      await lapseHeadStart();

      assert.equal(tunes[1]?.options.sourceKey, "abc-hulu", "precondition: the head start tunes Hulu beside the slow attempt");

      tunes[0]?.play();
      await outcome;

      tunes[1].fail(unplayed());
      await flushMicrotasks();

      assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === "The tune the walk let go of for %s failed later: %s.").length, 1,
        "the late failure of the head start the slow attempt outran is noted once, at debug");
    });

    test("a head start that plays first wins, the slow attempt aborted with no recent failure, and only the winner's URL reaches the entry", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const outcome = startTune(makeHeadStartDeps());

      await lapseHeadStart();

      const pending = getStream(tunes[0]?.options.numericStreamId ?? 0);

      assert.ok(pending && (tunes.length === 2), "precondition: the head start tunes while the stream sets up");
      assert.equal(pending.url, tunes[0]?.options.url, "the head start writes no URL to the entry, which holds the slow attempt's");
      assert.deepEqual(listStreamPages(pending), [ { tuning: true, url: tunes[0]?.options.url }, { tuning: true, url: tunes[1]?.options.url } ],
        "and the page reader names the head start's page beside the slow attempt's, each tuning");

      tunes[1]?.play();

      const { streamId } = await outcome;

      await flushMicrotasks();

      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the head start's source plays");
      assert.equal(entry.url, tunes[1]?.options.url, "and its URL reaches the entry as its setup fills it");
      assert.ok(tunes[0]?.options.signal.aborted, "the slow attempt is aborted");
      assert.deepEqual(records(entry), [{ key: "abc-hulu", kind: "played" }], "its record dropped, so it lists no row");
      assert.equal(getRecentFailurePhrase(CHANNEL), null, "and its aborted tune's rejection records no recent failure");
      assert.deepEqual(fallbackLines(warn), [], "with no fallback line");
      assert.equal(readChannelRecord(CHANNEL)?.source, "abc-hulu", "the channel's record names the source that played");
    });

    test("a head start never tunes a one-stream service, passing it for the next source on a service that declares more", async () => {

      setServiceOrder([ "directv", "hulu" ]);

      assert.deepEqual(nextWalk(), [ CHANNEL, "abc-directv", "abc-hulu" ], "precondition: DirecTV follows the website");

      const outcome = startTune(makeHeadStartDeps());

      await lapseHeadStart();

      assert.equal(tunes[1]?.options.sourceKey, "abc-hulu", "the head start passes DirecTV, whose service holds one stream, for Hulu");

      tunes[1].play();
      await outcome;
    });

    test("a head start never tunes the slow attempt's own service, passing its later source there for the next service's", async () => {

      await mutateChannels((data) => {

        data.channels["abc-mine"] = { canonicalKey: CHANNEL, url: "https://www.hulu.com/live/abc" };
      });
      setChannelSources({ [CHANNEL]: { first: [ "abc-hulu", "abc-mine" ] } });

      assert.deepEqual(nextWalk().slice(0, 3), [ "abc-hulu", "abc-mine", CHANNEL ], "precondition: a second Hulu source follows the first");

      const outcome = startTune(makeHeadStartDeps());

      await lapseHeadStart();

      assert.equal(tunes[1]?.options.sourceKey, CHANNEL, "the head start passes the second Hulu source for the website");

      tunes[1].play();
      await outcome;
    });

    test("a single source takes no head start", async () => {

      setServiceOrder([]);

      const outcome = startTune(makeHeadStartDeps());

      await lapseHeadStart();

      assert.equal(tunes.length, 1, "no other source tunes beside the channel's one");

      tunes[0]?.play();
      await outcome;
    });

    test("a head start due once PrismCast begins shutting down opens none, the walk's boundaries read as it falls due", async () => {

      const outcome = startTune(makeHeadStartDeps());

      await flushMicrotasks();
      tunes[0]?.acquire();
      setGracefulShutdown(true);
      clock.advance(HEAD_START_MS);
      await flushMicrotasks();

      assert.equal(tunes.length, 1, "no head start opens past a boundary the walk stops at");

      setGracefulShutdown(false);
      tunes[0]?.play();
      await outcome;
    });

    test("a head start passes a source the walk already tried for the next one it has not", async (t) => {

      t.mock.method(LOG, "warn", () => undefined);

      const outcome = startTune(makeHeadStartDeps());

      await flushMicrotasks();
      tunes[0]?.fail(unplayed());
      await flushMicrotasks();

      assert.equal(tunes[1]?.options.sourceKey, "abc-hulu", "precondition: the walk fell back to Hulu");

      tunes[1].acquire();
      clock.advance(HEAD_START_MS);
      await flushMicrotasks();

      assert.equal(tunes[2]?.options.sourceKey, "abc-yttv", "the head start passes the website the walk already tried for YouTube TV");

      tunes[2].play();
      await outcome;
    });

    test("a slow attempt that fails while its head start tunes settles as the walk settles a failure, the head start taking none of its own", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const outcome = startTune(makeHeadStartDeps());

      await lapseHeadStart();
      tunes[0]?.fail(unplayed());
      await flushMicrotasks();

      assert.deepEqual(fallbackLines(warn), [[ "Falling back to %s for %s: %s %s.", "Hulu", "ABC", "ABC.com", "did not start playing" ]],
        "the fallback line names the head start, which the walk goes on with");
      assert.equal(getRecentFailurePhrase(CHANNEL), "did not start playing", "and the failure is remembered as the source's own");

      tunes[1]?.acquire();
      clock.advance(HEAD_START_MS);
      await flushMicrotasks();

      assert.equal(tunes.length, 2, "the head start left running takes no head start of its own");

      tunes[1]?.play();

      const { streamId } = await outcome;
      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the head start plays");
      assert.deepEqual(records(entry), [ { key: CHANNEL, kind: "next" }, { key: "abc-hulu", kind: "played" } ], "the stream records the failure and the play");
    });

    test("a head start that fails while the slow attempt tunes settles as the walk settles a failure, the slow attempt taking no second one", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const outcome = startTune(makeHeadStartDeps());

      await lapseHeadStart();
      tunes[1]?.fail(unplayed());
      await flushMicrotasks();

      assert.deepEqual(fallbackLines(warn), [[ "Falling back to %s for %s: %s %s.", "ABC.com", "ABC", "Hulu", "did not start playing" ]],
        "the fallback line names the slow attempt, which the walk goes on with");
      assert.equal(getRecentFailurePhrase("abc-hulu"), "did not start playing", "and the head start's failure is remembered as its source's own");

      clock.advance(HEAD_START_MS);
      await flushMicrotasks();

      assert.equal(tunes.length, 2, "the slow attempt left running takes no second head start");

      tunes[0]?.play();

      const { streamId } = await outcome;
      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the slow attempt plays");
      assert.deepEqual(records(entry), [ { key: CHANNEL, kind: "played" }, { key: "abc-hulu", kind: "next" } ], "the stream records the play and the failure");
    });

    test("a head start the browser refuses leaves the slow attempt tuning, the walk going on with it rather than ending at the refusal", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const outcome = startTune(makeHeadStartDeps());

      await lapseHeadStart();
      tunes[1]?.fail(failedWith(new BrowserUnavailableError(5), 503));
      await flushMicrotasks();

      assert.equal(tunes[0]?.options.signal.aborted, false, "the refusal, which would end a walk before its next attempt, leaves the attempt already tuning");
      assert.equal(fallbackLines(warn)[0]?.[1], "ABC.com", "and the fallback line names it");

      tunes[0].play();

      const { streamId } = await outcome;

      assert.ok(getStream(streamId ?? 0), "the slow attempt plays");
    });

    test("once neither attempt runs the walk resumes at the source the head start passed over, ahead of the later sources", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => undefined);

      await addSecondDirecTV([ "abc-directv", "abc-mine", "abc-hulu" ]);

      assert.deepEqual(nextWalk(), [ "abc-directv", "abc-mine", "abc-hulu", CHANNEL ], "precondition: the second DirecTV source follows the first");

      const outcome = startTune(makeHeadStartDeps());

      await lapseHeadStart();

      assert.equal(tunes[1]?.options.sourceKey, "abc-hulu", "precondition: the head start passes the second DirecTV source for Hulu");

      tunes[0]?.fail(unplayed());
      await flushMicrotasks();
      tunes[1].fail(unplayed());
      await flushMicrotasks();

      assert.equal(tunes[2]?.options.sourceKey, "abc-mine", "the walk resumes at the second DirecTV source, which the head start passed over");
      assert.equal(fallbackLines(warn)[1]?.[1], labelTuneSource({ url: DIRECTV_URL }, "abc-mine"), "and its fallback line names it");

      tunes[2].play();
      await outcome;
    });

    /**
     * Starts a DirecTV-first tune whose slow attempt on DirecTV meets its limit while a head start tunes Hulu beside it. PrismCast's idle stream on DirecTV is
     * registered once the walk has begun, so the tune's validation counted none there and ranked DirecTV first.
     * @returns The tune, settling to its stream id or the failure it threw, and the idle stream.
     */
    async function limitBesideHeadStart(): Promise<{ outcome: Promise<{ error?: unknown; streamId?: Nullable<number> }>; peer: StreamRegistryEntry }> {

      rankDirecTVFirst();

      const outcome = startTune(makeHeadStartDeps());
      const peer = registerPeer(LEFT_MS);

      await lapseHeadStart();

      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu" ], "precondition: the head start tunes Hulu beside the slow attempt");

      tunes[0]?.fail(atLimit());
      await flushMicrotasks();

      return { outcome, peer };
    }

    test("a limit a slow attempt meets beside a head start ends PrismCast's idle stream there once the head start fails, and tries the source again", async (t) => {

      const info = t.mock.method(LOG, "info", () => undefined);
      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { outcome, peer } = await limitBesideHeadStart();

      assert.ok(getStream(peer.id), "the idle stream runs on while the head start tunes");
      assert.deepEqual(readDemotionKeys().domains, [], "and DirecTV's limit is not learned");

      tunes[1]?.fail(unplayed());
      await flushMicrotasks();

      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu", "abc-directv" ], "once the head start fails DirecTV is tried again");
      assert.equal(getStream(peer.id), undefined, "after the idle stream there is ended");
      assert.deepEqual(reclaimLines(info), [peer.id], "with the reclaim's one line");
      assert.deepEqual(fallbackLines(warn).map((line) => line[1]), ["Hulu"], "and the one fallback line, at the limit, naming the head start, the retry writing none");

      tunes[2]?.play();

      const { streamId } = await outcome;
      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the retried source plays");
      assert.deepEqual(records(entry), [ { key: "abc-hulu", kind: "next" }, { key: "abc-directv", kind: "played" } ], "with no failed row for its first attempt");

      terminateStream(entry.id, CHANNEL, "test stop");

      assert.deepEqual(readDemotionKeys().domains, [], "and the limit the reclaim answered recorded nothing, so with its stream ended nothing is held for DirecTV");
    });

    test("a limit a slow attempt meets beside a head start ends no stream and learns nothing when the head start plays", async (t) => {

      const info = t.mock.method(LOG, "info", () => undefined);

      t.mock.method(LOG, "warn", () => undefined);

      const { outcome, peer } = await limitBesideHeadStart();

      tunes[1]?.play();

      const { streamId } = await outcome;
      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the head start plays");
      assert.ok(getStream(peer.id), "the idle stream runs on");
      assert.deepEqual(reclaimLines(info), [], "with no reclaim line");
      assert.deepEqual(readDemotionKeys().domains, [], "DirecTV's limit is not learned");
      assert.deepEqual(records(entry), [ { key: "abc-directv", kind: "next" }, { key: "abc-hulu", kind: "played" } ], "and DirecTV's failed row is kept");
    });

    test("a limit a slow attempt meets beside a head start whose idle stream regains its client ends no stream, learning the limit as the head start fails " +
      "and resuming at the next untried source", async (t) => {

      const info = t.mock.method(LOG, "info", () => undefined);
      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { outcome, peer } = await limitBesideHeadStart();

      assert.deepEqual(readDemotionKeys().domains, [], "precondition: DirecTV's limit is not learned while the head start tunes");

      peer.info.lastPlaylistRequest = clock.monotonic();
      tunes[1]?.fail(unplayed());
      await flushMicrotasks();

      assert.ok(getStream(peer.id), "the stream with its client again runs on");
      assert.deepEqual(reclaimLines(info), [], "with no reclaim line");
      assert.equal(readStreamLimit(DIRECTV_DOMAIN), "full", "the limit is learned as the head start fails, with the one stream PrismCast holds there");
      assert.equal(tunes[2]?.options.sourceKey, CHANNEL, "and the walk resumes at its next untried source");
      assert.deepEqual(fallbackLines(warn).map((line) => line[1]), [ "Hulu", "ABC.com" ], "naming it in its fallback line");

      tunes[2].play();
      await outcome;
    });

    // The debug line a walk writes when it tries a source again once PrismCast's idle stream there has ended on its own.
    const RETRY_AFTER_END = "The tune for %s tries %s again, PrismCast's idle stream there having ended.";

    test("a limit a slow attempt meets beside a head start whose idle stream ends while the head start tunes tries the source again once the head start fails, " +
      "ending no stream and learning nothing", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => undefined);
      const info = t.mock.method(LOG, "info", () => undefined);
      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { outcome, peer } = await limitBesideHeadStart();

      // The idle sweep ends the stream the reclaim is held for, as it ends any stream whose client has left, before the head start answers.
      terminateStream(peer.id, peer.info.storeKey, "no active clients");
      tunes[1]?.fail(unplayed());
      await flushMicrotasks();

      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu", "abc-directv" ], "once the head start fails DirecTV is tried again");
      assert.deepEqual(reclaimLines(info), [], "with no stream left there to end, so no reclaim line");
      assert.equal(readStreamLimit(DIRECTV_DOMAIN), null, "and no held-none mark sends DirecTV last, the slot the limit met being the ended stream's");
      assert.deepEqual(readDemotionKeys().domains, [], "the memory learning nothing for it");
      assert.deepEqual(fallbackLines(warn).map((line) => line[1]), ["Hulu"], "the one fallback line, at the limit, naming the head start, the retry writing none");
      assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === RETRY_AFTER_END).map((call) => call.arguments.slice(2)),
        [[ "ABC", labelTuneSource({ url: DIRECTV_URL }, "abc-directv") ]], "and the retry noted once at debug, naming the stream and the source it tries again");

      tunes[2]?.play();

      const { streamId } = await outcome;
      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the retried source plays");
      assert.deepEqual(records(entry), [ { key: "abc-hulu", kind: "next" }, { key: "abc-directv", kind: "played" } ], "with no failed row for its first attempt");

      terminateStream(entry.id, CHANNEL, "test stop");

      assert.deepEqual(readDemotionKeys().domains, [], "and with its stream ended nothing is held or learned for DirecTV");
    });

    test("a limit a slow attempt meets beside a head start whose idle stream ends while the head start tunes, another idle stream registering there meanwhile, " +
      "ends that stream once the head start fails and tries the source again", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => undefined);
      const info = t.mock.method(LOG, "info", () => undefined);
      const warn = t.mock.method(LOG, "warn", () => undefined);
      const { outcome, peer } = await limitBesideHeadStart();

      // The idle sweep ends the stream the reclaim is held for, and another stream PrismCast holds on DirecTV, its viewer gone as well, registers before the head
      // start answers.
      terminateStream(peer.id, peer.info.storeKey, "no active clients");

      const other = registerPeer(LEFT_MS);

      tunes[1]?.fail(unplayed());
      await flushMicrotasks();

      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu", "abc-directv" ], "once the head start fails DirecTV is tried again");
      assert.equal(getStream(other.id), undefined, "after the other idle stream there is ended, its slot being the one the retry would meet");
      assert.deepEqual(reclaimLines(info), [other.id], "with the reclaim's one line naming it");
      assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === RETRY_AFTER_END), [], "and no line of a retry with no stream to end");
      assert.deepEqual(fallbackLines(warn).map((line) => line[1]), ["Hulu"], "the one fallback line, at the limit, naming the head start, the retry writing none");

      tunes[2]?.play();

      const { streamId } = await outcome;
      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the retried source plays");
      assert.deepEqual(records(entry), [ { key: "abc-hulu", kind: "next" }, { key: "abc-directv", kind: "played" } ], "with no failed row for its first attempt");
    });

    test("a limit a slow attempt meets beside a head start whose idle stream gains an MPEG-TS client before the head start fails learns the limit with that one " +
      "stream held, trying no source again", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => undefined);
      const info = t.mock.method(LOG, "info", () => undefined);

      t.mock.method(LOG, "warn", () => undefined);

      const { outcome, peer } = await limitBesideHeadStart();

      peer.mpegTsClientCount = 1;
      tunes[1]?.fail(unplayed());
      await flushMicrotasks();

      assert.ok(getStream(peer.id), "the stream with its client runs on");
      assert.deepEqual(reclaimLines(info), [], "with no reclaim line");
      assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === RETRY_AFTER_END), [], "and no retry");
      assert.deepEqual(handed.map(({ sourceKey }) => sourceKey), [ "abc-directv", "abc-hulu", CHANNEL ], "the walk resuming at its next untried source");
      assert.deepEqual(readDemotionKeys().domains, [DIRECTV_DOMAIN], "DirecTV's limit is learned as the head start fails");

      terminateStream(peer.id, peer.info.storeKey, "test stop");

      assert.equal(readStreamLimit(DIRECTV_DOMAIN), null, "with the one stream PrismCast held there as its count, so with that stream ended DirecTV reads below it");

      tunes[2]?.play();
      await outcome;
    });

    test("a head start that wins leaves the attempt it outran and the source it passed over to later failovers, the outrun source first", async (t) => {

      t.mock.method(LOG, "error", () => undefined);
      t.mock.method(LOG, "warn", () => undefined);

      await addSecondDirecTV([ "abc-directv", "abc-mine", "abc-hulu" ]);

      const outcome = startTune(makeHeadStartDeps());

      await lapseHeadStart();
      tunes[1]?.play();

      const { streamId } = await outcome;
      const entry = getStream(streamId ?? 0);

      assert.ok(entry && (tunes[1]?.options.sourceKey === "abc-hulu"), "precondition: the head start on Hulu won");
      assert.deepEqual(entry.failover?.order.map(({ key }) => key), [ "abc-directv", "abc-mine", CHANNEL ],
        "the stream's failover holds the outrun DirecTV source and the one the head start passed over, in order");

      assert.ok(handoff, "precondition: the walk handed its setups the owner's hand-off");
      handoff("breakerTripped");
      await flushMicrotasks();

      assert.equal(tunes[2]?.options.sourceKey, "abc-directv", "a failover from Hulu tries the outrun source first");

      tunes[2].fail(unplayed());
      await flushMicrotasks();

      assert.equal(tunes[3]?.options.sourceKey, "abc-mine", "and the source the head start passed over next");

      tunes[3].play();
      await flushMicrotasks();

      assert.equal(getStream(entry.id)?.url, tunes[3].options.url, "where the stream switches");
    });

    test("a tune that plays before the delay, and an acquisition told after its attempt settled, leave no head start's one-shot on the clock", async (t) => {

      t.mock.method(LOG, "warn", () => undefined);

      /* The one-shot, while armed, is the earliest timer on the clock, ahead of the walk's limit, so the clock's next deadline reads it. The count reads it beside
       * the timers the row arms otherwise: the limit, and the recent failure the demotion memory keeps on the walk's clock for the source that fails.
       */
      const outcome = startTune(makeHeadStartDeps());

      await flushMicrotasks();

      const limitDue = clock.nextDeadline;
      const beforeAcquired = clock.pending;

      tunes[0]?.acquire();

      assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), HEAD_START_MS, "the first acquisition arms the head start's one-shot");
      assert.equal(clock.pending, beforeAcquired + 1, "precondition: one timer beside the limit");

      tunes[0]?.acquire();

      assert.equal(clock.pending, beforeAcquired + 1, "and a second acquisition arms no other");

      tunes[0]?.fail(unplayed());
      await flushMicrotasks();

      assert.equal(clock.nextDeadline, limitDue, "the attempt's settle disposes its one-shot, the walk's limit the earliest timer again");

      tunes[0]?.acquire();

      assert.equal(clock.nextDeadline, limitDue, "and an acquisition told after the settle arms none");

      const beforeSecond = clock.pending;

      tunes[1]?.acquire();
      clock.advance(HEAD_START_MS - 1);
      tunes[1]?.play();
      await outcome;

      assert.equal(clock.pending, beforeSecond - 1, "a tune that plays before its delay disposes its one-shot with the limit, the recent failure the timer left");

      clock.advance(1);
      await flushMicrotasks();

      assert.equal(tunes.length, 2, "and no head start opens where its delay would have run out");
    });

    test("the time limit cuts a slow attempt and its head start alike, each settling as its failure and each late return released, under one line", async (t) => {

      const errors = t.mock.method(LOG, "error", () => undefined);
      const outcome = startTune(makeHeadStartDeps(true));
      const deadline = clock.now() + SETUP_CEILING_MS;

      await lapseHeadStart();

      const entry = getStream(tunes[0]?.options.numericStreamId ?? 0);

      assert.ok(entry && (tunes.length === 2), "precondition: the head start tunes beside the slow attempt");

      clock.advance(deadline - clock.now());

      const { error } = await outcome;

      assert.equal((error as StreamSetupError | undefined)?.message, "Stream setup time limit reached.", "the walk answers the limit's failure");
      assert.equal(errors.mock.calls.filter((call) => call.arguments[0] === "Stream setup time limit reached for %s (%s minutes) - terminating stream.").length, 1,
        "under the limit's one line");
      assert.deepEqual(entry.sourceAttempts.map(({ key, outcome: settled, settledAt }) => ({ key, phrase: ((settled !== null) && (settled.kind !== "played")) ?
        settled.phrase : null, settledAt })), [ { key: CHANNEL, phrase: "did not start playing", settledAt: deadline },
        { key: "abc-hulu", phrase: "did not start playing", settledAt: deadline } ], "each attempt settles as the limit's failure");

      tunes[0]?.play();
      tunes[1]?.play();
      await flushMicrotasks();

      assert.deepEqual(released, [ CHANNEL, "abc-hulu" ], "and each late return is released");
      assert.equal(clock.pending, 0, "with no timer left");
    });
  });
});

describe("completeStreamSetup - the time limit on a tune's walk", () => {

  let clock: TestClock;
  let dir: string;
  let restoreStreams: () => void;

  beforeEach(async () => {

    handed = [];
    unwinds = [];
    clock = new TestClock(Date.now());

    // Stream delivery reads the walk's clock, so a request a row sends stamps the stream on the timeline the walk's client terms read.
    restoreStreams = useStreamsOnClock(clock);
    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-walk-limit-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    await loadHealthState(null, new TestClock(1700000000000));
    setServiceOrder(LIST);
  });

  afterEach(async () => {

    restoreStreams();

    for(const unwind of unwinds) {

      unwind();
    }

    deleteChannelStreamId(CHANNEL);
    setServiceOrder([]);
    await flushHealthStateNow();
    initializeDataDir(os.tmpdir());
    await rm(dir, { force: true, recursive: true });
  });

  /**
   * An attempt the row settles by hand, which rejects with the stream's stop as a real setup does, unless the row says it ignores its signal.
   */
  interface HeldAttempt {

    // What the attempt's setup was handed.
    readonly options: StreamSetupOptions;

    // Settles the attempt with a failure.
    readonly fail: (error: Error) => void;

    // Settles the attempt as played, answering with the given result or a fresh one.
    readonly play: (result?: StreamSetupResult) => void;
  }

  /**
   * Builds collaborators whose every attempt is held for the row to settle.
   * @param held - The attempts, in order, as each begins.
   * @param ignoresSignal - Whether an attempt ignores the stream's stop signal, as a step that takes no signal does.
   * @returns The substituted collaborators.
   */
  function makeHeldDeps(held: HeldAttempt[], ignoresSignal = false): InitializeStreamDeps {

    return {

      ...makeAfterSetupDeps(clock),
      clock,
      setupStream: async (options: StreamSetupOptions): Promise<StreamSetupResult> => {

        handed.push(options);

        const settled = Promise.withResolvers<StreamSetupResult>();

        held.push({ fail: settled.reject, options, play: (result): void => { settled.resolve(result ?? playedResult(options, clock)); } });

        if(!ignoresSignal) {

          options.signal.addEventListener("abort", () => { settled.reject(failedWith(new DOMException("This operation was aborted", "AbortError"))); }, { once: true });
        }

        return settled.promise;
      }
    };
  }

  /**
   * Validates the channel and starts its tune through the blocking path, its starter waiting throughout, returning the tune's pending answer and the instant its
   * time limit falls due.
   * @param deps - The collaborators.
   * @returns The tune, settling to its stream id or the failure it threw, the wall reading the limit falls due at, which a row steps the clock to, and its length.
   */
  function startTune(deps: InitializeStreamDeps): { deadline: number; limitMs: number; outcome: Promise<{ error?: unknown; streamId?: Nullable<number> }> } {

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    const outcome = initializeStream({ channelName: CHANNEL, clientAddress: null, clientWaiting: (): boolean => true,
      sources: validation.sources }, deps).then((streamId) => ({ streamId }),
      (error: unknown) => ({ error }));
    const deadline = clock.now() + SETUP_CEILING_MS;

    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), SETUP_CEILING_MS,
      "precondition: the walk armed its limit as it began, in the registration's own frame");

    return { deadline, limitMs: SETUP_CEILING_MS, outcome };
  }

  test("an attempt still running at the limit is cut: the stream ends with the limit's 500 and one error line, its first source reading failed", async (t) => {

    const errors = t.mock.method(LOG, "error", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    // The system status reads the process's memory once per emit, at the call, so a call-through spy counts the emits a walk the limit ends makes.
    const memoryReads = t.mock.method(process, "memoryUsage");
    const events: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.channelKey + "=" + String(event.status)); });

    t.after(unsubscribe);

    const held: HeldAttempt[] = [];
    const { deadline, limitMs, outcome } = startTune(makeHeldDeps(held));

    await flushMicrotasks();

    // A playlist request arriving on the stream while its attempt runs parks on the setup, as "a playlist request arriving on a stream still setting up" does.
    const parked = makeReqRes({ ip: "192.168.1.70", params: { name: CHANNEL } });

    void handleHLSPlaylist(parked.req, parked.res);
    await flushMicrotasks();

    assert.equal(parked.send.mock.callCount(), 0, "precondition: the request parks while the attempt runs");

    clock.advance(deadline - clock.now());

    const { error } = await outcome;

    await flushMicrotasks();

    const limitLines = errors.mock.calls.filter((call) => call.arguments[0] === "Stream setup time limit reached for %s (%s minutes) - terminating stream.");

    assert.equal(memoryReads.mock.callCount(), 1, "the walk the limit ends emits one system status, at its end");
    assert.deepEqual(events, ["abc=failed"], "and one failure event, the cut attempt's excused result");
    assert.equal(getHealthSnapshot().sources[CHANNEL]?.outcome, "excused", "the cut counting against no source");
    assert.equal(getRecentFailurePhrase(CHANNEL), null, "and recording no recent failure");
    assert.equal(parked.send.mock.callCount(), 1, "the parked request is woken once");
    assert.equal(parked.status.mock.calls[0]?.arguments[0], 500, "and answered with the limit's 500");

    assert.ok(error instanceof StreamSetupError, "the walk answers its own failure");
    assert.equal(error.statusCode, 500, "a client hears what a failed tune answers");
    assert.equal(error.userMessage, "Failed to start stream.");
    assert.equal(error.message, "Stream setup time limit reached.");
    assert.deepEqual(limitLines.map((call) => call.arguments.slice(1)), [[ "ABC", Math.round(limitMs / 60000) ]], "one line names the limit in whole minutes");
    assert.deepEqual(fallbackLines(warn), [], "and no fallback line follows the attempt it cut");
    assert.equal(handed.length, 1, "no source is tried past the limit");
    assert.equal(readChannelRecord(CHANNEL)?.status, "failed", "the walk's first source reads Last tune failed");
    assert.equal(getChannelStreamId(CHANNEL), undefined, "and the stream is gone");
    assert.equal(clock.pending, 0, "with no timer left");
  });

  test("an attempt begun at the fourth minute is cut at the fifth, the limit running from the stream's start", async () => {

    const held: HeldAttempt[] = [];
    const { deadline, outcome } = startTune(makeHeldDeps(held));
    const start = clock.now();

    await flushMicrotasks();
    clock.advance(Math.round((deadline - start) * 4 / 5));
    held[0]?.fail(unplayed());
    await flushMicrotasks();

    assert.equal(handed.length, 2, "precondition: the second source began at the fourth minute");

    clock.advance(deadline - clock.now());

    const { error } = await outcome;

    assert.ok(error instanceof StreamSetupError, "the second attempt is cut at the limit the stream's start set");
    assert.equal(error.message, "Stream setup time limit reached.");
  });

  test("a walk whose first attempt meets a stream limit and whose second is cut writes an excused result for each, its record naming the attempt cut", async (t) => {

    t.mock.method(LOG, "error", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const events: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.channelKey + "=" + String(event.status)); });

    t.after(unsubscribe);

    const held: HeldAttempt[] = [];
    const { deadline, outcome } = startTune(makeHeldDeps(held));

    await flushMicrotasks();
    held[0]?.fail(failedWith(new StreamLimitError("Stub TV"), 503));
    await flushMicrotasks();

    assert.equal(handed.length, 2, "precondition: the limit moved the walk to its second source");

    clock.advance(deadline - clock.now());

    const { error } = await outcome;

    assert.equal((error as StreamSetupError | undefined)?.message, "Stream setup time limit reached.", "precondition: the limit cut the second attempt");
    assert.deepEqual(events, [ "abc=failed", "abc=failed" ], "the limit and the cut each write one event as they settle");
    assert.deepEqual(handed.map(({ sourceKey }) => getHealthSnapshot().sources[sourceKey ?? ""]?.outcome), [ "excused", "excused" ], "neither counting");
    assert.equal(readChannelRecord(CHANNEL)?.source, handed[1]?.sourceKey, "and the record names the attempt cut, the source last tuned");
  });

  test("an attempt that ignores its signal is answered at the limit, its late failure noted at debug", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);

    t.mock.method(LOG, "error", () => undefined);

    const held: HeldAttempt[] = [];
    const { deadline, outcome } = startTune(makeHeldDeps(held, true));

    await flushMicrotasks();
    clock.advance(deadline - clock.now());

    const { error } = await outcome;

    assert.ok(error instanceof StreamSetupError, "the client is answered while the attempt still runs");

    held[0]?.fail(unplayed());
    await flushMicrotasks();

    assert.equal(debug.mock.calls.filter((call) => String(call.arguments[1]).startsWith("The tune the time limit cut for %s failed after the limit")).length, 1,
      "the late failure is noted once, at debug");
  });

  test("an attempt that ignores its signal and returns after the limit has its setup released", async (t) => {

    t.mock.method(LOG, "error", () => undefined);

    const held: HeldAttempt[] = [];
    const cleanups = { count: 0 };
    const { deadline, outcome } = startTune(makeHeldDeps(held, true));

    await flushMicrotasks();
    clock.advance(deadline - clock.now());
    await outcome;

    const attempt = held[0];

    assert.ok(attempt, "precondition: the attempt ran");

    attempt.play(playedResult(attempt.options, clock, cleanups));
    await flushMicrotasks();

    assert.equal(cleanups.count, 1, "the late return's setup is released once");
    assert.equal(getChannelStreamId(CHANNEL), undefined, "and no stream is left behind");
  });

  test("the limit is disposed at the first video, so a stream that played at the fourth minute streams on past the fifth", async () => {

    const held: HeldAttempt[] = [];
    const { deadline, outcome } = startTune(makeHeldDeps(held));

    await flushMicrotasks();
    clock.advance(Math.round((deadline - clock.now()) * 4 / 5));
    held[0]?.play();

    const { streamId } = await outcome;

    assert.equal(clock.pending, 0, "nothing is left on the clock once setup returned");

    clock.advance(deadline - clock.now() + 60000);

    assert.ok(getStream(streamId ?? 0), "and the stream still streams past the limit");
  });

  test("no timer outlives a walk a stop ends before the limit", async () => {

    const held: HeldAttempt[] = [];
    const { outcome } = startTune(makeHeldDeps(held));

    await flushMicrotasks();
    terminateStream(handed[0]?.numericStreamId ?? 0, CHANNEL, "test stop");
    await outcome;

    assert.equal(clock.pending, 0, "the stop leaves no timer on the clock");
  });

  test("a stream stopped while its attempt ignores the stop has its starter answered at the limit with the limit's failure, and no limit line", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const errors = t.mock.method(LOG, "error", () => undefined);
    const held: HeldAttempt[] = [];
    const { deadline, outcome } = startTune(makeHeldDeps(held, true));

    let answered = false;

    void outcome.then(() => {

      answered = true;
    });

    await flushMicrotasks();
    terminateStream(handed[0]?.numericStreamId ?? 0, CHANNEL, "test stop");
    clock.advance(deadline - clock.now());
    await flushMicrotasks();

    assert.equal(answered, true, "the starter is answered at the limit, while the attempt still runs");

    const { error } = await outcome;

    assert.ok(error instanceof StreamSetupError, "with the walk's own failure");
    assert.equal(error.statusCode, 500, "the limit's 500");
    assert.equal(error.message, "Stream setup time limit reached.");
    assert.equal(errors.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Stream setup time limit reached")).length, 0,
      "a stream that already ended writes no limit line");
    assert.equal(readChannelRecord(CHANNEL)?.status, undefined, "and marks nothing");
    assert.equal(handed.length, 1, "and tries no other source for a stream that ended");

    held[0]?.fail(unplayed());
    await flushMicrotasks();

    assert.equal(debug.mock.calls.filter((call) => String(call.arguments[1]).startsWith("The tune the time limit cut for %s failed after the limit")).length, 1,
      "the cut attempt keeps its late settle, its failure noted once at debug");
    assert.equal(clock.pending, 0, "with no timer left");
  });

  test("no timer outlives a walk a starter's hang-up ends", async () => {

    const held: HeldAttempt[] = [];
    const validation = validateChannel(CHANNEL);
    let waiting = true;

    assert.ok(validation.valid, "precondition: the channel validates");

    const outcome = initializeStream({ channelName: CHANNEL, clientAddress: null, clientWaiting: (): boolean => waiting,
      sources: validation.sources }, makeHeldDeps(held)).catch((error: unknown) => error);

    await flushMicrotasks();

    const entry = getStream(handed[0]?.numericStreamId ?? 0);

    assert.ok(entry, "precondition: the stream is registered");

    entry.info.lastPlaylistRequest = clock.monotonic() - CONFIG.hls.idleTimeout;
    waiting = false;
    held[0]?.fail(unplayed());
    await outcome;

    assert.equal(handed.length, 1, "precondition: the hang-up ended the walk");
    assert.equal(clock.pending, 0, "and left no timer on the clock");
  });

  test("the preroll path arms the limit in the registration's own frame as well", async () => {

    const held: HeldAttempt[] = [];
    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    const { req } = makeReqRes({ ip: "192.168.1.71", params: { name: CHANNEL } });
    const entry: StreamRegistryEntry = registerPendingStream({ channelName: CHANNEL, clientAddress: null, req,
      sources: validation.sources });
    const outcome = completeStreamSetup({ channelName: CHANNEL, clientAddress: null, entry, sources: validation.sources },
      makeHeldDeps(held)).catch((error: unknown) => error);

    assert.equal(clock.pending, 1, "the limit is armed before the setup's first await");

    await flushMicrotasks();
    held[0]?.play();
    await outcome;

    assert.equal(clock.pending, 0, "and disposed once setup returns");
  });
});

/* The composed rows run the real setupStream beneath the walk, over sources whose pages a scripted browser boundary serves, so the real navigation, the real
 * capture-verdict hand-off and the real status composition answer under it, as the setup suites drive setupStream. The sources are on the static-page profile,
 * and a row that reads what the stream's stop signal cuts tunes its first source on a guided one, whose navigation takes that signal.
 */
describe("completeStreamSetup - the walk over the real setup", () => {

  // The sources, each on its own host, which the scripted pages fail or serve by host.
  const FIRST: ResolvedChannel = { name: "Walk Test", profile: "staticPage", url: "https://first.example.test/live" };
  const SECOND: ResolvedChannel = { name: "Walk Test", profile: "staticPage", url: "https://second.example.test/live" };
  const SOURCES: TuneSources = [ { channel: FIRST, key: "walk-test" }, { channel: SECOND, key: "walk-test-second" } ];

  // The same walk with its first source on a guided profile, which navigates through the step the stream's stop signal cuts, as every provider tune does.
  const GUIDED_SOURCES: TuneSources = [ { channel: { ...FIRST, profile: "standard" }, key: "walk-test" }, { channel: SECOND, key: "walk-test-second" } ];

  // The capture surface every establishment is handed.
  const SURFACE: PixelSize = { height: 1080, width: 1920 };

  let clock: TestClock;
  let dir: string;
  let originalRetries: number;

  beforeEach(async () => {

    clock = new TestClock(Date.now());
    originalRetries = CONFIG.streaming.maxNavigationRetries;
    CONFIG.streaming.maxNavigationRetries = 1;
    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-walk-real-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    await loadHealthState(null, new TestClock(1700000000000));
  });

  afterEach(async () => {

    CONFIG.streaming.maxNavigationRetries = originalRetries;
    deleteChannelStreamId("walk-test");
    await flushHealthStateNow();
    initializeDataDir(os.tmpdir());
    await rm(dir, { force: true, recursive: true });
  });

  /**
   * Builds the browser-boundary collaborators: pages that fail navigation on a failing host, hold it on a held host until the page's signal ends, and serve every
   * other host, and a verdict hand-off that records what it was handed.
   * @param hosts - The hosts that fail, and the hosts that hold.
   * @param hosts.failing - Hosts whose navigation fails.
   * @param hosts.holding - Hosts whose navigation never settles.
   * @param verdicts - Records every failure handed to the capture verdict.
   * @param navigations - Records the URL of every navigation a page is handed, as it begins.
   * @returns The collaborators.
   */
  function makeBoundary(hosts: { failing?: readonly string[]; holding?: readonly string[] }, verdicts: unknown[], navigations: string[] = []): CreatePageWithCaptureDeps {

    const makePage = (initial: string): Page => {

      let closed = false;
      let current = initial;

      return {

        browser: (): unknown => ({}),
        close: async (): Promise<void> => { closed = true; },
        evaluate: async (): Promise<unknown> => undefined,
        evaluateOnNewDocument: async (): Promise<void> => { /* No script needs a document on a stub. */ },
        exposeFunction: async (): Promise<void> => { /* No binding needs a page on a stub. */ },
        goto: async (url: string): Promise<undefined> => {

          navigations.push(url);
          current = url;

          if((hosts.failing ?? []).some((host) => url.includes(host))) {

            throw new Error("net::ERR_NAME_NOT_RESOLVED at " + url);
          }

          if((hosts.holding ?? []).some((host) => url.includes(host))) {

            return Promise.withResolvers<undefined>().promise;
          }

          return undefined;
        },
        isClosed: (): boolean => closed,
        mainFrame: (): unknown => ({ url: (): string => current }),
        off: (): void => { /* The stub delivers no page events. */ },
        on: (): void => { /* The stub delivers no page events. */ },
        setBypassCSP: async (): Promise<void> => { /* Nothing to bypass on a stub. */ },
        url: (): string => current
      } as unknown as Page;
    };

    return {

      // The capture confirms its stop once it is destroyed, as the extension does, so a setup that retires it unwinds at once rather than at the stop's ceiling.
      acquireCaptureStream: async (): Promise<CaptureStream> => makeCaptureStreamDouble(),
      awaitCaptureVerdict: async (error: unknown): Promise<null> => {

        verdicts.push(error);

        return null;
      },
      clock: systemClock,
      emulateCaptureSurface: async (): Promise<PixelSize> => SURFACE,
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
      installStreamPageLogging: (): void => { /* The page's event logging is not what this path measures. */ },
      openSharedWindowTab: async (): Promise<Page> => makePage("about:blank"),
      reaffirmCaptureSurface: async (): Promise<void> => { /* The re-affirmation is not what this path measures. */ },
      startOverlayHandling: async (): Promise<void> => { /* No overlay poll matters here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
    };
  }

  test("a walk whose second source plays reports the first attempt's row by its label and failure, then the played row with its own duration", async (t) => {

    t.mock.method(LOG, "error", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const verdicts: unknown[] = [];
    const boundary = makeBoundary({ failing: ["first.example.test"] }, verdicts);
    const streamId = await initializeStream({ channelName: "walk-test", clientAddress: null, sources: SOURCES },
      { ...makeAfterSetupDeps(clock), clock, setupStream: async (options, onSourceFailed) => setupStream(options, onSourceFailed, boundary) });

    try {

      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the second source played through the real setup");

      const status = getStreamStatus(entry.id);

      assert.ok(status, "the stream reported its first status");
      assert.deepEqual(status.sourceAttempts.map(({ label, phrase }) => ({ label, phrase })), [
        { label: labelTuneSource(FIRST, "walk-test"), phrase: "did not start playing" },
        { label: labelTuneSource(SECOND, "walk-test-second"), phrase: null }
      ], "the first status lists the failed attempt by its label and what it did, then the attempt that played");
      assert.equal(status.sourceAttempts[1]?.durationMs, entry.sourceAttempts[1]?.durationMs, "the played row lasts as long as its own attempt took");
    } finally {

      terminateStream(streamId ?? 0, "walk-test", "test cleanup");
    }
  });

  test("the real setup tells the walk its capture's acquisition once, before the tune navigates, and the walk arms the head start's delay there", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    const navigations: string[] = [];
    const acquiredAfter: number[] = [];
    const boundary = makeBoundary({}, [], navigations);
    const streamId = await initializeStream({ channelName: "walk-test", clientAddress: null, sources: SOURCES }, { ...makeAfterSetupDeps(clock),
      clock, setupStream: async (options, onSourceFailed) => setupStream({ ...options, onCaptureAcquired: (): void => {

        acquiredAfter.push(navigations.length);
        options.onCaptureAcquired?.();
      } }, onSourceFailed, boundary) });

    try {

      assert.ok(getStream(streamId ?? 0), "precondition: the first source played through the real setup");
      assert.deepEqual(acquiredAfter, [0], "the acquisition is told once, before any navigation");
      assert.ok(clock.requested.includes(17000), "and the walk armed the head start's delay as it was told");
    } finally {

      terminateStream(streamId ?? 0, "walk-test", "test cleanup");
    }
  });

  test("a limit landing in a guided navigation answers its starter at once and hands the capture verdict nothing, never the stream's own stop reason", async (t) => {

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "error", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const verdicts: unknown[] = [];
    const navigations: string[] = [];
    const boundary = makeBoundary({ holding: ["first.example.test"] }, verdicts, navigations);
    let handedId: string | undefined;
    let handedSignal: AbortSignal | undefined;
    let answered = false;

    const outcome = initializeStream({ channelName: "walk-test", clientAddress: null, sources: GUIDED_SOURCES }, { ...makeAfterSetupDeps(clock),
      clock, setupStream: async (options, onSourceFailed) => {

        handedId = options.streamId;
        handedSignal = options.signal;

        return setupStream(options, onSourceFailed, boundary);
      } }).catch((error: unknown) => error);
    const deadline = clock.now() + SETUP_CEILING_MS;

    void outcome.then(() => {

      answered = true;
    });

    // Let the real setup reach its navigation, which holds, before the limit falls due.
    for(let turn = 0; (turn < 50) && !navigations.some((url) => url.includes("first.example.test")); turn++) {

      // eslint-disable-next-line no-await-in-loop -- each turn lets the real setup take one more step toward its navigation.
      await new Promise((resolve) => { setImmediate(resolve); });
    }

    assert.ok(navigations.some((url) => url.includes("first.example.test")), "precondition: the held host's navigation began before the limit");

    clock.advance(deadline - clock.now());
    await flushMicrotasks();

    assert.equal(answered, true, "the starter hears the limit at once, while the navigation still holds");

    const error = await outcome;

    assert.ok((error instanceof StreamSetupError) && (error.message === "Stream setup time limit reached."), "with the limit's failure");
    assert.equal(error.statusCode, 500, "and its 500");

    /* A guided navigation takes the stream's stop signal, so the limit cuts it at once and its failure is the stop reason the hand-off passes over, while the
     * navigation's own page wait runs on unread. A static page's load takes no signal and runs on to that wait's bound, and its PageWaitError then reaches the
     * verdict, which reads it as the site's failure and marks no browser, as the give-up rows of recovery.test.ts hold. The row reads the hand-off after the
     * limit's answer and never waits on that bound.
     */
    await flushMicrotasks();

    assert.ok((handedId !== undefined) && (handedSignal !== undefined), "precondition: the setup was handed the stream's id and its signal");
    assert.equal(getAbortSignal(handedId), undefined, "the limit's end unregistered the stream's controller");
    assert.ok(handedSignal.aborted, "precondition: the limit stopped the setup it cut");
    assert.ok(!verdicts.includes(handedSignal.reason), "the stream's own stop reason is never offered to the capture verdict");
    assert.deepEqual(verdicts, [], "and the cut navigation hands it nothing");
  });

  test("a profile override reaches the tab replacement factory, which the real setup hands the profile the override set", async (t) => {

    t.mock.method(LOG, "error", () => undefined);

    // The source's URL is one the validator refuses, which setup reads only once it has built the replacement handler, so the row needs no navigation.
    const refused: TuneSources = [{ channel: { ...FIRST, url: "ftp://first.example.test/live" }, key: "walk-test" }];
    const profiles: ResolvedSiteProfile[] = [];

    await assert.rejects(initializeStream({ channelName: "walk-test", clientAddress: null, profileOverride: "standard", sources: refused },
      { ...makeAfterSetupDeps(clock), clock, setupStream: async (options, onSourceFailed): Promise<StreamSetupResult> => {

        const factory = options.onTabReplacementFactory;

        return setupStream({ ...options, onTabReplacementFactory: factory && ((numericStreamId, streamId, profile): ReturnType<TabReplacementHandlerFactory> => {

          profiles.push(profile);

          return factory(numericStreamId, streamId, profile);
        }) }, onSourceFailed, makeBoundary({}, []));
      } }), { constructor: StreamSetupError, statusCode: 400 });

    assert.notDeepEqual(resolveProfile("standard"), resolveProfile(FIRST.profile), "precondition: the override names a profile other than the source's own");
    assert.deepEqual(profiles, [resolveProfile("standard")], "the factory is handed the override's profile, once");
  });
});
