/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.walk.test.ts: Tests for a channel tune's walk over its sources. A tune that fails before its first video tries the channel's next source on the same stream:
 * one registration, one reservation and one stop signal across its attempts, each attempt reading its own source for everything its setup is handed, and every step
 * after setup returns reading the source that played. The walk ends on a failure the next source would meet as well, on its last source, and at a boundary between
 * attempts: the stream ended, login mode, a shutdown, or no client left. A limit on a service that holds one stream ends, once in a walk, PrismCast's own stream
 * there whose client has left, and the walk tries that source again, while a service holding as many of PrismCast's streams as it allows is tried after the rest
 * and every other limit a walk meets is learned. And the walk is held to a time limit from the stream's start, a one-shot on the injected clock that fires the
 * stream's stop signal and ends the stream as failed, which never outlives the walk. A source whose failure is its own, one that marks the channel and moves the
 * walk on, is tried last by the channel's next tunes until it plays under the binding it failed on, and every row starts with that memory empty. A stream
 * ended while its relay starts answers as ended, with nothing reported for it, and the blocking route answers a stream ended during its setup with a 404.
 *
 * Most rows drive the real registration, walk, segmenter attachment and marks through initializeStream and completeStreamSetup, with the setup collaborator, the
 * clock, the native coordinator and the tab replacement's collaborators substituted at their InitializeStreamDeps port, so no Chrome is involved: the substituted
 * setup records what each attempt was handed and answers as the row scripts it. Some rows reach a tune through what meets it from outside while it runs: a
 * request on another route joining its registration, the stream-management route stopping it, and the HDHomeRun tuner states naming it. The composed rows at the
 * end run the real setupStream under scripted browser-boundary collaborators, as its own suites do, so the real navigation and the real status composition run
 * beneath the walk. Every row unwinds what its registration registered.
 */
import type { Browser, Page } from "puppeteer-core";
import { BrowserUnavailableError, CaptureLaunchError, setGracefulShutdown } from "../browser/index.ts";
import type { CaptureStream, VideoClock } from "../capture/index.ts";
import type { CreatePageWithCaptureDeps, StreamSetupOptions, StreamSetupResult, TabReplacementHandlerFactory } from "./setup.ts";
import type { InitializeStreamDeps, TuneSources } from "./hls.ts";
import { LOG, TimeLimitError, extractDomain, getAbortController, getAbortSignal, resolvePrerollFFmpegPath,
  unregisterAbortController } from "../utils/index.ts";
import type { Nullable, PixelSize, ResolvedChannel, ResolvedSiteProfile } from "../types/index.ts";
import { PageClosedRetriesExhaustedError, StreamSetupError, labelTuneSource, setupStream } from "./setup.ts";
import { PassThrough, Readable } from "node:stream";
import { afterEach, beforeEach, describe, test } from "node:test";
import { capturingLog, flushMicrotasks, makeAfterSetupDeps, makePlayedSetupResult } from "../testing.helpers.ts";
import { clearLoginState, setLoginDeps, startLoginMode } from "../browser/login.ts";
import { completeStreamSetup, ensureChannelStream, handleHLSPlaylist, initializeStream, registerPendingStream, serviceStreamReader,
  validateChannel } from "./hls.ts";
import { deleteChannelStreamId, getChannelStreamId, terminateStream } from "./lifecycle.ts";
import { flushHealthStateNow, getChannelHealth, getDomainAuthState, getLearnedSize, listDeliveredSizeSources, loadHealthState, markDomainAuthRequired,
  subscribeToHealth } from "../config/health.ts";
import { getAllStreams, getStream, getStreamCount, onStreamRegistered, registerStream, unregisterStream } from "./registry.ts";
import { getAuthDomainForChannel, getDemotionReasons, getRecentFailurePhrase, getResolvedChannel, isUntrackedSource, setChannelSources,
  setServiceOrder } from "../config/services.ts";
import { initializeUserChannels, mutateChannels } from "../config/userChannels.ts";
import { makeExpressStub, makeReqRes } from "../routes/express.helpers.ts";
import { makeNativeIdentity, makeRegistryEntry } from "./registry.helpers.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { readDemotionKeys, readStreamLimit, recordSourceFailure, resetSourceDemotion, setServiceStreamReader, subscribeToDemotion } from "../config/demotion.ts";
import { CONFIG } from "../config/index.ts";
import { CaptureTurnTimeoutError } from "./captureLock.ts";
import type { DemotionEvent } from "../config/demotion.ts";
import type { Express } from "express";
import type { ManifestInterceptorHandle } from "../browser/manifestInterceptor.ts";
import type { NativeProxy } from "../native/proxy.ts";
import type { NativeStreamResult } from "../native/index.ts";
import { StreamLimitError } from "../browser/streamLimit.ts";
import type { StreamRegistryEntry } from "./registry.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import { TuneFailureError } from "../browser/tuneFailure.ts";
import assert from "node:assert/strict";
import { buildChannelMap } from "../hdhr/channelMap.ts";
import { buildProbeCacheStamp } from "../native/probe.ts";
import { getPresetViewportFor } from "../config/presets.ts";
import { getStreamStatus } from "./statusEmitter.ts";
import { getTunerStates } from "../hdhr/tunerState.ts";
import { handleMpegTsStream } from "./mpegts.ts";
import { initializeDataDir } from "../config/paths.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import os from "node:os";
import path from "node:path";
import { resolveProfile } from "../config/profiles.ts";
import { setupStreamsEndpoint } from "../routes/streams.ts";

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
 * @param cleanups - Counts the result's cleanup calls, when a row reads them.
 * @returns The setup result.
 */
function playedResult(options: StreamSetupOptions, cleanups?: { count: number }): StreamSetupResult {

  const { result, unwind } = makePlayedSetupResult(options, { cleanups });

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

      return playedResult(options);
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

  beforeEach(async () => {

    handed = [];
    unwinds = [];
    clock = new TestClock(Date.now());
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
   * @param options - The tune's starter predicate and profile override, when the row sets them.
   * @param options.clientWaiting - Whether the blocking starter still waits.
   * @param options.profileOverride - The request's profile override.
   * @returns The tune's stream id, or the failure it threw.
   */
  async function tune(answers: readonly Answer[], options: { clientWaiting?: () => boolean; profileOverride?: string } = {}): Promise<{ error?: unknown;
    streamId?: Nullable<number>; }> {

    const validation = validateChannel(CHANNEL, { profileOverride: options.profileOverride });

    assert.ok(validation.valid, "precondition: the channel validates");

    try {

      return { streamId: await initializeStream({ channelName: CHANNEL, clientAddress: null, clientWaiting: options.clientWaiting,
        firstSource: validation.firstSource, profileOverride: options.profileOverride, sources: validation.sources }, makeDeps(answers, clock)) };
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
    assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.status, "failed", "and the source reads failed, as with no walk");
  });

  test("a failed source falls back to the next, which every step after setup reads, with one warning naming the source tried and the one that failed", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const events: string[] = [];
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
      assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.source, "abc-hulu", "the channel's record names the source that played, under the first source");
      assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.status, "success");
      assert.equal(getDomainAuthState("hulu.com")?.status, "verified", "the domain that played is signed in");
      assert.equal(getDomainAuthState("abc.com"), null, "and the domain that failed proved nothing");
      assert.deepEqual(events, ["success"], "the tune emits one health event, as a tune always has");
    } finally {

      unsubscribe();
    }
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
    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, sources: validation.sources }, deps);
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
      setupStream: async (options, onCircuitBreak): Promise<StreamSetupResult> => ({ ...(await scripted.setupStream(options, onCircuitBreak)),
        manifestInterception: { promise: Promise.withResolvers<null>().promise } as unknown as ManifestInterceptorHandle })
    };
    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, sources: validation.sources }, deps);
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
      attemptNativeStreaming: async (): Promise<NativeStreamResult> => ({ bandwidth: 0, codec: "H264", container: "ts", hasAudio: false, proxy: relay,
        resolution: null }),

      // The setup that plays hands back an interception, so the native attempt runs, and a page whose audio suppression ends the stream, as a request that ends
      // the stream can while its relay starts.
      setupStream: async (options, onCircuitBreak): Promise<StreamSetupResult> => {

        const result = await scripted.setupStream(options, onCircuitBreak);
        const page = { close: async (): Promise<void> => undefined, evaluateOnNewDocument: async (): Promise<void> => {

          terminateStream(options.numericStreamId, CHANNEL, "test ending");
        }, isClosed: (): boolean => false } as unknown as Page;

        return { ...result, manifestInterception: { promise: Promise.withResolvers<null>().promise } as unknown as ManifestInterceptorHandle, page };
      }
    };
    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, sources: validation.sources }, deps);
    const [attempt] = handed;

    assert.ok(attempt, "precondition: the tune's one source was tried");
    assert.equal(streamId, null, "the tune answers that its stream ended");
    assert.equal(info.mock.calls.filter((call) => String(call.arguments[0]).startsWith("Streaming ")).length, 0, "with no Streaming line");
    assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.status, undefined, "no success mark");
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

  test("every attempt runs on the stream's one registration, reservation, stop signal and start, and the attempts settled before it reach its setup", async () => {

    const { streamId } = await tune([unplayed()]);
    const [ first, second ] = handed;
    const entry = getStream(streamId ?? 0);

    assert.ok(first && second && entry, "precondition: the first attempt failed and the second played");
    assert.equal(second.numericStreamId, first.numericStreamId, "one stream id");
    assert.equal(second.streamId, first.streamId, "one string id");
    assert.equal(second.signal, first.signal, "one stop signal");
    assert.equal(second.startTime, first.startTime, "and one start, which the tune time and the time limit read");
    assert.equal(getStreamCount(), 1, "the stream holds one slot");
    assert.deepEqual(first.settledAttempts, [], "the first attempt has none settled before it");
    assert.deepEqual(second.settledAttempts, [{ label: "ABC.com", phrase: "did not start playing", settledAt: entry.sourceAttempts[0]?.settledAt,
      startedAt: entry.sourceAttempts[0]?.startedAt }], "and the second is handed the first's row, by its label and what it did");
    assert.equal(second.attemptStartedAt, entry.sourceAttempts[1]?.startedAt, "with its own start");
    assert.deepEqual(getStreamStatus(entry.id)?.sourceAttempts.map(({ label }) => label), [ "ABC.com", "Stub" ], "so the stream's first status lists each attempt");
  });

  test("every attempt is handed one termination callback, which ends the stream with its reason and one status, and writes nothing once it has", async (t) => {

    const log = capturingLog();

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    // The callback each attempt's setup is handed, in order. The setup that plays answers with a result its stream's termination can end.
    const callbacks: ((reason: string) => void)[] = [];
    const scripted = makeDeps([unplayed()], clock);
    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, sources: validation.sources },
      { ...scripted, setupStream: async (options, onCircuitBreak): Promise<StreamSetupResult> => {

        callbacks.push(onCircuitBreak);

        return scripted.setupStream(options, onCircuitBreak);
      } });
    const [ first, second ] = callbacks;

    assert.ok(getStream(streamId ?? 0) && first && second, "precondition: the walk's second source played");
    assert.equal(second, first, "every attempt is handed the one callback");

    // The system status reads the process's memory once per emit, at the call, so a spy set once the tune has returned counts the callback's own emits.
    const memoryReads = t.mock.method(process, "memoryUsage");
    const summaries = (): { message: string; streamId?: string }[] => log.lines().filter(({ level, message }) => (level === "info") &&
      message.startsWith("Stream ended after"));

    first("test trip");

    assert.equal(getStream(streamId ?? 0), undefined, "a call ends the stream");
    assert.deepEqual(summaries().map(({ message, streamId: id }) => ({ id, reason: message.endsWith("(test trip).") })), [{ id: handed[0]?.streamId, reason: true }],
      "with one termination summary, for the stream the callback was built for and naming the reason it was handed");
    assert.equal(memoryReads.mock.callCount(), 1, "and one system status");

    first("late trip");

    assert.equal(summaries().length, 1, "a call once the stream has ended writes no second summary");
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
    const first = initializeStream({ channelName: CHANNEL, clientAddress: null, clientWaiting: (): boolean => true, firstSource: validation.firstSource,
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

  test("a walk every source fails throws its last failure and marks its first source once", async () => {

    const events: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.channelKey + "=" + event.status); });

    try {

      const last = new StreamSetupError("Tune verification failed: wrong channel.", 502, "Tune verification failed for ABC.");
      const { error } = await tune([ unplayed(), unplayed(), last ]);

      assert.equal(handed.length, 3, "every source is tried");
      assert.equal(error, last, "the walk answers with its last failure, so a waiting client hears that status");
      assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.status, "failed", "the first source reads Last tune failed");
      assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.source, CHANNEL, "naming it, the one the next tune begins with");
      assert.deepEqual(events, ["abc=failed"], "with one failure event at the walk's end");
      assert.equal(getChannelStreamId(CHANNEL), undefined, "and the stream is gone");
    } finally {

      unsubscribe();
    }
  });

  test("a failed walk files its failure event under its first source's domain, and ends its stream with one summary naming why and one status", async (t) => {

    const log = capturingLog();

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    // The system status reads the process's memory once per emit, at the call, so a call-through spy counts the emits the walk's end makes.
    const memoryReads = t.mock.method(process, "memoryUsage");
    const events: { domain: string; status: string }[] = [];
    const unsubscribe = subscribeToHealth(({ domain, status }) => { events.push({ domain, status }); });

    t.after(unsubscribe);

    await tune([ unplayed(), unplayed(), unplayed() ]);

    const summaries = log.lines().filter(({ level, message }) => (level === "info") && message.startsWith("Stream ended after"));

    assert.equal(handed.length, 3, "precondition: every source failed");
    assert.deepEqual(events, [{ domain: getAuthDomainForChannel(CHANNEL), status: "failed" }], "the one failure event names the first source's domain");
    assert.deepEqual(summaries.map(({ message, streamId }) => ({ setupFailed: message.endsWith("(setup failed)."), streamId })),
      [{ setupFailed: true, streamId: handed[0]?.streamId }], "the stream ends with one termination summary, which says its setup failed");
    assert.equal(memoryReads.mock.callCount(), 1, "and one system status");
  });

  test("an ad-hoc tune that fails marks nothing, filing no health event and no domain state", async () => {

    const events: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.status); });

    try {

      await assert.rejects(initializeStream({ channelName: "play-walktest", clientAddress: null, url: "https://adhoc.example.test/live" },
        makeDeps([unplayed()], clock)), StreamSetupError);

      assert.equal(handed.length, 1, "precondition: the tune made its one attempt");
      assert.equal(handed[0]?.sourceKey, undefined, "on its URL, with no source");
      assert.deepEqual(events, [], "an ad-hoc failure files no health event");
      assert.equal(getDomainAuthState("adhoc.example.test"), null, "and no state for its domain");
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

  test("a walk whose every failure is a stream limit marks nothing", async () => {

    const events: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.status); });

    try {

      const limit = (): StreamSetupError => failedWith(new StreamLimitError("Stub TV"), 503);

      await tune([ limit(), limit(), limit() ]);

      assert.equal(handed.length, 3, "a limit tries the next source");
      assert.deepEqual(events, [], "and a walk ended by limits alone marks no channel");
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

    entry.info.lastPlaylistRequest = clock.now() - CONFIG.hls.idleTimeout;
  }

  test("a stream with no client left stops the walk, and one with a stamp inside the idle window walks on", async () => {

    await tune([{ answer: unplayed(), during: staleStamp }]);

    assert.equal(handed.length, 1, "a stream nobody requested within the idle window stops");

    handed = [];
    deleteChannelStreamId(CHANNEL);

    await tune([unplayed()]);

    assert.equal(handed.length, 2, "the control: a stream requested within the window tries its next source");
  });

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

    await initializeStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, preTuned: true, sources: validation.sources },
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

    await initializeStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, preTuned: true, sources: validation.sources }, makeDeps([ {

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

    await tune([unplayed()], { profileOverride: "fullscreenApi" });

    const [attempt] = handed;
    const website = getResolvedChannel(CHANNEL);

    assert.equal(handed.length, 1, "a profile chosen for one source's site says nothing about another's");
    assert.ok(attempt && website, "precondition: the website was tried");
    assert.equal(attempt.probeIdentity.stamp, buildProbeCacheStamp({ channelSelector: website.channelSelector, profile: "fullscreenApi", url: website.url }),
      "under the probe stamp of the binding the override tunes");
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

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");
    assert.equal(validation.firstSource, CHANNEL, "while the head of the rank stays the website");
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

    assert.notEqual(getResolvedChannel(CHANNEL)?.profile, "fullscreenApi", "precondition: the override names another profile than the stored one");
    failRecently(CHANNEL);

    await tune(["play"], { profileOverride: "fullscreenApi" });

    assert.equal(handed[0]?.sourceKey, CHANNEL, "precondition: the override tuned the head of the rank, which played");
    assert.equal(getRecentFailurePhrase(CHANNEL), "did not start playing", "the play under the override says nothing of the stored binding, whose failure stands");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ], "so the next tune without the override still tries the website last");
  });

  test("a browser refusal records no recent failure, so the next tune starts where this one did", async () => {

    await tune([failedWith(new BrowserUnavailableError(5), 503)]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the refusal is the browser's");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ]);
  });

  test("a capture failure records no recent failure, since the next source meets the same browser", async () => {

    await tune([failedWith(new CaptureLaunchError("Capture system verification failed."), 503)]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the capture failure is the browser's");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ]);
  });

  test("a stream limit records no recent failure, since the service is busy rather than the source failing, and is tried last for its limit instead", async () => {

    await tune([ failedWith(new StreamLimitError("Stub TV"), 503), "play" ]);

    assert.equal(handed.length, 2, "precondition: the limit fell back");
    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the limit records no recent failure");
    assert.deepEqual(getDemotionReasons(CHANNEL), ["atLimit"], "the limit, met with no stream held there, holds the source back for its service alone");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ]);
  });

  test("a failure of a stream terminated during its attempt records no recent failure, the ending being the stream's", async () => {

    await tune([{ answer: unplayed(), during: (options): void => { terminateStream(options.numericStreamId, CHANNEL, "test stop"); } }]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the failure was the termination's");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ]);
  });

  test("a failure under login mode records no recent failure, since a login may be what the source was showing", async () => {

    await tune([{ answer: unplayed(), during: async (): Promise<void> => { await beginLoginMode(); } }]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the failure met login mode");

    clearLoginState();

    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ]);
  });

  test("a sign-in wall whose domain the attempt marked records no recent failure, the source tried last until the login instead", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    const wall = failedWith(new TuneFailureError({ kind: "signIn" }, "Tune failed: ABC.com needs you to log in (a login form is present)."));

    await tune([ { answer: wall, during: (): void => { markDomainAuthRequired(getAuthDomainForChannel(CHANNEL)); } }, "play" ]);

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the wall's mark holds the source, so no failure is recorded");
    assert.deepEqual(getDemotionReasons(CHANNEL), ["needsLogin"], "it is held back for its login alone");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ], "and the next tune tries it last");
  });

  test("a sign-in wall on a tracked source that marked nothing is tried last as a recent failure", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    await tune([ failedWith(new TuneFailureError({ kind: "signIn" }, "Tune failed: ABC.com needs you to log in (a login form is present).")), "play" ]);

    assert.equal(getDomainAuthState(getAuthDomainForChannel(CHANNEL)), null, "precondition: the wall marked no domain");
    assert.deepEqual(getDemotionReasons(CHANNEL), ["failedRecently"], "the wall is recorded as the source's own failure");
    assert.equal(getRecentFailurePhrase(CHANNEL), "needs login", "named by its phrase");
    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ]);
  });

  test("a sign-in wall on a source no login is tracked for is tried last as a recent failure, though it marked its domain", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.mine-site.test/live" };
    });

    const validation = validateChannel("mine");
    const domain = getAuthDomainForChannel("mine");
    const wall = failedWith(new TuneFailureError({ kind: "signIn" }, "Tune failed: Mine needs you to log in (a login form is present)."));

    assert.ok(validation.valid && isUntrackedSource("mine"), "precondition: the user's own channel on its website validates, with no login tracked for it");

    await assert.rejects(initializeStream({ channelName: "mine", clientAddress: null, firstSource: validation.firstSource, sources: validation.sources },
      makeDeps([{ answer: wall, during: (): void => { markDomainAuthRequired(domain); } }], clock)), StreamSetupError);

    assert.equal(getDomainAuthState(domain)?.status, "needsLogin", "precondition: the wall marked its domain");
    assert.deepEqual(getDemotionReasons("mine"), ["failedRecently"], "no login reason holds the source, so the wall is recorded as its own failure");
    deleteChannelStreamId("mine");
  });

  test("a failure under a profile override stands for the override alone, so the next ordinary tune starts where it would have", async () => {

    assert.notEqual(getResolvedChannel(CHANNEL)?.profile, "fullscreenApi", "precondition: the override names another profile than the stored one");

    await tune([unplayed()], { profileOverride: "fullscreenApi" });

    assert.equal(getRecentFailurePhrase(CHANNEL), null, "the stored binding reads no failure");
    assert.deepEqual(nextWalk(), [ "abc", "abc-hulu", "abc-yttv" ], "and the next tune without the override starts on the website");
  });

  test("under a demoted head the marks file under the head of the rank, so the channel's record stands", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);
    failRecently(CHANNEL);

    await tune(["play"]);

    assert.equal(handed[0]?.sourceKey, "abc-hulu", "precondition: the tune started past the demoted head");

    const played = getChannelHealth(CHANNEL, CHANNEL);

    assert.deepEqual({ source: played?.source, status: played?.status }, { source: "abc-hulu", status: "success" },
      "the success files under the website, the head of the rank, naming Hulu");

    const ended = getChannelStreamId(CHANNEL);

    assert.ok(ended !== undefined, "precondition: the tune's stream is registered");
    terminateStream(ended, CHANNEL, "test stop");
    handed = [];

    assert.deepEqual(nextWalk(), [ "abc-hulu", "abc-yttv", "abc" ], "precondition: the website is still tried last");

    await tune([ unplayed(), unplayed(), unplayed() ]);

    assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.status, "failed", "a walk that fails files under the head of the rank too");
    assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.source, "abc-hulu", "naming the source it tried first");
  });

  test("a throw after the source that played returned marks that source, under the first source", async () => {

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    const deps = makeDeps([unplayed()], clock);
    const composed: InitializeStreamDeps = { ...deps, setupStream: async (options, onCircuitBreak): Promise<StreamSetupResult> => {

      const result = await deps.setupStream(options, onCircuitBreak);

      // The capture session is read as the entry is filled, the first step after setup returns, so a throw there is a failure of the source that played.
      return (handed.length === 2) ? Object.defineProperty({ ...result }, "captureSession", { get: (): never => { throw new Error("The page is gone."); } }) :
        result;
    } };

    await assert.rejects(initializeStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, sources: validation.sources }, composed),
      /The page is gone/);

    assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.status, "failed", "the tune failed");
    assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.source, "abc-hulu", "naming the source that played, as a tune that plays and then fails always has");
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
    assert.deepEqual(getLearnedSize("abc-hulu", getAuthDomainForChannel("abc-hulu")), size, "and its own domain");
  });

  test("a walk that falls back to a provider whose tune check withholds the login mark marks no domain auth there", async (t) => {

    t.mock.method(LOG, "warn", () => undefined);

    // With YouTube TV first, amcthrillers falls back to its Sling source. Sling's validateTune vouches only for a paid channel it has read, and its cache holds none
    // here, so a tune there proves no login, as hls.sourceKey.test.ts reads it for a tune that begins on Sling.
    setServiceOrder([ "yttv", "sling" ]);

    const validation = validateChannel("amcthrillers");

    assert.ok(validation.valid, "precondition: the channel validates");
    assert.deepEqual(validation.sources.map(({ key }) => key), [ "amcthrillers-yttv", "amcthrillers" ], "precondition: YouTube TV, then Sling");

    const streamId = await initializeStream({ channelName: "amcthrillers", clientAddress: null, firstSource: validation.firstSource, sources: validation.sources },
      makeDeps([unplayed()], clock));

    try {

      assert.ok(getStream(streamId ?? 0), "precondition: the Sling source played");
      assert.equal(getChannelHealth("amcthrillers", "amcthrillers-yttv")?.status, "success", "the tune succeeded");
      assert.equal(getDomainAuthState(getAuthDomainForChannel("amcthrillers")), null, "and its tune on Sling proved no login");
    } finally {

      deleteChannelStreamId("amcthrillers");
    }
  });

  test("a stream ended as its winning attempt returns answers null and releases the setup", async () => {

    const cleanups = { count: 0 };
    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, sources: validation.sources },
      { ...makeAfterSetupDeps(clock), clock, setupStream: async (options) => {

        handed.push(options);
        terminateStream(options.numericStreamId, CHANNEL, "test stop");

        return playedResult(options, cleanups);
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
    const events: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.status); });

    t.after(unsubscribe);

    const streamId = await initializeStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, sources: validation.sources },
      { ...makeAfterSetupDeps(clock), clock, setupStream: async (options): Promise<StreamSetupResult> => {

        handed.push(options);

        // The recording fails before setup returns, so the session the entry is filled with reads ended at the attach.
        const stream = new PassThrough();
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

    peer.info.lastPlaylistRequest = clock.now() - ageMs;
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
    assert.deepEqual(handed[3]?.settledAttempts, handed[2]?.settledAttempts, "and the retry lists no failed row of its own");
    assert.deepEqual(entry.sourceAttempts.map(({ key, outcome }) => ({ key, kind: outcome?.kind })), [ { key: "abc-hulu", kind: "next" },
      { key: "abc", kind: "next" }, { key: "abc-directv", kind: "next" }, { key: "abc-directv", kind: "played" } ], "while the stream records each attempt");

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
});

describe("completeStreamSetup - the time limit on a tune's walk", () => {

  let clock: TestClock;
  let dir: string;

  beforeEach(async () => {

    handed = [];
    unwinds = [];
    clock = new TestClock(Date.now());
    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-walk-limit-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    await loadHealthState(null, new TestClock(1700000000000));
    setServiceOrder(LIST);
  });

  afterEach(async () => {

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

        held.push({ fail: settled.reject, options, play: (result): void => { settled.resolve(result ?? playedResult(options)); } });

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
   * @returns The tune, settling to its stream id or the failure it threw, and the limit's deadline on the clock and its length.
   */
  function startTune(deps: InitializeStreamDeps): { deadline: number; limitMs: number; outcome: Promise<{ error?: unknown; streamId?: Nullable<number> }> } {

    const validation = validateChannel(CHANNEL);

    assert.ok(validation.valid, "precondition: the channel validates");

    const outcome = initializeStream({ channelName: CHANNEL, clientAddress: null, clientWaiting: (): boolean => true, firstSource: validation.firstSource,
      sources: validation.sources }, deps).then((streamId) => ({ streamId }),
      (error: unknown) => ({ error }));
    const deadline = clock.nextDeadline;

    assert.notEqual(deadline, null, "the walk armed its limit as it began, in the registration's own frame");

    return { deadline: deadline ?? 0, limitMs: (deadline ?? 0) - clock.now(), outcome };
  }

  test("an attempt still running at the limit is cut: the stream ends with the limit's 500 and one error line, its first source reading failed", async (t) => {

    const errors = t.mock.method(LOG, "error", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    // The system status reads the process's memory once per emit, at the call, so a call-through spy counts the emits a walk the limit ends makes.
    const memoryReads = t.mock.method(process, "memoryUsage");
    const events: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.channelKey + "=" + event.status); });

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
    assert.deepEqual(events, ["abc=failed"], "and one failure event, under its first source");
    assert.equal(parked.send.mock.callCount(), 1, "the parked request is woken once");
    assert.equal(parked.status.mock.calls[0]?.arguments[0], 500, "and answered with the limit's 500");

    assert.ok(error instanceof StreamSetupError, "the walk answers its own failure");
    assert.equal(error.statusCode, 500, "a client hears what a failed tune answers");
    assert.equal(error.userMessage, "Failed to start stream.");
    assert.equal(error.message, "Stream setup time limit reached.");
    assert.deepEqual(limitLines.map((call) => call.arguments.slice(1)), [[ "ABC", Math.round(limitMs / 60000) ]], "one line names the limit in whole minutes");
    assert.deepEqual(fallbackLines(warn), [], "and no fallback line follows the attempt it cut");
    assert.equal(handed.length, 1, "no source is tried past the limit");
    assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.status, "failed", "the walk's first source reads Last tune failed");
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

  test("a walk whose first attempt meets a stream limit and whose second is cut files one failure event, under its first source", async (t) => {

    t.mock.method(LOG, "error", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const events: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { events.push(event.channelKey + "=" + event.status); });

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
    assert.deepEqual(events, ["abc=failed"], "the cut attempt's failure is the one the walk files, a stream limit marking nothing");
    assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.source, CHANNEL, "under the first source, the one the next tune begins with");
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

    attempt.play(playedResult(attempt.options, cleanups));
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
    assert.equal(getChannelHealth(CHANNEL, CHANNEL)?.status, undefined, "and marks nothing");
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

    const outcome = initializeStream({ channelName: CHANNEL, clientAddress: null, clientWaiting: (): boolean => waiting, firstSource: validation.firstSource,
      sources: validation.sources }, makeHeldDeps(held)).catch((error: unknown) => error);

    await flushMicrotasks();

    const entry = getStream(handed[0]?.numericStreamId ?? 0);

    assert.ok(entry, "precondition: the stream is registered");

    entry.info.lastPlaylistRequest = clock.now() - CONFIG.hls.idleTimeout;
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
    const entry: StreamRegistryEntry = registerPendingStream({ channelName: CHANNEL, clientAddress: null, firstSource: validation.firstSource, req,
      sources: validation.sources });
    const outcome = completeStreamSetup({ channelName: CHANNEL, clientAddress: null, entry, firstSource: validation.firstSource, sources: validation.sources },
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
  const GUIDED_SOURCES: TuneSources = [ { channel: { ...FIRST, profile: "fullscreenApi" }, key: "walk-test" }, { channel: SECOND, key: "walk-test-second" } ];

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

      acquireCaptureStream: async (): Promise<CaptureStream> => {

        // The capture confirms its stop once it is destroyed, as the extension does, so a setup that retires it unwinds at once rather than at the stop's ceiling.
        const stopped = Promise.withResolvers<undefined>();
        const stream = Object.assign(new Readable({ read: (): void => { /* Nothing is read from the stub capture. */ } }),
          { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }), lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }),
            startSkewMs: Promise.resolve(0), stop: async (): Promise<void> => undefined, stopped: stopped.promise,
            videoClock: Promise.resolve<VideoClock>({ latencyMs: 0, method: "bridge" }) });

        stream.once("close", () => { stopped.resolve(undefined); });

        return stream;
      },
      awaitCaptureVerdict: async (error: unknown): Promise<null> => {

        verdicts.push(error);

        return null;
      },
      emulateCaptureSurface: async (): Promise<PixelSize> => SURFACE,
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
      installFullscreenWatch: async (): Promise<void> => { /* The fullscreen watch is not what this path measures. */ },
      installStreamPageLogging: (): void => { /* The page's event logging is not what this path measures. */ },
      openSharedWindowTab: async (): Promise<Page> => makePage("about:blank"),
      reaffirmCaptureSurface: async (): Promise<void> => { /* The re-affirmation is not what this path measures. */ },
      startOverlayHandling: async (): Promise<void> => { /* No overlay poll matters here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
    };
  }

  test("a walk whose second source plays reports the first attempt's row by its label and failure, then the played row with its own start", async (t) => {

    t.mock.method(LOG, "error", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const verdicts: unknown[] = [];
    const boundary = makeBoundary({ failing: ["first.example.test"] }, verdicts);
    const streamId = await initializeStream({ channelName: "walk-test", clientAddress: null, firstSource: "walk-test", sources: SOURCES },
      { ...makeAfterSetupDeps(clock), clock, setupStream: async (options, onCircuitBreak) => setupStream(options, onCircuitBreak, boundary) });

    try {

      const entry = getStream(streamId ?? 0);

      assert.ok(entry, "the second source played through the real setup");

      const status = getStreamStatus(entry.id);

      assert.ok(status, "the stream reported its first status");
      assert.deepEqual(status.sourceAttempts.map(({ label, phrase }) => ({ label, phrase })), [
        { label: labelTuneSource(FIRST, "walk-test"), phrase: "did not start playing" },
        { label: labelTuneSource(SECOND, "walk-test-second"), phrase: null }
      ], "the first status lists the failed attempt by its label and what it did, then the attempt that played");
      assert.equal(status.sourceAttempts[1]?.startedAt, entry.sourceAttempts[1]?.startedAt, "the played row starts when its own attempt began");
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

    const outcome = initializeStream({ channelName: "walk-test", clientAddress: null, firstSource: "walk-test", sources: GUIDED_SOURCES }, { ...makeAfterSetupDeps(clock),
      clock, setupStream: async (options, onCircuitBreak) => {

        handedId = options.streamId;
        handedSignal = options.signal;

        return setupStream(options, onCircuitBreak, boundary);
      } }).catch((error: unknown) => error);
    const deadline = clock.nextDeadline ?? 0;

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

    await assert.rejects(initializeStream({ channelName: "walk-test", clientAddress: null, firstSource: "walk-test", profileOverride: "fullscreenApi", sources: refused },
      { ...makeAfterSetupDeps(clock), clock, setupStream: async (options, onCircuitBreak): Promise<StreamSetupResult> => {

        const factory = options.onTabReplacementFactory;

        return setupStream({ ...options, onTabReplacementFactory: factory && ((numericStreamId, streamId, profile): ReturnType<TabReplacementHandlerFactory> => {

          profiles.push(profile);

          return factory(numericStreamId, streamId, profile);
        }) }, onCircuitBreak, makeBoundary({}, []));
      } }), { constructor: StreamSetupError, statusCode: 400 });

    assert.notDeepEqual(resolveProfile("fullscreenApi"), resolveProfile(FIRST.profile), "precondition: the override names a profile other than the source's own");
    assert.deepEqual(profiles, [resolveProfile("fullscreenApi")], "the factory is handed the override's profile, once");
  });
});
