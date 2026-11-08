/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.directUrlFallback.test.ts: Setup-tier tests for the direct-watch-URL failure contract and the guide fallback it drives. Three things are asserted here.
 * createPageWithCapture's catch asks the coordinator whether the failure was evidence against the URL it navigated to, and throws the typed
 * DirectUrlEstablishmentError only when the answer is yes - a page-death failure, which the retention policy keeps the URL for, rethrows raw. The skipDirectUrl
 * option makes the resolution not happen at all, which is what makes a second typed error structurally impossible on the fallback attempt. And setupStream turns
 * the typed error into exactly one more establishment, down the guide path, unless the stream was terminated while the first attempt ran, and it hands the
 * establishment the stream's own signal, which ends the capture verdict's wait for a stream terminated while its capture start was pending.
 *
 * Everything runs through the CreatePageWithCaptureDeps collaborators the sibling setup.captureLock.test.ts already uses: a stub browser hands back a recording
 * page whose goto rejects with the failure each case wants, and the capture acquisition returns a plain Readable, so no Chrome and no CDP are involved. The direct
 * URL under test comes from the persisted lineup store rather than a live provider cache, which is the cold-boot shape the feature exists for - the store is
 * pointed at a temp data directory so nothing is written outside it.
 */
import type { AcquireCaptureStreamContext, CaptureStream, CaptureStreamOptions } from "../browser/tabCapture.ts";
import type { Browser, Page } from "puppeteer-core";
import type { CaptureProbeOutcome, CreatePageWithCaptureDeps } from "./setup.ts";
import { DirectUrlEstablishmentError, StreamSetupError, createPageWithCapture, setupStream } from "./setup.ts";
import { LOG, TimeLimitError, getAbortController, registerAbortController, runWithStreamContext, unregisterAbortController } from "../utils/index.ts";
import type { PixelSize, ResolvedSiteProfile } from "../types/index.ts";
import { after, before, beforeEach, describe, test } from "node:test";
import { evictPersistedWatchUrl, getPersistedWatchUrl, persistProviderLineup } from "../config/providerLineups.ts";
import { getProviderBySlug, invalidateDirectUrl } from "../browser/channelSelection.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE } from "../types/index.ts";
import { CONFIG } from "../config/index.ts";
import { PageWaitError } from "../browser/pageWait.ts";
import type { ProbeCacheIdentity } from "../native/probe.ts";
import { ProfilePickerError } from "../browser/profilePicker.ts";
import { Readable } from "node:stream";
import { StreamLimitError } from "../browser/streamLimit.ts";
import type { VideoClock } from "../capture/index.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../config/paths.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import os from "node:os";
import path from "node:path";
import { registerStreamController } from "./registry.helpers.ts";
import { settleProviderLineupWrites } from "../config/providerLineups.helpers.ts";
import { tuneToChannel } from "../browser/video.ts";
import { waitUntil } from "homebridge-plugin-utils/testing";

// The HBO Max guide URL and the channel the persisted lineup names. HBO is incidental: it is simply a registered provider whose strategy publishes both a
// resolveDirectUrl hook and an invalidateDirectUrl hook, so the coordinator's whole decision path is live rather than partially stubbed.
const GUIDE_URL = "https://play.hbomax.com/channels";
const PERSISTED_WATCH_URL = "https://play.hbomax.com/channel/watch/persisted-hint";

// The capture surface every establishment is handed and the surface stub answers with. No row reads it; the options require one.
const SURFACE: PixelSize = { height: 1080, width: 1920 };

// The failure each stub navigation raises, and the ordered list of URLs the stub page was asked to navigate to. The URL list is what makes the fallback's second
// attempt an observed behavior rather than a spy count: the first attempt navigates to the hint, the second to the guide.
let gotoFailure: Error = new Error("navigation refused");
let gotoUrls: string[] = [];

// What the stub page does as it is closed. Nothing, except in the row that terminates its stream as its first establishment unwinds.
let onClose: () => void = (): void => { /* Most rows only close the page. */ };

// The stream's termination signal the createPageWithCapture rows are handed. None of them terminates its stream, so it never aborts; the rows that drive
// setupStream register their stream's own controller, as a stream's registration does, and hand setupStream its signal.
const STREAM_SIGNAL = new AbortController().signal;

// How many times a case's establishments handed a failure to the capture verdict.
let verdictCalls = 0;

// The probe-cache identity every case streams under. A stamp no classification was ever stored against means the cache lookup misses, so setupStream's computed
// interception skip is false and nothing about encryption influences the path under test.
const PROBE_IDENTITY: ProbeCacheIdentity = { key: "direct-url-fallback-case", stamp: "direct-url-fallback-stamp" };

// The stream's start instant, which setup takes from the pending entry. A fixed instant, because no row here completes a tune whose monitor would report it.
const STREAM_START_TIME = 1700000000000;

/**
 * Builds a stub page that records every navigation target and then rejects with the case's failure. The remaining members are the ones createPageWithCapture and
 * its disposer touch on a failing establishment.
 * @returns A stub page.
 */
function makeStubPage(): Page {

  return {

    close: async (): Promise<void> => { onClose(); },
    evaluate: async (): Promise<unknown> => undefined,
    evaluateOnNewDocument: async (): Promise<void> => { /* The injected video-selector helper needs no real document on a stub. */ },
    goto: async (url: string): Promise<void> => {

      gotoUrls.push(url);

      throw gotoFailure;
    },
    isClosed: (): boolean => false,

    // A document load waits through the page wait, which listens to the page while it runs; the stub delivers no events, so a load answers when its goto
    // does.
    mainFrame: (): unknown => ({ url: (): string => GUIDE_URL }),
    off: (): void => { /* The stub delivers no page events. */ },
    on: (): void => { /* The stub delivers no page events. */ },
    setBypassCSP: async (): Promise<void> => { /* Nothing to bypass on a stub. */ },
    url: (): string => GUIDE_URL
  } as unknown as Page;
}

// The injected browser-boundary collaborators. Capture initialization has to succeed for the establishment to reach navigation at all, so the acquisition hands
// back a plain Readable carrying the two capture controls - the capture session only ever destroys it on the unwind.
const deps: CreatePageWithCaptureDeps = {

  acquireCaptureStream: async (): Promise<CaptureStream> => Object.assign(new Readable({ read: (): void => { /* Nothing is read from the stub capture. */ } }),
    { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }), lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }),
      startSkewMs: Promise.resolve(0), stop: async (): Promise<void> => undefined, stopped: Promise.withResolvers<undefined>().promise,
      videoClock: Promise.resolve<VideoClock>({ latencyMs: 0, method: "bridge" }) }),

  // Every failure these rows drive happens past acquisition, where the verdict is started and never waited on, so the stub answers with no verdict. It counts
  // each hand-off, so the fallback row can read how many of its establishments handed a failure on.
  awaitCaptureVerdict: async (): Promise<null> => {

    verdictCalls++;

    return null;
  },
  emulateCaptureSurface: async (): Promise<PixelSize> => SURFACE,
  getCurrentBrowser: async (): Promise<Browser> => ({ newPage: async (): Promise<Page> => makeStubPage() } as unknown as Browser),
  installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
  installFullscreenWatch: async (): Promise<void> => { /* The fullscreen watch is not what this path measures. */ },
  installStreamPageLogging: (): void => { /* The page's event logging is not what this path measures. */ },
  openSharedWindowTab: async (): Promise<Page> => makeStubPage(),
  reaffirmCaptureSurface: async (): Promise<void> => { /* A failing establishment never reaches the re-affirmation. */ },
  startOverlayHandling: async (): Promise<void> => { /* No overlay poll matters on a failing establishment. */ },
  syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
};

/**
 * Builds the establishment options for one case, naming the HBO strategy so the coordinator's direct-URL resolution and invalidation both dispatch for real.
 * @param overrides - Per-case option overrides, typically skipDirectUrl.
 * @returns The options for createPageWithCapture.
 */
function makeOptions(overrides: { skipDirectUrl?: boolean } = {}): Parameters<typeof createPageWithCapture>[0] {

  const profile: ResolvedSiteProfile = makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector: "HBO" });

  return { bitrateMode: "variable", codecString: "avc1.64002A", profile, settings: makeStreamSettings(), signal: STREAM_SIGNAL, skipManifestInterception: true,
    surface: SURFACE, url: GUIDE_URL, ...overrides };
}

let dir: string;
let originalNavigationRetries: number;

before(async () => {

  originalNavigationRetries = CONFIG.streaming.maxNavigationRetries;

  // A single navigation attempt keeps the failure immediate rather than spending the retry ladder's backoff sleeps on a stub that will never succeed.
  CONFIG.streaming.maxNavigationRetries = 1;

  // Point the persisted lineup store at a temp directory so seeding a hint writes nothing into a real data directory.
  dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-direct-url-"));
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

  gotoFailure = new Error("navigation refused");
  gotoUrls = [];
  onClose = (): void => { /* Most rows only close the page. */ };
  verdictCalls = 0;

  // Reseed the hint each case, because a case that reaches the coordinator's eviction removes it.
  await persistProviderLineup("hbomax", [{ channelSelector: "HBO", name: "HBO", watchUrl: PERSISTED_WATCH_URL }]);
});

describe("createPageWithCapture - direct watch URL failure classification", () => {

  test("navigates to the persisted hint and throws the typed error when the failure is evidence against it", async () => {

    /* The cold-boot path the whole feature turns on: no live provider cache, a hint from an earlier session, and a navigation that fails on the page it reached.
     * The coordinator judges that evidence against the URL, so the hint is evicted and the failure leaves this function typed for the caller to retry.
     */
    await assert.rejects(createPageWithCapture(makeOptions(), deps), DirectUrlEstablishmentError, "a URL-evidence failure on a direct navigation is typed");

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "the establishment navigated to the persisted hint rather than the guide");
  });

  test("carries the original failure in both the cause and the message", async () => {

    /* The cause is what a caller that acts on the type would read. The message matters just as much, because the caller that does NOT act on the type - the tab
     * replacement handler - logs the message alone, and a wrapper that swallowed the reason would leave that path with less to go on than an untyped throw gave it.
     */
    const carriesOriginal = (error: unknown): boolean => {

      assert.ok(error instanceof DirectUrlEstablishmentError);
      assert.equal((error.cause as Error | undefined)?.message, "navigation refused");
      assert.ok(error.message.includes("navigation refused"));

      return true;
    };

    await assert.rejects(createPageWithCapture(makeOptions(), deps), carriesOriginal,
      "the original rejection travels with the typed error, in the cause and in the message");
  });

  test("rethrows raw when the page died under the establishment", async () => {

    /* The retention policy's other arm. A dead frame says nothing about whether the URL still resolves to the right channel, so the hint survives and there is
     * nothing to retry differently - the failure propagates exactly as it arrived.
     */
    gotoFailure = new Error("Attempted to use detached Frame '5D2393C3BF7A9BFEAB6C38D638EA01D8'");

    await assert.rejects(createPageWithCapture(makeOptions(), deps), (error: unknown) => {

      assert.ok(!(error instanceof DirectUrlEstablishmentError));
      assert.ok((error as Error).message.includes("detached Frame"));

      return true;
    }, "a page-death failure is not evidence against the URL, so it stays untyped");
  });

  test("skipDirectUrl never consults the resolver, navigates to the guide, and cannot produce the typed error", async (t) => {

    /* The branch behind the cannot-loop claim. With the resolution skipped, the strategy's own resolver is never called and no direct URL exists, so the catch's
     * typed arm is unreachable no matter how the establishment fails. The hint is deliberately left in place, which is what makes this assertion non-vacuous: a
     * regression that ignored the resolver's answer instead of skipping the resolution would still navigate to the hint and still type its failure.
     */
    const strategy = getProviderBySlug("hbomax")?.strategy;

    assert.ok(strategy?.resolveDirectUrl, "the HBO strategy publishes a resolveDirectUrl hook");

    const resolve = t.mock.method(strategy as Required<Pick<typeof strategy, "resolveDirectUrl">>, "resolveDirectUrl",
      async (): Promise<null> => Promise.resolve(null));

    await assert.rejects(createPageWithCapture(makeOptions({ skipDirectUrl: true }), deps), (error: unknown) => {

      assert.ok(!(error instanceof DirectUrlEstablishmentError));
      assert.equal((error as Error).message, "navigation refused");

      return true;
    }, "a skipped resolution cannot produce a direct-URL failure");

    assert.equal(resolve.mock.calls.length, 0, "the strategy's resolver is never consulted");
    assert.deepEqual(gotoUrls, [GUIDE_URL], "the establishment navigated to the guide even though a hint was available");
  });

  test("rethrows a profile screen's error raw after one load, unwarned, and keeps the persisted hint", async (t) => {

    /* A navigator that enters its site through a profile screen meets the pass's error inside the navigation closure. A second navigation attempt would meet the
     * same screen, so the closure lets the error through unretried and unwarned, and the cache coordinator keeps the hint the screen said nothing about. The row
     * allows the closure a second attempt, which is what makes the single load an observation of the pass-through rather than of the suite's one-attempt setting.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const originalRetries = CONFIG.streaming.maxNavigationRetries;

    CONFIG.streaming.maxNavigationRetries = 2;

    try {

      const screenError = new ProfilePickerError("HBO Max's profile selection screen stayed open after its first profile was chosen.");

      gotoFailure = screenError;

      await assert.rejects(createPageWithCapture(makeOptions(), deps), (error: unknown) => error === screenError, "the pass's error leaves raw, untyped");

      assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "one load, with no second navigation attempt");
      assert.ok(!warn.mock.calls.some((call) => String(call.arguments[0]).startsWith("Attempt ")), "and no attempt warning");
      assert.equal(getPersistedWatchUrl("hbomax", "HBO"), PERSISTED_WATCH_URL, "the persisted hint is kept");
    } finally {

      CONFIG.streaming.maxNavigationRetries = originalRetries;
    }
  });

  test("rethrows a stream limit raw and keeps the persisted hint, which the screen said nothing about", async () => {

    // The limit screen stands in front of every URL on the service, so the failure is no evidence against the hint, and it leaves the establishment untyped.
    const limitError = new StreamLimitError("HBO Max");

    gotoFailure = limitError;

    await assert.rejects(createPageWithCapture(makeOptions(), deps), (error: unknown) => error === limitError, "the limit leaves raw, untyped");

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "one load, of the hint");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), PERSISTED_WATCH_URL, "the persisted hint is kept");
  });

  test("a page wait's give-up, raw or as the navigate lapse carrying it, is evidence against the URL and evicts the hint", async () => {

    // A tune whose load stalled or ran out its ceiling reached a page that never became the channel, which says as much about the URL as a refused load does.
    const profile = makeOptions().profile;
    const giveUp = new PageWaitError({ describe: "the page at " + PERSISTED_WATCH_URL + " to load", elapsedMs: 11000, kind: "stalled", lastActivity: null,
      windowMs: 11000 });

    assert.equal(invalidateDirectUrl(profile, new TimeLimitError("The page did not finish loading within 52 seconds: " + giveUp.message, { cause: giveUp })), true,
      "the navigate lapse blames the URL");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), null, "and evicts the persisted hint");

    await persistProviderLineup("hbomax", [{ channelSelector: "HBO", name: "HBO", watchUrl: PERSISTED_WATCH_URL }]);

    assert.equal(invalidateDirectUrl(profile, giveUp), true, "the give-up itself, as the recovery re-tune meets it, blames the URL too");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), null, "and evicts the hint the same way");
  });
});

describe("the cached direct URL when the tune's stream ends its wait", () => {

  /* A stream that ends while its tune waits rejects the wait with the reason its signal aborts with, an AbortError since the stream's termination names none,
   * and that says nothing about the URL the tune was on. The stub navigation rejects with that same reason, standing in for a wait the stream ended on the
   * cached URL. Each row spies on the strategy's own invalidation, which evicts the live cache entry, and reads the persisted hint from the store.
   */
  const abortedStreamReason = (): Error => {

    const stream = new AbortController();

    stream.abort();

    return stream.signal.reason as Error;
  };

  test("a first tune keeps the live entry and the persisted hint, and its failure leaves raw", async (t) => {

    const strategy = getProviderBySlug("hbomax")?.strategy;

    assert.ok(strategy?.invalidateDirectUrl, "the HBO strategy publishes an invalidateDirectUrl hook");

    const invalidate = t.mock.method(strategy as Required<Pick<typeof strategy, "invalidateDirectUrl">>, "invalidateDirectUrl");

    gotoFailure = abortedStreamReason();

    await assert.rejects(createPageWithCapture(makeOptions(), deps), (error: unknown) => {

      assert.ok(!(error instanceof DirectUrlEstablishmentError), "untyped, with no guide fallback to drive");
      assert.equal((error as Error).name, "AbortError", "carrying the stream's own reason");

      return true;
    }, "the stream's reason leaves the first tune raw");

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "after the one load, on the cached URL");
    assert.equal(invalidate.mock.calls.length, 0, "the live entry is kept");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), PERSISTED_WATCH_URL, "and so is the persisted hint");
  });

  test("a registered stream stopped with no reason while its video wait on the cached URL runs keeps them too", async (t) => {

    /* The tune runs under its registered stream, so its video wait listens to the stream's own signal. The cached URL loads, the video never shows, and the stream
     * is stopped as stream teardown stops it, naming no reason, so the wait ends with the platform's AbortError, which says nothing about the URL.
     */
    const strategy = getProviderBySlug("hbomax")?.strategy;

    assert.ok(strategy?.invalidateDirectUrl, "the HBO strategy publishes an invalidateDirectUrl hook");

    const invalidate = t.mock.method(strategy as Required<Pick<typeof strategy, "invalidateDirectUrl">>, "invalidateDirectUrl");
    const stream = new AbortController();
    const videoWaits: string[] = [];
    const page = Object.assign(makeStubPage(), {

      goto: async (url: string): Promise<null> => {

        gotoUrls.push(url);

        return null;
      },
      waitForSelector: async (selector: string): Promise<never> => {

        videoWaits.push(selector);

        return Promise.withResolvers<never>().promise;
      }
    });

    registerAbortController("cached-url-stream", stream);
    t.after(() => { unregisterAbortController("cached-url-stream"); });

    const tune = runWithStreamContext({ streamId: "cached-url-stream" }, async () => createPageWithCapture({ ...makeOptions(), signal: stream.signal },
      { ...deps, openSharedWindowTab: async (): Promise<Page> => page }));

    void tune.catch(() => { /* Read below. */ });
    await waitUntil(() => videoWaits.length > 0, { description: "the tune to reach its video wait on the cached URL" });
    stream.abort();

    await assert.rejects(tune, { name: "AbortError" }, "the tune leaves on the stream's own reason");

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "after the one load, on the cached URL");
    assert.equal(invalidate.mock.calls.length, 0, "the live entry is kept");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), PERSISTED_WATCH_URL, "and so is the persisted hint");
  });

  test("the monitor's re-tune keeps them as well, while a page wait's give-up on the cached URL still evicts both", async (t) => {

    // The re-tune falls back to the guide after a cached attempt that failed, which the stub refuses with the same failure, so each tune rejects.
    t.mock.method(LOG, "warn", () => { /* The fallback's warning is not what these rows read. */ });

    const strategy = getProviderBySlug("hbomax")?.strategy;

    assert.ok(strategy?.invalidateDirectUrl, "the HBO strategy publishes an invalidateDirectUrl hook");

    const invalidate = t.mock.method(strategy as Required<Pick<typeof strategy, "invalidateDirectUrl">>, "invalidateDirectUrl");
    const profile = makeOptions().profile;

    gotoFailure = abortedStreamReason();

    await assert.rejects(tuneToChannel(makeStubPage(), GUIDE_URL, profile), { name: "AbortError" }, "the stream's reason leaves the re-tune");

    assert.equal(gotoUrls[0], PERSISTED_WATCH_URL, "whose first load was the cached URL");
    assert.equal(invalidate.mock.calls.length, 0, "the live entry is kept");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), PERSISTED_WATCH_URL, "and so is the persisted hint");

    gotoFailure = new PageWaitError({ describe: "the page at " + PERSISTED_WATCH_URL + " to load", elapsedMs: 11000, kind: "stalled", lastActivity: null,
      windowMs: 11000 });
    gotoUrls = [];

    await assert.rejects(tuneToChannel(makeStubPage(), GUIDE_URL, profile), { name: "PageWaitError" }, "a window lapse leaves the re-tune too");

    assert.equal(gotoUrls[0], PERSISTED_WATCH_URL, "after the same first load");
    assert.equal(invalidate.mock.calls.length, 1, "and that lapse evicts the live entry");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), null, "and the persisted hint");
  });
});

describe("setupStream - the guide fallback", () => {

  /**
   * Builds the validator each fallback row's rejection must pass: the setup error setupStream raises for a failure that is not capture infrastructure, status 500,
   * carrying the failure the row drove as its cause. A row whose tune failed some other way - an invalid URL's 400, a thrown TypeError - fails the validator.
   * @param cause - Text the setup error's cause must carry.
   * @returns The validator.
   */
  const isSetupFailure = (cause: string): ((error: unknown) => boolean) => (error: unknown): boolean => {

    assert.ok(error instanceof StreamSetupError);
    assert.equal(error.statusCode, 500);
    assert.ok((error.cause as Error | undefined)?.message.includes(cause) ?? false);

    return true;
  };

  test("retries once through the guide after a typed direct-URL failure", async () => {

    /* The whole point of typing the error: the first attempt burns the stale hint, and rather than handing the client a failed request, the tune gets the one
     * guide attempt it would have had if the hint had never existed. The navigation list is the assertion - two attempts, the hint then the guide - so removing the
     * fallback leaves a single entry. The typed attempt classifies nothing, so across both establishments exactly one failure, the guide's, reaches the verdict.
     */
    using stream = registerStreamController("direct-url-fallback");

    await assert.rejects(setupStream({ attemptStartedAt: STREAM_START_TIME, bitrateMode: "variable", channelSelector: "HBO", codecString: "avc1.64002A",
      numericStreamId: 9421, probeIdentity: PROBE_IDENTITY, settings: makeStreamSettings(), settledAttempts: [], signal: stream.controller.signal,
      startTime: STREAM_START_TIME, streamId: "direct-url-fallback", surface: SURFACE, url: GUIDE_URL },
    (): void => { /* No circuit break here. */ }, deps),
    isSetupFailure("navigation refused"), "the fallback's own failure surfaces to the caller");

    assert.deepEqual(gotoUrls, [ PERSISTED_WATCH_URL, GUIDE_URL ], "exactly two establishments ran: the hint, then the guide");
    assert.equal(verdictCalls, 1, "and only the guide attempt's failure was handed to the capture verdict");
  });

  test("does not retry when the failure was not evidence against the URL", async () => {

    // A page-death failure rethrows raw from the establishment, so the fallback's instanceof gate declines it and the tune fails on its first attempt with no
    // guide retry, since a page death is no evidence against the URL.
    gotoFailure = new Error("Attempted to use detached Frame '5D2393C3BF7A9BFEAB6C38D638EA01D8'");

    using stream = registerStreamController("direct-url-fallback");

    await assert.rejects(setupStream({ attemptStartedAt: STREAM_START_TIME, bitrateMode: "variable", channelSelector: "HBO", codecString: "avc1.64002A",
      numericStreamId: 9421, probeIdentity: PROBE_IDENTITY, settings: makeStreamSettings(), settledAttempts: [], signal: stream.controller.signal,
      startTime: STREAM_START_TIME, streamId: "direct-url-fallback", surface: SURFACE, url: GUIDE_URL },
    (): void => { /* No circuit break here. */ }, deps),
    isSetupFailure("detached Frame"), "the untyped failure surfaces to the caller");

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "only the first establishment ran");
  });

  test("makes no guide attempt after a profile screen's error", async () => {

    // The guide route enters the site through the same screen, so the raw error the establishment rethrows meets no fallback.
    const originalRetries = CONFIG.streaming.maxNavigationRetries;

    CONFIG.streaming.maxNavigationRetries = 2;

    try {

      gotoFailure = new ProfilePickerError("HBO Max's profile selection screen stayed open after its first profile was chosen.");

      using stream = registerStreamController("direct-url-fallback");

      await assert.rejects(setupStream({ attemptStartedAt: STREAM_START_TIME, bitrateMode: "variable", channelSelector: "HBO", codecString: "avc1.64002A",
        numericStreamId: 9421, probeIdentity: PROBE_IDENTITY, settings: makeStreamSettings(), settledAttempts: [], signal: stream.controller.signal,
        startTime: STREAM_START_TIME, streamId: "direct-url-fallback", surface: SURFACE, url: GUIDE_URL }, (): void => { /* No circuit break here. */ }, deps),
      isSetupFailure("stayed open"),
      "the pass's error surfaces to the caller");

      assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "only the first establishment ran, with one load");
    } finally {

      CONFIG.streaming.maxNavigationRetries = originalRetries;
    }
  });

  test("makes no guide attempt after a stream limit, answering the limit's back-off", async () => {

    // The guide route meets the same limit screen, so the raw limit the establishment rethrows meets no fallback.
    const limitError = new StreamLimitError("HBO Max");

    gotoFailure = limitError;

    using stream = registerStreamController("direct-url-fallback");

    await assert.rejects(setupStream({ attemptStartedAt: STREAM_START_TIME, bitrateMode: "variable", channelSelector: "HBO", codecString: "avc1.64002A",
      numericStreamId: 9421, probeIdentity: PROBE_IDENTITY, settings: makeStreamSettings(), settledAttempts: [], signal: stream.controller.signal,
      startTime: STREAM_START_TIME, streamId: "direct-url-fallback", surface: SURFACE, url: GUIDE_URL },
    (): void => { /* No circuit break here. */ }, deps), (error: unknown) => {

      assert.ok(error instanceof StreamSetupError);
      assert.equal(error.statusCode, 503);
      assert.equal(error.cause, limitError);

      return true;
    }, "the limit surfaces to the caller as its back-off");

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "only the first establishment ran, with one load");
    assert.equal(getPersistedWatchUrl("hbomax", "HBO"), PERSISTED_WATCH_URL, "and the persisted hint is kept");
  });

  test("runs a single establishment when no direct URL was in play at all", async () => {

    // The ordinary guide tune. With no hint to resolve, usedDirectUrl is false, the catch's typed arm is never entered, and the fallback has nothing to decline.
    evictPersistedWatchUrl("hbomax", "HBO");

    using stream = registerStreamController("direct-url-fallback");

    await assert.rejects(setupStream({ attemptStartedAt: STREAM_START_TIME, bitrateMode: "variable", channelSelector: "HBO", codecString: "avc1.64002A",
      numericStreamId: 9421, probeIdentity: PROBE_IDENTITY, settings: makeStreamSettings(), settledAttempts: [], signal: stream.controller.signal,
      startTime: STREAM_START_TIME, streamId: "direct-url-fallback", surface: SURFACE, url: GUIDE_URL },
    (): void => { /* No circuit break here. */ }, deps),
    isSetupFailure("navigation refused"), "the guide failure surfaces to the caller");

    assert.deepEqual(gotoUrls, [GUIDE_URL], "a tune with no hint makes exactly one attempt");
  });

  test("stops before the guide attempt when the stream is terminated during the first one", async () => {

    /* The first attempt's typed failure can arrive after the stream was terminated, from a step the stream's signal does not end. The termination here lands
     * after the navigation's failure was raised against the hint, as the first establishment's unwind closes its page, aborting and releasing the stream's
     * controller the way terminateStream does; the fallback reads the aborted signal and stops, so the guide is never navigated to and the abort is the tune's
     * failure.
     */
    const streamId = "direct-url-fallback-terminated";
    let termination: AbortSignal | undefined;

    using stream = registerStreamController(streamId);

    onClose = (): void => {

      const controller = getAbortController(streamId);

      termination = controller?.signal;
      controller?.abort();
      unregisterAbortController(streamId);
    };

    await assert.rejects(setupStream({ attemptStartedAt: STREAM_START_TIME, bitrateMode: "variable", channelSelector: "HBO", codecString: "avc1.64002A",
      numericStreamId: 9422, probeIdentity: PROBE_IDENTITY, settings: makeStreamSettings(), settledAttempts: [], signal: stream.controller.signal,
      startTime: STREAM_START_TIME, streamId, surface: SURFACE, url: GUIDE_URL },
    (): void => { /* No circuit break here. */ }, deps), (error: unknown) => {

      assert.ok(error instanceof StreamSetupError);
      assert.ok(termination !== undefined);
      assert.equal(error.cause, termination.reason);

      return true;
    }, "the stream's abort is the tune's failure");

    assert.deepEqual(gotoUrls, [PERSISTED_WATCH_URL], "only the first attempt navigated, and the guide attempt never ran");
  });

  test("stops at the capture verdict's wait when the stream is terminated while its capture start is pending", async () => {

    /* The establishment carries the stream's own termination signal, and the capture verdict's wait is where a pending start meets it. The start holds until the
     * row has terminated the stream, aborting and releasing its controller the way terminateStream does, and then Chrome refuses it. The refusal hands its error
     * to a verdict whose probe is still running, and the wait ends with the stream's abort rather than holding for a verdict that would start a second
     * establishment. The start itself runs under the capture lock's signal, which no termination reaches, so the abort the tune fails with came through the
     * signal setupStream handed the establishment.
     */
    const streamId = "direct-url-fallback-verdict";
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const entered = Promise.withResolvers<void>();
    const held = Promise.withResolvers<CaptureStream>();
    const startSignals: AbortSignal[] = [];

    let verdicts = 0;

    const rowDeps: CreatePageWithCaptureDeps = {

      ...deps,

      // The first start holds for the row; a second, which only a verdict that went on waiting could ask for, is refused at once.
      acquireCaptureStream: async (_page: Page, _options: CaptureStreamOptions, context: AcquireCaptureStreamContext): Promise<CaptureStream> => {

        startSignals.push(context.signal);
        entered.resolve();

        return (startSignals.length === 1) ? held.promise : Promise.reject(new Error(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE + "."));
      },

      // A probe still running when the refusal arrives, whose verdict would retry the start.
      awaitCaptureVerdict: async (): Promise<CaptureProbeOutcome> => {

        verdicts++;

        await immediate();

        return { kind: "captured" };
      }
    };

    using stream = registerStreamController(streamId);

    const setup = setupStream({ attemptStartedAt: STREAM_START_TIME, bitrateMode: "variable", channelSelector: "HBO", codecString: "avc1.64002A",
      numericStreamId: 9423, probeIdentity: PROBE_IDENTITY, settings: makeStreamSettings(), settledAttempts: [], signal: stream.controller.signal,
      startTime: STREAM_START_TIME, streamId, surface: SURFACE, url: GUIDE_URL },
    (): void => { /* No circuit break here. */ }, rowDeps);

    // Observed at once, so the rejection is never an unhandled one; the assertion below reads the same promise.
    void setup.catch(() => { /* Read by the assertion below. */ });

    await entered.promise;

    const controller = getAbortController(streamId);
    const termination = controller?.signal;

    controller?.abort();
    unregisterAbortController(streamId);
    held.reject(new Error(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE + "."));

    await assert.rejects(setup, (error: unknown) => {

      assert.ok(error instanceof StreamSetupError);
      assert.ok(termination !== undefined);
      assert.equal(error.cause, termination.reason);

      return true;
    }, "the stream's abort is the tune's failure");

    assert.equal(startSignals.length, 1, "exactly one start, with no second establishment after the verdict");
    assert.equal(verdicts, 1, "the refusal was handed to the verdict, whose wait the abort ended");
    assert.equal(startSignals[0]?.aborted, false, "and the start's own signal is the capture lock's, which the termination never reaches");
  });
});
