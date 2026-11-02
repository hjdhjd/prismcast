/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.tabReplacement.test.ts: Tests for the two-phase tab replacement handler in hls.ts.
 *
 * The whole point of the design is what happens to the EXISTING pipeline while a replacement is being built, so these rows drive the real handler and assert
 * against the real registry: the outgoing capture session records its disposals, the outgoing page records its close, and every row that expects the recording to
 * survive says so by asserting those counts are zero. A row that only checked the handler's return value would pass just as happily against a handler that tore
 * the stream down first.
 *
 * The handler reaches the establishment through its injected TabReplacementDeps, so a substituted createPageWithCapture stands in for a Chrome tune - which is
 * also what lets a row complete the fresh recording at a chosen moment, before or after the swap, and read what the handler and the registry make of it, or
 * terminate the stream while the establishment is still running.
 */
import type { CreatePageWithCaptureOptions, CreatePageWithCaptureResult } from "./setup.ts";
import type { FMP4SegmenterResult, SegmentHistory, SegmenterContinuity } from "./fmp4Segmenter.ts";
import { LOG, registerAbortController, unregisterAbortController } from "../utils/index.ts";
import type { ResolvedEncoder, VideoClock } from "../capture/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getStream, makePendingCaptureIdentity, registerStream, unregisterStream } from "./registry.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { CaptureStream } from "../browser/index.ts";
import { EventEmitter } from "node:events";
import type { Nullable } from "../types/index.ts";
import type { Page } from "puppeteer-core";
import type { StreamRegistryEntry } from "./registry.ts";
import type { TabReplacementDeps } from "./hls.ts";
import assert from "node:assert/strict";
import { createCaptureSession } from "./captureSession.ts";
import { createTabReplacementHandler } from "./hls.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeRegistryEntry } from "./registry.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import { snapshotStreamSettings } from "../config/streamSettings.ts";

/**
 * A capture session that records its own teardown. Every row's real question is how many times a given pipeline was disposed, so the count is the fixture's
 * whole purpose; attachSegmenter records what was wired to it, which is how a row reads the seed the new segmenter was built with.
 */
interface RecordingSession extends CaptureSession {

  // How many times dispose() has been called on this session.
  readonly disposals: () => number;

  // The segmenter attachSegmenter received, or null before one was wired.
  readonly attached: () => Nullable<FMP4SegmenterResult>;
}

/**
 * Builds a capture session double that counts its disposals and remembers what was attached to it.
 * @param options - The double's scripted parts.
 * @param options.encoder - The encoder the session's capture resolved, a frozen variable-rate hardware encoder unless a row states its own.
 * @param options.onAttach - Invoked as attachSegmenter runs, so a row can observe the exact instant of the wire-up.
 * @returns The recording session.
 */
function makeRecordingSession(options: { encoder?: ResolvedEncoder; onAttach?: () => void } = {}): RecordingSession {

  const { encoder = Object.freeze({ bitrateMode: "variable", hardware: true }), onAttach } = options;

  let attached: Nullable<FMP4SegmenterResult> = null;
  let disposals = 0;

  const dispose = (): void => { disposals++; };

  return {

    attachSegmenter: (segmenter: FMP4SegmenterResult): void => {

      attached = segmenter;
      onAttach?.();
    },
    attached: (): Nullable<FMP4SegmenterResult> => attached,
    disposals: (): number => disposals,
    dispose,
    disposed: false,
    encoder,
    end: new AbortController().signal,
    ended: false,
    fault: (): void => { /* No row faults this double's pipeline. */ },
    lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }),
    segmenter: null,
    videoRate: null,
    [Symbol.dispose]: dispose
  };
}

// The segment history the outgoing segmenter hands over: a marker, a measured duration and a production instant at index 5, and a pruned count of 2.
const OUTGOING_HISTORY: SegmentHistory = {

  discontinuityIndices: new Set([5]),
  prunedDiscontinuityCount: 2,
  segmentDurations: new Map([[ 5, 2.6 ]]),
  segmentTimestamps: new Map([[ 5, 1700000000000 ]])
};

/**
 * Builds a segmenter double whose continuity snapshot is read live from the supplied counter, so a row can advance the sequence between the moment the
 * replacement starts and the moment it swaps - which is the only way to tell a snapshot taken at the swap from one taken at the top.
 * @param readIndex - Supplies the segment index the snapshot reports at the moment it is called.
 * @returns The segmenter double plus the count of snapshot reads it served.
 */
function makeOutgoingSegmenter(readIndex: () => number): { segmenter: FMP4SegmenterResult; snapshots: () => number } {

  let snapshots = 0;

  const segmenter = {

    getContinuitySnapshot: (): SegmenterContinuity => {

      snapshots++;

      return {

        initialTrackTimestamps: new Map<number, bigint>([[ 1, 90000n ]]),
        previousInitSegment: null,
        priorSegmentHistory: OUTGOING_HISTORY,
        priorSessionStats: { malformedMoofCount: 0, syncSpreadCount: 0, syncSpreadEpisodeCount: 0, syncSpreadMaxMs: 0, syncSpreadMinMs: 0, syncSpreadSumMs: 0,
          tabReplacementCount: 4 },
        startingInitVersion: 7,
        startingSegmentIndex: readIndex()
      };
    },
    pipe: (): void => { /* Nothing consumes this double's output. */ },
    stop: (): void => { /* The recording session's dispose is what the rows count. */ }
  } as unknown as FMP4SegmenterResult;

  return { segmenter, snapshots: (): number => snapshots };
}

/**
 * A page double that records whether it was closed. The outgoing page staying open is the visible half of "the recording survived", so every row that expects
 * survival reads this.
 * @returns The page double plus its close count.
 */
function makePageDouble(): { closes: () => number; page: Page } {

  let closes = 0;
  let closed = false;

  const page = {

    close: async (): Promise<void> => {

      closes++;
      closed = true;
    },
    isClosed: (): boolean => closed
  } as unknown as Page;

  return { closes: (): number => closes, page };
}

// The stream every row builds on: a registered entry in capture mode whose pipeline is a recording session with a live outgoing segmenter attached.
let entry: StreamRegistryEntry;
let oldSession: RecordingSession;
let oldPage: { closes: () => number; page: Page };
let outgoing: { segmenter: FMP4SegmenterResult; snapshots: () => number };
let outgoingIndex: number;

// The pages the injected unregisterManagedPage was asked to release, in call order.
let unregistered: Page[];

// The stream's termination controller, registered under the entry the handler serves when the handler is built, the way setupStream registers a stream's before it
// builds its replacement handler. A row aborts it to stand in for terminateStream.
let streamTermination: AbortController;

beforeEach(() => {

  outgoingIndex = 100;
  outgoing = makeOutgoingSegmenter(() => outgoingIndex);
  oldSession = makeRecordingSession();
  oldPage = makePageDouble();
  unregistered = [];

  // The recording session reports the outgoing segmenter through the same member production reads it through.
  Object.defineProperty(oldSession, "segmenter", { get: (): FMP4SegmenterResult => outgoing.segmenter });

  entry = makeRegistryEntry({

    identity: { ...makePendingCaptureIdentity(), captureCodec: "HEVC", captureSession: oldSession, hardwareAccelerated: true },
    page: oldPage.page
  });

  registerStream(entry);
});

afterEach(() => {

  unregisterAbortController(entry.streamIdStr);
  unregisterStream(entry.id);
});

/**
 * Builds the handler under test with a substituted establishment, registering the stream's termination controller under the entry the handler serves, because the
 * handler reads the stream's signal at its entry and treats a stream without one as ended.
 * @param establish - Stands in for createPageWithCapture; receives the same options the real one would.
 * @returns The handler.
 */
function makeHandler(establish: TabReplacementDeps["createPageWithCapture"]): () => Promise<Nullable<unknown>> {

  const deps: TabReplacementDeps = {

    createPageWithCapture: establish,
    unregisterManagedPage: (page: Page): void => { unregistered.push(page); }
  };

  streamTermination = new AbortController();
  registerAbortController(entry.streamIdStr, streamTermination);

  return createTabReplacementHandler(entry.id, "tab-test", "https://replacement.test/watch", makeProfile(), deps);
}

/**
 * A successful establishment plus the recording handles behind it, so a row can read what happened to the fresh resources as well as to the outgoing ones.
 */
interface Establishment {

  // The fresh page, and how many times it was closed.
  readonly newPage: { closes: () => number; page: Page };

  // The fresh capture pipeline, and what it recorded.
  readonly newSession: RecordingSession;

  // The result the substituted establishment hands back.
  readonly result: CreatePageWithCaptureResult;
}

/**
 * Builds a successful establishment result around a fresh recording session and page.
 * @param options - Forwarded to the new session: the encoder its capture resolved, and the hook a row observes the wire-up instant through.
 * @returns The establishment result plus the recording handles behind it.
 */
function makeEstablishment(options: { encoder?: ResolvedEncoder; onAttach?: () => void } = {}): Establishment {

  const newSession = makeRecordingSession(options);
  const newPage = makePageDouble();

  return { newPage, newSession, result: { captureSession: newSession, context: newPage.page, directTune: false, manifestInterception: null,
    page: newPage.page } };
}

/**
 * An establishment whose capture session is the real one, over a capture stream double whose recording completes when a row says, so a row drives the session's
 * own ended signal rather than a scripted flag.
 */
interface LiveEstablishment {

  // Completes the fresh recording, the way its socket closing would.
  readonly complete: () => void;

  // How many times the fresh capture stream was destroyed, which is how the real session's disposal shows.
  readonly destroys: () => number;

  // The fresh page, and how many times it was closed.
  readonly newPage: { closes: () => number; page: Page };

  // The real capture session over the stream double.
  readonly newSession: CaptureSession;

  // The result the substituted establishment hands back.
  readonly result: CreatePageWithCaptureResult;
}

/**
 * Builds a successful establishment around a real capture session over a stream double that never emits data, the shape a replacement has before its swap.
 * @returns The establishment result plus the handles behind it.
 */
function makeLiveEstablishment(): LiveEstablishment {

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const stopped = Promise.withResolvers<void>();
  const stream = new EventEmitter();

  let destroyed = false;
  let destroys = 0;

  Object.assign(stream, {

    destroy: (): void => {

      destroys++;
      destroyed = true;
    },
    encoder: Object.freeze({ bitrateMode: "variable", hardware: true }),
    startSkewMs: Promise.withResolvers<number>().promise,
    stopped: stopped.promise,
    videoClock: Promise.withResolvers<VideoClock>().promise
  });
  Object.defineProperty(stream, "destroyed", { get: (): boolean => destroyed });

  const newSession = createCaptureSession({ rawCaptureStream: stream as unknown as CaptureStream });
  const newPage = makePageDouble();

  return { complete: (): void => { stopped.resolve(); }, destroys: (): number => destroys, newPage, newSession,
    result: { captureSession: newSession, context: newPage.page, directTune: false, manifestInterception: null, page: newPage.page } };
}

// Lets every promise continuation queued so far run, so a completed recording has reached its session.
async function settle(): Promise<void> {

  await new Promise<void>((resolve) => { setImmediate(resolve); });
}

describe("createTabReplacementHandler: the replacement builds before it tears down", () => {

  test("an establishment that fails leaves the existing capture running and the stream alive", async () => {

    /* The acceptance behaviour. A handler that disposed first would lose the recording whenever establishment fails, yet it would satisfy the return value and
     * the log line just as well, so the assertions that carry the weight are the counts: the outgoing pipeline was never disposed and the outgoing page was
     * never closed.
     */
    const handler = makeHandler(async (): Promise<CreatePageWithCaptureResult> => { throw new Error("Chrome refused to start the capture."); });

    const result = await handler();

    assert.equal(result, null, "the handler reports the miss");
    assert.equal(oldSession.disposals(), 0, "the outgoing capture pipeline was never disposed");
    assert.equal(oldPage.closes(), 0, "the outgoing page was never closed");
    assert.equal(getStream(entry.id)?.identity.mode, "capture", "the stream is still registered and still capturing");
    assert.equal((getStream(entry.id)?.identity as { captureSession: unknown }).captureSession, oldSession, "and still on its original pipeline");
  });

  test("a successful replacement swaps the pipeline, carries the codec label across and reads the acceleration off the fresh capture's encoder", async () => {

    // The fresh capture resolved no hardware encoder while the outgoing identity's mark reads hardware, so a swap that carried the outgoing mark reads another value.
    const establishment = makeEstablishment({ encoder: Object.freeze({ bitrateMode: "variable", hardware: false }) });
    const handler = makeHandler(async (): Promise<CreatePageWithCaptureResult> => establishment.result);

    assert.equal((getStream(entry.id)?.identity as { hardwareAccelerated: boolean }).hardwareAccelerated, true,
      "precondition: the outgoing identity's mark reads hardware");

    const result = await handler();

    assert.notEqual(result, null, "the handler reports success");
    assert.equal(oldSession.disposals(), 1, "the outgoing pipeline is disposed exactly once, at the swap");
    assert.equal(oldPage.closes(), 1, "and the outgoing page closed with it");

    const identity = getStream(entry.id)?.identity;

    assert.ok(identity, "the stream is still registered");
    assert.equal(identity.mode, "capture");
    assert.equal((identity as { captureSession: unknown }).captureSession, establishment.newSession, "the entry points at the new pipeline");
    assert.equal(identity.captureCodec, "HEVC", "a replacement changes the page, not the codec decision");
    assert.equal((identity as { hardwareAccelerated: boolean }).hardwareAccelerated, establishment.newSession.encoder.hardware,
      "the acceleration mark is the fresh capture's resolved encoder rather than the outgoing identity's");
  });

  test("the replacement capture is established at the entry's settings, not the running configuration's", async () => {

    /* A tab replacement establishes a fresh capture for a stream that is already running, so its bitrates and frame rate must be the ones the stream started
     * with. The entry here carries settings apart from the running configuration, so an establishment handed a fresh copy of the configuration, or the
     * configuration's own values, differs from what the stream registered with.
     */
    const settings = makeStreamSettings({ audioBitsPerSecond: 96000, frameRate: 50, monitorInterval: 1500, segmentDuration: 3, videoBitsPerSecond: 4000000 });

    unregisterStream(entry.id);
    entry = makeRegistryEntry({

      identity: { ...makePendingCaptureIdentity(), captureCodec: "HEVC", captureSession: oldSession, hardwareAccelerated: true },
      page: oldPage.page,
      settings
    });
    registerStream(entry);

    assert.notDeepEqual(settings, snapshotStreamSettings(CONFIG), "precondition: the entry's settings are apart from the running configuration");

    const establishment = makeEstablishment();
    const received: CreatePageWithCaptureOptions[] = [];
    const handler = makeHandler(async (options: CreatePageWithCaptureOptions): Promise<CreatePageWithCaptureResult> => {

      received.push(options);

      return establishment.result;
    });

    await handler();

    assert.equal(received.length, 1, "precondition: the replacement established exactly once");
    assert.equal(received[0]?.settings, entry.settings, "the establishment receives the entry's settings object itself");
  });

  test("the replacement capture is established at the entry's surface, codec and bitrate mode, not the running configuration's", async () => {

    /* A tab replacement re-declares the surface and re-encodes in the codec and the bitrate mode the stream started with, so the establishment is handed the
     * entry's own values. The entry here carries a fitted surface no preset has, a codec the running configuration's allowlist excludes and a constant mode the
     * running configuration does not ask for, while the running preset is 4K, so an establishment handed a fresh resolution of any of them differs from what
     * the stream registered with.
     */
    const originalCodecs = CONFIG.streaming.captureCodecs;
    const originalMode = CONFIG.streaming.videoBitrateMode;
    const originalPreset = CONFIG.streaming.qualityPreset;

    unregisterStream(entry.id);
    entry = makeRegistryEntry({

      bitrateMode: "constant",
      codec: "hevc",
      codecString: "hvc1.1.6.L93.B0",
      identity: { ...makePendingCaptureIdentity(), captureCodec: "HEVC", captureSession: oldSession, hardwareAccelerated: true },
      page: oldPage.page,
      surface: { height: 576, reason: "fitted", width: 1024 }
    });
    registerStream(entry);

    CONFIG.streaming.captureCodecs = ["h264"];
    CONFIG.streaming.qualityPreset = "4k";
    CONFIG.streaming.videoBitrateMode = "variable";

    try {

      const establishment = makeEstablishment();
      const received: CreatePageWithCaptureOptions[] = [];
      const handler = makeHandler(async (options: CreatePageWithCaptureOptions): Promise<CreatePageWithCaptureResult> => {

        received.push(options);

        return establishment.result;
      });

      await handler();

      assert.equal(received.length, 1, "precondition: the replacement established exactly once");
      assert.equal(received[0]?.surface, entry.surface, "the establishment receives the entry's surface object itself");
      assert.equal(received[0].codecString, entry.codecString, "and the entry's codec string");
      assert.equal(received[0].bitrateMode, "constant", "and the bitrate mode the entry carries");
    } finally {

      CONFIG.streaming.captureCodecs = originalCodecs;
      CONFIG.streaming.qualityPreset = originalPreset;
      CONFIG.streaming.videoBitrateMode = originalMode;
    }
  });

  test("the continuity seeding the new segmenter is read at the swap, not at the start", async () => {

    /* The outgoing segmenter keeps producing for the whole time the replacement page spends tuning, so its sequence advances across that window. The fixture
     * advances the index while the establishment is in flight; a handler that read continuity up front would seed 100 and rewind the playlist by fourteen
     * segments.
     */
    const establishment = makeEstablishment();

    const handler = makeHandler(async (): Promise<CreatePageWithCaptureResult> => {

      outgoingIndex = 114;

      return establishment.result;
    });

    await handler();

    assert.equal(outgoing.snapshots(), 1, "the continuity was read exactly once");

    const seeded = establishment.newSession.attached();

    assert.ok(seeded, "a segmenter was wired to the new pipeline");
    assert.equal(seeded.getSegmentIndex(), 114, "the new segmenter continues from where the outgoing one actually reached");
    assert.equal(seeded.getInitVersion(), 7, "and from the outgoing init version");
    assert.equal(seeded.getSessionStats().tabReplacementCount, 5, "the prior session's statistics carried across and counted this replacement");
  });

  test("the new segmenter seeds its segment history from the outgoing segmenter's, by value", async () => {

    // The successor lists the stream's earlier segments from the history its predecessor hands over at the swap, so before it produces anything its own snapshot
    // reports that history: equal in every field, and held in its own collections rather than the outgoing segmenter's.
    const establishment = makeEstablishment();
    const handler = makeHandler(async (): Promise<CreatePageWithCaptureResult> => establishment.result);

    await handler();

    const seeded = establishment.newSession.attached();

    assert.ok(seeded, "a segmenter was wired to the new pipeline");

    const history = seeded.getContinuitySnapshot().priorSegmentHistory;

    assert.deepEqual(history, OUTGOING_HISTORY, "the wired segmenter reports the outgoing history in every field");
    assert.notEqual(history.discontinuityIndices, OUTGOING_HISTORY.discontinuityIndices, "held in its own collections, not the outgoing segmenter's");
  });

  test("a second attempt after a failed one re-reads continuity from the still-live outgoing segmenter", async () => {

    /* The retry semantics the monitor depends on. Because the first attempt disposed nothing, the outgoing segmenter goes on producing, so the successful second
     * attempt must seed from where that still-live segmenter has reached. A handler that hoisted the continuity read into a closure would seed the stale earlier
     * index instead.
     */
    const establishment = makeEstablishment();
    let attempts = 0;

    const handler = makeHandler(async (): Promise<CreatePageWithCaptureResult> => {

      attempts++;
      outgoingIndex += 20;

      if(attempts === 1) {

        throw new Error("The first attempt could not establish.");
      }

      return establishment.result;
    });

    const first = await handler();

    assert.equal(first, null, "the first attempt reports the miss");
    assert.equal(oldSession.disposals(), 0, "and disposed nothing, which is what makes a second attempt worth making");
    assert.equal(outgoing.snapshots(), 0, "a failed attempt never even reads continuity");

    await handler();

    assert.equal(oldSession.disposals(), 1, "the second attempt is the one that swaps");
    assert.equal(establishment.newSession.attached()?.getSegmentIndex(), 140, "and seeds from the sequence the outgoing segmenter had actually reached by then");
  });

  test("the swap completes in one synchronous frame - nothing interleaves between the disposal and the entry write", async () => {

    /* The structural guarantee, read behaviourally. A microtask queued at the instant the new segmenter is attached is the earliest anything else could possibly
     * run; if the swap is synchronous it cannot run until the whole swap is done, so it observes the finished state. An await introduced anywhere inside the swap
     * lets it observe a stream whose old pipeline is gone and whose new one is not installed yet - which is precisely the window where two segmenters could write
     * one playlist.
     */
    let observedAtMicrotask: unknown = "the microtask never ran";
    let observedMode: unknown = null;

    const establishment = makeEstablishment({ onAttach: () => {

      queueMicrotask(() => {

        const identity = getStream(entry.id)?.identity;

        observedMode = identity?.mode;
        observedAtMicrotask = (identity as { captureSession: unknown } | undefined)?.captureSession;
      });
    } });

    const handler = makeHandler(async (): Promise<CreatePageWithCaptureResult> => establishment.result);

    await handler();

    assert.equal(observedMode, "capture", "the earliest interleaving point already sees a capture identity");
    assert.equal(observedAtMicrotask, establishment.newSession, "and already sees the new pipeline installed - the swap never yielded midway");
  });
});

describe("createTabReplacementHandler: a replacement recording that dies is read by phase", () => {

  test("a recording that dies before the swap discards the fresh resources and leaves the existing pipeline untouched", async () => {

    /* The hazard the two-phase order creates: the replacement recording can die while the tune is still running, before anything reads its stream, so its
     * stream never ends. Before the swap the stream is the OLD one, which is healthy - so the death must be absorbed, read off the fresh session's ended flag,
     * which the recording's own completion sets. The fresh page and capture are then discarded, which is asserted because leaking them would leave a Chrome tab
     * and a recording behind on every pre-swap death.
     */
    const establishment = makeLiveEstablishment();

    const handler = makeHandler(async (): Promise<CreatePageWithCaptureResult> => {

      establishment.complete();
      await settle();

      return establishment.result;
    });

    const result = await handler();

    assert.equal(result, null, "the attempt is abandoned");
    assert.equal(oldSession.disposals(), 0, "the outgoing pipeline is untouched");
    assert.equal(oldPage.closes(), 0, "as is the outgoing page");
    assert.equal(getStream(entry.id)?.identity.mode, "capture", "the stream is still registered");
    assert.equal((getStream(entry.id)?.identity as { captureSession: unknown }).captureSession, oldSession, "and still served by the outgoing pipeline");
    assert.equal(establishment.destroys(), 1, "the fresh pipeline is disposed");
    assert.equal(establishment.newPage.closes(), 1, "and the fresh page is closed rather than leaked");
    assert.ok(unregistered.includes(establishment.newPage.page), "the fresh page is released from managed tracking on the way out");
  });

  test("a recording that dies after the swap is the stream's own death, read off the session the entry now holds", async () => {

    // The other polarity: once the swap has committed, the new pipeline IS the stream, so its recording dying is a real stream failure. The handler has nothing
    // left to absorb, and the session the entry now holds reads ended, which the monitor answers as a dead pipeline.
    const establishment = makeLiveEstablishment();
    const handler = makeHandler(async (): Promise<CreatePageWithCaptureResult> => establishment.result);

    const result = await handler();

    assert.notEqual(result, null, "the replacement committed");
    assert.equal(establishment.newSession.ended, false, "and nothing had died yet");

    establishment.complete();
    await settle();

    const identity = getStream(entry.id)?.identity as { captureSession: CaptureSession };

    assert.equal(identity.captureSession, establishment.newSession, "the entry holds the fresh session");
    assert.equal(identity.captureSession.ended, true, "which reads the recording's death for the monitor");
    assert.equal(establishment.destroys(), 0, "and the handler disposed nothing of the stream it now is");
  });
});

describe("createTabReplacementHandler: a stream terminated during its replacement", () => {

  test("an establishment that rejects once the stream's signal has aborted is noted at debug and returns null", async (t) => {

    /* The establishment is handed the stream's own termination signal, which ends it at its verdict wait or its next re-entry once the stream is terminated. The
     * substituted establishment stands in for the termination and the wait at once: it aborts the stream's controller the way terminateStream does and rejects
     * with the signal's reason, the way the bounded wait does. The stream's end is the termination's to log, so the handler notes it at debug and never warns
     * about a capture that continues.
     */
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const received: CreatePageWithCaptureOptions[] = [];
    const handler = makeHandler(async (options: CreatePageWithCaptureOptions): Promise<CreatePageWithCaptureResult> => {

      received.push(options);
      streamTermination.abort();

      throw options.signal.reason as Error;
    });

    const result = await handler();

    const endedLines = debug.mock.calls.filter((call) => (call.arguments[0] === "recovery:tab") &&
      String(call.arguments[1]).startsWith("The stream ended during its tab replacement"));

    assert.equal(received[0]?.signal, streamTermination.signal, "the establishment was handed the stream's own termination signal");
    assert.equal(result, null, "the handler reports no replacement");
    assert.equal(endedLines.length, 1, "the stream's end is noted once, at debug");
    assert.equal(warn.mock.calls.length, 0, "with no warning about a capture that continues");
    assert.equal(oldSession.disposals(), 0, "and the handler disposed nothing, the stream's pipeline being its termination's to tear down");
  });
});
