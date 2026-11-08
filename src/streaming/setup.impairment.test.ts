/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.impairment.test.ts: Setup-tier tests for what a tune does when the browser can no longer start captures. Two things are asserted here. The establishment
 * declares the purpose it needs the browser for, so the refusal happens at acquisition rather than after a page has been opened and a capture attempted. And the
 * refusal reaches the client as its own 503: quiet, because the alarm already fired once when the mark was recorded, and carrying a message that says the wait ends
 * at a periodic re-check or with the browser's own streams rather than with a cooldown - which is what distinguishes it from the governor's back-off, asserted here
 * beside it. The refusal starts no probe on its way out: the re-check runs on the restart tick, and the establishment's one hand-off offers the refusal to a
 * classifier that reads no capture-infrastructure failure in it.
 *
 * Everything runs through the CreatePageWithCaptureDeps collaborators the sibling setup.directUrlFallback.test.ts uses: the injected browser accessor rejects, so
 * no Chrome, no CDP, and no page are involved at all.
 */
import type { Browser, Page } from "puppeteer-core";
import { BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError } from "../browser/index.ts";
import { StreamSetupError, classifyTuneFailure, setupStream } from "./setup.ts";
import { after, before, beforeEach, describe, test } from "node:test";
import { mkdtemp, rm } from "node:fs/promises";
import type { BrowserPurpose } from "../browser/index.ts";
import type { CaptureStream } from "../browser/tabCapture.ts";
import type { CreatePageWithCaptureDeps } from "./setup.ts";
import { LOG } from "../utils/index.ts";
import type { PixelSize } from "../types/index.ts";
import type { ProbeCacheIdentity } from "../native/probe.ts";
import { Readable } from "node:stream";
import type { TestContext } from "node:test";
import type { VideoClock } from "../capture/index.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../config/paths.ts";
import { isCaptureInfrastructureError } from "./recovery.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import os from "node:os";
import path from "node:path";
import { registerStreamController } from "./registry.helpers.ts";

// A URL whose domain the profile layer already maps, so profile resolution settles locally instead of following redirects to discover a destination domain.
const STREAM_URL = "https://play.hbomax.com/channels";

// The probe-cache identity every case streams under. A stamp no classification was ever stored against means the cache lookup misses and nothing about encryption
// influences the path under test.
const PROBE_IDENTITY: ProbeCacheIdentity = { key: "capture-impairment-case", stamp: "capture-impairment-stamp" };

// The stream's start instant, which setup takes from the pending entry. A fixed instant, because no row here completes a tune whose monitor would report it.
const STREAM_START_TIME = 1700000000000;

// The stream's string id, which every case's stream registers its controller under.
const STREAM_ID = "capture-impairment-test";

/**
 * Builds the setup options every case tunes with: the pending entry's ids, settings, and start instant beside the probe identity and the URL.
 * @param signal - The stream's termination signal, from the controller the case registered for its stream.
 * @returns The options for setupStream.
 */
function makeSetupOptions(signal: AbortSignal): Parameters<typeof setupStream>[0] {

  return { attemptStartedAt: STREAM_START_TIME, bitrateMode: "variable", codecString: "avc1.64002A", numericStreamId: 9411, probeIdentity: PROBE_IDENTITY,
    settings: makeStreamSettings(), settledAttempts: [], signal, startTime: STREAM_START_TIME, streamId: STREAM_ID, surface: { height: 1080, width: 1920 },
    url: STREAM_URL };
}

// The impairment the refusing accessor reports, matching the shape a probe's verdict records.
const IMPAIRMENT = { reason: "Could not start video source", since: 0 };

// Every purpose the establishment asked the browser accessor for, in order. The list is what makes the declared purpose an observed fact rather than an assumption:
// a double that ignored its argument would leave this empty and prove nothing.
let purposes: BrowserPurpose[] = [];

// Every failure the establishment handed to the capture verdict, in order. A failed establishment hands its failure off once, a refusal included.
let handedOff: unknown[] = [];

/**
 * Builds the injected collaborators for one case, with a browser accessor that records the purpose it was asked for and then rejects with the case's error. The
 * remaining members are the ones createPageWithCapture would reach if the acquisition succeeded. Apart from the leading window sync, which runs before the browser
 * is acquired, none of them runs, because the acquisition refuses first.
 * @param failure - The rejection the browser accessor raises.
 * @returns The injected collaborators.
 */
function makeDeps(failure: Error): CreatePageWithCaptureDeps {

  return {

    acquireCaptureStream: async (): Promise<CaptureStream> => Object.assign(new Readable({ read: (): void => { /* Nothing is read from the stub capture. */ } }),
      { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }), lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }),
        startSkewMs: Promise.resolve(0), stop: async (): Promise<void> => undefined, stopped: Promise.withResolvers<undefined>().promise,
        videoClock: Promise.resolve<VideoClock>({ latencyMs: 0, method: "bridge" }) }),

    // The refusal lands at the browser accessor, before any capture is attempted, and leaves through the establishment's one hand-off; the stub records what it
    // is handed and answers with no verdict.
    awaitCaptureVerdict: async (error: unknown): Promise<null> => {

      handedOff.push(error);

      return null;
    },
    emulateCaptureSurface: async (): Promise<PixelSize> => ({ height: 1080, width: 1920 }),
    getCurrentBrowser: async (purpose: BrowserPurpose): Promise<Browser> => {

      purposes.push(purpose);

      throw failure;
    },
    installActivationHeal: async (): Promise<void> => { /* No page is ever created to heal. */ },
    installFullscreenWatch: async (): Promise<void> => { /* No page is ever created to watch. */ },
    installStreamPageLogging: (): void => { /* No page is ever created to log for. */ },

    openSharedWindowTab: async (): Promise<Page> => {

      throw new Error("No page is opened at all when the browser accessor refuses.");
    },
    reaffirmCaptureSurface: async (): Promise<void> => { /* No surface is ever acquired to re-affirm. */ },
    startOverlayHandling: async (): Promise<void> => { /* No page is ever created to poll. */ },
    syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
  };
}

/**
 * Captures LOG.error calls for the life of a test, returning the counter the assertions read. The refusal must be quiet: the alarm fired once when the mark was
 * recorded, so a per-request error on every retry would be the noise this branch exists to avoid.
 * @param t - The test context whose mock registry restores the method at test end.
 * @returns An object whose count field holds how many error lines were logged.
 */
function captureErrors(t: TestContext): { count: number } {

  const captured = { count: 0 };

  t.mock.method(LOG, "error", (): void => { captured.count++; });

  return captured;
}

// The temp directory the data directory points at, removed once every row has run.
let dir: string;

before(async () => {

  // Point the data directory at a temp directory so nothing this suite touches writes into a real one.
  dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-impairment-"));
  initializeDataDir(dir);
});

after(async () => {

  purposes = [];
  await rm(dir, { force: true, recursive: true });
});

beforeEach(() => {

  handedOff = [];
  purposes = [];
});

describe("setupStream - a browser that can no longer start captures", () => {

  test("acquires the browser for a capture and refuses the tune with the impairment message", async (t) => {

    /* The whole refusal path in one case: the establishment names the capture purpose, the supervisor's rejection travels out of createPageWithCapture untouched,
     * and setupStream's catch turns it into the 503 the client backs off on. The message is asserted as a literal rather than against a shared constant, because
     * what is being asserted is exactly the text a client reads. The hand-off assertions hold that a refused tune starts no probe, the re-check running on the
     * restart tick rather than from a tune: the establishment hands its one failure off, as it does at every step, and the classifier that decides whether the
     * production hand-off probes reads no capture-infrastructure failure in the refusal.
     */
    const errors = captureErrors(t);
    const refusal = new BrowserCaptureImpairedError(IMPAIRMENT);

    using stream = registerStreamController(STREAM_ID);

    await assert.rejects(setupStream(makeSetupOptions(stream.controller.signal), (): void => { /* No circuit break here. */ },
      makeDeps(refusal)), { constructor: StreamSetupError, statusCode: 503,
      userMessage: "The browser could not start a capture. It is re-checked periodically and will relaunch as soon as nothing is using it. Please retry shortly." },
    "the refusal reaches the caller as a 503 carrying the impairment message");

    assert.deepEqual(purposes, ["capture"], "the establishment declared the capture purpose, so the refusal landed before a page existed");
    assert.equal(errors.count, 0, "and the refusal logged no error, because the alarm already fired once at the mark");
    assert.deepEqual(handedOff, [refusal], "and handed the refusal to the capture verdict once");
    assert.equal(isCaptureInfrastructureError(refusal), false, "which reads no capture-infrastructure failure in it, so the production hand-off probes nothing");
  });

  test("keeps the recovering-capture-system message for a browser the relaunch governor is cooling", async (t) => {

    // The sibling branch, asserted beside it so the pair is proven distinct. A cooling governor ends on a clock, so its message says to retry shortly and nothing
    // about streams; collapsing the pair into one message would fail here.
    const errors = captureErrors(t);

    using stream = registerStreamController(STREAM_ID);

    await assert.rejects(setupStream(makeSetupOptions(stream.controller.signal), (): void => { /* No circuit break here. */ },
      makeDeps(new BrowserUnavailableError(0))), { constructor: StreamSetupError, statusCode: 503,
      userMessage: "The capture system is recovering. Please retry shortly." },
    "the governor's back-off keeps its own message");

    assert.deepEqual(purposes, ["capture"], "the establishment declared the capture purpose on this path too");
    assert.equal(errors.count, 0, "and it is quiet for the same reason");
  });

  test("refuses a tune whose launch a readiness loss superseded as the capture system recovering, a refusal a walk over sources stops on", async (t) => {

    // A superseded launch is the browser's state, as a cooling governor is, so the next source would meet it as well: the walk reads it as a refusal and ends there.
    const errors = captureErrors(t);

    using stream = registerStreamController(STREAM_ID);

    const failure = await setupStream(makeSetupOptions(stream.controller.signal), (): void => { /* No circuit break here. */ },
      makeDeps(new BrowserSupersededError())).then(() => null, (error: unknown) => error);

    assert.ok(failure instanceof StreamSetupError, "the superseded launch refuses the tune");
    assert.equal(failure.statusCode, 503);
    assert.equal(failure.userMessage, "The capture system is recovering. Please retry shortly.", "with the recovering message");
    assert.equal(errors.count, 0, "quietly");
    assert.deepEqual(classifyTuneFailure(failure), { kind: "stop", marks: false, phrase: "did not start playing", reason: "unplayed" },
      "and a walk stops on it, marking nothing");
  });
});
