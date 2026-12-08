/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureProbe.test.ts: Setup-tier tests for the capture probe the browser launch gate runs: verifyCaptureSystem and the attempt it repeats. The attempt
 * opens its page and declares the page's layout surface inside its own error handling, so an attempt whose emulation rejects is reported the way any failed
 * capture is: the page it opened is released and the gate goes on to its next attempt. The gate's rows drive it against stub browsers on a virtual clock that
 * carries every bound and the wait between attempts, so no Chrome is involved and no bound is waited out in real time: a browser whose pages reject the emulation,
 * and a browser launched through the capture launcher, whose worker double holds each attempt's start past the probe's bound before the row delivers that late
 * start's socket over the launch's own loopback server.
 *
 * The options every attempt acquires with are composed by probeCaptureOptions, which the attempt calls with the surface its page declared, so their rows read
 * the composition directly: the baseline codec's string whatever the GPU and the allowlist would decide for a stream, the probe's own fixed frame rate,
 * keyframe interval, bitrates and bitrate mode whatever the running configuration holds, and the track held to that surface.
 *
 * The mid-life probe a capture verdict runs judges its acquisition against the probe's bound, and its rows reach that bound through the verdict's production
 * collaborators, handed the launched browser double and a test clock of the row's own: the start is held while the clock advances and then answered with its
 * recording's socket, so the acquisition's measured span is the span the row advanced.
 *
 * The classifyCaptureProbeFailure block below them reads a mid-life probe's failure by its type.
 */

import type { Browser, Extension, Page, Target, WebWorker } from "puppeteer-core";
import { CaptureDeadlineError, CaptureTurnTimeoutError } from "./captureLock.ts";
import type { CaptureProbeOutcome, CaptureVerdictDeps } from "./captureProbe.ts";
import type { RecordingSettings, ResolvedEncoder } from "../../capture/index.ts";
import { TestClock, drainClock, settleUntil } from "homebridge-plugin-utils/testing";
import { classifyCaptureProbeFailure, defaultCaptureVerdictDeps, noteCaptureInfrastructureFailure, probeCaptureOptions, verifyCaptureSystem } from "./captureProbe.ts";
import { describe, test } from "node:test";
import { CAPTURE_PROBE_TIMEOUT_MESSAGE } from "./captureTurn.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { CaptureLaunchError } from "../../browser/chrome/browserAdapter.ts";
import { EventEmitter } from "node:events";
import { LOG } from "../../utils/index.ts";
import type { Nullable } from "../../types/index.ts";
import type { OpenSharedWindowTabContext } from "../../browser/window/tabs.ts";
import { SHARED_WINDOW_TOPOLOGY } from "../../browser/window/sharedWindow.ts";
import type { TestContext } from "node:test";
import { WebSocket } from "ws";
import assert from "node:assert/strict";
import { getEffectiveCaptureCodec } from "../codec.ts";
import { launchWithCaptureExtension } from "../../capture/index.ts";
import { makeGpuCapabilities } from "../../browser/chrome/gpuCapabilities.helpers.ts";
import { setGpuCapabilities } from "../../browser/chrome/gpuCapabilities.ts";

// The capture extension's id, a copy of the launcher's own constant, which the capture module's entry rule keeps out of this suite's reach. A copy that drifted
// from it fails every launch below loudly rather than passing.
const CAPTURE_EXTENSION_ID = "gjgkkkcfgfmhljomdpapppemejjikjgi";

// The bound a mid-life probe judges its acquisition against, a copy of captureProbe.ts's own, which it keeps to itself. A copy that drifted from it fails the
// rows that read the bound, at the bound itself or a millisecond past it.
const MIDLIFE_PROBE_BOUND_MS = 5000;

// A start the worker double holds until the row releases it, with the settings the start carried.
interface HeldStart {

  readonly release: () => void;
  readonly settings: RecordingSettings;
}

// A recording socket a row dialed over the launch's own server, and whether a stop request closed it.
interface DialedSocket {

  readonly closed: Promise<void>;
  closedByStop: boolean;
  readonly socket: WebSocket;
}

/**
 * A browser launched through the capture launcher over doubles, with what its doubles record: each page it opened, each start its worker holds, the sockets a
 * row dialed and the stops the worker was asked for.
 */
interface LaunchedBrowser {

  readonly browser: Browser;

  // Dials a held start's recording socket over the launch's own server, the way a recording worker's would, and then releases the start's answer.
  readonly deliver: (start: HeldStart) => void;

  // Disconnects the browser, which closes the launch's server, so a row holds nothing open once it settles.
  readonly disconnect: () => void;

  readonly pages: readonly { readonly closes: number; readonly title: string }[];
  readonly sockets: ReadonlyMap<number, DialedSocket>;
  readonly starts: readonly HeldStart[];
  readonly stops: () => number;
}

/**
 * Answers the tab id the worker double names for a page: one per page, in the order the browser opened them.
 * @param index - The page's place in that order.
 * @returns The tab id.
 */
function tabIdOf(index: number): number {

  return 100 + index;
}

/**
 * Launches a browser double through the capture launcher, so the capture extension is registered for it and its pages acquire through the real recording path.
 * Its pages answer the identification's title writes and its worker double names each page's tab by the token it wears.
 * @returns The launched browser and what its doubles record.
 */
async function launchBrowser(): Promise<LaunchedBrowser> {

  const emitter = new EventEmitter();
  const pages: { closes: number; title: string }[] = [];
  const starts: HeldStart[] = [];
  const sockets = new Map<number, DialedSocket>();

  let stops = 0;

  /* The worker double. It names each page's tab by the title token the page wears, holds every start until the row releases it and then answers the encoder
   * the start resolved, and counts the stops it is asked for, closing that recording's socket for each one the way the document does once its encoders have
   * stopped.
   */
  const worker = {

    client: { detached: false },
    evaluate: async (func: unknown, argument?: unknown): Promise<unknown> => {

      const source = String(func);

      if(source.includes("chrome.tabs.query")) {

        return pages.map((page, index) => ({ id: tabIdOf(index), title: page.title }));
      }

      if(source.includes("startCapture")) {

        const encoder: ResolvedEncoder = Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 128000, encoder: "chrome" }, bitrateMode: "variable", hardware: true });
        const held = Promise.withResolvers<ResolvedEncoder>();

        starts.push({ release: (): void => { held.resolve(encoder); }, settings: argument as RecordingSettings });

        return held.promise;
      }

      if(source.includes("stopCapture")) {

        const dialed = sockets.get(argument as number);

        stops++;

        if(dialed) {

          dialed.closedByStop = true;
          dialed.socket.close();
        }

        return undefined;
      }

      throw new Error("Unserved evaluate shape: " + source.slice(0, 160));
    }
  } as unknown as WebWorker;

  const browser = {

    connected: true,
    installExtension: async (): Promise<Pick<Extension, "id">> => ({ id: CAPTURE_EXTENSION_ID }),
    newPage: async (): Promise<Page> => {

      const record = { closes: 0, title: "" };

      pages.push(record);

      return {

        browser: (): Browser => browser,
        close: async (): Promise<void> => { record.closes++; },

        // The identification's title writes: the token goes in and the page's own title comes back, and then that title is restored.
        evaluate: async (func: unknown, argument?: unknown): Promise<unknown> => {

          const previous = record.title;

          record.title = String(argument);

          return String(func).includes("document.title = marker") ? previous : undefined;
        },
        isClosed: (): boolean => record.closes > 0,

        // A capture that started watches its page's close, which no row here delivers.
        once: (): void => { /* No page here closes under a running capture. */ },
        setViewport: async (): Promise<void> => undefined
      } as unknown as Page;
    },
    once: (event: string, listener: () => void): unknown => emitter.once(event, listener),

    // The shared-window open lists the browser's pages when it gives up on placing a tab, and no page here was opened through the extension.
    pages: async (): Promise<Page[]> => [],
    uninstallExtension: async (): Promise<void> => undefined,

    // The worker lookup a start's evaluate makes first, before the handshake has resolved. It answers with the worker double at once.
    waitForTarget: async (): Promise<Target> => ({ worker: async (): Promise<WebWorker> => worker } as unknown as Target)
  } as unknown as Browser;

  const { server } = await launchWithCaptureExtension(async (): Promise<Browser> => browser, {});

  return {

    browser,
    deliver: (start: HeldStart): void => {

      const socket = new WebSocket("ws://127.0.0.1:" + String(server.port) + "/?index=" + String(start.settings.index) + "&token=" + server.token);
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const closed = Promise.withResolvers<void>();

      socket.on("error", () => { /* The close that follows is what the row reads. */ });
      socket.once("close", () => { closed.resolve(); });
      sockets.set(start.settings.index, { closed: closed.promise, closedByStop: false, socket });
      start.release();
    },
    disconnect: (): void => { emitter.emit("disconnected"); },
    pages,
    sockets,
    starts,
    stops: (): number => stops
  };
}

describe("verifyCaptureSystem", () => {

  test("retries an attempt whose layout emulation rejects, closes each page, and fails the gate with the emulation's error after its last attempt", async (t) => {

    /* Every page the gate opens rejects its surface declaration. The emulation runs inside the attempt's try, so each rejection comes back as a failed attempt
     * rather than escaping the gate's loop: the gate waits and tries again until its attempts are spent, then throws the launch-gate error naming what the last
     * attempt saw. Every page an attempt opened is closed on the way.
     */
    const clock = new TestClock();
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const pages: { closes: number }[] = [];

    const browser = {

      newPage: async (): Promise<Page> => {

        const record = { closes: 0 };

        pages.push(record);

        return {

          close: async (): Promise<void> => { record.closes++; },
          isClosed: (): boolean => record.closes > 0,
          setViewport: async (): Promise<void> => { throw new Error("The viewport could not be declared."); }
        } as unknown as Page;
      }
    } as unknown as Browser;

    const verifying = verifyCaptureSystem(browser, clock);

    // Observed at once, so the rejection that lands while the clock is drained is never an unhandled one; the assertion below reads the same promise.
    void verifying.catch(() => { /* Read by the assertion below. */ });

    const steps = await drainClock(clock);

    await assert.rejects(verifying,
      { constructor: CaptureLaunchError, message: /^Capture system verification failed after 3 attempts: The viewport could not be declared/ },
      "the gate fails with its own error type");

    assert.equal(steps, 2, "the gate waited between its attempts on the injected clock");
    assert.equal(pages.length, 3, "each attempt opened a page of its own");
    assert.deepEqual(pages.map((page) => page.closes), [ 1, 1, 1 ], "and every page was closed once");
    assert.equal(warn.mock.callCount(), 2, "each attempt before the last reported its failure and the retry");
  });

  test("opens each attempt's page through the shared-window open on the gate's clock, and creates none the plain way", async (t) => {

    /* A page created the plain way lands wherever Chrome's own rule sends it, and at the launch gate the shared window has just been opened minimized, so every
     * attempt's page comes from the open, handed the shared window's topology and the gate's clock. The open's pages reject their surface declaration, so each
     * attempt fails at once and the gate runs every one of them, and the browser's own create fails any attempt that reaches for it.
     */
    const clock = new TestClock();
    const opens: OpenSharedWindowTabContext[] = [];
    const browser = { newPage: async (): Promise<Page> => { throw new Error("A page was created the plain way."); } } as unknown as Browser;

    t.mock.method(LOG, "warn", () => { /* The retries' warnings are not what this row reads. */ });

    const verifying = verifyCaptureSystem(browser, clock, async (target: Browser, context: OpenSharedWindowTabContext): Promise<Page> => {

      assert.equal(target, browser, "the open is asked for the gate's own browser");
      opens.push(context);

      return {

        close: async (): Promise<void> => undefined,
        isClosed: (): boolean => false,
        setViewport: async (): Promise<void> => { throw new Error("The viewport could not be declared."); }
      } as unknown as Page;
    });

    // Observed at once, so the rejection that lands while the clock is drained is never an unhandled one; the assertion below reads the same promise.
    void verifying.catch(() => { /* Read by the assertion below. */ });

    await drainClock(clock);
    await assert.rejects(verifying, { constructor: CaptureLaunchError, message: /The viewport could not be declared/ }, "every attempt reached its page's surface");

    assert.equal(opens.length, 3, "each attempt's page came from the open");
    assert.ok(opens.every((context) => (context.clock === clock) && (context.deps === SHARED_WINDOW_TOPOLOGY)),
      "each open ran on the gate's clock, through the shared window's topology");
  });

  test("ends each attempt whose capture start never answers at the probe's bound, with the probe's timeout message, leaving no late start to retire", async (t) => {

    /* The gate bounds its acquisition with a signal of its own, armed on the probe's clock and handed through the acquisition's context, so a start that never
     * answers ends at that bound inside the recording, which withdraws its route on the way out, rather than leaving a race behind it whose late stream would
     * have to be retired. The browser is registered with the capture extension through the real launch, the row's open hands each attempt a page of that
     * browser, its pages answer the identification's title writes, and the worker double names each page's tab and holds each start past the bound. Once the
     * gate has failed, every held start answers and its socket is delivered over the launch's own loopback server, the late arrival a race would leave behind.
     * The routes are gone by then, so the server refuses each socket and no stop request goes out, which is what a gate that raced its start and retired the
     * late stream would fail.
     */
    const clock = new TestClock();

    t.mock.method(LOG, "warn", () => { /* The retries' warnings and the refusal diagnostics are not what this row reads. */ });

    const launched = await launchBrowser();

    try {

      const verifying = verifyCaptureSystem(launched.browser, clock, async (target: Browser): Promise<Page> => target.newPage());

      // Observed at once, so the rejection that lands while the clock is drained is never an unhandled one; the assertion below reads the same promise.
      void verifying.catch(() => { /* Read by the assertion below. */ });

      await drainClock(clock);

      // The gate's error carries the last attempt's message as its detail, without the message's closing period.
      const timedOut = CAPTURE_PROBE_TIMEOUT_MESSAGE.replace(/\.$/u, "");

      await assert.rejects(verifying, (error: unknown): boolean => {

        assert.ok(error instanceof CaptureLaunchError);
        assert.ok(error.message.endsWith("attempts: " + timedOut));

        return true;
      }, "each attempt's lapse reports the probe's timeout message");

      // The late arrivals: every held start answers, and its recording's socket dials the launch's server the way a recording worker's would.
      for(const start of launched.starts) {

        launched.deliver(start);
      }

      await Promise.all(Array.from(launched.sockets.values()).map(async (late) => late.closed));

      assert.deepEqual(launched.pages.map((page) => page.closes), [ 1, 1, 1 ], "every page the gate opened was closed");
      assert.deepEqual(launched.starts.map((start) => start.settings.tabId), [ tabIdOf(0), tabIdOf(1), tabIdOf(2) ],
        "exactly one start per attempt reached the extension, each for its own page's tab");
      assert.ok(Array.from(launched.sockets.values()).every((late) => !late.closedByStop), "each late socket was refused by the server, its route already withdrawn");
      assert.equal(launched.stops(), 0, "and no stop request went out, so no late stream was retired");
    } finally {

      launched.disconnect();
    }
  });
});

describe("noteCaptureInfrastructureFailure - the mid-life probe's bound", () => {

  /* A verdict's probe self-times its acquisition against the probe's bound as a difference of the clock's monotonic readings, so a step of the time of day while
   * the acquisition is held moves neither of the bound's points: an acquisition that answers at the bound passes and leaves the browser unmarked, and one that
   * answers a millisecond past it fails and marks the browser with the probe's timeout. Each probe runs through the verdict's production collaborators on the
   * launched browser, its start held while the row steps the time of day and advances the clock, and then answered with its recording's socket.
   */
  const judgesAcrossWallStep = async (t: TestContext, stepMs: number): Promise<void> => {

    t.mock.method(LOG, "info", () => { /* The probe's verified line is not what these rows read. */ });

    const clock = new TestClock();
    const launched = await launchBrowser();
    const marks: [ Browser, string ][] = [];
    const deps: CaptureVerdictDeps = { ...defaultCaptureVerdictDeps, clock, getBrowserInstance: (): Browser => launched.browser,
      getCaptureImpairment: (): null => null, noteBrowserCaptureImpaired: async (browser: Browser, reason: string): Promise<void> => { marks.push([ browser, reason ]); },
      noteBrowserCaptureRestored: (): boolean => true };

    // One verdict, whose probe's start is held across the step of the time of day and answered once the clock has advanced the given span.
    const probeAfter = async (spanMs: number): Promise<Nullable<CaptureProbeOutcome>> => {

      const verdict = noteCaptureInfrastructureFailure(deps);
      const held = launched.starts.length;

      await settleUntil(() => launched.starts.length > held, { description: "the probe's capture start to reach the extension" });

      assert.equal(clock.pending, 0, "precondition: nothing but the held start waits on the clock");

      clock.stepWall(stepMs);
      clock.advance(spanMs);
      launched.deliver(launched.starts[held]!);

      return verdict;
    };

    try {

      assert.deepEqual(await probeAfter(MIDLIFE_PROBE_BOUND_MS), { kind: "captured" }, "an acquisition that answers at the bound passes");
      assert.deepEqual(marks, [], "and leaves the browser unmarked");
      assert.deepEqual(await probeAfter(MIDLIFE_PROBE_BOUND_MS + 1), { kind: "failed", reason: CAPTURE_PROBE_TIMEOUT_MESSAGE },
        "an acquisition that answers a millisecond past the bound fails");
      assert.deepEqual(marks, [[ launched.browser, CAPTURE_PROBE_TIMEOUT_MESSAGE ]], "and marks the browser with the probe's timeout");
      assert.equal(launched.stops(), 2, "each probe stopped the capture it acquired");
      assert.deepEqual(launched.pages.map((page) => page.closes), [ 1, 1 ], "and closed the page it opened");
    } finally {

      launched.disconnect();
    }
  };

  test("judges a probe's acquisition against its bound when the time of day steps forward an hour", async (t) => {

    await judgesAcrossWallStep(t, 3600000);
  });

  test("judges a probe's acquisition against its bound when the time of day steps back an hour", async (t) => {

    await judgesAcrossWallStep(t, -3600000);
  });
});

describe("probeCaptureOptions", () => {

  test("acquires at the baseline codec's string while a stream would decide HEVC, with the track held to the declared surface", () => {

    /* HEVC encodes in hardware here and the allowlist names it, so a stream registering under them would decide HEVC; the probe is no stream, and its options
     * keep the baseline's codec string, H.264 High at the level its surface, frame rate and bitrate derive. The expected options are spelled out whole, so a
     * member added, dropped or changed fails the row. The capabilities take no reset, and node:test runs each file in a fresh process, so no other suite sees them.
     */
    const originalCodecs = CONFIG.streaming.captureCodecs;

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    try {

      CONFIG.streaming.captureCodecs = [ "h264", "hevc" ];

      assert.equal(getEffectiveCaptureCodec(CONFIG.streaming.captureCodecs), "hevc", "precondition: a stream registering under this GPU and allowlist would decide HEVC");
      assert.deepEqual(probeCaptureOptions({ height: 576, width: 1024 }), {

        audioBitsPerSecond: 128000,
        bitrateMode: "variable",
        codec: "avc1.64001F",
        frameRate: 30,
        keyFrameIntervalUs: 1000000,
        minFrameRate: 30,
        shedBoundFrames: 15,
        videoBitsPerSecond: 3000000,
        videoConstraints: { mandatory: { maxFrameRate: 30, maxHeight: 576, maxWidth: 1024, minFrameRate: 30, minHeight: 576, minWidth: 1024 } }
      });
    } finally {

      CONFIG.streaming.captureCodecs = originalCodecs;
    }
  });

  test("encodes at the probe's own fixed bitrates while the running configuration holds others", () => {

    // A readiness probe encodes a layout surface for a few seconds and no stream's settings apply to it, so its bitrates are its own fixed values. The running
    // configuration is assigned other rates as the negative control, so an option that read the configuration differs from the probe's.
    const original = { audio: CONFIG.streaming.audioBitsPerSecond, video: CONFIG.streaming.videoBitsPerSecond };

    CONFIG.streaming.audioBitsPerSecond = 192000;
    CONFIG.streaming.videoBitsPerSecond = 20000000;

    try {

      const options = probeCaptureOptions({ height: 1080, width: 1920 });

      assert.equal(options.videoBitsPerSecond, 3000000, "the video bitrate is the probe's own");
      assert.equal(options.audioBitsPerSecond, 128000, "and so is the audio bitrate");
    } finally {

      CONFIG.streaming.audioBitsPerSecond = original.audio;
      CONFIG.streaming.videoBitsPerSecond = original.video;
    }
  });
});

describe("classifyCaptureProbeFailure", () => {

  test("classifies a turn-wait timeout as inconclusive", () => {

    /* The distinction the detector rests on. The probe never obtained its turn, so it established nothing about the browser: with other streams tuning at the same
     * moment it queued behind their legitimate acquisitions, and a busy lock is a fact about load. An implementation that mapped every throw to a failure would
     * mark a healthy browser on ordinary simultaneous tunes, and this row is what catches it. The reason carries the error's own message with trailing
     * punctuation normalized away, which is how every reason that reaches a log line or the impairment record is composed.
     */
    assert.deepEqual(classifyCaptureProbeFailure(new CaptureTurnTimeoutError()), { kind: "inconclusive", reason: "Capture queue wait timed out" });
  });

  test("classifies the probe's own deadline as a failure", () => {

    // The probe held its turn and its own acquisition did not settle inside the bound, which is exactly the condition the mark exists for. An implementation that
    // mapped every throw to inconclusive would never mark anything, and this row is what catches that.
    assert.deepEqual(classifyCaptureProbeFailure(new CaptureDeadlineError("probe deadline")), { kind: "failed", reason: "probe deadline" });
  });

  test("classifies any other error as a failure, carrying its message", () => {

    // The refusal Chrome itself raises arrives as a plain error, and it is the canonical failure the whole detector was built around.
    assert.deepEqual(classifyCaptureProbeFailure(new Error("Could not start video source")), { kind: "failed", reason: "Could not start video source" });
  });
});
