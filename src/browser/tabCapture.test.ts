/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabCapture.test.ts: Unit tests for PrismCast's acquisition of a tab capture. The recording itself is the capture module's, so what is asserted here is the
 * acquisition around it as a sequence of observable acts: the page's tab identified through the browser's capture extension, one start for that tab by id carrying
 * the caller's settings and clock, the one warning a refusal earns, and the one warning a start whose encoder settled on another bitrate mode earns beside the acquired
 * line naming that encoder.
 *
 * Everything is faked in this file rather than mocked at the loader, following the convention the bespoke page doubles in browser/tuning use: a capture module
 * whose lookup answers a browser double and whose recording start records what it was asked for, a page that answers only the close it can emit and the window
 * read a refusal takes, and an identification that records the page and extension it was handed rather than talking to a browser.
 */
import type { Browser, Page } from "puppeteer-core";
import type { CaptureBrowser, CaptureExtension, CaptureStream, ResolvedEncoder, StartTabCaptureOptions, VideoClock } from "../capture/index.ts";
import type { CaptureStreamOptions, TabCaptureDeps } from "./tabCapture.ts";
import { describe, test } from "node:test";
import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE } from "../types/index.ts";
import { EventEmitter } from "node:events";
import { LOG } from "../utils/index.ts";
import type { LogEntry } from "../utils/logEmitter.ts";
import { PassThrough } from "node:stream";
import { TAB_NOT_FOUND_MESSAGE } from "./tabSelection.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import { acquireCaptureStream } from "./tabCapture.ts";
import assert from "node:assert/strict";
import { subscribeToLogs } from "../utils/logEmitter.ts";

// The capture options every row asks for. The constraint numbers are incidental here - what matters is that they arrive at the start unchanged.
const OPTIONS: CaptureStreamOptions = {

  audioBitsPerSecond: 128000,
  bitrateMode: "constant",
  codec: "avc1.64002A",
  frameRate: 60,
  keyFrameIntervalUs: 2000000,
  minFrameRate: 30,
  shedBoundFrames: 30,
  videoBitsPerSecond: 8000000,
  videoConstraints: {

    mandatory: { maxFrameRate: 60, maxHeight: 1080, maxWidth: 1920, minFrameRate: 30, minHeight: 1080, minWidth: 1920 }
  }
};

// The encoder a recording double answers unless a row states its own. It honors the constant rate OPTIONS asks for, so only a row that states a refusal reaches
// the mode warning.
const ENCODER: ResolvedEncoder = Object.freeze({ bitrateMode: "constant", hardware: true });

// The warning a start whose encoder settled on another bitrate mode than the one asked for earns.
const MODE_REFUSED_WARNING = "The encoder refused the constant bitrate mode for this capture, so it encodes at a variable bitrate.";

// The acquired line's format, which names the encoder the start resolved.
const ACQUIRED_LINE = "Capture acquired in %dms, encoding at a %s bitrate with %s.";

// The capture module double: the browser its lookup answers, every identification and start it was asked for in order, the stop requests its recordings
// received, and the shared ordering record.
interface FakeCapture {

  capture: CaptureBrowser;
  identifications: { extension: CaptureExtension; page: Page; signal: AbortSignal }[];
  starts: StartTabCaptureOptions[];
  stops: number;
  timeline: string[];
}

// The capture page double and the close it can be made to emit.
interface FakePage {

  emitClose: () => void;
  page: Page;
}

/**
 * Builds the capture module double: the browser its lookup answers, whose browser, extension and server are identity tokens the rows compare by reference, and
 * the empty records the deps write into.
 * @returns The double.
 */
function makeFakeCapture(): FakeCapture {

  return {

    capture: { browser: {} as Browser, extension: {}, server: {} } as unknown as CaptureBrowser,
    identifications: [],
    starts: [],
    stops: 0,
    timeline: []
  };
}

/**
 * Builds a recording double: a stream with its capture controls and the encoder its start resolved, whose stop counts itself and settles the recording's
 * completion.
 * @param fake - The capture module double the stop requests are counted on.
 * @param encoder - The encoder the recording's start resolved.
 * @returns The recording.
 */
function makeFakeRecording(fake: FakeCapture, encoder: ResolvedEncoder = ENCODER): CaptureStream {

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const stopped = Promise.withResolvers<void>();

  const stop = (): Promise<void> => {

    fake.stops++;
    stopped.resolve();

    return stopped.promise;
  };

  return Object.assign(new PassThrough(), { encoder, lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }),
    startSkewMs: Promise.resolve(0), stop, stopped: stopped.promise, videoClock: Promise.resolve<VideoClock>({ latencyMs: 0, method: "bridge" }) });
}

/**
 * Builds the capture-page double. It carries no keyboard and no selection surface, so an acquisition that reached for a key press or a selection would fail the
 * row rather than pass it quietly.
 * @returns The page double.
 */
function makeFakePage(): FakePage {

  const emitter = new EventEmitter();

  return {

    emitClose: (): void => { emitter.emit("close"); },
    page: {

      browser: (): Browser => ({ connected: true } as unknown as Browser),

      /* The refusal's diagnostic reads the window's state through this page, so the double answers the two commands that read takes. Both answers are the
       * ordinary ones: a resolvable window that reports itself presented.
       */
      createCDPSession: async (): Promise<unknown> => ({

        detach: async (): Promise<void> => { /* Nothing to release on a stub. */ },
        send: async (method: string): Promise<unknown> => {

          if(method === "Browser.getWindowForTarget") {

            return { windowId: 7 };
          }

          return { bounds: { windowState: "normal" } };
        }
      }),
      isClosed: (): boolean => false,
      once: (event: string, listener: () => void): unknown => emitter.once(event, listener)
    } as unknown as Page
  };
}

/**
 * Runs a body with every emitted log entry captured, and hands back the warnings among them.
 * @param body - The work to run under capture.
 * @returns The warn-level entries emitted while the body ran.
 */
async function captureWarnings(body: () => Promise<void>): Promise<LogEntry[]> {

  const captured: LogEntry[] = [];
  const unsubscribe = subscribeToLogs((entry) => { captured.push(entry); });

  try {

    await body();
  } finally {

    unsubscribe();
  }

  return captured.filter((entry) => entry.level === "warn");
}

/**
 * Composes the deps an acquisition runs against.
 *
 * The identification is a fake rather than the real one: this file asserts what the ACQUISITION does with the id it is handed, while tabSelection.test.ts
 * asserts what an identification itself does. It records the page and extension it was asked about into the double and its step into the shared timeline, and
 * names tab 42.
 * @param fake - The capture module double.
 * @param options - The scripted behavior.
 * @param options.encoder - The encoder a started recording resolved. ENCODER by default.
 * @param options.lookup - What the lookup does in place of answering the double's capture extension, for the rows where the browser has none.
 * @param options.onIdentify - Behavior to run in place of naming the tab, for the rows where the identification itself fails. Resolves silently by default.
 * @param options.onStart - What a start does. Resolves by default.
 * @returns The deps.
 */
function makeDeps(fake: FakeCapture, options: { encoder?: ResolvedEncoder; lookup?: () => CaptureBrowser; onIdentify?: () => Promise<void>;
  onStart?: () => Promise<void>; } = {}): TabCaptureDeps {

  const timeline = fake.timeline;

  return {

    getCaptureExtension: (): CaptureBrowser => options.lookup?.() ?? fake.capture,
    identifyTab: async (page: Page, extension: CaptureExtension, signal: AbortSignal): Promise<number> => {

      fake.identifications.push({ extension, page, signal });
      timeline.push("identify");

      await options.onIdentify?.();

      return 42;
    },
    startTabCapture: async (start: StartTabCaptureOptions): Promise<CaptureStream> => {

      fake.starts.push(start);
      timeline.push("start");

      await options.onStart?.();

      return makeFakeRecording(fake, options.encoder);
    }
  };
}

// The bound every row hands its acquisition. Nothing aborts it; the first row reads that the identification and the start were each handed it.
const BOUND = new AbortController().signal;

describe("acquireCaptureStream", () => {

  test("identifies the page's tab and makes one start for it by id with the caller's settings and clock", async () => {

    /* The whole acquisition is the identification and the start, in that order and nothing beside them: the start names its tab by id, so no selection is taken
     * and no key is sent. The identification is asked about this page through the browser's own capture extension, and the id it names is the one the start
     * carries. The start reads its wall clock through the acquisition's own clock, so the host's clock reading goes through the port the caller handed in.
     */
    const fake = makeFakeCapture();
    const page = makeFakePage();
    const clock = new TestClock();

    await acquireCaptureStream(page.page, OPTIONS, { clock, deps: makeDeps(fake), signal: BOUND });

    assert.deepEqual(fake.timeline, [ "identify", "start" ], "the tab is identified and then started, with nothing else in between or after");
    assert.equal(fake.identifications.length, 1, "one identification is made");
    assert.equal(fake.identifications[0]?.page, page.page, "for the page being captured");
    assert.equal(fake.identifications[0].extension, fake.capture.extension, "through that page's browser's capture extension");
    assert.equal(fake.starts.length, 1, "one start is made");

    const [start] = fake.starts;

    assert.equal(start?.browser, fake.capture.browser, "the start runs against the browser the lookup answered");
    assert.equal(start.extension, fake.capture.extension, "through that browser's capture extension");
    assert.equal(start.server, fake.capture.server, "with its recordings arriving on that browser's server");
    assert.deepEqual(start.settings, { ...OPTIONS, tabId: 42 }, "the settings are the caller's, carried unchanged, for the tab the identification named");
    assert.equal(start.clock, clock, "the start reads the acquisition's clock");
    assert.equal(fake.identifications[0].signal, BOUND, "the identification runs under the caller's bound");
    assert.equal(start.signal, BOUND, "and so does the start");
  });

  test("a source-unavailable refusal fails after a single start and logs the window state", async () => {

    /* The refusal arrives as a bare string, which is how a rejection that is not an Error crosses from the browser - classifying on .message would miss it
     * entirely. One start is made and its refusal is this acquisition's verdict, carried to the caller unchanged; what the refusal means about the browser is
     * settled a layer up, by the establishment's probe. The start takes a span of virtual time before Chrome refuses it, past a second so the warning's
     * duration reads in seconds, and the warning reports the time the acquisition took beside the window state Chrome reported.
     */
    const fake = makeFakeCapture();
    const clock = new TestClock();
    const startSpanMs = 1500;
    const page = makeFakePage();

    const deps = makeDeps(fake, {

      onStart: async (): Promise<void> => {

        clock.advance(startSpanMs);

        // eslint-disable-next-line @typescript-eslint/only-throw-error -- Chrome's rejection arrives as a bare string, which is exactly what is under test.
        throw CAPTURE_SOURCE_UNAVAILABLE_MESSAGE;
      }
    });

    const warnings = await captureWarnings(async () => {

      await assert.rejects(acquireCaptureStream(page.page, OPTIONS, { clock, deps, signal: BOUND }), (error: unknown) => {

        assert.ok(error instanceof Error);
        assert.ok(error.message.includes(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE));

        return true;
      }, "the bare-string refusal reaches the caller as an Error carrying Chrome's text");
    });

    assert.equal(fake.starts.length, 1, "exactly one start is made for the refusal");
    assert.equal(warnings.length, 1, "exactly one warning");
    assert.equal(warnings[0]?.message, "Chrome refused to start the tab capture after 1.5 seconds (window state: normal).",
      "the warning names the refusal, the time the acquisition took, and the window state Chrome reported");
  });

  test("any other refusal fails after a single attempt, with no warning", async () => {

    // Negative test: the refusal line exists for one specific answer from Chrome, whose diagnostics live nowhere else. Logging it for every failure would put a
    // warning in front of the collision the capture lock exists to prevent, which is not a refusal at all. The rejection itself is carried as the failure's
    // cause, so what it is, a time limit above all, is read from it rather than from its text.
    const fake = makeFakeCapture();
    const page = makeFakePage();
    const clock = new TestClock();
    const rejection = new Error("Cannot capture a tab with an active stream");
    const deps = makeDeps(fake, { onStart: async (): Promise<void> => { throw rejection; } });

    const warnings = await captureWarnings(async () => {

      await assert.rejects(acquireCaptureStream(page.page, OPTIONS, { clock, deps, signal: BOUND }), (error: unknown) => {

        assert.ok(error instanceof Error);
        assert.equal(error.message, "Cannot capture a tab with an active stream");
        assert.equal(error.cause, rejection, "carrying the start's own rejection as its cause");

        return true;
      }, "the rejection travels unchanged");
    });

    assert.equal(fake.starts.length, 1, "exactly one attempt");
    assert.equal(warnings.length, 0, "no warning for a failure that carries no refusal diagnostics");
  });

  test("a constant request whose encoder settled on a variable bitrate warns once, and the acquired line names the mode and the preference", async (t) => {

    // The caller asked for a constant rate and the start answered variable, the fallback the encoder's ladder takes when the platform refuses constant.
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const fake = makeFakeCapture();
    const page = makeFakePage();
    const deps = makeDeps(fake, { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }) });

    const warnings = await captureWarnings(async () => {

      await acquireCaptureStream(page.page, OPTIONS, { clock: new TestClock(), deps, signal: BOUND });
    });

    assert.equal(OPTIONS.bitrateMode, "constant", "precondition: the caller asked for a constant rate");
    assert.deepEqual(warnings.map((entry) => entry.message), [MODE_REFUSED_WARNING], "exactly one warning, saying the capture encodes at a variable rate");
    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[0] === "timing:startup").map((call) => call.arguments.slice(1)),
      [[ ACQUIRED_LINE, 0, "variable", "a hardware encoder preferred" ]], "the acquired line names the resolved mode and the hardware preference");
  });

  test("a constant request whose encoder honored the constant rate logs no warning, and the acquired line names the mode and the preference", async (t) => {

    // Negative test: the warning is for a mode the encoder refused, so a start that resolved the mode asked for earns none. The encoder took no preference here,
    // so the acquired line reads the other side of the preference.
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const fake = makeFakeCapture();
    const page = makeFakePage();
    const deps = makeDeps(fake, { encoder: Object.freeze({ bitrateMode: "constant", hardware: false }) });

    const warnings = await captureWarnings(async () => {

      await acquireCaptureStream(page.page, OPTIONS, { clock: new TestClock(), deps, signal: BOUND });
    });

    assert.equal(warnings.length, 0, "no warning for a start that resolved the requested mode");
    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[0] === "timing:startup").map((call) => call.arguments.slice(1)),
      [[ ACQUIRED_LINE, 0, "constant", "no encoder preference" ]], "the acquired line names the resolved mode and that no encoder was preferred");
  });

  test("destroying the stream stops the recording, and so does the page dying", async () => {

    // Both endings have to reach the recording: the owner's disposer destroys the stream, and a page that dies takes its capture with it. The page is the
    // acquisition's to watch, because the recording knows its tab only by id.
    const destroyFake = makeFakeCapture();
    const destroyPage = makeFakePage();
    const destroyed = await acquireCaptureStream(destroyPage.page, OPTIONS, { clock: new TestClock(), deps: makeDeps(destroyFake), signal: BOUND });

    destroyed.destroy();

    await destroyed.stopped;

    assert.equal(destroyFake.stops, 1, "destroying the stream stopped the recording");

    const closeFake = makeFakeCapture();
    const closePage = makeFakePage();
    const closed = await acquireCaptureStream(closePage.page, OPTIONS, { clock: new TestClock(), deps: makeDeps(closeFake), signal: BOUND });

    closePage.emitClose();

    await closed.stopped;

    assert.equal(closeFake.stops, 1, "the page's death stopped the recording");
  });

  test("rejects before identifying anything when the page's browser has no capture extension", async () => {

    // Negative test: the launch gate proves the extension connected before a browser is published, so a browser without one is a fault to report. Nothing should
    // be identified or started on that path.
    const fake = makeFakeCapture();
    const page = makeFakePage();
    const absent = "The capture extension is not loaded in this browser.";
    const deps = makeDeps(fake, { lookup: (): CaptureBrowser => { throw new Error(absent); } });

    await assert.rejects(acquireCaptureStream(page.page, OPTIONS, { clock: new TestClock(), deps, signal: BOUND }), { constructor: Error, message: absent },
      "the lookup's own message is the acquisition's verdict");

    assert.deepEqual(fake.timeline, [], "nothing was identified");
    assert.equal(fake.starts.length, 0, "and no start was made");
  });

  test("an identification that fails fails the acquisition with its own message, makes no start, and logs no warning", async () => {

    // A tab the extension cannot find leaves no id to start a recording for, so the failure has to travel before any start is made, and unchanged: it is no
    // refusal of Chrome's, so it earns no refusal line, and its own message is what the capture-infrastructure classifier reads.
    const fake = makeFakeCapture();
    const page = makeFakePage();
    const deps = makeDeps(fake, { onIdentify: async (): Promise<void> => { throw new Error(TAB_NOT_FOUND_MESSAGE); } });

    const warnings = await captureWarnings(async () => {

      await assert.rejects(acquireCaptureStream(page.page, OPTIONS, { clock: new TestClock(), deps, signal: BOUND }),
        { constructor: Error, message: TAB_NOT_FOUND_MESSAGE }, "the identification's own message is the acquisition's verdict");
    });

    assert.equal(fake.starts.length, 0, "no start was attempted");
    assert.equal(warnings.length, 0, "and nothing was logged");
  });
});
