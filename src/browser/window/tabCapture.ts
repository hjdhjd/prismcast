/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tabCapture.ts: PrismCast's acquisition of a tab capture, the steps around the recording the capture module starts.
 *
 * Starting a tab capture runs in order against the browser: identify the page's tab through the capture extension, start the recording of that tab by its id,
 * and report what a refusal says. The recording itself - the extension's worker and document, the launch's server, the socket each recording arrives on - is the
 * capture module's, reached through its entry, and the identification is the tabs.ts module's, which keeps the one tab-id cache every reader of a tab id
 * shares. What this module owns is the acquisition around the recording: the order of those steps, the one start, and what a refusal says. The start names its
 * tab by id, so it selects nothing: the tab a user has selected stays selected, and PrismCast's window never comes forward.
 *
 * There is one capture lock in this process, and streaming/setup/captureTurn.ts owns it. A start that carried a lock of its own would serialize the same work twice, and
 * a rejection escaping such a lock's unguarded section leaves it held for the life of the process - a condition no Chrome restart can clear, because the state is in Node
 * rather than in the browser. Owning the start means the only serialization is the one whose deadline, abort signal, and wedge policy the caller already controls.
 *
 * A rejected start is reported rather than judged. Chrome answers a start it cannot serve with "Could not start video source", and the whole response here is one
 * warning carrying the window state that explains it, with the rejection travelling to the caller unchanged. What such a refusal says about the browser is the
 * establishment's question, settled by its capture probe, so this layer holds no retry policy of its own.
 */

import type { CaptureStream, HostAudioChild, HostAudioSpawn, HostAudioSpawnOptions, RecordingSettings } from "../../capture/index.ts";
import { LOG, formatError, formatProseDuration, resolveFFmpegPath, spawnAacEncoder, startTimer } from "../../utils/index.ts";
import { getCaptureExtension, startTabCapture } from "../../capture/index.ts";
import { identifyTab, readWindows } from "./tabs.ts";
import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE } from "../../types/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import type { Page } from "puppeteer-core";
import { systemClock } from "homebridge-plugin-utils";

// Types.

/**
 * What a caller asks a capture for: a recording's settings, less the host's clock reading and the index the recording takes itself and the tab the
 * identification names.
 */
export type CaptureStreamOptions = Omit<RecordingSettings, "hostClock" | "index" | "tabId">;

/**
 * The collaborators this module talks through, injected so a test can drive the whole acquisition without a browser or a listening socket: the capture module's
 * lookup and recording start, the identification that names the page's tab, and the spawn function the recording starts its audio's FFmpeg child through where
 * Chrome has no AAC encoder.
 */
export interface TabCaptureDeps {

  readonly getCaptureExtension: typeof getCaptureExtension;
  readonly identifyTab: typeof identifyTab;
  readonly spawnAudioEncoder: HostAudioSpawn;
  readonly startTabCapture: typeof startTabCapture;
}

/**
 * Per-call context for an acquisition: the clock its elapsed measurement and its recording's clock reading go through, the collaborators it talks through, and
 * the signal that bounds it.
 */
export interface AcquireCaptureStreamContext {

  // The time port the elapsed measurements read and the recording's start reads its monotonic and wall clocks through, for the host's clock reading. Defaults to
  // the system clock; tests inject a virtual clock.
  readonly clock?: Clock;

  // The capture module's functions and the tab identification. Defaults to the real ones.
  readonly deps?: TabCaptureDeps;

  // The caller's bound on the whole acquisition, handed to the identification and to the start. A start it ends withdraws its route, closes an arrived socket
  // and destroys its stream before it rejects, so nothing of an abandoned start outlives the call.
  readonly signal: AbortSignal;
}

/**
 * A start Chrome refused, carrying the window state read the moment the refusal arrived, which is the state that explains it. Chrome's own refusal text is the
 * message, so the capture-infrastructure classifier and the establishment's refusal test keep matching on it, and the rejection itself is its cause, so a time
 * limit that ended the start is read as one rather than from its text.
 *
 * Module-private on purpose: the judgment "this is a capture-infrastructure failure" belongs to one mechanism, isCaptureInfrastructureError in
 * streaming/recovery/recovery.ts, which reads the message and the cause. This class is the internal typed carrier for the diagnostics that travel alongside it, not a
 * second way to ask the same question.
 */
class CaptureStartRefusedError extends Error {

  readonly diagnostics: { windowState: Nullable<string> };

  constructor(message: string, diagnostics: { windowState: Nullable<string> }, options?: ErrorOptions) {

    super(message, options);

    this.diagnostics = diagnostics;
    this.name = "CaptureStartRefusedError";
  }
}

/* The production collaborators. The audio's spawn resolves the FFmpeg binary inside the call, which a recording makes at its first uncompressed buffer alone, so
 * neither importing this module nor acquiring a capture whose Chrome encodes its audio probes for FFmpeg. The resolver is memoized, so every later recording
 * reads the one resolution the boot's check made.
 */
export const defaultTabCaptureDeps: TabCaptureDeps = {

  getCaptureExtension,
  identifyTab,
  spawnAudioEncoder: async (options: HostAudioSpawnOptions): Promise<HostAudioChild> => spawnAacEncoder({ ...options,
    ffmpegBin: (await resolveFFmpegPath()) ?? "ffmpeg" }),
  startTabCapture
};

// Acquisition.

/**
 * Acquires a tab capture for a page: one started recording, its fragmented MP4 arriving as a readable stream, and the controls that end it.
 *
 * Exactly one start is made, for the page's own tab by id. A start Chrome refuses with "Could not start video source" is logged once with the window's reported
 * state, so the refusal explains itself, and then fails the acquisition unchanged; whether that refusal is the browser's fault and what should follow are the
 * establishment's to decide from its capture probe. Every other rejection fails the acquisition the same way, with no log of its own. A start whose encoder
 * settled on another bitrate mode than the one asked for succeeds all the same, with one warning saying so.
 * @param page - The page to capture.
 * @param options - What the capture is asked for.
 * @param context - The signal that bounds the acquisition, and the clock and collaborators, which default to the production collaborators on the real clock.
 * @returns The started capture.
 * @throws When the page's browser has no capture extension, its tab cannot be identified, or the start fails, or the signal's reason when it aborts first.
 */
export async function acquireCaptureStream(page: Page, options: CaptureStreamOptions,
  context: AcquireCaptureStreamContext): Promise<CaptureStream> {

  const { clock = systemClock, deps = defaultTabCaptureDeps, signal } = context;
  const acquisitionElapsed = startTimer(clock);

  // The launch gate proved the extension connected before this browser was published, so a browser with no capture extension at all is a fault to report rather
  // than a condition to wait out, and the lookup raises it before anything is identified.
  const capture = deps.getCaptureExtension(page.browser());

  // The identification sits outside the start's try, so a tab the extension cannot find fails the acquisition with its own message, before any start and with no
  // warning: it is no refusal of Chrome's, and its message already names the capture extension the classifier reads.
  const tabId = await deps.identifyTab(page, capture.extension, signal);

  let stream: CaptureStream;

  try {

    stream = await deps.startTabCapture({ ...capture, clock, settings: { ...options, tabId }, signal, spawnAudioEncoder: deps.spawnAudioEncoder });
  } catch(error) {

    /* Every rejection of the start becomes this acquisition's verdict here, normalized where it crosses from the browser, so a refusal that arrives as a bare
     * string still reaches the caller as an Error carrying Chrome's text. The state of the window the tab sits in is read through the capture extension at the
     * moment of the refusal, and a read that fails answers null, so a diagnostic can never replace the failure it describes.
     */
    const windowState = await readWindows(capture.extension, signal).then((windows) => windows.find((window) => window.tabs.includes(tabId))?.state ?? null,
      () => null);
    const refusal = new CaptureStartRefusedError(formatError(error), { windowState }, { cause: error });

    // Chrome's refusal earns a line of its own, because the window state it was read under is recoverable nowhere else. The line reports and nothing more - the
    // acquisition draws no conclusion about the browser from a single refusal.
    if(refusal.message.includes(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE)) {

      LOG.warn("Chrome refused to start the tab capture after %s (window state: %s).", formatProseDuration(acquisitionElapsed()),
        refusal.diagnostics.windowState ?? "unreported");
    }

    throw refusal;
  }

  /* Each close path ends the recording. The owner's disposer destroys the stream, which emits close; a page that dies takes its capture with it and fires the
   * page's own close. The page is this module's to watch, because the recording knows its tab only by id.
   */
  page.once("close", () => { void stream.stop(); });
  stream.once("close", () => { void stream.stop(); });

  // The request and the encoder's answer meet here. The ladder falls back only from a constant rate to a variable one, so a resolved mode that differs from the
  // requested one is a constant request the encoder refused, which earns one warning per capture.
  if(stream.encoder.bitrateMode !== options.bitrateMode) {

    LOG.warn("The encoder refused the constant bitrate mode for this capture, so it encodes at a variable bitrate.");
  }

  if(stream.encoder.audio.encoder === "host") {

    LOG.debug("streaming:capture", "Capture audio encoded by FFmpeg at %d bps, Chrome refusing AAC at every rate asked.", stream.encoder.audio.bitsPerSecond);
  }

  // Chrome encodes at the nearest rate it accepts where it refuses the one asked for, as on Windows past 192 kbps, which earns a line of its own.
  if(stream.encoder.audio.bitsPerSecond !== options.audioBitsPerSecond) {

    LOG.debug("streaming:capture", "Capture audio encoded by Chrome at %d bps, the nearest rate it accepts to the %d bps asked for.",
      stream.encoder.audio.bitsPerSecond, options.audioBitsPerSecond);
  }

  LOG.debug("timing:startup", "Capture acquired in %dms, encoding at a %s bitrate with %s.", acquisitionElapsed(), stream.encoder.bitrateMode,
    stream.encoder.hardware ? "a hardware encoder preferred" : "no encoder preference");

  return stream;
}
