/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSession.ts: The capture-pipeline composite for PrismCast.
 *
 * A capture-mode stream is fed by an ordered pipeline of resources: the capture stream, the fragmented MP4 the capture module muxes from the samples the capture
 * extension's encoders send, and the fMP4 segmenter that consumes it. These resources require a specific teardown order, which is why CaptureSession
 * encapsulates it behind a single Disposable, so every owner that tears a capture pipeline down does so identically and no owner ever has to know the order.
 *
 * Data flow:
 *
 *   rawCaptureStream (fMP4)  --pipe-->  segmenter
 *
 * Teardown order is destroy -> stop:
 *
 *   1. Destroy the capture stream. destroy() schedules the stream's close emission; the capture's own close handler then sends the recording's stop to the
 *      capture extension on a later tick, provided the browser is still connected. That "still connected" guarantee is owned by the CALLER (which must not tear
 *      the browser down before disposing), not by disposal ordering. Without the stop, Chrome's tabCapture state lingers and a later capture acquisition fails with
 *      "Cannot capture a tab with an active stream."
 *   2. Stop the segmenter. Its input, the capture stream, has now been destroyed; stop() detaches its listeners and flushes the parser.
 *
 * Every underlying operation is safe to call more than once (Readable.destroy() guards on destroyed, segmenter.stop() guards on stopped), and the session adds its
 * own disposed flag so a double dispose is a cheap no-op. Every teardown operation is synchronous, so the composite is a synchronous Disposable: the asynchronous
 * aftermath (the recording's stop, the capture settling) is fire-and-forget by design; no caller needs to await it. Keeping disposal synchronous keeps
 * terminateStream() synchronous and the recovery hot path allocation-free.
 *
 * A recording that finishes on its own is a dead recording rather than a teardown, and the session reads it from the recording's own signals, not the stream's end,
 * which a stream nobody reads - a replacement before its swap - never emits. The first is the recording's own completion, CaptureStream.stopped, resolving while
 * the session stands: a lost offscreen document, a closed tab or an encoder failure closes the recording's socket, and disposal is the only other path that
 * completes it. The second is the stream's error, a muxer refusal, which ends the recording whatever the session's state. Either aborts the session's end
 * signal, whose aborted state is what ended reads, so the two are one reading: the monitor answers ended on its next tick the way it answers a stalled pipeline,
 * and a tab replacement's tune ends at the signal the moment it aborts. A segmenter that cannot parse what it was fed reports the fault through the session,
 * which ends the stream with it, so that death aborts the same signal through the stream's own error, and the monitor's ladder answers it for every death alike.
 * The session reports each fault once, whichever reaches it first: its own error listener while no segmenter is attached, or the segmenter through fault.
 *
 * Scope: the composite owns ONLY the pipeline's resources. It deliberately does NOT own the browser page or the managed-page registration - those are the stream owner's
 * concern and remain caller-owned steps (unregisterManagedPage, page.close) that must still bracket dispose() at each teardown site. Window presentation is not a
 * teardown step at all: the policy reads only whether a login is on screen, and terminateStream settles the window once the registry entry is gone. dispose() is
 * the FULL-teardown entry point: tab replacement disposes the old session and constructs a fresh one rather than mutating a live session in place.
 */
import { AUDIO_GAP_EVENT, SAMPLE_REPEAT_EVENT, VIDEO_GAP_EVENT, VIDEO_RATE_EVENT } from "../capture/index.ts";
import type { AudioGap, RepeatBytes, ResolvedEncoder, SampleRepeat, VideoClock, VideoGap, VideoRate } from "../capture/index.ts";
import { LOG, formatError, logCaptureLoad } from "../utils/index.ts";
import { AsyncLocalStorage } from "node:async_hooks";
import type { CaptureStream } from "../browser/index.ts";
import type { FMP4SegmenterResult } from "./fmp4Segmenter.ts";
import type { Nullable } from "../types/index.ts";

// Microseconds in a millisecond, the unit a dropped repeat's line states its sample's time in.
const MICROSECONDS_PER_MILLISECOND = 1000;

// The words a dropped repeat's line closes on for each verdict the capture muxer reports on its bytes, keyed by the verdict so the compiler holds every verdict
// to its words.
const REPEAT_BYTES_PHRASE: Readonly<Record<RepeatBytes, string>> = {

  copy: "a byte-for-byte copy of its predecessor",
  encode: "a second encode whose bytes differ from its predecessor's",
  unread: "with no held predecessor to compare"
};

// Types.

/**
 * The composite handle owning a capture-mode stream's pipeline resources. Implements the project's dispose() convention and TC39 Symbol.dispose so owners may tear
 * the pipeline down explicitly (terminateStream, tab replacement, the native upgrade) or via a scope-bound "using" declaration during setup. The segmenter is
 * attached after construction because it is created one phase later than the capture stream (see attachSegmenter).
 */
export interface CaptureSession extends Disposable {

  // Attaches the fMP4 segmenter and pipes the pipeline output into it. Called once, after the segmenter is created. If the session was already disposed (the stream
  // was terminated mid-setup), the incoming segmenter is stopped immediately instead of being wired to a torn-down pipeline, so callers never have to detect and
  // stop an orphaned segmenter themselves.
  readonly attachSegmenter: (segmenter: FMP4SegmenterResult) => void;

  // Whether the session has been disposed. Once true, dispose() is a no-op and attachSegmenter() stops its argument rather than wiring it.
  readonly disposed: boolean;

  // Tears the pipeline down in the destroy -> stop order. Safe to call more than once and from any teardown path. Aliased to [Symbol.dispose].
  readonly dispose: () => void;

  // The encoder the capture resolved for its video, read from the capture stream when the session is created. The stream's identity reads its
  // hardware-acceleration mark from it each time the identity is written.
  readonly encoder: ResolvedEncoder;

  // Aborted once the recording died under the stream: with the stream's error as its reason when the capture stream failed, or with an error naming the
  // completion when the recording completed while the session stood. A disposal never aborts it, while a stream error arriving after a disposal still does, as
  // ended reads. A tab replacement's tune races it, so a replacement whose fresh recording dies mid-tune fails at once rather than tuning a dead capture.
  readonly end: AbortSignal;

  // Whether the recording died under the stream, the end signal's aborted state. The monitor reads it as a dead pipeline, and a tab replacement discards a
  // replacement that reads it before its swap.
  readonly ended: boolean;

  // Reports a fault in the pipeline the capture stream feeds and ends the stream with it, unless the stream is already destroyed, so ended rises through the
  // stream's own error. The segmenter's error handling calls it for every error it meets. A fault is reported once per session, and a disposed session's fault
  // does nothing, because its teardown already ended the stream.
  readonly fault: (error: Error) => void;

  // Answers when each of the capture's tracks last delivered a sample frame, the capture stream's own reading, which the monitor reads beside a segment stall.
  readonly lastSampleArrivals: CaptureStream["lastSampleArrivals"];

  // The attached fMP4 segmenter, or null before attachSegmenter() has run. Exposed read-only so the registry, monitor, and shutdown resume-state collector can
  // read segment indices, init segments, and session statistics without reaching past the session. The reference is retained after disposal because the segmenter's
  // accumulated statistics remain valid and readable after stop(), even though every current caller reads them before disposing.
  readonly segmenter: Nullable<FMP4SegmenterResult>;

  // The frame rate the encoder settled on for the rate the page delivers, beside the page's rate, as the capture last reported it: at the measurement's first
  // settlement and on each retune. Null until the measurement first settles. The stream's status reads it beside the encoder's bitrate and mode, and the
  // stream's end line names it when it sits off the stream's own rate.
  readonly videoRate: Nullable<VideoRate>;

  // TC39 explicit resource management hook. Aliases dispose() so "using session = createCaptureSession(...)" produces deterministic teardown at scope exit,
  // including on a thrown error.
  readonly [Symbol.dispose]: () => void;
}

/**
 * Options for createCaptureSession. The segmenter is intentionally absent: it is created in a later phase and wired via the returned handle's attachSegmenter().
 */
export interface CreateCaptureSessionOptions {

  // The capture stream from the tab capture, the fragmented MP4 the segmenter consumes. Destroyed during disposal to release Chrome's tabCapture state while the
  // browser is still connected.
  readonly rawCaptureStream: CaptureStream;
}

// Factory.

/**
 * Creates a CaptureSession over an already-acquired capture stream, which is the pipeline output the segmenter will consume.
 * @param options - The capture stream to own.
 * @returns A CaptureSession handle.
 */
export function createCaptureSession(options: CreateCaptureSessionOptions): CaptureSession {

  const { rawCaptureStream } = options;
  const endController = new AbortController();

  let disposed = false;
  let droppedRepeats = 0;
  let filledGaps = 0;
  let filledMs = 0;
  let reported = false;
  let segmenter: Nullable<FMP4SegmenterResult> = null;
  let videoPausedMs = 0;
  let videoPauses = 0;
  let videoRate: Nullable<VideoRate> = null;

  // The recording completing while the session stands is the recording dying under its stream. Disposal completes it too, through the stop the stream's close
  // sends, so the disposed term keeps a teardown from ever reading as a dead recording.
  void rawCaptureStream.stopped.then(() => {

    if(!disposed) {

      endController.abort(new Error("The capture's recording ended on its own."));
    }
  });

  /* The one report of a fault, shared by the stream's error listener and fault, so each fault logs once whichever of them reaches it first. A stream error the
   * listener reported can still reach fault afterwards, and a parse fault that fault reported reaches it a second time through the segmenter's error handling once
   * fault has ended the stream with that error. The report is bound to the context the session was created in, because each reader runs from the socket's
   * callbacks, outside any stream's context, and the line belongs to this stream.
   */
  const report = AsyncLocalStorage.bind((error: Error): void => {

    if(reported) {

      return;
    }

    reported = true;

    LOG.error("The capture stream failed: %s.", formatError(error));
  });

  // A failed stream is a dead recording whatever the session's state. The listener reports the fault only while no segmenter is attached, because an attached
  // segmenter hands every error it meets to fault. The recording's own listener already keeps the event from ever going unhandled, so this one only reads it.
  rawCaptureStream.on("error", (error: Error): void => {

    endController.abort(error);

    if(!segmenter) {

      report(error);
    }
  });

  // The startup skew the capture extension measured, logged once per recording so the gap between the two tracks' first captures stays observable.
  void rawCaptureStream.startSkewMs.then((skewMs: number) => {

    LOG.debug("streaming:setup", "Capture start skew between the audio and video tracks: %d ms.", skewMs);
  });

  /* The video clock the capture extension placed, logged once per recording with the first frame's latency the host's clock reading implied. The reading is
   * the default, so its line is debug; the arrival fallback is a deviation from it, so its line is information and names the latency that ruled the reading
   * out. The continuation inherits the session's context through the promise, as the skew's does.
   */
  void rawCaptureStream.videoClock.then((videoClock: VideoClock) => {

    if(videoClock.method === "bridge") {

      LOG.debug("streaming:setup", "Capture video clock placed by the host's clock reading; the first frame arrived %d ms after its capture.",
        Math.round(videoClock.latencyMs));

      return;
    }

    LOG.info("The capture lined up its video with its audio by their arrival times, because its clock reading implied an implausible %dms delay for the " +
      "first video frame.", Math.round(videoClock.latencyMs));
  });

  /* Each gap the capture extension's audio pump met in its input, one line per gap, the gaps that inserted silence counted and summed for the capture's closing
   * line. The pump fills every positive gap past half a buffer, so a jump in the capture's own audio timestamps reaches the fill at any length, while a stall
   * of the recording worker's thread reaches it only once it outlasts the several seconds the audio queue holds. A gap that inserted silence warns, because a
   * fill leaves a silence in the recording whatever its cause; one that inserted none, a negative gap or one the pump could not fill, is a debug line. The
   * listener is bound to the context the session was created in, as report is, because the recording emits from its socket's callbacks, outside any stream's
   * context.
   */
  rawCaptureStream.on(AUDIO_GAP_EVENT, AsyncLocalStorage.bind((gap: AudioGap): void => {

    if(gap.filledMs === 0) {

      LOG.debug("streaming:capture", "Audio input gap of %d ms with no silence inserted.", Math.round(gap.gapMs));

      return;
    }

    filledGaps++;
    filledMs += gap.filledMs;

    LOG.warn("The capture's audio input had a %dms gap, so %dms of silence were inserted to keep the sound in step with the picture.", Math.round(gap.gapMs),
      Math.round(gap.filledMs));

    logCaptureLoad();
  }));

  /* Each pause the capture extension's video pump met in its input, one line per pause, counted and summed for the capture's closing lines. The pump reports
   * only a pause long enough for a viewer to notice, a freeze of the picture, and the closing line counts every one, so each pause's own line is debug under
   * streaming:capture. The listener is bound to the context the session was created in, as the audio gap's is.
   */
  rawCaptureStream.on(VIDEO_GAP_EVENT, AsyncLocalStorage.bind((gap: VideoGap): void => {

    videoPauses++;
    videoPausedMs += gap.gapMs;

    LOG.debug("streaming:capture", "The capture's video input paused for %d ms, so its picture froze for that long.", Math.round(gap.gapMs));
  }));

  /* Each report of the frame rate the capture extension's video encoder settled on for the rate the page delivers, made at the measurement's first settlement
   * and on each retune. The latest report is state the session holds for the stream's status and its end line, and the dashboard carries that fact, so each
   * report's own line naming the encoder's rate and the page's is debug. The listener is bound to the context the session was created in, as the audio gap's is.
   */
  rawCaptureStream.on(VIDEO_RATE_EVENT, AsyncLocalStorage.bind((rate: VideoRate): void => {

    videoRate = rate;

    LOG.debug("streaming:capture", "The capture's video encoder runs at %d fps, for a page delivering %d fps.", rate.configuredFps, rate.deliveredFps);
  }));

  // Each sample the capture muxer dropped for repeating its predecessor's timestamp, one line per drop naming the sample's time and the muxer's verdict on its
  // bytes, which tells a frame the capture delivered twice from a second encode. The capture's closing line counts every drop, so each drop's own line is
  // debug under streaming:capture. The listener is bound to the context the session was created in, as the audio gap's is.
  rawCaptureStream.on(SAMPLE_REPEAT_EVENT, AsyncLocalStorage.bind((repeat: SampleRepeat): void => {

    droppedRepeats++;

    LOG.debug("streaming:capture", "The capture's %s track dropped a sample at %d ms whose timestamp repeated its predecessor's, %s.", repeat.track,
      Math.round(repeat.timestampUs / MICROSECONDS_PER_MILLISECOND), REPEAT_BYTES_PHRASE[repeat.bytes]);
  }));

  /* The capture's closing lines, written once from dispose: the audio line when any silence was inserted, the video line when any pause was seen and the drop
   * line when any repeated sample was dropped, each independently of the others. They are bound at creation as report is, because every teardown path disposes
   * outside the stream's context. The totals are this capture's own rather than a part of the segmenter's session summary, because a tab replacement starts a
   * new capture with a session of its own, while the segmenter carries its statistics across a replacement by a design of its own.
   */
  const summarize = AsyncLocalStorage.bind((): void => {

    if(filledGaps > 0) {

      LOG.info("This capture filled %d audio gap%s with %dms of silence in all.", filledGaps, (filledGaps === 1) ? "" : "s", Math.round(filledMs));
    }

    if(videoPauses > 0) {

      LOG.info("This capture's video paused %d time%s, freezing the picture for %dms in all.", videoPauses, (videoPauses === 1) ? "" : "s",
        Math.round(videoPausedMs));
    }

    if(droppedRepeats > 0) {

      LOG.info("This capture dropped %d frame%s that repeated the timestamp of the frame before.", droppedRepeats, (droppedRepeats === 1) ? "" : "s");
    }
  });

  const attachSegmenter = (incoming: FMP4SegmenterResult): void => {

    // The stream was terminated before the segmenter could be wired (a rare mid-setup race). Stop the orphan rather than piping it into a pipeline that has already
    // been torn down; the debug breadcrumb keeps this rare race observable. This is the single home for that cleanup, so callers never replicate it.
    if(disposed) {

      LOG.debug("streaming:setup", "Segmenter attached to an already-disposed capture session; stopping the orphan.");
      incoming.stop();

      return;
    }

    segmenter = incoming;

    // Pipe the capture stream into the segmenter. The segmenter attaches its own data/end/error listeners to the stream.
    incoming.pipe(rawCaptureStream);
  };

  const dispose = (): void => {

    if(disposed) {

      return;
    }

    disposed = true;

    // Step 1: destroy the capture stream to send the recording's stop while the browser is still connected.
    if(!rawCaptureStream.destroyed) {

      rawCaptureStream.destroy();
    }

    // Step 2: stop the segmenter, whose input has now been destroyed.
    segmenter?.stop();

    // The capture's closing lines come once its pipeline is down, and a destroyed stream reports no further gap.
    summarize();
  };

  // A fault ends the stream with its error, which the listener above reads as ended, so a fault the stream itself never raised dies the way a refusal does.
  const fault = (error: Error): void => {

    if(disposed) {

      return;
    }

    report(error);

    if(!rawCaptureStream.destroyed) {

      rawCaptureStream.destroy(error);
    }
  };

  return {

    attachSegmenter,
    dispose,
    [Symbol.dispose]: dispose,

    get disposed(): boolean {

      return disposed;
    },

    encoder: rawCaptureStream.encoder,
    end: endController.signal,

    get ended(): boolean {

      return endController.signal.aborted;
    },

    fault,
    lastSampleArrivals: rawCaptureStream.lastSampleArrivals,

    get segmenter(): Nullable<FMP4SegmenterResult> {

      return segmenter;
    },

    get videoRate(): Nullable<VideoRate> {

      return videoRate;
    }
  };
}
