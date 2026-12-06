/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.ts: The recording worker's video encoding: the stream of the tab's video track processor, which the offscreen document built and transferred, read
 * into a WebCodecs VideoEncoder, every output chunk handed to the recording's frame writer.
 *
 * The encoder starts at the configuration the host asked for - the codec string, the surface, the frame rate, the bitrate and the bitrate mode - in realtime
 * latency mode, resolved along a ladder that puts acceleration before the mode: a hardware encoder preferred at the requested mode and then at variable, and only
 * then no preference at each, so a hardware encoder is never given up to keep a constant rate. The keyframe cadence is PrismCast's own, in media time: the first frame
 * is requested as a key, and so is every frame whose timestamp is at least the key interval past the last frame requested as one, which a frame still in flight
 * behind a request can never satisfy twice. A request the encoder did not honor - the requested frame's output arriving as a delta chunk, or a later output
 * arriving with none for it because the encoder dropped the frame - is made again on the next frame, so the cadence holds whatever the encoder drops.
 *
 * The encoder then follows the frame rate the tab delivers, measured over a tumbling window of RATE_WINDOW_US of capture timestamps and held between the host's
 * floor and the requested rate, because the encoder budgets bits per expected frame, so a page delivering fewer frames than asked for would otherwise encode at a
 * fraction of the configured bitrate. The requested rate is the ceiling, because the codec string's level is derived from it, and the floor bounds how far a still
 * or starved picture may inflate the per-frame budget. The rate the encoder settled on is reported to the host as a video rate frame, at the measurement's first
 * settlement and on each retune, so the host learns the rate of an encoder that never moves as well as of one that does. A changed decoder description after a
 * retune is not sent, because the description goes out once and the container's timing, not the parameter sets', governs playback.
 *
 * A software encoder can fall behind the tab, so a frame arriving while more frames than the host's shed bound already wait in the encoder's queue is closed
 * unencoded, which sheds frames the way a recorder does under load rather than holding the tab's capture back. A frame arriving more than VIDEO_GAP_REPORT_US
 * past its predecessor is a freeze the viewer saw, reported to the host as a video gap frame and otherwise encoded or shed as any frame is. Nothing is filled,
 * because the encoder passes each frame's capture timestamp through and the host writes each sample's duration as the gap to its successor, so the timeline is
 * already true. A static tab needs no frames of PrismCast's own: the track keeps delivering frames over a still picture, so video samples keep flowing. The
 * pump runs on the recording worker's own thread, and the queue the document built the track processor with, a few frames deep, absorbs this thread's pauses:
 * a brief one drops no frame, while a long one still does. Every frame is closed once it is handed to the encoder or dropped.
 */

import type { SampleFrameWriter } from "./frames.ts";
import type { VideoBitrateMode } from "../../../protocol.ts";

/**
 * A video capture as the encoder is asked about it and configured for.
 */
export interface VideoCapture {

  readonly bitrate: number;
  readonly codec: string;
  readonly frameRate: number;
  readonly height: number;
  readonly width: number;
}

/**
 * One attempt of the encoder ladder: the acceleration preference and the bitrate mode a capture is asked about and configured with together, so the ask and the
 * configure read the same step.
 */
export interface EncoderStep {

  readonly acceleration: HardwareAcceleration;
  readonly bitrateMode: VideoBitrateMode;
}

/**
 * The configuration a capture is encoded at, and the step of the ladder the platform accepted it at.
 */
export interface ResolvedVideoEncoderConfig {

  readonly config: VideoEncoderConfig;
  readonly step: EncoderStep;
}

// The accelerations the ladder tries, in order: a hardware encoder preferred, and then no preference, which software encoding satisfies.
const LADDER_ACCELERATIONS: readonly HardwareAcceleration[] = [ "prefer-hardware", "no-preference" ];

// The pause between a frame's capture timestamp and its predecessor's past which the frame is reported as a video gap: half a second, the pause a viewer
// notices, so the routine hiccups of a fraction of that pass unreported.
export const VIDEO_GAP_REPORT_US = 500000;

// The tumbling window over which the delivered frame rate is measured: four seconds, long enough that a hiccup of a frame moves a 30 fps reading by under one
// and short enough that the first retune lands within the stream's opening segments.
export const RATE_WINDOW_US = 4000000;

// The least difference in frames a second between the delivered rate and the configured one that earns a retune, because a smaller difference moves the
// per-frame budget by under a tenth and would churn the encoder on rounding noise.
export const RATE_RETUNE_MIN_DELTA = 3;

// Microseconds in a second, the unit a window's frame count is read against.
const MICROSECONDS_PER_SECOND = 1000000;

/**
 * One running video encoding.
 */
export interface VideoEncoding {

  // Resolves once the first key chunk has been handed to the frame writer, which sends it once the recording's video clock is decided.
  readonly firstKey: Promise<void>;

  // Stops the track processor and closes the encoder. Safe to call more than once.
  stop(): void;
}

/**
 * Returns the ladder of encoder attempts for a requested bitrate mode, in the order they are asked: for a hardware encoder preferred and then for no preference,
 * the requested mode and then variable, the mode every capture can fall back to. A step whose mode repeats the one before it under the same acceleration is
 * dropped, so a variable request asks each acceleration once. Acceleration comes first, so a hardware encoder that refuses a constant rate still encodes the
 * capture, at a variable one.
 * @param bitrateMode - The bitrate mode the recording asked for.
 * @returns The steps, in order.
 */
export function encoderAttempts(bitrateMode: VideoBitrateMode): readonly EncoderStep[] {

  const modes = Array.from(new Set<VideoBitrateMode>([ bitrateMode, "variable" ]));

  return LADDER_ACCELERATIONS.flatMap((acceleration) => modes.map((mode): EncoderStep => ({ acceleration, bitrateMode: mode })));
}

/**
 * Builds the encoder configuration for a capture at one step of the ladder: the step's acceleration and bitrate mode, the codec family's bitstream block, so the
 * parameter sets travel in the description the host's init carries rather than in the bitstream, and realtime latency, so the encoder never holds frames back to
 * look ahead. An av01. string, which no capture encodes yet, takes no block. The capability ask and the configure each build their configuration here, so the
 * mode a capture is asked about is the mode it is configured with.
 * @param capture - The capture.
 * @param step - The acceleration preference and the bitrate mode.
 * @returns The configuration.
 */
export function videoEncoderConfig(capture: VideoCapture, step: EncoderStep): VideoEncoderConfig {

  const config: VideoEncoderConfig = { bitrate: capture.bitrate, bitrateMode: step.bitrateMode, codec: capture.codec, framerate: capture.frameRate,
    hardwareAcceleration: step.acceleration, height: capture.height, latencyMode: "realtime", width: capture.width };

  if(capture.codec.startsWith("avc1.")) {

    return { ...config, avc: { format: "avc" } };
  }

  if(capture.codec.startsWith("hvc1.")) {

    return { ...config, hevc: { format: "hevc" } };
  }

  return config;
}

/**
 * Asks whether the platform encodes a capture at one step of the ladder.
 * @param capture - The capture.
 * @param step - The acceleration preference and the bitrate mode.
 * @returns True when VideoEncoder.isConfigSupported accepts the configuration.
 */
export async function isVideoCaptureSupported(capture: VideoCapture, step: EncoderStep): Promise<boolean> {

  return (await VideoEncoder.isConfigSupported(videoEncoderConfig(capture, step))).supported === true;
}

/**
 * Resolves the configuration a capture is encoded at: the first step of the ladder for the requested bitrate mode that the platform accepts.
 * @param capture - The capture.
 * @param bitrateMode - The bitrate mode the recording asked for.
 * @returns The configuration and the step it was accepted at, or null when the platform refuses the capture at every step.
 */
export async function resolveVideoEncoderConfig(capture: VideoCapture, bitrateMode: VideoBitrateMode): Promise<ResolvedVideoEncoderConfig | null> {

  for(const step of encoderAttempts(bitrateMode)) {

    // eslint-disable-next-line no-await-in-loop -- the ladder is asked in order and stops at the first step the platform accepts.
    if(await isVideoCaptureSupported(capture, step)) {

      return { config: videoEncoderConfig(capture, step), step };
    }
  }

  return null;
}

/**
 * Returns the pause between a frame's capture timestamp and its predecessor's when it is long enough to report, more than VIDEO_GAP_REPORT_US.
 * @param lastUs - The predecessor's capture timestamp in microseconds, or null for a recording's first frame, which has none.
 * @param timestampUs - The frame's capture timestamp in microseconds.
 * @returns The pause in microseconds, or 0 when no predecessor stands or the pause lies within the bound.
 */
export function videoInputGapUs(lastUs: number | null, timestampUs: number): number {

  if(lastUs === null) {

    return 0;
  }

  const gapUs = timestampUs - lastUs;

  return (gapUs > VIDEO_GAP_REPORT_US) ? gapUs : 0;
}

/**
 * Returns the frame rate one window of the tab's delivery read, in whole frames a second.
 * @param frames - The frames the window counted.
 * @param spanUs - The capture time the window spanned, in microseconds.
 * @returns The delivered rate, rounded to the nearest whole frame a second.
 */
export function deliveredFrameRate(frames: number, spanUs: number): number {

  return Math.round((frames * MICROSECONDS_PER_SECOND) / spanUs);
}

/**
 * The rates a retune reads.
 */
export interface RetuneReading {

  // The highest rate a retune may configure, the requested rate.
  readonly ceiling: number;

  // The rate the encoder is configured at.
  readonly configured: number;

  // The rate the window read.
  readonly delivered: number;

  // The lowest rate a retune may configure, the host's floor.
  readonly floor: number;
}

/**
 * Returns the frame rate a retune configures for a delivered rate: the delivered rate held between the floor and the ceiling, or null when that target lies
 * within RATE_RETUNE_MIN_DELTA of the configured rate. The ceiling is the requested rate, because the codec string's level is derived from it, so a retune above
 * it could exceed the level the string names, and the requested rate is the operator's.
 * @param reading - The rates the retune reads. See RetuneReading.
 * @returns The rate to configure, or null when the encoder keeps its rate.
 */
export function retunedFrameRate({ ceiling, configured, delivered, floor }: RetuneReading): number | null {

  const target = Math.min(ceiling, Math.max(floor, delivered));

  return (Math.abs(target - configured) < RATE_RETUNE_MIN_DELTA) ? null : target;
}

/**
 * One measurement window's reading, as rateWindowDecision takes it: the rates a retune reads, the candidate the last window carried, and whether the recording
 * has reported a rate.
 */
export interface RateWindowReading extends RetuneReading {

  // The candidate the last window read, or null when no window has read one since the last agreement or the window's last restart.
  readonly pending: number | null;

  // Whether the recording has reported a rate, false until its first report, so the settlement is reported once in a recording and every later report is a
  // retune.
  readonly settled: boolean;
}

/**
 * What one measurement window decides, told apart by its report. A null report carries the candidate the next window has to read again before it is acted on,
 * or null after an agreement that reports nothing. "settled" is an agreement on the rate the encoder already runs at while the recording has reported no rate.
 * "retune" is an agreement on another rate, which the arm carries as the rate the encoder moves to. Any agreement clears the carried candidate.
 */
export type RateWindowDecision =
  { readonly pending: number | null; readonly report: null } |
  { readonly pending: null; readonly report: "settled" } |
  { readonly pending: null; readonly rate: number; readonly report: "retune" };

/**
 * Decides what one measurement window yields. The window's candidate is the rate a retune would configure, or the configured rate when the encoder keeps its
 * rate, and a candidate is acted on only when a window reads the one the last window carried, the hysteresis the delivery needs: the tab capturer delivers the
 * content's own rate while its sampler has locked onto the video and pads toward the requested rate otherwise, so one window's reading can flip as overlays come
 * and go, and each retune costs the encoder a flush. A candidate the last window did not read is carried forward with no report. An agreement on a rate other
 * than the configured one is a retune, and an agreement on the configured rate is the measurement's settlement, reported once in a recording, so the host
 * learns the measured rate of an encoder that never moves rather than reading nothing for the stream's life. Any agreement clears the carried candidate.
 * @param reading - The window's reading. See RateWindowReading.
 * @returns The candidate to carry forward and the report the window makes, a retune carrying the rate it configures.
 */
export function rateWindowDecision({ ceiling, configured, delivered, floor, pending, settled }: RateWindowReading): RateWindowDecision {

  const candidate = retunedFrameRate({ ceiling, configured, delivered, floor }) ?? configured;

  if(candidate !== pending) {

    return { pending: candidate, report: null };
  }

  if(candidate !== configured) {

    return { pending: null, rate: candidate, report: "retune" };
  }

  return { pending: null, report: settled ? null : "settled" };
}

/**
 * What a video encoding runs with.
 */
export interface StartVideoEncodingOptions {

  // The configuration of the step resolveVideoEncoderConfig accepted.
  readonly config: VideoEncoderConfig;

  // The media time between requested keyframes, in microseconds.
  readonly keyFrameIntervalUs: number;

  // The lowest rate a retune may configure, the host's floor; a floor equal to the configuration's frame rate retunes nothing.
  readonly minFrameRate: number;

  // Called with the encoder's or the track processor's failure.
  readonly onError: (error: unknown) => void;

  // Called once, when the pump reads its first frame, with that frame's timestamp in microseconds on the boot-relative clock Chrome stamps video frames with.
  readonly onFirstFrame: (timestampUs: number) => void;

  // The video track processor's stream, which the offscreen document built and transferred to this worker.
  readonly readable: ReadableStream<VideoFrame>;

  // The most frames the encoder's queue may hold before an arriving frame is dropped unencoded.
  readonly shedBoundFrames: number;

  // The recording's frame writer.
  readonly writer: SampleFrameWriter;
}

/**
 * The delivered-rate window of a video encoding whose configuration carries a frame rate, and the retune and report state beside it.
 */
interface RateWindow {

  // The rate the host asked for, the configuration's own, read once: the encoder's starting rate and the ceiling of every retune.
  readonly ceiling: number;

  // The rate the encoder is configured at, the ceiling until a retune moves it.
  configuredRate: number;

  // The candidate the last window read, which the next window has to read again before it is acted on, or null after an agreement and at the window's restart.
  pendingRate: number | null;

  // Whether the recording has reported a rate: false until its first report and kept through every pause after it, so the settlement is reported once in a
  // recording and every later report is a retune.
  settled: boolean;

  // The frames the window has counted since it opened.
  windowFrames: number;

  // The capture timestamp the window opened at, null until the recording's first frame.
  windowStartUs: number | null;
}

/**
 * Starts encoding a video track from its track processor's stream.
 * @param options - What the encoding runs with.
 * @returns The running encoding.
 */
export function startVideoEncoding(options: StartVideoEncodingOptions): VideoEncoding {

  const { config, keyFrameIntervalUs, minFrameRate, onError, onFirstFrame, readable, shedBoundFrames, writer } = options;
  const firstKey = Promise.withResolvers<undefined>();

  // The delivered-rate window, its ceiling the rate the configuration carries. A configuration carrying no frame rate takes no window at all.
  const rate: RateWindow | null = (config.framerate === undefined) ? null :
    { ceiling: config.framerate, configuredRate: config.framerate, pendingRate: null, settled: false, windowFrames: 0, windowStartUs: null };

  // The capture timestamp of the last frame the track delivered, encoded or shed, and null until the first, so every recording starts afresh.
  let lastUs: number | null = null;

  // The key request state: the timestamp of the last frame requested as a key, the request whose output has not arrived yet, and whether the next frame must be
  // requested as one because the encoder did not honor the last request.
  let lastRequestedUs: number | null = null;
  let pendingKeyUs: number | null = null;
  let requestAgain = false;
  let seenFirstFrame = false;
  let sentFirstKey = false;
  let stopped = false;

  const encoder = new VideoEncoder({

    error: (error: DOMException): void => {

      onError(error);
    },
    output: (chunk: EncodedVideoChunk, metadata?: EncodedVideoChunkMetadata): void => {

      // An output at or past the requested key's timestamp settles the request: honored when it is that frame's key chunk, and made again otherwise.
      if((pendingKeyUs !== null) && (chunk.timestamp >= pendingKeyUs)) {

        requestAgain = (chunk.timestamp > pendingKeyUs) || (chunk.type !== "key");
        pendingKeyUs = null;
      }

      writer.sendVideo(chunk, metadata);

      if(!sentFirstKey && (chunk.type === "key")) {

        sentFirstKey = true;
        firstKey.resolve(undefined);
      }
    }
  });

  encoder.configure(config);

  const reader = readable.getReader();

  /* Counts one delivered frame into the rate window and, once the window has spanned RATE_WINDOW_US, reads the rate the tab delivered over it, acts on what
   * rateWindowDecision makes of that reading, and restarts the window at this frame. A reported pause restarts the window at its frame as the recording's first
   * frame opens it, clearing the carried candidate so a freeze never reads as a low rate, and keeps the settlement, because a rate reported before the pause is
   * one the host already holds: the same delivery after it reports nothing more, while a delivery that moved past the dead band during the pause reports as a
   * retune. So the settlement is reported once in a recording and every later report is a retune. A settlement configures nothing and reports the rate the
   * encoder already runs at. A retune is one configure() with only the frame rate changed, which the platform applies to the live encoder in place after
   * flushing the pending encodes, forcing no key frame, so the key request state needs nothing; it is made only while the encoding runs and its encoder is
   * configured, and reports the rate it configured. Everything here is synchronous, so the pump's frame close and the track's queue are never held: a
   * configure() that throws reaches the pump's catch, and a refusal the platform raises later arrives through the encoder's error callback.
   */
  const measure = (timestampUs: number, paused: boolean): void => {

    if(!rate) {

      return;
    }

    if(paused || (rate.windowStartUs === null)) {

      rate.pendingRate = null;
      rate.windowFrames = 0;
      rate.windowStartUs = timestampUs;

      return;
    }

    rate.windowFrames++;

    const spanUs = timestampUs - rate.windowStartUs;

    if(spanUs < RATE_WINDOW_US) {

      return;
    }

    const delivered = deliveredFrameRate(rate.windowFrames, spanUs);
    const decision = rateWindowDecision({ ceiling: rate.ceiling, configured: rate.configuredRate, delivered, floor: minFrameRate, pending: rate.pendingRate,
      settled: rate.settled });

    rate.pendingRate = decision.pending;
    rate.windowFrames = 0;
    rate.windowStartUs = timestampUs;

    if(decision.report === "settled") {

      rate.settled = true;
      writer.sendVideoRate(rate.configuredRate, delivered);

      return;
    }

    if((decision.report !== "retune") || stopped || (encoder.state !== "configured")) {

      return;
    }

    encoder.configure({ ...config, framerate: decision.rate });
    rate.configuredRate = decision.rate;
    rate.settled = true;
    writer.sendVideoRate(decision.rate, delivered);
  };

  // Encodes one frame, or drops it when the encoder cannot take it, deciding whether it is requested as a key, after reporting any pause ahead of it and counting
  // the frame toward the delivered rate.
  const take = (frame: VideoFrame): void => {

    if(!seenFirstFrame) {

      seenFirstFrame = true;
      onFirstFrame(frame.timestamp);
    }

    // The pause is read ahead of the shed, on every frame the track delivers, so a frame the shed drops still moves the predecessor, and a pause the capture
    // itself opened is read on the next frame whatever the encoder's queue holds.
    const gapUs = videoInputGapUs(lastUs, frame.timestamp);

    if(gapUs > 0) {

      writer.sendVideoGap(gapUs);
    }

    lastUs = frame.timestamp;

    // Every frame the track delivers counts toward the delivered rate, ahead of the shed, because a frame the shed drops is still one the page delivered.
    measure(frame.timestamp, gapUs > 0);

    if(stopped || (encoder.state !== "configured") || (encoder.encodeQueueSize > shedBoundFrames)) {

      return;
    }

    const keyFrame = (lastRequestedUs === null) || requestAgain || ((frame.timestamp - lastRequestedUs) >= keyFrameIntervalUs);

    if(keyFrame) {

      lastRequestedUs = frame.timestamp;
      pendingKeyUs = frame.timestamp;
      requestAgain = false;
    }

    encoder.encode(frame, { keyFrame });
  };

  // Reads the track until the processor's stream ends or is cancelled, closing every frame once it is taken.
  const pump = async (): Promise<void> => {

    for(;;) {

      // eslint-disable-next-line no-await-in-loop -- sequential single-reader stream consumption.
      const { done, value } = await reader.read();

      if(done) {

        return;
      }

      try {

        take(value);
      } finally {

        value.close();
      }
    }
  };

  void pump().catch((error: unknown) => {

    if(!stopped) {

      onError(error);
    }
  });

  return {

    firstKey: firstKey.promise,
    stop: (): void => {

      if(stopped) {

        return;
      }

      stopped = true;
      void reader.cancel().catch(() => { /* A reader whose stream already ended has nothing left to cancel. */ });

      if(encoder.state !== "closed") {

        encoder.close();
      }
    }
  };
}
