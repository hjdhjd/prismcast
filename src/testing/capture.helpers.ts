/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * capture.helpers.ts: The capture doubles a suite stands in for a capture: the capture stream double a real capture session owns, and the capture session double a
 * suite stands in for a real session, so each shape lives in one place and a member its interface gains reaches every suite through one literal. Each double
 * models a healthy capture from the same defaults: its recording worker resolved a hardware encoder at the variable mode and Chrome's AAC encoder for its
 * audio, and its sound arrives at every read on the row's clock with no picture frame read.
 *
 * The stream double is a real PassThrough, as a capture's muxer is a real stream, so a session over it destroys, ends and fails a genuine one. Its start skew
 * and its video clock settle at once, as a healthy recording worker sends each as it starts, and its recording completes as an acquired capture's does: at the
 * first stop, and at the stream's close, which the acquisition answers with a stop. A row hooks each destroy and each stop it wants to observe.
 *
 * The session double's segmenter cuts a segment at every read, its recording runs and it holds no frame rate report. A row states what its session means
 * through the options, and the double records what a row asks of it: the segmenter wired to it and each disposal, which tears nothing down, so it reads not
 * disposed throughout.
 */

import type { CaptureStream, ResolvedEncoder, VideoClock, VideoRate } from "../capture/index.ts";
import type { CaptureSession } from "../streaming/setup/captureSession.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { FMP4SegmenterResult } from "../streaming/packaging/fmp4Segmenter.ts";
import type { Nullable } from "../types/index.ts";
import { PassThrough } from "node:stream";
import { systemClock } from "homebridge-plugin-utils";

/**
 * Answers the encoders a healthy capture's recording worker resolves, a hardware encoder at the variable mode and Chrome's AAC encoder at 128 kbps, fresh for
 * each double as each recording resolves its own, so a row that reads a session's encoder by identity tells one capture's from another's.
 * @returns The encoders.
 */
function healthyEncoder(): ResolvedEncoder {

  return Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 128000, encoder: "chrome" }, bitrateMode: "variable", hardware: true });
}

/**
 * Answers a healthy capture's track arrivals on a clock: its sound arriving at every read, stamped with the clock's monotonic reading as the muxer stamps it, with
 * no picture frame read.
 * @param clock - The clock whose monotonic reading the sound's arrivals take.
 * @returns The arrivals reader.
 */
function healthyArrivals(clock: Clock): () => { audio: number; video: null } {

  return (): { audio: number; video: null } => ({ audio: clock.monotonic(), video: null });
}

/**
 * A capture stream double: a real PassThrough carrying the members a capture stream adds to the stream.
 */
export type CaptureStreamDouble = CaptureStream & PassThrough;

/**
 * What a row states of its capture stream double, each part it leaves out standing for a healthy capture's.
 */
export interface CaptureStreamDoubleOptions {

  // The clock the sound's arrivals read. Defaults to the system clock a real capture stamps its arrivals on, so a row whose monitor runs on a test clock names it.
  readonly clock?: Clock;

  // The encoder the recording worker resolved. Defaults to a hardware encoder at the variable mode.
  readonly encoder?: ResolvedEncoder;

  // Invoked at each destroy call, the session's disposal among them, before the stream's own destroy runs, so a row counts the calls or places them among others.
  readonly onDestroy?: () => void;

  // Invoked at each stop call, so a row counts the stop requests its recording received.
  readonly onStop?: () => void;

  // The recording's completion, which a row settles itself, and which every stop then answers with. Defaults to an acquired capture's completion, settled at the
  // first stop and at the stream's close.
  readonly stopped?: Promise<void>;
}

/**
 * Builds a capture stream double over a real PassThrough, its encoder, its track arrivals, its start skew, its video clock and its recording's completion a
 * healthy capture's unless a row states its own.
 * @param options - What the row states of the stream: the clock its sound arrives on, its encoder, the hooks its destroy and its stop call, and its recording's
 *                  completion.
 * @returns The stream double.
 */
export function makeCaptureStreamDouble({ clock = systemClock, encoder = healthyEncoder(), onDestroy, onStop, stopped }: CaptureStreamDoubleOptions = {}):
CaptureStreamDouble {

  const completion = Promise.withResolvers<undefined>();
  const stream = new PassThrough();
  const destroy = stream.destroy.bind(stream);
  const recording = stopped ?? completion.promise;

  stream.once("close", () => { completion.resolve(undefined); });

  return Object.assign(stream, {

    destroy: (error?: Error): PassThrough => {

      onDestroy?.();

      return destroy(error);
    },
    encoder,
    lastSampleArrivals: healthyArrivals(clock),
    startSkewMs: Promise.resolve(0),
    stop: (): Promise<void> => {

      onStop?.();
      completion.resolve(undefined);

      return recording;
    },
    stopped: recording,
    videoClock: Promise.resolve<VideoClock>({ latencyMs: 0, method: "bridge" })
  });
}

/**
 * A capture session double: the members a capture session answers, beside what a row asked of it.
 */
export interface CaptureSessionDouble extends CaptureSession {

  // The segmenter attachSegmenter last received, or null before one was wired. Wiring leaves the session's own segmenter in place.
  readonly attached: () => Nullable<FMP4SegmenterResult>;

  // How many times dispose() or [Symbol.dispose]() has been called on the double.
  readonly disposals: () => number;
}

/**
 * What a row states of its capture session double, each part it leaves out standing for a healthy capture's. The session's segmenter is the builder's own
 * double, whose index segmentIndex reads, unless segmenter names the segmenter outright, and the type refuses a row that states segmentIndex beside segmenter.
 */
export type CaptureSessionDoubleOptions = {

  // The clock the default arrivals read. Defaults to the system clock a real capture stamps its arrivals on, so a row whose monitor runs on a test clock names it.
  readonly clock?: Clock;

  // The encoder the session's capture resolved. Defaults to a hardware encoder at the variable mode.
  readonly encoder?: ResolvedEncoder;

  // Whether the recording ended under the session, or a reader the session asks at every read. Defaults to a recording still running.
  readonly ended?: boolean | (() => boolean);

  // What the session answers for each track's last arrival, or null for a capture no track has delivered a frame on. Defaults to the sound arriving at every
  // read on the clock, with no picture frame read, as a healthy capture's does.
  readonly lastSampleArrivals?: Nullable<CaptureSession["lastSampleArrivals"]>;

  // Invoked as attachSegmenter runs, so a row can observe the instant of the wire-up.
  readonly onAttach?: () => void;

  // The frame rate report the session holds. Defaults to none, as a capture whose measurement has not settled holds none.
  readonly videoRate?: Nullable<VideoRate>;
} & ({

  // Reads the index of the builder's own segmenter double, whose discontinuity mark records nothing. Defaults to an index that advances at every read, as a
  // capture cutting segments reports.
  readonly segmentIndex?: () => number;
  readonly segmenter?: never;
} | {

  readonly segmentIndex?: never;

  // The session's segmenter, or null for a session whose segmenter has not attached yet.
  readonly segmenter: Nullable<FMP4SegmenterResult>;
});

/**
 * Builds a capture session double, typed whole as the session's own interface, over the parts a row states. Its end signal never aborts and its fault does
 * nothing, because a double's pipeline has nothing to end or fail.
 * @param options - What the row states of the session: the clock its sound arrives on, its encoder, its recording's end, its track arrivals, the wire-up hook,
 *                  its segmenter or its segmenter's index, and its frame rate report.
 * @returns The session double.
 */
export function makeCaptureSessionDouble({ clock = systemClock, encoder = healthyEncoder(), ended = false, lastSampleArrivals = healthyArrivals(clock), onAttach,
  segmentIndex, segmenter, videoRate = null }: CaptureSessionDoubleOptions = {}): CaptureSessionDouble {

  let attached: Nullable<FMP4SegmenterResult> = null;
  let cut = 0;
  let disposals = 0;

  const dispose = (): void => { disposals++; };

  return {

    attachSegmenter: (incoming: FMP4SegmenterResult): void => {

      attached = incoming;
      onAttach?.();
    },
    attached: (): Nullable<FMP4SegmenterResult> => attached,
    disposals: (): number => disposals,
    dispose,
    disposed: false,
    encoder,
    end: new AbortController().signal,

    get ended(): boolean {

      return (typeof ended === "function") ? ended() : ended;
    },

    fault: (): void => { /* A double's pipeline has nothing to fail. */ },
    lastSampleArrivals: lastSampleArrivals ?? ((): { audio: null; video: null } => ({ audio: null, video: null })),
    segmenter: (segmenter !== undefined) ? segmenter :
      { getSegmentIndex: segmentIndex ?? ((): number => ++cut), markDiscontinuity: (): void => undefined } as unknown as FMP4SegmenterResult,
    videoRate,
    [Symbol.dispose]: dispose
  };
}
