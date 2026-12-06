/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * clock.ts: The recording worker's decision of a recording's video clock, the constant that carries a video frame's timestamp onto the clock the recording's
 * audio buffers already read.
 *
 * Chrome stamps a tab capture's video frames with its boot-relative monotonic clock and the audio buffers of a transferred stream with the clock of the realm
 * that reads them, the recording worker's own, so the tracks' timestamps share no zero, and the worker decides one offset per recording that places the video's
 * on the audio's clock. The host reads its boot-relative monotonic clock beside its wall clock at the recording's start and hands the reading over in the
 * settings, and the worker reads its own monotonic and wall clocks back to back when the settings arrive, mapping the host's wall instant onto its monotonic
 * clock through that pairing. The worker's monotonic clock counts from the worker's creation, which follows the host's reading, so the host's instant maps onto a
 * small negative figure on it, and every function here is signed. What error remains is the millisecond quantization of the host's and the worker's wall reads.
 *
 * The host's reading is believed when the first video frame's delivery latency it implies, the frame's arrival less its capture time as the reading places it,
 * lies within a window. A reading outside it - a slept Mac whose monotonic clock paused with the frame clock, or a platform where the host's monotonic clock
 * and Chrome's frame clock differ - would place the picture seconds from the sound, so the worker falls back to the tracks' arrival skew: the video's first
 * frame is placed that skew before the audio's first buffer, the audio and video pipelines' latencies taken as equal, and a skew of a second or more is taken
 * as none, which places the tracks' first samples together. Every function here is pure over plain numbers, so a suite reads the decision without a worker.
 */

import type { HostClockReading, VideoClockMethod } from "../../protocol.ts";

/* The window, inclusive at each edge, a first video frame's implied delivery latency must lie in for the host's clock reading to be believed, in microseconds.
 * The floor is the headroom the host's and the worker's integer wall reads need, since each truncates and their difference can read a millisecond high or
 * low, and the ceiling is several frames of pipeline latency with room for a stall.
 */
export const BRIDGE_LATENCY_MIN_US = -2000;
export const BRIDGE_LATENCY_MAX_US = 500000;

// The arrival skew, in microseconds, at or past which the fallback assumes none, whichever track arrived first: a skew that large is one track's start
// stalling rather than a difference between the audio and video pipelines' latencies.
export const ARRIVAL_SKEW_BOUND_US = 1000000;

// Microseconds in a millisecond, the unit the recording worker's clocks read in.
const MICROSECONDS_PER_MILLISECOND = 1000;

/**
 * The recording worker's own clocks, read back to back: its monotonic clock, performance.now(), and its wall clock, Date.now(), each in milliseconds.
 */
export interface ClockPair {

  readonly monotonicMs: number;
  readonly wallMs: number;
}

/**
 * A track's first media as the recording worker met it: its arrival, on the worker's monotonic clock in milliseconds, and the timestamp it carried in
 * microseconds, on the clock its track stamps it with.
 */
export interface FirstMedia {

  readonly arrivalMs: number;
  readonly timestampUs: number;
}

/**
 * A recording's video clock as the recording worker decided it: the method that placed it, the offset in microseconds that carries a video frame's timestamp
 * onto the worker's clock, and the first video frame's delivery latency in microseconds that the host's clock reading implied, which every method carries.
 */
export interface VideoClockDecision {

  readonly latencyUs: number;
  readonly method: VideoClockMethod;
  readonly offsetUs: number;
}

/**
 * Places the host's clock reading on the recording worker's clock: the host's wall instant mapped onto the worker's monotonic clock through the worker's
 * pair, less the host's monotonic reading, so a video frame's timestamp plus the answer reads on the worker's clock.
 * @param reading - The host's clock reading at the recording's start.
 * @param pair - The recording worker's own clocks, read back to back when the recording's settings arrived.
 * @returns The offset in microseconds, the mapped instant rounded to the nearest.
 */
export function bridgeOffsetUs(reading: HostClockReading, pair: ClockPair): number {

  return Math.round((pair.monotonicMs + reading.wallMs - pair.wallMs) * MICROSECONDS_PER_MILLISECOND) - reading.monotonicUs;
}

/**
 * Reads the first video frame's delivery latency under an offset: its arrival on the recording worker's clock less its capture time as the offset places it
 * there.
 * @param video - The video track's first media.
 * @param offsetUs - The offset that carries a video timestamp onto the recording worker's clock.
 * @returns The latency in microseconds, rounded to the nearest.
 */
export function bridgeLatencyUs(video: FirstMedia, offsetUs: number): number {

  return Math.round((video.arrivalMs * MICROSECONDS_PER_MILLISECOND) - (video.timestampUs + offsetUs));
}

/**
 * Derives the fallback's offset from the tracks' first media: the audio's first timestamp less the arrival skew, less the video's first timestamp, so the
 * video's first frame lands the skew before the audio's first buffer. The skew is the audio's first arrival less the video's in microseconds, rounded once,
 * and is taken as zero at or past ARRIVAL_SKEW_BOUND_US, whichever track arrived first.
 * @param audio - The audio track's first media.
 * @param video - The video track's first media.
 * @returns The offset in microseconds.
 */
export function arrivalOffsetUs(audio: FirstMedia, video: FirstMedia): number {

  const skewUs = Math.round((audio.arrivalMs - video.arrivalMs) * MICROSECONDS_PER_MILLISECOND);
  const boundedSkewUs = (Math.abs(skewUs) >= ARRIVAL_SKEW_BOUND_US) ? 0 : skewUs;

  return audio.timestampUs - boundedSkewUs - video.timestampUs;
}

/**
 * Decides a recording's video clock from what the recording worker has met so far: the host's clock reading when the first video frame's latency it implies lies within
 * the window, the arrival skew when it does not and the audio's first media is in, and no decision while the video's first media, or for a reading outside
 * the window the audio's, has yet to arrive.
 * @param options - What the decision reads.
 * @param options.audio - The audio track's first media, or null before it arrives.
 * @param options.pair - The recording worker's own clocks, read back to back when the recording's settings arrived.
 * @param options.reading - The host's clock reading at the recording's start.
 * @param options.video - The video track's first media, or null before it arrives.
 * @returns The decision, or null when it cannot be made yet.
 */
export function decideVideoClock({ audio, pair, reading, video }: { audio: FirstMedia | null; pair: ClockPair; reading: HostClockReading;
  video: FirstMedia | null; }): VideoClockDecision | null {

  if(!video) {

    return null;
  }

  const bridgedUs = bridgeOffsetUs(reading, pair);
  const latencyUs = bridgeLatencyUs(video, bridgedUs);

  if((latencyUs >= BRIDGE_LATENCY_MIN_US) && (latencyUs <= BRIDGE_LATENCY_MAX_US)) {

    return { latencyUs, method: "bridge", offsetUs: bridgedUs };
  }

  return audio ? { latencyUs, method: "arrival", offsetUs: arrivalOffsetUs(audio, video) } : null;
}
