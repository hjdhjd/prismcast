/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * clock.test.ts: Unit tests for the capture extension's decision of a recording's video clock: the offset the host's clock reading implies through the
 * recording worker's own pairing of its clocks, the first video frame's delivery latency under that offset, the arrival-skew fallback and its bound, and the decision
 * between them, with the plausibility window read at each of its edges and a microsecond past each.
 *
 * The suite sits at the capture module's root beside encoder.test.ts, for the reason that suite gives: the host's program excludes the extension's directory and
 * the extension's programs include only the sources Chrome runs. Every row reads plain numbers. The host read its boot clock at 1423152967900 microseconds,
 * some 16.47 days, and its wall clock beside it, and the recording worker paired its clocks three seconds later, so the host's instant lands at 1529.5 ms on
 * the worker's clock and the offset is 1529500 less the boot reading. The video's first frame was captured 30 ms after the host's reading, which places it at
 * 1559.5 ms on the worker's clock, and each row sets its arrival to give the latency the row reads.
 */

import { ARRIVAL_SKEW_BOUND_US, BRIDGE_LATENCY_MAX_US, BRIDGE_LATENCY_MIN_US, arrivalOffsetUs, bridgeLatencyUs, bridgeOffsetUs,
  decideVideoClock } from "./extension/recordingWorker/clock.ts";
import type { ClockPair, FirstMedia } from "./extension/recordingWorker/clock.ts";
import { describe, test } from "node:test";
import type { HostClockReading } from "./protocol.ts";
import assert from "node:assert/strict";

// The host's clock reading and the recording worker's pairing three seconds after it, and the offset they give.
const READING: HostClockReading = { monotonicUs: 1423152967900, wallMs: 1760788800000 };
const PAIR: ClockPair = { monotonicMs: 4529.5, wallMs: 1760788803000 };
const BRIDGE_OFFSET_US = 1529500 - 1423152967900;

// The video's first frame, captured 30 ms after the host's reading on the boot clock, and where the bridge places it on the recording worker's clock.
const VIDEO_TIMESTAMP_US = 1423152997900;
const BRIDGED_CAPTURE_US = 1559500;

/**
 * The video's first media arriving a given latency after the bridge places its capture.
 * @param latencyUs - The delivery latency in microseconds.
 * @returns The first media.
 */
function videoAt(latencyUs: number): FirstMedia {

  return { arrivalMs: (BRIDGED_CAPTURE_US + latencyUs) / 1000, timestampUs: VIDEO_TIMESTAMP_US };
}

// The audio's first buffer as the recording worker met it, its timestamp on the worker's own clock and its arrival 17 ms after it.
const AUDIO: FirstMedia = { arrivalMs: 1580, timestampUs: 1563000 };

describe("bridgeOffsetUs", () => {

  test("places the host's wall instant on the recording worker's clock through the worker's pair, less the host's boot reading", () => {

    assert.equal(bridgeOffsetUs(READING, PAIR), BRIDGE_OFFSET_US, "the host's instant at 1529.5 ms on the recording worker's clock, less 1423152967900");
  });

  test("reads the recording worker's monotonic value as it is, and the pairing's relation alone rather than when it was taken", () => {

    // A millisecond more on the recording worker's monotonic clock moves the offset by a millisecond, and a pairing taken five seconds later on each clock, with
    // the worker's creation-time origin no part of it, lands the host's instant at the same place.
    assert.equal(bridgeOffsetUs(READING, { ...PAIR, monotonicMs: PAIR.monotonicMs + 1 }), BRIDGE_OFFSET_US + 1000, "the monotonic value enters as it is");
    assert.equal(bridgeOffsetUs(READING, { monotonicMs: PAIR.monotonicMs + 5000, wallMs: PAIR.wallMs + 5000 }), BRIDGE_OFFSET_US,
      "and a later pair of the same relation gives the same offset");
  });
});

describe("bridgeLatencyUs", () => {

  test("reads the first frame's arrival less its capture time as the offset places it, rounded to the nearest microsecond", () => {

    assert.equal(bridgeLatencyUs(videoAt(34000), BRIDGE_OFFSET_US), 34000, "34 ms between the capture at 1559.5 ms and the arrival at 1593.5 ms");
    assert.equal(bridgeLatencyUs({ arrivalMs: 1593.5004, timestampUs: VIDEO_TIMESTAMP_US }, BRIDGE_OFFSET_US), 34000, "a fraction of a microsecond rounds away");
  });
});

describe("arrivalOffsetUs", () => {

  test("places the video's first frame the arrival skew before the audio's first buffer, the skew rounded once", () => {

    /* The audio arrived 13.0002 ms after the video, which rounds once to 13000 microseconds; rounding each arrival on its own would read 13001. The video's
     * frame lands at the audio's 4531000 less that skew.
     */
    const video: FirstMedia = { arrivalMs: 1000.0004, timestampUs: VIDEO_TIMESTAMP_US };
    const audio: FirstMedia = { arrivalMs: 1013.0006, timestampUs: 4531000 };

    assert.equal(arrivalOffsetUs(audio, video), 4531000 - 13000 - VIDEO_TIMESTAMP_US);
  });

  test("takes a skew exactly at the bound, and one past it, as none whichever track arrived first", () => {

    const video: FirstMedia = { arrivalMs: 1000, timestampUs: VIDEO_TIMESTAMP_US };
    const none = 4531000 - VIDEO_TIMESTAMP_US;

    assert.equal(ARRIVAL_SKEW_BOUND_US, 1000000, "precondition: the bound is a second");
    assert.equal(arrivalOffsetUs({ arrivalMs: 2000, timestampUs: 4531000 }, video), none, "a skew of exactly a second is none");
    assert.equal(arrivalOffsetUs({ arrivalMs: 2000.001, timestampUs: 4531000 }, video), none, "and so is one a microsecond past it");
    assert.equal(arrivalOffsetUs({ arrivalMs: 0, timestampUs: 4531000 }, video), none, "and so is a second the other way");
  });
});

describe("decideVideoClock", () => {

  test("decides nothing before the video's first frame arrives", () => {

    assert.equal(decideVideoClock({ audio: AUDIO, pair: PAIR, reading: READING, video: null }), null);
  });

  test("decides the bridge for a latency inside the window, with the audio's first buffer known or not", () => {

    const expected = { latencyUs: 34000, method: "bridge", offsetUs: BRIDGE_OFFSET_US };

    assert.deepEqual(decideVideoClock({ audio: null, pair: PAIR, reading: READING, video: videoAt(34000) }), expected, "before the audio arrives");
    assert.deepEqual(decideVideoClock({ audio: AUDIO, pair: PAIR, reading: READING, video: videoAt(34000) }), expected, "and after it, the reading preferred");
  });

  test("decides the bridge at each edge of the window, which are inclusive", () => {

    assert.equal(BRIDGE_LATENCY_MIN_US, -2000, "precondition: the floor is two milliseconds below zero");
    assert.equal(BRIDGE_LATENCY_MAX_US, 500000, "precondition: and the ceiling half a second");
    assert.equal(decideVideoClock({ audio: null, pair: PAIR, reading: READING, video: videoAt(-2000) })?.method, "bridge", "at the floor");
    assert.equal(decideVideoClock({ audio: null, pair: PAIR, reading: READING, video: videoAt(500000) })?.method, "bridge", "and at the ceiling");
  });

  test("decides the arrival skew for a latency a microsecond past each edge once the audio is known, carrying the latency that ruled the bridge out", () => {

    // Each row's offset is the arrival skew's, which the arrivalOffsetUs rows above read in figures; these rows read which method decides and the latency.
    assert.deepEqual(decideVideoClock({ audio: AUDIO, pair: PAIR, reading: READING, video: videoAt(-2001) }),
      { latencyUs: -2001, method: "arrival", offsetUs: arrivalOffsetUs(AUDIO, videoAt(-2001)) }, "a microsecond below the floor");
    assert.deepEqual(decideVideoClock({ audio: AUDIO, pair: PAIR, reading: READING, video: videoAt(500001) }),
      { latencyUs: 500001, method: "arrival", offsetUs: arrivalOffsetUs(AUDIO, videoAt(500001)) }, "a microsecond past the ceiling");
  });

  test("decides the arrival skew for a reading ten seconds off, placing the video's first frame its arrival skew before the audio's first buffer", () => {

    /* The host's reading implies a latency of ten seconds. The audio's first buffer, stamped 11555.5 ms on the recording worker's clock, arrived 13 ms after the
     * video's first frame, so the frame lands at 11542.5 ms: its boot timestamp plus the offset reads there.
     */
    const video = videoAt(10000000);
    const audio: FirstMedia = { arrivalMs: video.arrivalMs + 13, timestampUs: 11555500 };
    const decision = decideVideoClock({ audio, pair: PAIR, reading: READING, video });

    assert.equal(decision?.method, "arrival", "the arrival skew places the clock");
    assert.equal(decision.latencyUs, 10000000, "carrying the ten seconds the reading implied");
    assert.equal(VIDEO_TIMESTAMP_US + decision.offsetUs, 11542500, "and the video's first frame lands 13 ms before the audio's first buffer");
  });

  test("decides nothing for a latency outside the window while the audio's first buffer has yet to arrive", () => {

    assert.equal(decideVideoClock({ audio: null, pair: PAIR, reading: READING, video: videoAt(500001) }), null, "past the ceiling");
    assert.equal(decideVideoClock({ audio: null, pair: PAIR, reading: READING, video: videoAt(-2001) }), null, "and below the floor");
  });
});
