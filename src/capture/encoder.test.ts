/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * encoder.test.ts: Unit tests for the capture extension's video encoder ladder and the one builder its capability ask and its configure share, for the video
 * pump's reading of a pause in its input, and for the audio pump's timeline functions beside them. The ladder puts the acceleration before the bitrate mode, so
 * its order is read step by step for each mode, and the builder is read whole for the step's mode and acceleration beside the codec family's bitstream block. The
 * video pump's pause is read on plain timestamps, on each side of its bound and at it. The audio pump's functions are read on plain timings and layouts, with
 * no AudioData: the expectation each buffer leaves for the next, the gap a buffer reads against it and the tolerance around it, the plan of the silence that
 * fills a gap, and the init of a slice of silence in each sample format.
 *
 * The suite sits at the capture module's root rather than beside the encoder, because the host's program excludes the extension's directory and the extension's
 * own program includes only the sources Chrome runs, so a suite beside the encoder would sit in no typecheck or lint program. The encoder's source reaches this
 * suite through its import, and the reference directive below brings in the declaration file the extension's program includes for the encoder members the DOM
 * library leaves out.
 */
// eslint-disable-next-line @typescript-eslint/triple-slash-reference -- the declaration file is a global script, which no import can bring in.
/// <reference path="./extension/encoder/platform.d.ts" />
import type { AudioBufferLayout, AudioBufferTiming } from "./extension/encoder/audio.ts";
import type { EncoderStep, VideoCapture } from "./extension/encoder/video.ts";
import { audioGapUs, expectedNextUs, silenceInit, silenceSlices } from "./extension/encoder/audio.ts";
import { describe, test } from "node:test";
import { encoderAttempts, videoEncoderConfig, videoInputGapUs } from "./extension/encoder/video.ts";
import assert from "node:assert/strict";

// The capture every builder row configures, less the codec string the row states. The numbers are incidental - what matters is that they arrive unchanged.
const CAPTURE: Omit<VideoCapture, "codec"> = { bitrate: 8000000, frameRate: 60, height: 1080, width: 1920 };

describe("encoderAttempts", () => {

  test("a constant request asks a hardware encoder at constant and then at variable, and only then no preference at each", () => {

    // Acceleration comes before the mode, so a hardware encoder that refuses a constant rate is asked at a variable one before any software encoder is.
    const expected: EncoderStep[] = [

      { acceleration: "prefer-hardware", bitrateMode: "constant" },
      { acceleration: "prefer-hardware", bitrateMode: "variable" },
      { acceleration: "no-preference", bitrateMode: "constant" },
      { acceleration: "no-preference", bitrateMode: "variable" }
    ];

    assert.deepEqual(encoderAttempts("constant"), expected);
  });

  test("a variable request asks each acceleration once, the step that would repeat variable dropped", () => {

    const expected: EncoderStep[] = [

      { acceleration: "prefer-hardware", bitrateMode: "variable" },
      { acceleration: "no-preference", bitrateMode: "variable" }
    ];

    assert.deepEqual(encoderAttempts("variable"), expected);
  });
});

describe("videoEncoderConfig", () => {

  test("carries the step's mode and acceleration beside the avc block for an avc1. codec string", () => {

    assert.deepEqual(videoEncoderConfig({ ...CAPTURE, codec: "avc1.64002A" }, { acceleration: "prefer-hardware", bitrateMode: "constant" }), {

      avc: { format: "avc" },
      bitrate: 8000000,
      bitrateMode: "constant",
      codec: "avc1.64002A",
      framerate: 60,
      hardwareAcceleration: "prefer-hardware",
      height: 1080,
      latencyMode: "realtime",
      width: 1920
    });
  });

  test("carries the step's mode and acceleration beside the hevc block for an hvc1. codec string", () => {

    assert.deepEqual(videoEncoderConfig({ ...CAPTURE, codec: "hvc1.1.6.L123.B0" }, { acceleration: "no-preference", bitrateMode: "variable" }), {

      bitrate: 8000000,
      bitrateMode: "variable",
      codec: "hvc1.1.6.L123.B0",
      framerate: 60,
      hardwareAcceleration: "no-preference",
      height: 1080,
      hevc: { format: "hevc" },
      latencyMode: "realtime",
      width: 1920
    });
  });

  test("carries the step's mode and acceleration with no bitstream block for another codec string", () => {

    // No capture encodes AV1, so an av01. string takes neither family's block.
    assert.deepEqual(videoEncoderConfig({ ...CAPTURE, codec: "av01.0.08M.08" }, { acceleration: "no-preference", bitrateMode: "constant" }), {

      bitrate: 8000000,
      bitrateMode: "constant",
      codec: "av01.0.08M.08",
      framerate: 60,
      hardwareAcceleration: "no-preference",
      height: 1080,
      latencyMode: "realtime",
      width: 1920
    });
  });
});

describe("videoInputGapUs", () => {

  test("reads no pause for a recording's first frame, which no predecessor precedes", () => {

    assert.equal(videoInputGapUs(null, 7000000), 0);
  });

  test("reads no pause for a frame a frame interval past its predecessor", () => {

    assert.equal(videoInputGapUs(1000000, 1033333), 0, "33 ms on is the next frame at 30 frames a second");
  });

  test("reads no pause for a frame exactly half a second past its predecessor", () => {

    assert.equal(videoInputGapUs(1000000, 1500000), 0, "the bound itself is within it");
  });

  test("reads the difference for a frame past half a second from its predecessor", () => {

    assert.equal(videoInputGapUs(1000000, 1500001), 500001, "a microsecond past the bound reads the pause");
    assert.equal(videoInputGapUs(1000000, 2500000), 1500000, "and so does a pause of a second and a half");
  });
});

// A buffer of 480 frames at 48 kHz, ten milliseconds of audio, stamped at a capture timestamp. Half of it, the gap tolerance, is 5000 microseconds.
function tenMillisecondBuffer(timestamp: number): AudioBufferTiming {

  return { numberOfFrames: 480, sampleRate: 48000, timestamp };
}

describe("expectedNextUs", () => {

  test("advances a buffer's timestamp by its frames at its sample rate", () => {

    assert.equal(expectedNextUs(tenMillisecondBuffer(5000000)), 5010000);
  });

  test("rounds to the nearest microsecond the duration of the buffer the tab capture delivers, which is no whole number of them", () => {

    // 441 frames at 48 kHz last 9187.5 microseconds, so a truncation reads a microsecond short of the rounding.
    assert.equal(expectedNextUs({ numberOfFrames: 441, sampleRate: 48000, timestamp: 5000000 }), 5009188);
  });
});

describe("audioGapUs", () => {

  test("reads no gap for a recording's first buffer, which no expectation precedes", () => {

    assert.equal(audioGapUs(null, tenMillisecondBuffer(7000000)), 0);
  });

  test("reads no gap for a timestamp within half a buffer of the expectation, on either side", () => {

    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(1004000)), 0, "four milliseconds late is the platform's rounding");
    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(996000)), 0, "and so is four milliseconds early");
  });

  test("reads no gap for a timestamp exactly half a buffer from the expectation, on either side", () => {

    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(1005000)), 0, "half a buffer late is still the platform's rounding");
    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(995000)), 0, "and so is half a buffer early");
  });

  test("reads the signed difference for a timestamp a microsecond past half a buffer from the expectation, on either side", () => {

    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(1005001)), 5001, "a microsecond past half a buffer late reads a positive gap");
    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(994999)), -5001, "and a microsecond past it early a negative gap");
  });

  test("reads the signed difference for a timestamp past half a buffer from the expectation, on either side", () => {

    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(1006000)), 6000, "a buffer past the expectation reads a positive gap");
    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(994000)), -6000, "and one ahead of it a negative gap");
  });
});

describe("silenceSlices", () => {

  // A gap of nearly three seconds read against an expectation of five seconds, the buffer that follows it arriving at the expectation plus the gap.
  const EXPECTED_US = 5000000;
  const GAP_US = 2912412;

  test("plans a gap's frames at the buffer's sample rate in slices of at most a second, each stamped onward from the expectation", () => {

    assert.deepEqual(silenceSlices(GAP_US, { numberOfFrames: 441, sampleRate: 48000, timestamp: EXPECTED_US + GAP_US }), [

      { frames: 48000, timestampUs: 5000000 },
      { frames: 48000, timestampUs: 6000000 },
      { frames: 43796, timestampUs: 7000000 }
    ]);
  });

  test("plans the same gap at the rate of a buffer at another sample rate", () => {

    // The frames are the buffer's own, so a 44.1 kHz buffer's gap is planned at 44.1 kHz rather than at the encoder's rate.
    assert.deepEqual(silenceSlices(GAP_US, { numberOfFrames: 441, sampleRate: 44100, timestamp: EXPECTED_US + GAP_US }), [

      { frames: 44100, timestampUs: 5000000 },
      { frames: 44100, timestampUs: 6000000 },
      { frames: 40237, timestampUs: 7000000 }
    ]);
  });

  test("plans nothing for a gap that is not positive", () => {

    assert.deepEqual(silenceSlices(-6000, tenMillisecondBuffer(994000)), [], "a negative gap has nothing to fill");
    assert.deepEqual(silenceSlices(0, tenMillisecondBuffer(1000000)), [], "and neither has no gap");
  });
});

describe("silenceInit", () => {

  test("carries the frames, the layout's format, channels and rate, and the timestamp as given", () => {

    const layout: AudioBufferLayout = { format: "f32-planar", numberOfChannels: 2, sampleRate: 48000 };
    const { format, numberOfChannels, numberOfFrames, sampleRate, timestamp } = silenceInit(layout, 480, 5000000);

    assert.deepEqual({ format, numberOfChannels, numberOfFrames, sampleRate, timestamp },
      { format: "f32-planar", numberOfChannels: 2, numberOfFrames: 480, sampleRate: 48000, timestamp: 5000000 });
  });

  test("sizes its data at the frames' samples in every channel at each format's width, planar and interleaved alike", () => {

    // Ten frames in two channels, at one, two or four bytes a sample.
    const expectedBytes: Readonly<Record<AudioSampleFormat, number>> = { f32: 80, "f32-planar": 80, s16: 40, "s16-planar": 40, s32: 80, "s32-planar": 80,
      u8: 20, "u8-planar": 20 };

    for(const [ format, bytes ] of Object.entries(expectedBytes) as [ AudioSampleFormat, number ][]) {

      assert.equal(silenceInit({ format, numberOfChannels: 2, sampleRate: 48000 }, 10, 0).data.byteLength, bytes, format + " silence takes its width");
    }
  });

  test("fills the unsigned 8-bit formats at the midpoint of their range and every other format at zero", () => {

    for(const format of [ "u8", "u8-planar" ] as const) {

      const unsigned = silenceInit({ format, numberOfChannels: 2, sampleRate: 48000 }, 10, 0).data;

      assert.ok(unsigned instanceof Uint8Array, "the data is a byte array");
      assert.ok(unsigned.every((byte) => byte === 0x80), format + " silence sits at 0x80");
    }

    const float = silenceInit({ format: "f32", numberOfChannels: 2, sampleRate: 48000 }, 10, 0).data;

    assert.ok(float instanceof Uint8Array, "the data is a byte array");
    assert.ok(float.every((byte) => byte === 0), "f32 silence is zero");
  });
});
