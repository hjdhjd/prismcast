/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * encoder.test.ts: Unit tests for the capture extension's video encoder ladder and the one builder its capability ask and its configure share. The ladder puts
 * the acceleration before the bitrate mode, so its order is read step by step for each mode, and the builder is read whole for the step's mode and acceleration
 * beside the codec family's bitstream block.
 *
 * The suite sits at the capture module's root rather than beside the encoder, because the host's program excludes the extension's directory and the extension's
 * own program includes only the sources Chrome runs, so a suite beside the encoder would sit in no typecheck or lint program. The encoder's source reaches this
 * suite through its import, and the reference directive below brings in the declaration file the extension's program includes for the encoder members the DOM
 * library leaves out.
 */
// eslint-disable-next-line @typescript-eslint/triple-slash-reference -- the declaration file is a global script, which no import can bring in.
/// <reference path="./extension/encoder/platform.d.ts" />
import type { EncoderStep, VideoCapture } from "./extension/encoder/video.ts";
import { describe, test } from "node:test";
import { encoderAttempts, videoEncoderConfig } from "./extension/encoder/video.ts";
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
