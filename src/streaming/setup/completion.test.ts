/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * completion.test.ts: Unit tests for the capture pipeline label the "Streaming..." log line carries, composed in completion.ts (formatCapturePipelineLabel).
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import type { CaptureSurface } from "../../config/captureSurface.ts";
import assert from "node:assert/strict";
import { formatCapturePipelineLabel } from "./completion.ts";
import { resetSourceDemotion } from "../../config/services/demotion.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

describe("formatCapturePipelineLabel", () => {

  /* The label is the capture half of the "Streaming..." log line. Each expected string is spelled out whole, the glyph as its escape, so a stray space, a lost
   * bracket or a dropped glyph fails here rather than in a log line no row reads. Every row passes a rate and a mode, whole and fractional rates and each mode
   * among them, so each bracket reads the rate's form and the mode's abbreviation.
   */

  test("names a fitted surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 1080, reason: "fitted", width: 1920 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 12000000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: false, surface }),
      "Capture [HEVC, 12 Mbps CBR] at 1080p (matched to the channel)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 12000000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 HEVC, 12 Mbps CBR] at 1080p (matched to the channel)");
  });

  test("names a preset surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 576, reason: "preset", width: 1024 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 12500000, bitrateMode: "variable", codec: "hevc", hardwareAccelerated: false, surface }),
      "Capture [HEVC, 12.5 Mbps VBR] at 1024x576 (at the preset, no recorded size)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 12500000, bitrateMode: "variable", codec: "hevc", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 HEVC, 12.5 Mbps VBR] at 1024x576 (at the preset, no recorded size)");
  });

  test("names a forced surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 720, reason: "forced", width: 1280 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 8000000, bitrateMode: "variable", codec: "h264", hardwareAccelerated: false, surface }),
      "Capture [H264, 8 Mbps VBR] at 720p (Always Capture at Preset is on)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 8000000, bitrateMode: "variable", codec: "h264", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 H264, 8 Mbps VBR] at 720p (Always Capture at Preset is on)");
  });

  test("names a filled surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 1080, reason: "filled", width: 1920 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 20000000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: false, surface }),
      "Capture [HEVC, 20 Mbps CBR] at 1080p (the channel fills the preset)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 20000000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 HEVC, 20 Mbps CBR] at 1080p (the channel fills the preset)");
  });

  test("names a floored surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 480, reason: "floored", width: 854 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 3500000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: false, surface }),
      "Capture [HEVC, 3.5 Mbps CBR] at 480p (below the smallest preset)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 3500000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 HEVC, 3.5 Mbps CBR] at 480p (below the smallest preset)");
  });
});
