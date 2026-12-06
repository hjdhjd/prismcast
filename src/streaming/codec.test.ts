/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * codec.test.ts: Unit tests for the capture codec module in codec.ts. getEffectiveCaptureCodec decides from the allowlist it is handed and the GPU capabilities
 * cached in browser/chrome/gpuCapabilities.ts; isCaptureCodecSupported and isCaptureCodecHardwareEncoded read the GPU capabilities alone, and the codec string reads
 * neither, each answering for the codec it is handed. resolveVideoBitrateMode reads the hardware answer beside the platform each row passes explicitly. The level
 * derivation, the FFmpeg arguments, the keyframe cadence, the retune floor and the codec's name and label are pure functions of their arguments. Tests save
 * and restore the global state around each case so they're independent of one another and of any other test files that touch it.
 * The capabilities read null until detection first runs and setGpuCapabilities cannot set them back, so the rows for that state run first in the file, ahead
 * of every capability write, in the fresh process node:test gives each file.
 */

import type { CaptureCodec, Nullable } from "../types/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { captureCodecName, deriveCodecLevel, frameRateFloorFor, getCaptureCodecString, getCaptureProfileArguments, getEffectiveCaptureCodec,
  isCaptureCodecHardwareEncoded, isCaptureCodecSupported, keyFrameIntervalSecondsFor, resolveVideoBitrateMode, shedBoundFramesFor } from "./codec.ts";
import { getGpuCapabilities, setGpuCapabilities } from "../browser/chrome/gpuCapabilities.ts";
import { CONFIG } from "../config/settings/configuration.ts";
import type { GpuCapabilities } from "../browser/chrome/gpuCapabilities.ts";
import { RECOGNIZED_CODECS } from "../types/index.ts";
import assert from "node:assert/strict";
import { formatCaptureCodecLabel } from "./codec.shared.ts";
import { makeGpuCapabilities } from "../browser/chrome/gpuCapabilities.helpers.ts";

describe("isCaptureCodecSupported before detection", () => {

  test("offers the baseline alone while the GPU capabilities have not been detected", () => {

    // This row runs ahead of every capability write in the file, so the capabilities still read null, the state before detection. An unknown GPU must never be
    // offered a codec it may not encode, while the baseline needs no GPU encoding at all.
    assert.equal(getGpuCapabilities(), null, "precondition: no capability has been detected in this process");
    assert.equal(isCaptureCodecSupported("hevc"), false, "hevc is not offered before detection");
    assert.equal(isCaptureCodecSupported("h264"), true, "the baseline is offered before detection");
  });
});

describe("isCaptureCodecHardwareEncoded before detection", () => {

  test("reads no codec as hardware-encoded while the GPU capabilities have not been detected, the baseline included", () => {

    // This row runs ahead of every capability write in the file, as the one above does, so the capabilities still read null.
    assert.equal(getGpuCapabilities(), null, "precondition: no capability has been detected in this process");
    assert.equal(isCaptureCodecHardwareEncoded("h264"), false, "h264 reads no hardware encoder before detection");
    assert.equal(isCaptureCodecHardwareEncoded("hevc"), false, "and neither does hevc");
  });

  test("resolves a constant request to variable before detection on every platform", () => {

    for(const platform of [ "darwin", "linux", "windows" ] as const) {

      assert.equal(resolveVideoBitrateMode("constant", "h264", platform), "variable", "no hardware encoder is known on " + platform);
    }
  });
});

describe("isCaptureCodecSupported", () => {

  let originalGpu: Nullable<GpuCapabilities>;

  beforeEach(() => {

    originalGpu = getGpuCapabilities();
  });

  afterEach(() => {

    if(originalGpu) {

      setGpuCapabilities(originalGpu);
    }
  });

  test("supports the baseline under every capability", () => {

    for(const capabilities of [ makeGpuCapabilities(), makeGpuCapabilities({ av1HardwareEncoding: true }), makeGpuCapabilities({ h264HardwareEncoding: true }),
      makeGpuCapabilities({ hevcHardwareEncoding: true }) ]) {

      setGpuCapabilities(capabilities);

      assert.equal(isCaptureCodecSupported("h264"), true, "h264 is supported with capabilities " + JSON.stringify(capabilities));
    }
  });

  test("supports hevc exactly when the GPU reports HEVC hardware encoding", () => {

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    assert.equal(isCaptureCodecSupported("hevc"), true, "hevc with HEVC hardware encoding");

    setGpuCapabilities(makeGpuCapabilities({ av1HardwareEncoding: true, h264HardwareEncoding: true }));

    assert.equal(isCaptureCodecSupported("hevc"), false, "hevc without HEVC hardware encoding, whatever else the GPU encodes");
  });
});

describe("isCaptureCodecHardwareEncoded", () => {

  let originalGpu: Nullable<GpuCapabilities>;

  beforeEach(() => {

    originalGpu = getGpuCapabilities();
  });

  afterEach(() => {

    if(originalGpu) {

      setGpuCapabilities(originalGpu);
    }
  });

  test("follows each codec's hardware encoding flag, the baseline's included", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: true }));

    assert.equal(isCaptureCodecHardwareEncoded("h264"), true, "h264 with H.264 hardware encoding");
    assert.equal(isCaptureCodecHardwareEncoded("hevc"), false, "hevc without HEVC hardware encoding");

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    assert.equal(isCaptureCodecHardwareEncoded("h264"), false, "h264 without H.264 hardware encoding, though the baseline is always supported");
    assert.equal(isCaptureCodecHardwareEncoded("hevc"), true, "hevc with HEVC hardware encoding");
  });
});

describe("resolveVideoBitrateMode", () => {

  let originalGpu: Nullable<GpuCapabilities>;

  beforeEach(() => {

    originalGpu = getGpuCapabilities();
  });

  afterEach(() => {

    if(originalGpu) {

      setGpuCapabilities(originalGpu);
    }
  });

  test("keeps a variable request variable on every platform, with a hardware encoder or without", () => {

    for(const capabilities of [ makeGpuCapabilities({ h264HardwareEncoding: true }), makeGpuCapabilities() ]) {

      setGpuCapabilities(capabilities);

      for(const platform of [ "darwin", "linux", "windows" ] as const) {

        assert.equal(resolveVideoBitrateMode("variable", "h264", platform), "variable", "variable stays variable on " + platform);
      }
    }
  });

  test("resolves a constant request to variable on macOS, even with a hardware encoder", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: true, hevcHardwareEncoding: true }));

    assert.equal(resolveVideoBitrateMode("constant", "h264", "darwin"), "variable", "VideoToolbox sets only an average bitrate for h264");
    assert.equal(resolveVideoBitrateMode("constant", "hevc", "darwin"), "variable", "and for hevc");
  });

  test("keeps a constant request constant on Linux and Windows with a hardware encoder for the codec, and variable without one", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: true }));

    for(const platform of [ "linux", "windows" ] as const) {

      assert.equal(resolveVideoBitrateMode("constant", "h264", platform), "constant", "a hardware h264 encoder holds a constant rate on " + platform);
      assert.equal(resolveVideoBitrateMode("constant", "hevc", platform), "variable", "a software hevc encoder ignores the mode on " + platform);
    }
  });
});

describe("getEffectiveCaptureCodec", () => {

  let originalGpu: Nullable<GpuCapabilities>;

  beforeEach(() => {

    originalGpu = getGpuCapabilities();
  });

  afterEach(() => {

    if(originalGpu) {

      setGpuCapabilities(originalGpu);
    }
  });

  test("returns h264 when no GPU capabilities have been detected (initial state)", () => {

    // Baseline fallback: makeGpuCapabilities() returns a fully-detected GpuCapabilities object with every hardware encoding flag false, so the H.264 baseline
    // applies. setGpuCapabilities() requires a GpuCapabilities argument, so this exercises the no-hardware-support case rather than a pre-detection null state.
    setGpuCapabilities(makeGpuCapabilities());

    assert.equal(getEffectiveCaptureCodec([ "h264", "hevc" ]), "h264", "no hardware -> h264 baseline");
  });

  test("returns hevc when both the allowlist and GPU permit it", () => {

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    assert.equal(getEffectiveCaptureCodec([ "h264", "hevc" ]), "hevc", "allowlist + GPU -> hevc wins over h264");
  });

  test("returns h264 when GPU supports hevc but the allowlist excludes it", () => {

    // Negative test: GPU capability alone does not promote a codec - the user's allowlist is the gating layer. This is the contract that lets users force h264
    // for compatibility with downstream consumers that don't speak HEVC.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    assert.equal(getEffectiveCaptureCodec(["h264"]), "h264", "allowlist excludes hevc -> h264 even though GPU could do hevc");
  });

  test("returns h264 when allowlist permits hevc but GPU does not support it", () => {

    // Inverse of the above: allowlist alone is not sufficient. Without GPU support the codec falls back to the baseline.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: false }));

    assert.equal(getEffectiveCaptureCodec([ "h264", "hevc" ]), "h264", "GPU lacks hevc -> h264 even though allowlist permits hevc");
  });

  test("returns h264 when the allowlist is empty (no codec was configured)", () => {

    // Boundary: an empty allowlist falls through every priority entry and lands on the h264 baseline. The function does not throw on empty input - h264 is the
    // safe default.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    assert.equal(getEffectiveCaptureCodec([]), "h264", "empty allowlist -> h264 fallback");
  });

  test("decides from the allowlist it is handed, whatever the running configuration holds", () => {

    // A stream decides its codec from its own copy of the allowlist, so a save of the running configuration reaches only the streams registered after it.
    const originalCodecs = CONFIG.streaming.captureCodecs;

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));
    CONFIG.streaming.captureCodecs = ["h264"];

    try {

      assert.equal(getEffectiveCaptureCodec([ "h264", "hevc" ]), "hevc", "the handed allowlist holds hevc while the running one does not");
    } finally {

      CONFIG.streaming.captureCodecs = originalCodecs;
    }
  });
});

// The captures the level rows derive for: each quality preset's surface at 60 frames a second and its bitrate, and the reference capture the capability question
// is asked at.
const CAPTURE_720P60 = { bitrate: 12000000, frameRate: 60, height: 720, width: 1280 };
const CAPTURE_1080P60 = { bitrate: 15000000, frameRate: 60, height: 1080, width: 1920 };
const CAPTURE_4K60 = { bitrate: 35000000, frameRate: 60, height: 2160, width: 3840 };

describe("getCaptureCodecString", () => {

  let originalGpu: Nullable<GpuCapabilities>;

  beforeEach(() => {

    originalGpu = getGpuCapabilities();
  });

  afterEach(() => {

    if(originalGpu) {

      setGpuCapabilities(originalGpu);
    }
  });

  test("names h264 by its High profile and the level its capture derives", () => {

    assert.equal(getCaptureCodecString("h264", CAPTURE_1080P60), "avc1.64002A", "H.264 High at level 4.2 for 1080p60");
  });

  test("names hevc by its Main profile and the level its capture derives", () => {

    assert.equal(getCaptureCodecString("hevc", CAPTURE_1080P60), "hvc1.1.6.L123.B0", "HEVC Main at level 4.1 for 1080p60");
  });

  test("answers for the codec it is handed, not the effective decision", () => {

    // The effective decision here is the baseline, because the allowlist excludes hevc, so a codec string read off the decision would answer h264 whatever codec
    // it was handed.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    assert.equal(getEffectiveCaptureCodec(["h264"]), "h264", "precondition: the effective decision is the baseline");
    assert.equal(getCaptureCodecString("hevc", CAPTURE_1080P60), "hvc1.1.6.L123.B0", "hevc is answered as hevc");
  });

  test("the codec string of the effective codec tracks the GPU capabilities", () => {

    // Roundtrip: same allowlist, two GPU configurations -> two different codec strings, so a stream's codec decision and its codec string compose as they do at
    // registration and establishment.
    const allowlist = [ "h264", "hevc" ];

    setGpuCapabilities(makeGpuCapabilities());
    const withoutHevc = getCaptureCodecString(getEffectiveCaptureCodec(allowlist), CAPTURE_1080P60);

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));
    const withHevc = getCaptureCodecString(getEffectiveCaptureCodec(allowlist), CAPTURE_1080P60);

    assert.equal(withoutHevc, "avc1.64002A", "without GPU hevc -> the h264 string");
    assert.equal(withHevc, "hvc1.1.6.L123.B0", "with GPU hevc -> the hevc string");
    assert.notEqual(withoutHevc, withHevc, "the codec string differs across the GPU swap");
  });
});

describe("captureCodecName", () => {

  test("names each recognized codec as the native side names it, never by its codec string", () => {

    // The expected names are the labels the native probe reads off a service's manifest, so a capture stream and a native one show the same codec alike. The
    // table is keyed by the codec union, so the compiler holds every recognized codec to a row here.
    const names: Record<CaptureCodec, string> = { h264: "H264", hevc: "HEVC" };

    for(const codec of RECOGNIZED_CODECS) {

      assert.equal(captureCodecName(codec), names[codec], codec + " reads by its name");
    }
  });
});

describe("formatCaptureCodecLabel", () => {

  test("puts the glyph and a space before the name only when the codec encodes in hardware", () => {

    // Each expected label is spelled out whole, the glyph as its escape, so a lost space or a dropped glyph fails here rather than on a dashboard no row reads.
    assert.equal(formatCaptureCodecLabel("HEVC", true), "\u26A1 HEVC", "an accelerated codec reads behind the glyph");
    assert.equal(formatCaptureCodecLabel("HEVC", false), "HEVC", "a codec encoded in software reads by its name alone");
  });
});

describe("deriveCodecLevel", () => {

  test("derives level 4.2 for H.264 and 4.1 for HEVC at 1080p60, at either 1080p preset's bitrate", () => {

    // H.264 level 4 carries 1080p only to 30 frames a second, so the frame rate is what lifts 1080p60 to 4.2; HEVC level 4 carries 1080p60's luma rate to
    // 66.8 million samples a second, under the 124 million 1080p60 needs.
    for(const bitrate of [ 15000000, 20000000 ]) {

      assert.equal(deriveCodecLevel("h264", { ...CAPTURE_1080P60, bitrate }).decimal, "4.2", "H.264 at " + String(bitrate));
      assert.equal(deriveCodecLevel("hevc", { ...CAPTURE_1080P60, bitrate }).decimal, "4.1", "HEVC at " + String(bitrate));
    }

    assert.equal(deriveCodecLevel("h264", { ...CAPTURE_1080P60, frameRate: 30 }).decimal, "4.0", "the frame rate is the term that decides: 1080p30 is level 4");
  });

  test("derives level 5.2 for H.264 and 5.1 for HEVC at 4K60", () => {

    assert.equal(deriveCodecLevel("h264", CAPTURE_4K60).decimal, "5.2", "H.264 4K60");
    assert.equal(deriveCodecLevel("hevc", CAPTURE_4K60).decimal, "5.1", "HEVC 4K60 at 35 Mb/s");
  });

  test("derives level 3.2 for H.264 and 4 for HEVC at 720p60", () => {

    // HEVC level 3.1 carries 720p only to about 36 frames a second, so 720p60 needs level 4.
    assert.equal(deriveCodecLevel("h264", CAPTURE_720P60).decimal, "3.2", "H.264 720p60");
    assert.equal(deriveCodecLevel("hevc", CAPTURE_720P60).decimal, "4.0", "HEVC 720p60");
    assert.equal(deriveCodecLevel("hevc", { ...CAPTURE_720P60, bitrate: 8000000 }).decimal, "4.0", "HEVC 720p60 at the 720p preset's bitrate");
  });

  test("bounds each side by the square root of eight times the level's picture size", () => {

    // A wide, short capture fits level 3.1's picture size and rate, and only the per-side bound lifts it to level 4, the first whose bound holds its width.
    const wide = { bitrate: 3000000, frameRate: 30, height: 144, width: 4096 };

    assert.equal(deriveCodecLevel("h264", wide).decimal, "4.0", "H.264's width in macroblocks is bounded");
    assert.equal(deriveCodecLevel("hevc", wide).decimal, "4.0", "and HEVC's in luma samples");
  });

  test("rounds an H.264 side up to whole macroblocks, so 1280x726 at 30 fps derives level 3.2", () => {

    // 726 rows are 45.375 macroblocks, padded to 46, and 80 by 46 macroblocks passes level 3.1's 3600, which 80 by 45 would fill exactly at 30 frames a second.
    assert.equal(deriveCodecLevel("h264", { bitrate: 8000000, frameRate: 30, height: 726, width: 1280 }).decimal, "3.2", "the padded size derives level 3.2");
  });

  test("rounds an HEVC side up to its 8-sample grid, so 1280x769 at 30 fps derives level 4", () => {

    // 769 rows sit off the grid and pad to 776, and 1280 by 776 luma samples pass level 3.1's 983040, which 1280 by 768 would fill exactly.
    assert.equal(deriveCodecLevel("hevc", { bitrate: 8000000, frameRate: 30, height: 769, width: 1280 }).decimal, "4.0", "the padded size derives level 4");
  });

  test("answers each form its readers spell: the codec string's identifier, the decimal and the number", () => {

    assert.deepEqual(deriveCodecLevel("h264", CAPTURE_1080P60), { decimal: "4.2", identifier: "2A", value: 4.2 }, "H.264 4.2 is 2A in the codec string");
    assert.deepEqual(deriveCodecLevel("hevc", CAPTURE_1080P60), { decimal: "4.1", identifier: "123", value: 4.1 }, "HEVC 4.1 is 123 in the codec string");

    const qhd = { bitrate: 20000000, frameRate: 30, height: 1440, width: 2560 };

    assert.deepEqual(deriveCodecLevel("h264", qhd), { decimal: "5.0", identifier: "32", value: 5 }, "a whole level keeps its decimal place");
    assert.deepEqual(deriveCodecLevel("hevc", qhd), { decimal: "5.0", identifier: "150", value: 5 }, "for HEVC as well");
  });

  test("refuses a capture past the highest level, naming the capture", () => {

    assert.throws(() => deriveCodecLevel("h264", { bitrate: 50000000, frameRate: 60, height: 4320, width: 7680 }), /7680x4320 at 60 frames a second/,
      "an 8K capture exceeds every H.264 level in the table");
    assert.throws(() => deriveCodecLevel("hevc", { ...CAPTURE_1080P60, bitrate: 70000000 }), /70000000 bits a second/,
      "a bitrate past level 5.2's Main tier exceeds every HEVC level in the table");
  });
});

describe("getCaptureProfileArguments", () => {

  test("declares H.264 High with -level and HEVC Main through -x265-params at the Main tier", () => {

    // The bundled FFmpeg's libx265 ignores -level, refuses a level_idc spelled as an integer and defaults to the High tier, so HEVC's level and tier go through
    // -x265-params in the decimal form.
    assert.deepEqual(getCaptureProfileArguments("h264", "4.2"), [ "-profile:v", "high", "-level", "4.2" ], "the H.264 form");
    assert.deepEqual(getCaptureProfileArguments("hevc", "4.0"), [ "-profile:v", "main", "-x265-params", "level-idc=4.0:high-tier=0" ], "the HEVC form");
  });

  test("joins the caller's further libx265 parameters into the HEVC form's one -x265-params string, and the H.264 form carries none", () => {

    // libx265 reads only the last -x265-params an encode carries, so a further parameter follows the tier inside the one string rather than in a second.
    assert.deepEqual(getCaptureProfileArguments("hevc", "4.0", ["scenecut=0"]), [ "-profile:v", "main", "-x265-params", "level-idc=4.0:high-tier=0:scenecut=0" ],
      "the HEVC form");
    assert.deepEqual(getCaptureProfileArguments("h264", "4.2", ["scenecut=0"]), getCaptureProfileArguments("h264", "4.2"), "the H.264 form");
  });
});

describe("keyFrameIntervalSecondsFor", () => {

  test("answers the segment duration at every duration the setting admits, so one group of pictures fills one segment", () => {

    for(let segmentDuration = 1; segmentDuration <= 10; segmentDuration++) {

      assert.equal(keyFrameIntervalSecondsFor(segmentDuration), segmentDuration, "the interval at " + String(segmentDuration) + " seconds");
    }
  });
});

describe("shedBoundFramesFor", () => {

  test("answers half a second of frames, so the bound reads as the same latency at every frame rate", () => {

    assert.equal(shedBoundFramesFor(60), 30, "half a second at 60 frames a second");
    assert.equal(shedBoundFramesFor(30), 15, "half a second at 30 frames a second");
  });
});

describe("frameRateFloorFor", () => {

  test("answers half the requested rate, rounded up, on macOS and Linux", () => {

    assert.equal(frameRateFloorFor(60, "darwin"), 30, "half of 60 on macOS");
    assert.equal(frameRateFloorFor(45, "darwin"), 23, "half of 45, rounded up, on macOS");
    assert.equal(frameRateFloorFor(60, "linux"), 30, "half of 60 on Linux");
    assert.equal(frameRateFloorFor(45, "linux"), 23, "half of 45, rounded up, on Linux");
  });

  test("answers the requested rate itself on Windows, so nothing retunes there", () => {

    assert.equal(frameRateFloorFor(60, "windows"), 60);
    assert.equal(frameRateFloorFor(30, "windows"), 30);
  });
});
