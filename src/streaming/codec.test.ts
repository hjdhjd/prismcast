/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * codec.test.ts: Unit tests for the capture codec module in codec.ts. getEffectiveCaptureCodec reads the user's allowlist on CONFIG.streaming.captureCodecs and
 * the GPU capabilities cached in browser/display.ts; isCaptureCodecSupported and the acceleration answer read the GPU capabilities alone, and the MIME type reads
 * neither, each answering for the codec it is handed. Tests save and restore the global state around each case so they're independent of one another and of
 * any other test files that touch CONFIG. The capabilities read
 * null until detection first runs and setGpuCapabilities cannot set them back, so the rows for that state run first in the file, ahead of every capability
 * write, in the fresh process node:test gives each file.
 */
import type { CaptureCodec, Nullable } from "../types/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getCaptureMimeType, getEffectiveCaptureCodec, isCaptureCodecSupported, isCaptureHardwareAccelerated } from "./codec.ts";
import { getGpuCapabilities, setGpuCapabilities } from "../browser/display.ts";
import { CONFIG } from "../config/index.ts";
import type { GpuCapabilities } from "../browser/display.ts";
import assert from "node:assert/strict";
import { makeGpuCapabilities } from "../browser/display.helpers.ts";

describe("isCaptureCodecSupported before detection", () => {

  test("offers the baseline alone while the GPU capabilities have not been detected", () => {

    // This row runs ahead of every capability write in the file, so the capabilities still read null, the state before detection. An unknown GPU must never be
    // offered a codec it may not encode, while the baseline needs no GPU encoding at all.
    assert.equal(getGpuCapabilities(), null, "precondition: no capability has been detected in this process");
    assert.equal(isCaptureCodecSupported("hevc"), false, "hevc is not offered before detection");
    assert.equal(isCaptureCodecSupported("h264"), true, "the baseline is offered before detection");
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

describe("getEffectiveCaptureCodec", () => {

  let originalCodecs: string[];
  let originalGpu: Nullable<GpuCapabilities>;

  beforeEach(() => {

    originalCodecs = CONFIG.streaming.captureCodecs;
    originalGpu = getGpuCapabilities();
  });

  afterEach(() => {

    CONFIG.streaming.captureCodecs = originalCodecs;

    if(originalGpu) {

      setGpuCapabilities(originalGpu);
    }
  });

  function setAllowlist(codecs: CaptureCodec[]): void {

    CONFIG.streaming.captureCodecs = codecs;
  }

  test("returns h264 when no GPU capabilities have been detected (initial state)", () => {

    // Baseline fallback: makeGpuCapabilities() returns a fully-detected GpuCapabilities object with every hardware encoding flag false, so the H.264 baseline
    // applies. setGpuCapabilities() requires a GpuCapabilities argument, so this exercises the no-hardware-support case rather than a pre-detection null state.
    setGpuCapabilities(makeGpuCapabilities());
    setAllowlist([ "h264", "hevc" ]);

    assert.equal(getEffectiveCaptureCodec(), "h264", "no hardware -> h264 baseline");
  });

  test("returns hevc when both the allowlist and GPU permit it", () => {

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));
    setAllowlist([ "h264", "hevc" ]);

    assert.equal(getEffectiveCaptureCodec(), "hevc", "allowlist + GPU -> hevc wins over h264");
  });

  test("returns h264 when GPU supports hevc but the allowlist excludes it", () => {

    // Negative test: GPU capability alone does not promote a codec - the user's allowlist is the gating layer. This is the contract that lets users force h264
    // for compatibility with downstream consumers that don't speak HEVC.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));
    setAllowlist(["h264"]);

    assert.equal(getEffectiveCaptureCodec(), "h264", "allowlist excludes hevc -> h264 even though GPU could do hevc");
  });

  test("returns h264 when allowlist permits hevc but GPU does not support it", () => {

    // Inverse of the above: allowlist alone is not sufficient. Without GPU support the codec falls back to the baseline.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: false }));
    setAllowlist([ "h264", "hevc" ]);

    assert.equal(getEffectiveCaptureCodec(), "h264", "GPU lacks hevc -> h264 even though allowlist permits hevc");
  });

  test("returns h264 when the allowlist is empty (no codec was configured)", () => {

    // Boundary: an empty allowlist falls through every priority entry and lands on the h264 baseline. The function does not throw on empty input - h264 is the
    // safe default.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));
    setAllowlist([]);

    assert.equal(getEffectiveCaptureCodec(), "h264", "empty allowlist -> h264 fallback");
  });
});

describe("getCaptureMimeType", () => {

  let originalCodecs: string[];
  let originalGpu: Nullable<GpuCapabilities>;

  beforeEach(() => {

    originalCodecs = CONFIG.streaming.captureCodecs;
    originalGpu = getGpuCapabilities();
  });

  afterEach(() => {

    CONFIG.streaming.captureCodecs = originalCodecs;

    if(originalGpu) {

      setGpuCapabilities(originalGpu);
    }
  });

  function setAllowlist(codecs: CaptureCodec[]): void {

    CONFIG.streaming.captureCodecs = codecs;
  }

  test("returns the h264 Matroska MIME type for h264", () => {

    assert.equal(getCaptureMimeType("h264"), "video/x-matroska;codecs=h264,opus", "h264 MIME literal");
  });

  test("returns the hevc Matroska MIME type for hevc", () => {

    assert.equal(getCaptureMimeType("hevc"), "video/x-matroska;codecs=hvc1.1.6.L93.B0,opus", "hevc MIME literal");
  });

  test("answers for the codec it is handed, not the effective decision", () => {

    // The effective decision here is the baseline, because the allowlist excludes hevc, so a MIME type read off the decision would answer h264 whatever codec it
    // was handed.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));
    setAllowlist(["h264"]);

    assert.equal(getEffectiveCaptureCodec(), "h264", "precondition: the effective decision is the baseline");
    assert.equal(getCaptureMimeType("hevc"), "video/x-matroska;codecs=hvc1.1.6.L93.B0,opus", "hevc is answered as hevc");
  });

  test("the MIME type of the effective codec tracks the GPU capabilities", () => {

    // Roundtrip: same allowlist, two GPU configurations -> two different MIME types, so a stream's codec decision and its MIME type compose as they do at
    // registration and establishment.
    setAllowlist([ "h264", "hevc" ]);

    setGpuCapabilities(makeGpuCapabilities());
    const mimeWithoutHevc = getCaptureMimeType(getEffectiveCaptureCodec());

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));
    const mimeWithHevc = getCaptureMimeType(getEffectiveCaptureCodec());

    assert.equal(mimeWithoutHevc, "video/x-matroska;codecs=h264,opus", "without GPU hevc -> h264 MIME");
    assert.equal(mimeWithHevc, "video/x-matroska;codecs=hvc1.1.6.L93.B0,opus", "with GPU hevc -> hevc MIME");
    assert.notEqual(mimeWithoutHevc, mimeWithHevc, "MIME differs across the GPU swap");
  });
});

describe("isCaptureHardwareAccelerated", () => {

  let originalCodecs: string[];
  let originalGpu: Nullable<GpuCapabilities>;

  beforeEach(() => {

    originalCodecs = CONFIG.streaming.captureCodecs;
    originalGpu = getGpuCapabilities();
  });

  afterEach(() => {

    CONFIG.streaming.captureCodecs = originalCodecs;

    if(originalGpu) {

      setGpuCapabilities(originalGpu);
    }
  });

  function setAllowlist(codecs: CaptureCodec[]): void {

    CONFIG.streaming.captureCodecs = codecs;
  }

  test("returns true for h264 when the GPU advertises h264 hardware encoding", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: true }));

    assert.equal(isCaptureHardwareAccelerated("h264"), true, "h264 + hardware h264 -> accelerated");
  });

  test("returns false for h264 when the GPU does not advertise h264 hardware encoding", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: false }));

    assert.equal(isCaptureHardwareAccelerated("h264"), false, "h264 + software-only GPU -> not accelerated");
  });

  test("returns true for hevc when the GPU encodes HEVC in hardware, the only GPU hevc is ever decided on", () => {

    // The hevc branch in getEffectiveCaptureCodec only fires when hevcHardwareEncoding is true, so a stream decided on hevc is accelerated. The function
    // explicitly verifies the capability rather than implicitly trusting the selection logic.
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));
    setAllowlist([ "h264", "hevc" ]);

    assert.equal(isCaptureHardwareAccelerated(getEffectiveCaptureCodec()), true, "hevc selection implies hardware acceleration");
  });

  test("answers for the codec it is handed, not the effective decision", () => {

    // The GPU encodes HEVC in hardware and H.264 only in software, and the allowlist holds the decision at the baseline, so an answer read off the decision would
    // be false whatever codec it was handed.
    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: false, hevcHardwareEncoding: true }));
    setAllowlist(["h264"]);

    assert.equal(getEffectiveCaptureCodec(), "h264", "precondition: the effective decision is the baseline");
    assert.equal(isCaptureHardwareAccelerated("hevc"), true, "hevc is answered from its own flag");
    assert.equal(isCaptureHardwareAccelerated("h264"), false, "and h264 from its own");
  });

  test("returns false when no GPU capabilities have been detected", () => {

    // Boundary: GPU capabilities are detected, but every hardware encoding flag is false, so isCaptureHardwareAccelerated() reports false. setGpuCapabilities()
    // requires a GpuCapabilities argument, so this exercises the no-hardware-support case rather than a pre-detection null state.
    setGpuCapabilities(makeGpuCapabilities());

    assert.equal(isCaptureHardwareAccelerated("h264"), false, "no GPU detection -> not accelerated");
  });
});
