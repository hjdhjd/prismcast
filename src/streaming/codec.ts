/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * codec.ts: Capture codec selection for PrismCast.
 */
import { CAPTURE_BASELINE_CODEC } from "../types/index.ts";
import type { CaptureCodec } from "../types/index.ts";
import type { GpuCapabilities } from "../browser/display.ts";
import { getGpuCapabilities } from "../browser/display.ts";

// Re-export the CaptureCodec type so streaming and native modules can take the codec type from the module that decides it.
export type { CaptureCodec } from "../types/index.ts";

/* This module is the single source of truth for capture codec behavior. The capture's codec decision, getEffectiveCaptureCodec, is a function of its inputs:
 * the codec allowlist it is handed, a stream's own copy in production, against the GPU's hardware encoding capabilities and the priority order (prefer
 * higher-quality codecs when available). The module reads no configuration, so a stream's decision follows the allowlist the stream registered with and a save
 * reaches only the streams registered after it. Whether this GPU can capture a given codec is isCaptureCodecSupported()'s answer. The effective-codec walk and
 * the settings form's codec items read this answer, and the acceleration answer reads the given codec's flag in CAPTURE_CODEC_CAPABILITIES. A stream takes the
 * decision once, when it registers, and carries it; the MIME type and the acceleration answer take that carried codec as their input. Every component that needs
 * the decision or the per-codec answer - stream registration, preroll generation, status display, the settings form - asks this module rather than reading the GPU
 * capabilities itself. Codec identity (RECOGNIZED_CODECS, CaptureCodec and CAPTURE_BASELINE_CODEC) lives in types/streaming.ts; this module provides the runtime
 * logic.
 */

// Matroska MIME types keyed by capture codec. Matroska is used over WebM because it supports a broader range of codecs (including HEVC and AV1), allowing codec
// upgrades without changing the container format. FFmpeg's demuxer handles both Matroska and WebM identically. All variants use Opus audio which FFmpeg transcodes
// to AAC.
const CAPTURE_MIME_TYPES: Record<CaptureCodec, string> = {

  h264: "video/x-matroska;codecs=h264,opus",
  hevc: "video/x-matroska;codecs=hvc1.1.6.L93.B0,opus"
};

// Each recognized codec's GPU hardware encoding flag. The table is keyed by the codec union, so the compiler holds every recognized codec, the baseline among them,
// to the flag that answers whether this GPU encodes it in hardware.
const CAPTURE_CODEC_CAPABILITIES: Readonly<Record<CaptureCodec, Exclude<keyof GpuCapabilities, "renderer">>> = {

  h264: "h264HardwareEncoding",
  hevc: "hevcHardwareEncoding"
};

// Codec priority order. Higher-quality codecs are tried first. The baseline needs no GPU capability (Chrome's MediaRecorder encodes it everywhere), so the list's
// type excludes it and it is the walk's fallback rather than an entry.
const CODEC_PRIORITY: readonly Exclude<CaptureCodec, typeof CAPTURE_BASELINE_CODEC>[] = ["hevc"];

/**
 * Returns the effective capture codec based on the user's allowlist and GPU hardware capabilities. Walks codecs in priority order (highest quality first), returning
 * the first that the user allows and this GPU can capture, as isCaptureCodecSupported() answers it. Falls back to CAPTURE_BASELINE_CODEC.
 *
 * This is the single source of truth for the capture's codec decision, and isCaptureCodecSupported() is the one answer to whether this GPU can capture a codec. A
 * caller that needs the decision or the per-codec answer asks this module rather than reading the GPU capabilities itself.
 * @param allowedCodecs - The codecs the user allows, a stream's own copy of the allowlist in production.
 * @returns The codec to use for capture.
 */
export function getEffectiveCaptureCodec(allowedCodecs: readonly string[]): CaptureCodec {

  for(const codec of CODEC_PRIORITY) {

    if(allowedCodecs.includes(codec) && isCaptureCodecSupported(codec)) {

      return codec;
    }
  }

  return CAPTURE_BASELINE_CODEC;
}

/**
 * Answers whether this GPU can capture a codec. The baseline needs no GPU encoding, so it is always supported; any other codec is supported when CODEC_PRIORITY
 * holds it and the GPU reports the hardware encoding flag CAPTURE_CODEC_CAPABILITIES keys to it, and a codec the list does not hold is not. Capabilities not yet
 * detected read as unsupported, because a GPU whose encoders are unknown must never be offered a codec it may not encode. The effective-codec walk and the settings
 * form's codec items read this answer, and the acceleration answer reads the effective codec's flag in CAPTURE_CODEC_CAPABILITIES.
 * @param codec - The codec to test.
 * @returns True when this GPU can capture the codec.
 */
export function isCaptureCodecSupported(codec: CaptureCodec): boolean {

  if(codec === CAPTURE_BASELINE_CODEC) {

    return true;
  }

  // A codec the priority list does not hold is never chosen by the walk, so no GPU flag can make it supported.
  return CODEC_PRIORITY.includes(codec) && (getGpuCapabilities()?.[CAPTURE_CODEC_CAPABILITIES[codec]] === true);
}

/**
 * Returns the Matroska MIME type string for a capture codec. Used by the capture pipeline to configure Chrome's MediaRecorder with the stream's codec.
 * @param codec - The capture codec the MIME type is for.
 * @returns The MIME type string for the codec.
 */
export function getCaptureMimeType(codec: CaptureCodec): string {

  return CAPTURE_MIME_TYPES[codec];
}

/**
 * Returns whether a capture codec is hardware-accelerated on the current GPU. Used for status display and stream registry metadata.
 * @param codec - The capture codec the answer is for, a stream's decided codec in production.
 * @returns True if the codec has hardware encoding support.
 */
export function isCaptureHardwareAccelerated(codec: CaptureCodec): boolean {

  // A codec other than the baseline is decided only when its flag is set, and the baseline is decided whether or not its own flag is set, so the decided codec's
  // flag answers whether its encode runs on the GPU.
  return getGpuCapabilities()?.[CAPTURE_CODEC_CAPABILITIES[codec]] === true;
}
