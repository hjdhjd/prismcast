/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * codec.ts: Capture codec selection and the capture codec's description for PrismCast.
 */
import type { CaptureCodec, PixelSize } from "../types/index.ts";
import { CAPTURE_BASELINE_CODEC } from "../types/index.ts";
import type { GpuCapabilities } from "../browser/display.ts";
import type { Platform } from "../utils/platform.ts";
import type { VideoBitrateMode } from "../capture/index.ts";
import { getGpuCapabilities } from "../browser/display.ts";
import { getPlatform } from "../utils/platform.ts";

// Re-export the CaptureCodec type so streaming and native modules can take the codec type from the module that decides it.
export type { CaptureCodec } from "../types/index.ts";

/* This module is the single source of truth for capture codec behavior. The capture's codec decision, getEffectiveCaptureCodec, is a function of its inputs:
 * the codec allowlist it is handed, a stream's own copy in production, against the GPU's hardware encoding capabilities and the priority order (prefer
 * higher-quality codecs when available). The module reads no configuration, so a stream's decision follows the allowlist the stream registered with and a save
 * reaches only the streams registered after it. Whether this GPU can capture a given codec is isCaptureCodecSupported()'s answer, and the effective-codec walk
 * and the settings form's codec items are the readers of the capability flags, through that answer. A stream takes the decision once, when it registers, and
 * carries it; the codec string takes that carried codec as its input. The bitrate mode a capture asks its encoder for is resolveVideoBitrateMode()'s answer, the
 * one answer the capture's request, the settings form and the launch's startup line read. Every component that needs the decision or the per-codec answer -
 * stream registration, preroll generation, the settings form - asks this module rather than reading the GPU capabilities itself. Codec identity
 * (RECOGNIZED_CODECS, CaptureCodec and CAPTURE_BASELINE_CODEC) lives in types/streaming.ts; this module provides the runtime logic.
 *
 * The module also states what a capture codec encodes as. Each codec's profile is stated once, in CAPTURE_CODEC_PROFILES, and its level is derived rather than
 * chosen: deriveCodecLevel answers the lowest level of the codec's standard whose limits hold for the capture's size, frame rate and bitrate. The WebCodecs codec
 * string the capture is encoded with, getCaptureCodecString, and the FFmpeg arguments the startup picture is encoded with, getCaptureProfileArguments, both read
 * that one profile and that one level, so the startup picture and the live capture agree by construction. The keyframe cadence is derived the same way, once,
 * by keyFrameIntervalSecondsFor, and beside it the encoder's frame-shedding bound, shedBoundFramesFor, a frame count stated as half a second of frames so the
 * bound reads as a latency at every frame rate, and the floor of the encoder's frame-rate retune, frameRateFloorFor, half the requested rate off Windows and the
 * requested rate itself there. The display reads a codec by its name rather than its codec string: captureCodecName is the one derivation of that name, and
 * formatCaptureCodecLabel puts the hardware-acceleration glyph before it for a codec the GPU encodes in hardware.
 */

// Each recognized codec's GPU hardware encoding flag. The table is keyed by the codec union, so the compiler holds every recognized codec, the baseline among them,
// to the flag that answers whether this GPU encodes it in hardware.
const CAPTURE_CODEC_CAPABILITIES: Readonly<Record<CaptureCodec, Exclude<keyof GpuCapabilities, "renderer">>> = {

  h264: "h264HardwareEncoding",
  hevc: "hevcHardwareEncoding"
};

// Codec priority order. Higher-quality codecs are tried first. The baseline needs no GPU capability (the encoder every Chrome carries encodes it everywhere), so
// the list's type excludes it and it is the walk's fallback rather than an entry.
const CODEC_PRIORITY: readonly Exclude<CaptureCodec, typeof CAPTURE_BASELINE_CODEC>[] = ["hevc"];

/**
 * The profile a capture codec encodes at, stated once: the WebCodecs codec string's parts around the level, and the profile's name as FFmpeg's encoder reads it.
 */
export interface CaptureCodecProfile {

  readonly codecPrefix: string;
  readonly codecSuffix: string;
  readonly encoderProfile: string;
}

// The profiles: H.264 High, whose codec string is avc1.6400 followed by the level in two hexadecimal digits, and HEVC Main, whose codec string is hvc1.1.6.L
// followed by the level and .B0.
export const CAPTURE_CODEC_PROFILES: Readonly<Record<CaptureCodec, CaptureCodecProfile>> = {

  h264: { codecPrefix: "avc1.6400", codecSuffix: "", encoderProfile: "high" },
  hevc: { codecPrefix: "hvc1.1.6.L", codecSuffix: ".B0", encoderProfile: "main" }
};

/**
 * The capture a codec level is derived for: its surface, its frame rate and its bitrate in bits per second.
 */
export interface CodecCapture extends PixelSize {

  readonly bitrate: number;
  readonly frameRate: number;
}

/**
 * A codec level, in each form its readers spell it.
 */
export interface CodecLevel {

  // The level with one decimal place, "4.2" or "4.0": the form FFmpeg's encoders read and the startup picture's variant key carries.
  readonly decimal: string;

  // The level as the codec string spells it: level_idc in two hexadecimal digits for H.264 ("2A"), general_level_idc in decimal for HEVC ("123").
  readonly identifier: string;

  // The level's number, 4.2 for level 4.2.
  readonly value: number;
}

// One level of a codec's standard: its level_idc, its number, and the limits a capture has to hold within. The rate and size limits are in the standard's own
// units - macroblocks for H.264, luma samples for HEVC - and the bitrate is the profile's cap in bits per second.
interface LevelLimits {

  readonly idc: number;
  readonly maxBitrate: number;
  readonly maxPictureSize: number;
  readonly maxRate: number;
  readonly value: number;
}

/* The H.264 levels a capture is encoded at, from ITU-T H.264 Table A-1: the macroblocks per second, the frame size in macroblocks, and the High profile's bitrate
 * cap, which is the table's MaxBR scaled by the High profile's 1250 bits per unit. Level 3.1 is the floor because nothing a capture encodes needs less.
 */
const H264_LEVELS: readonly LevelLimits[] = [

  { idc: 31, maxBitrate: 17500000, maxPictureSize: 3600, maxRate: 108000, value: 3.1 },
  { idc: 32, maxBitrate: 25000000, maxPictureSize: 5120, maxRate: 216000, value: 3.2 },
  { idc: 40, maxBitrate: 25000000, maxPictureSize: 8192, maxRate: 245760, value: 4 },
  { idc: 41, maxBitrate: 62500000, maxPictureSize: 8192, maxRate: 245760, value: 4.1 },
  { idc: 42, maxBitrate: 62500000, maxPictureSize: 8704, maxRate: 522240, value: 4.2 },
  { idc: 50, maxBitrate: 168750000, maxPictureSize: 22080, maxRate: 589824, value: 5 },
  { idc: 51, maxBitrate: 300000000, maxPictureSize: 36864, maxRate: 983040, value: 5.1 },
  { idc: 52, maxBitrate: 300000000, maxPictureSize: 36864, maxRate: 2073600, value: 5.2 }
];

/* The HEVC levels a capture is encoded at, from ITU-T H.265 Tables A.8 and A.9: the luma samples per second, the picture size in luma samples, and the Main
 * tier's bitrate cap for the Main profile. Level 3.1 is the floor because nothing a capture encodes needs less.
 */
const HEVC_LEVELS: readonly LevelLimits[] = [

  { idc: 93, maxBitrate: 10000000, maxPictureSize: 983040, maxRate: 33177600, value: 3.1 },
  { idc: 120, maxBitrate: 12000000, maxPictureSize: 2228224, maxRate: 66846720, value: 4 },
  { idc: 123, maxBitrate: 20000000, maxPictureSize: 2228224, maxRate: 133693440, value: 4.1 },
  { idc: 150, maxBitrate: 25000000, maxPictureSize: 8912896, maxRate: 267386880, value: 5 },
  { idc: 153, maxBitrate: 40000000, maxPictureSize: 8912896, maxRate: 534773760, value: 5.1 },
  { idc: 156, maxBitrate: 60000000, maxPictureSize: 8912896, maxRate: 1069547520, value: 5.2 }
];

// The units each standard counts a picture in: H.264 in 16x16 macroblocks and HEVC in luma samples on its 8-sample minimum coding grid. A picture's sides are
// rounded up to whole units, as the encoder pads them.
const H264_MACROBLOCK = 16;
const HEVC_SIZE_GRID = 8;

// The factor of the per-side bound both standards state, each side at most the square root of eight times the level's picture size.
const SIDE_BOUND_FACTOR = 8;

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
 * holds it and the GPU encodes it in hardware, as isCaptureCodecHardwareEncoded(), the one read of the GPU's hardware encoding flag, answers it, and a codec the
 * list does not hold is not. Capabilities not yet detected read as unsupported, because a GPU whose encoders are unknown must never be offered a codec it may not
 * encode. The effective-codec walk and the settings form's codec items read this answer.
 * @param codec - The codec to test.
 * @returns True when this GPU can capture the codec.
 */
export function isCaptureCodecSupported(codec: CaptureCodec): boolean {

  if(codec === CAPTURE_BASELINE_CODEC) {

    return true;
  }

  // A codec the priority list does not hold is never chosen by the walk, so no GPU flag can make it supported.
  return CODEC_PRIORITY.includes(codec) && isCaptureCodecHardwareEncoded(codec);
}

/**
 * Answers whether this GPU encodes a capture codec in hardware: the flag CAPTURE_CODEC_CAPABILITIES keys to the codec, the baseline included, with capabilities
 * not yet detected reading false. It differs from isCaptureCodecSupported(), whose baseline answer is always true because every Chrome can capture the baseline;
 * this answer names the encoder a capture of the codec runs on, which the bitrate mode's resolution reads.
 * @param codec - The codec to test.
 * @returns True when the GPU reports hardware encoding for the codec.
 */
export function isCaptureCodecHardwareEncoded(codec: CaptureCodec): boolean {

  return getGpuCapabilities()?.[CAPTURE_CODEC_CAPABILITIES[codec]] === true;
}

/**
 * Resolves the bitrate mode a capture asks its encoder for: constant only when constant is asked for, off macOS, and with the capture's codec encoded in
 * hardware, and variable otherwise, because Chromium's VideoToolbox encoder sets only an average bitrate, and the software encoder ignores the mode, so a
 * constant request anywhere else is one no encoder holds. A stream's registration, the settings form's lockout and the launch's startup line read this one
 * answer.
 * @param requested - The bitrate mode the saved configuration asks for.
 * @param codec - The capture's codec.
 * @param platform - The platform the capture runs on, this process's unless a caller states one.
 * @returns The bitrate mode the capture asks for.
 */
export function resolveVideoBitrateMode(requested: VideoBitrateMode, codec: CaptureCodec, platform: Platform = getPlatform()): VideoBitrateMode {

  return ((requested === "constant") && (platform !== "darwin") && isCaptureCodecHardwareEncoded(codec)) ? "constant" : "variable";
}

/**
 * Derives the lowest level of a codec's standard whose limits hold for a capture: its rate, its picture size, each of its sides and its bitrate. H.264 counts the
 * capture in macroblocks and HEVC in luma samples, each side rounded up to the standard's unit, and both bound each side by the square root of eight times the
 * level's picture size (H.264 A.3.1, H.265 A.4.1).
 * @param codec - The capture codec.
 * @param capture - The capture's surface, frame rate and bitrate.
 * @returns The level.
 * @throws When the capture exceeds the highest level the codec's table holds.
 */
export function deriveCodecLevel(codec: CaptureCodec, capture: CodecCapture): CodecLevel {

  const h264 = codec === "h264";
  const unit = h264 ? H264_MACROBLOCK : HEVC_SIZE_GRID;

  // H.264's limits count whole macroblocks, and HEVC's count luma samples on the grid each side is rounded up to.
  const scale = h264 ? 1 : unit;
  const width = Math.ceil(capture.width / unit) * scale;
  const height = Math.ceil(capture.height / unit) * scale;
  const pictureSize = width * height;

  const level = (h264 ? H264_LEVELS : HEVC_LEVELS).find((limits) => (pictureSize <= limits.maxPictureSize) &&
    ((pictureSize * capture.frameRate) <= limits.maxRate) && (capture.bitrate <= limits.maxBitrate) &&
    (Math.max(width, height) <= Math.sqrt(SIDE_BOUND_FACTOR * limits.maxPictureSize)));

  if(!level) {

    throw new Error("The " + codec.toUpperCase() + " capture of " + String(capture.width) + "x" + String(capture.height) + " at " + String(capture.frameRate) +
      " frames a second and " + String(capture.bitrate) + " bits a second exceeds every level PrismCast encodes at.");
  }

  return { decimal: level.value.toFixed(1), identifier: h264 ? level.idc.toString(16).toUpperCase().padStart(2, "0") : String(level.idc), value: level.value };
}

/**
 * Returns the WebCodecs codec string a capture is encoded with: the codec's profile and the level derived for the capture. The stream's capture options, the
 * readiness probe's, the capability question and the startup picture all read it.
 * @param codec - The capture codec.
 * @param capture - The capture's surface, frame rate and bitrate.
 * @returns The codec string, for example avc1.64002A or hvc1.1.6.L123.B0.
 * @throws When the capture exceeds the highest level the codec's table holds.
 */
export function getCaptureCodecString(codec: CaptureCodec, capture: CodecCapture): string {

  const profile = CAPTURE_CODEC_PROFILES[codec];

  return profile.codecPrefix + deriveCodecLevel(codec, capture).identifier + profile.codecSuffix;
}

/**
 * Returns the name a capture codec is shown by, HEVC or H264: the stream list and the "Streaming..." log line name a capture's codec this way, matching the
 * labels the native side reads off a service's manifest. The name is the display's, and the codec string getCaptureCodecString derives is the encoder's.
 * @param codec - The capture codec.
 * @returns The codec's name.
 */
export function captureCodecName(codec: CaptureCodec): string {

  return codec.toUpperCase();
}

/**
 * The mark beside a capture codec the GPU encodes in hardware: U+26A1, the high-voltage sign, written as an escape so the source stays ASCII.
 */
export const HARDWARE_ACCELERATION_GLYPH = "\u26A1";

/**
 * The hover title the stream list gives the hardware-acceleration mark.
 */
export const HARDWARE_ACCELERATION_TITLE = "Hardware accelerated";

/**
 * Composes a capture codec's label: its name, behind the hardware-acceleration glyph and a space when the GPU encodes it in hardware. The "Streaming..." log
 * line's capture label and the stream list's detail codec line and row badge compose through this function, and the stream popover's badge, which shows the
 * glyph alone, reads HARDWARE_ACCELERATION_GLYPH and HARDWARE_ACCELERATION_TITLE, so every place that marks a hardware-accelerated capture reads this module.
 * The status script ships this function to the browser by its source and declares HARDWARE_ACCELERATION_GLYPH under that name, so its body references only its
 * parameters and that constant, because any other binding does not exist where the shipped copy runs.
 * @param name - The codec's name, as captureCodecName answers it.
 * @param hardwareAccelerated - Whether the GPU encodes the codec in hardware.
 * @returns The label, the name alone or behind the glyph and a space.
 */
export function formatCaptureCodecLabel(name: string, hardwareAccelerated: boolean): string {

  return hardwareAccelerated ? (HARDWARE_ACCELERATION_GLYPH + " " + name) : name;
}

/**
 * Returns the FFmpeg encoder arguments that declare a codec's profile and a level in its decimal form, the startup picture's agreement with the capture. H.264
 * takes -profile:v and -level. HEVC takes -profile:v and the level through -x265-params, because the bundled FFmpeg's libx265 ignores -level, refuses a
 * level_idc spelled as an integer and defaults to the High tier, so the tier is declared beside it. libx265 reads only the last -x265-params an encode carries,
 * so every other libx265 parameter the caller needs joins this one string after the tier.
 * @param codec - The capture codec.
 * @param level - The level in its decimal form, as deriveCodecLevel answers it.
 * @param x265Parameters - Further libx265 parameters, each "name=value", carried by the HEVC form alone.
 * @returns The arguments.
 */
export function getCaptureProfileArguments(codec: CaptureCodec, level: string, x265Parameters: readonly string[] = []): string[] {

  const profile = [ "-profile:v", CAPTURE_CODEC_PROFILES[codec].encoderProfile ];

  switch(codec) {

    case "h264": {

      return [ ...profile, "-level", level ];
    }

    case "hevc": {

      return [ ...profile, "-x265-params", [ "level-idc=" + level, "high-tier=0", ...x265Parameters ].join(":") ];
    }
  }
}

/**
 * Returns the keyframe interval for a segment duration: the interval equals the duration, so each segment holds one group of pictures and runs the configured
 * duration. The capture carries it in microseconds, the startup picture as a frame count at its own frame rate, and the segmenter cuts within half of it.
 * @param segmentDuration - The segment duration, in seconds.
 * @returns The keyframe interval, in seconds.
 */
export function keyFrameIntervalSecondsFor(segmentDuration: number): number {

  return segmentDuration;
}

/**
 * Returns the capture encoder's frame-shedding bound for a frame rate: the encoder's queue depth past which an arriving frame is dropped unencoded, half a second
 * of frames. A hardware encoder's queue rises to about ten frames at 1080p60 in its normal hiccups and drains, so a bound of a few frames would shed frames a
 * healthy encoder catches up on, while half a second leaves that depth a threefold margin and still cuts off a software encoder that has truly fallen behind
 * before its backlog delays the capture by more than half a second.
 * @param frameRate - The capture's frame rate, in frames a second.
 * @returns The bound, in frames.
 */
export function shedBoundFramesFor(frameRate: number): number {

  return Math.round(frameRate / 2);
}

/**
 * Returns the floor of the capture encoder's frame-rate retune for a requested frame rate: the lowest rate the recording worker may reconfigure its encoder to as
 * it follows the rate the page delivers. The floor is half the requested rate, rounded up, the bound on how far a still or starved picture may inflate the
 * per-frame budget, which holds the bitrate's overshoot when motion returns to double. Windows takes the requested rate itself, so no capture retunes there,
 * because Chromium's Media Foundation path never hands the encoder a changed frame rate and scales the bitrate instead, so a retune there could double the rate
 * rather than restore it.
 * @param frameRate - The requested frame rate, in frames a second.
 * @param platform - The platform the capture runs on, this process's unless a caller states one.
 * @returns The floor, in frames a second.
 */
export function frameRateFloorFor(frameRate: number, platform: Platform = getPlatform()): number {

  return (platform === "windows") ? frameRate : Math.ceil(frameRate / 2);
}
