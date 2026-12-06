/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * gpuCapabilities.ts: GPU capability caching for PrismCast.
 */

import type { Nullable } from "../../types/index.ts";

/* This module provides a simple cache for the GPU capabilities detected during browser initialization: the hardware-encoding availability for AV1, H.264, and HEVC,
 * plus the WebGL renderer string identifying the GPU. Used for diagnostic logging at startup and consumed by codec selection to gate each hardware capture mode
 * when the corresponding hardware encoder is available.
 *
 * The answer is a property of the Chrome binary on this machine rather than of one Chrome process, so it is kept under the Chrome version it was detected on. A
 * launch notes its Chrome's version before its detection runs: a relaunch of the same version keeps the answer, so a tune arriving mid-relaunch after a crash
 * keeps the codec the binary supports, and a launch onto a different version drops it, so nothing reads the previous binary's answer. A detection replaces the
 * answer, which leaves a failed detection on the same version holding the answer it had and a failed detection on a new version holding none.
 *
 * The display itself is not cached here, because nothing derives from it: every capture page renders at the capture surface the capture-surface resolver decides
 * beneath the quality preset, and every layout page at the preset's own dimensions, so neither surface depends on what the display can show.
 *
 * This module is intentionally minimal with no imports from other project modules to avoid circular dependencies. The browser module notes each launch's version,
 * detects capabilities and calls the setter. Other modules call the getter to access the cached value.
 */

/**
 * GPU capabilities detected from the browser at startup via CDP SystemInfo, WebGL renderer identification, and the capture extension's WebCodecs encoder.
 */
export interface GpuCapabilities {

  // Whether Chrome has hardware AV1 encoding available. Requires a hardware AV1 encoder (Intel Arc, Apple M3+, NVIDIA RTX 40+).
  av1HardwareEncoding: boolean;

  // Whether Chrome has hardware H.264 encoding available. Determined by CDP SystemInfo featureStatus.video_encode or the videoEncoding profile array.
  h264HardwareEncoding: boolean;

  // Whether Chrome has hardware HEVC encoding available. Requires both a hardware HEVC encoder and Chrome 136+.
  hevcHardwareEncoding: boolean;

  // The WebGL renderer string identifying the GPU (e.g., "ANGLE (Apple, Apple M1, OpenGL 4.1)" or "Google SwiftShader"). Used for diagnostic logging only.
  renderer: string;
}

// The cached answer and the Chrome version it belongs to. The capabilities are null before a detection completes and after a launch onto a different version, and
// the version is null until the first launch notes one.
interface GpuCapabilityRecord {

  readonly capabilities: Nullable<GpuCapabilities>;
  readonly chromeVersion: Nullable<string>;
}

let gpuCapabilityRecord: GpuCapabilityRecord = { capabilities: null, chromeVersion: null };

/**
 * Notes the version of the Chrome a launch is bringing up, ahead of that launch's detection. A version that differs from the one noted before drops the cached
 * capabilities, because they describe another binary; the same version keeps them, and a first note keeps whatever is cached.
 * @param version - The Chrome version the launch reported.
 */
export function noteChromeVersion(version: string): void {

  const changed = (gpuCapabilityRecord.chromeVersion !== null) && (gpuCapabilityRecord.chromeVersion !== version);

  gpuCapabilityRecord = { capabilities: changed ? null : gpuCapabilityRecord.capabilities, chromeVersion: version };
}

/**
 * Sets the GPU capabilities detected from the browser, stored under the version the launch noted. Called by browser initialization after probing CDP SystemInfo,
 * WebGL, and the capture extension's WebCodecs encoder.
 * @param capabilities - The detected GPU capabilities.
 */
export function setGpuCapabilities(capabilities: GpuCapabilities): void {

  gpuCapabilityRecord = { ...gpuCapabilityRecord, capabilities };
}

/**
 * Returns the cached GPU capabilities, or null if GPU detection has not yet completed for the Chrome version last noted.
 * @returns The GPU capabilities, or null before detection on that version.
 */
export function getGpuCapabilities(): Nullable<GpuCapabilities> {

  return gpuCapabilityRecord.capabilities;
}
