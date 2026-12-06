/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * gpuCapabilities.helpers.ts: Test-only factory for GpuCapabilities fixtures. Co-located with gpuCapabilities.ts, the module that owns the capability bundle's shape and
 * its cache. Consumed by the suites that set the cached capabilities, so every row builds the bundle through one shape. Excluded from the build emit by the *.helpers.ts
 * pattern in tsconfig.build.json.
 */

import type { GpuCapabilities } from "./gpuCapabilities.ts";

/**
 * Constructs a GpuCapabilities bundle for a test: no hardware encoding and a recognizable renderer, with the row's overrides applied. A row states only the fields
 * it cares about, so a hardware-HEVC row passes { hevcHardwareEncoding: true } and every other encoding flag stays false.
 * @param overrides - The members the row states, each replacing its default.
 * @returns The capabilities.
 */
export function makeGpuCapabilities(overrides: Partial<GpuCapabilities> = {}): GpuCapabilities {

  return {

    av1HardwareEncoding: false,
    h264HardwareEncoding: false,
    hevcHardwareEncoding: false,
    renderer: "test-renderer",
    ...overrides
  };
}
