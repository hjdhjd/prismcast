/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * gpuCapabilities.helpers.test.ts: Tests for the makeGpuCapabilities factory in gpuCapabilities.helpers.ts. Every suite that sets the cached GPU capabilities builds them
 * through this factory, so a wrong default would silently change what each of those rows exercises. Tests assert the default shape (no hardware encoding and
 * a recognizable renderer) and the override merge (a stated member replaces its default and every other member keeps its own).
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { makeGpuCapabilities } from "./gpuCapabilities.helpers.ts";

describe("makeGpuCapabilities", () => {

  test("defaults every hardware encoding flag to false with a recognizable test renderer", () => {

    assert.deepEqual(makeGpuCapabilities(), { av1HardwareEncoding: false, h264HardwareEncoding: false, hevcHardwareEncoding: false, renderer: "test-renderer" });
  });

  test("applies a stated override and keeps every other member's default", () => {

    assert.deepEqual(makeGpuCapabilities({ hevcHardwareEncoding: true }),
      { av1HardwareEncoding: false, h264HardwareEncoding: false, hevcHardwareEncoding: true, renderer: "test-renderer" });
  });
});
