/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * gpuCapabilities.test.ts: Unit tests for the GPU capability cache in gpuCapabilities.ts. The module exposes a setter and a getter over one module-level record holding
 * the capability bundle the launch-time probe detects, and a version note that keeps the bundle across a relaunch of the same Chrome and drops it across a different
 * one. The cache is intentionally minimal (no validation, no normalization, last-write-wins) so the tests focus on the round-trip contract and the version rule
 * rather than complex behavior. The first describe block saves and restores the bundle so state from one test cannot leak into another. A noted version cannot be
 * un-noted, so the version rows run after every row that reads the cache as never noted, the first of them included.
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import { getGpuCapabilities, noteChromeVersion, setGpuCapabilities } from "./gpuCapabilities.ts";
import type { GpuCapabilities } from "./gpuCapabilities.ts";
import type { Nullable } from "../../types/index.ts";
import assert from "node:assert/strict";
import { makeGpuCapabilities } from "./gpuCapabilities.helpers.ts";

describe("setGpuCapabilities / getGpuCapabilities", () => {

  let original: Nullable<GpuCapabilities>;

  beforeEach(() => {

    original = getGpuCapabilities();
  });

  afterEach(() => {

    if(original) {

      setGpuCapabilities(original);
    }
  });

  test("round-trips a GpuCapabilities object through the setter and getter", () => {

    const capabilities = makeGpuCapabilities({ h264HardwareEncoding: true, renderer: "Apple M1" });

    setGpuCapabilities(capabilities);

    assert.deepEqual(getGpuCapabilities(), capabilities, "stored capabilities surface unchanged");
  });

  test("returns the same reference the setter received (no defensive copy)", () => {

    // The cache stores the object by reference. Mutating the stored object after the setter call is observable through the getter. We lock this so callers know
    // they must clone before storing if they intend to use the value as an immutable snapshot.
    const capabilities = makeGpuCapabilities();

    setGpuCapabilities(capabilities);

    assert.equal(getGpuCapabilities(), capabilities, "returned reference is the same object the setter was given");
  });

  test("the second setter call replaces the earlier capabilities object entirely", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: true }));
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true, renderer: "second-call" }));

    const result = getGpuCapabilities();

    assert.ok(result, "GPU slot is populated after the second write");
    assert.equal(result.h264HardwareEncoding, false, "stale h264 flag from the earlier write is gone");
    assert.equal(result.hevcHardwareEncoding, true, "later hevc flag is in place");
    assert.equal(result.renderer, "second-call", "later renderer string surfaces");
  });

  test("accepts a fully-populated hardware-acceleration capabilities object", () => {

    // Boundary: the maximally-capable case. All hardware-encoding flags true. We lock that the cache stores every field independently rather than collapsing to a
    // single boolean.
    const capabilities = makeGpuCapabilities({ av1HardwareEncoding: true, h264HardwareEncoding: true, hevcHardwareEncoding: true, renderer: "unobtainium" });

    setGpuCapabilities(capabilities);

    assert.deepEqual(getGpuCapabilities(), capabilities, "all flags and renderer surface intact");
  });
});

describe("noteChromeVersion", () => {

  test("a first note keeps the capabilities cached before any version was noted", () => {

    // This row runs before any other note in the file, so it reads the record as never noted: the bundle cached ahead of the first launch's version survives it.
    const capabilities = makeGpuCapabilities({ renderer: "cached before any note" });

    setGpuCapabilities(capabilities);
    noteChromeVersion("Chrome/150.0.0.0");

    assert.equal(getGpuCapabilities(), capabilities, "the first note drops nothing");
  });

  test("a note of the same version keeps the capabilities", () => {

    const capabilities = makeGpuCapabilities({ h264HardwareEncoding: true, renderer: "same version" });

    noteChromeVersion("Chrome/151.0.0.0");
    setGpuCapabilities(capabilities);
    noteChromeVersion("Chrome/151.0.0.0");

    assert.equal(getGpuCapabilities(), capabilities, "a relaunch of the same Chrome carries the answer detected on it");
  });

  test("a note of a different version drops the capabilities", () => {

    noteChromeVersion("Chrome/152.0.0.0");
    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true, renderer: "previous binary" }));
    noteChromeVersion("Chrome/153.0.0.0");

    assert.equal(getGpuCapabilities(), null, "the previous binary's answer is dropped before the new one's detection runs");
  });

  test("a set after a note stores under the noted version", () => {

    const capabilities = makeGpuCapabilities({ av1HardwareEncoding: true, renderer: "detected after the note" });

    noteChromeVersion("Chrome/154.0.0.0");
    setGpuCapabilities(makeGpuCapabilities({ renderer: "detected on the earlier version" }));
    noteChromeVersion("Chrome/155.0.0.0");
    setGpuCapabilities(capabilities);

    assert.equal(getGpuCapabilities(), capabilities, "the detection on the new version replaces the dropped answer");

    noteChromeVersion("Chrome/155.0.0.0");

    assert.equal(getGpuCapabilities(), capabilities, "and belongs to that version, so a note of it again keeps it");

    noteChromeVersion("Chrome/156.0.0.0");

    assert.equal(getGpuCapabilities(), null, "while a note of another version drops it");
  });
});
