/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * nativeUpgrade.test.ts: Unit tests for the native quality suffix the "Streaming..." log line carries, composed in nativeUpgrade.ts (formatNativeQuality).
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import assert from "node:assert/strict";
import { formatNativeQuality } from "./nativeUpgrade.ts";
import { resetSourceDemotion } from "../../config/services/demotion.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

describe("formatNativeQuality", () => {

  /* The suffix is the native half of the "Streaming..." log line. Each expected string is spelled out whole, so a lost comma, a stray space or a dropped part
   * fails here rather than in a log line no row reads.
   */

  test("names the codec, the bandwidth in megabits per second and a standard resolution by its label", () => {

    assert.equal(formatNativeQuality(5000000, "HEVC", "1920x1080"), ", HEVC 5 Mbps 1080p");
  });

  test("drops the codec's part when the codec is absent", () => {

    assert.equal(formatNativeQuality(5000000, null, "1920x1080"), ", 5 Mbps 1080p");
  });

  test("drops the bandwidth's part when the bandwidth is zero", () => {

    // A manifest that declares no bandwidth arrives as zero, so the part is dropped rather than read as 0 Mbps.
    assert.equal(formatNativeQuality(0, "HEVC", "1920x1080"), ", HEVC 1080p");
  });

  test("drops the resolution's part when the resolution is absent", () => {

    assert.equal(formatNativeQuality(5000000, "HEVC", null), ", HEVC 5 Mbps");
  });

  test("answers an empty string when every part is absent, so the log line carries no dangling comma", () => {

    assert.equal(formatNativeQuality(0, null, null), "");
  });

  test("names a resolution the label map does not hold by its raw dimensions", () => {

    assert.equal(formatNativeQuality(5000000, "HEVC", "1440x1080"), ", HEVC 5 Mbps 1440x1080");
  });
});
