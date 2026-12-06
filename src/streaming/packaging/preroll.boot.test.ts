/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * preroll.boot.test.ts: Unit tests for the boot's preroll generation in preroll.ts when HEVC is the effective capture codec, where generatePreroll asks the
 * scheduler for the preset's baseline and HEVC variants at once and resolves only when each is ready. The variant cache lives for the process and has no reset,
 * so these rows sit in a suite of their own: node:test runs each file in a fresh process, so the cache starts empty here, and each row boots at a preset no
 * other row of this file uses. Each row holds the boot's encodes on the gated encoder from preroll.helpers.ts and releases them one at a time, the rows in
 * opposite orders, so a boot that waited on only its first variant or only its last resolves while the other encode is still held.
 */

import type { CaptureCodec, PixelSize } from "../../types/index.ts";
import { describe, test } from "node:test";
import { generatePreroll, isPrerollReady, prerollKeyFor } from "./preroll.ts";
import { getGpuCapabilities, setGpuCapabilities } from "../../browser/chrome/gpuCapabilities.ts";
import { makeGatedPrerollEncoder, makeSyntheticFmp4 } from "./preroll.helpers.ts";
import assert from "node:assert/strict";
import { flushMicrotasks } from "../../testing.helpers.ts";
import { getEffectiveCaptureCodec } from "../codec.ts";
import { getPresetViewportFor } from "../../config/settings/presets.ts";
import { makeGpuCapabilities } from "../../browser/chrome/gpuCapabilities.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";

// The fragment durations a released encode answers with.
const FRAGMENT_DURATIONS = [ 2, 2, 1.5, 2, 2, 2 ];

/**
 * Boots at a preset with HEVC the effective capture codec and asserts the boot's encodes are the preset's baseline and HEVC variants, in flight together before
 * any release, that the boot still waits once the encode released first has settled alone, and that it resolves with each variant ready once the other is
 * released. The boot is handed settings naming the preset and an allowlist holding HEVC, the GPU capabilities are restored, and every encode is released, on the
 * way out.
 * @param options - The boot to run.
 * @param options.firstReleased - The codec whose encode is released first.
 * @param options.preset - The quality preset the boot encodes at.
 * @param options.surface - The preset's surface, asserted before the boot as its precondition.
 */
async function assertBootAwaitsEachVariant(options: { firstReleased: CaptureCodec; preset: string; surface: PixelSize }): Promise<void> {

  const encoder = makeGatedPrerollEncoder(makeSyntheticFmp4(FRAGMENT_DURATIONS));
  const originalGpu = getGpuCapabilities();

  // The boot reads the preset and the allowlist from the settings it is handed. Hardware HEVC encoding under an allowlist holding HEVC makes HEVC the effective
  // codec, so the boot asks for the HEVC variant beside the baseline's.
  const settings = makeStreamSettings({ captureCodecs: [ "h264", "hevc" ], qualityPreset: options.preset });

  try {

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    const baseline = prerollKeyFor({ codec: "h264", settings, surface: getPresetViewportFor(options.preset) });
    const effective = prerollKeyFor({ codec: "hevc", settings, surface: getPresetViewportFor(options.preset) });
    const [ first, last ] = (options.firstReleased === "h264") ? [ baseline, effective ] : [ effective, baseline ];

    assert.equal(getEffectiveCaptureCodec(settings.captureCodecs), "hevc", "precondition: HEVC is the effective capture codec");
    assert.deepEqual({ codec: baseline.codec, height: baseline.height, width: baseline.width }, { codec: "h264", ...options.surface },
      "precondition: the baseline variant is at the preset's surface");
    assert.ok(!isPrerollReady(baseline) && !isPrerollReady(effective), "precondition: neither of the boot's variants is ready");

    let resolved = false;

    const boot = generatePreroll(settings, encoder).then(() => {

      resolved = true;
    });

    await flushMicrotasks();

    assert.equal(encoder.inFlight, 2, "the boot's baseline and HEVC encodes are in flight at once, before any release");
    assert.deepEqual(encoder.runs.map((run) => run.key), [ baseline, effective ], "and they are the preset's baseline and HEVC variants");

    // The encode released first settles alone, so a boot that waited on that variant only would have resolved by the time the other encode is released.
    encoder.runs.find((run) => run.key.codec === first.codec)?.release();
    await flushMicrotasks();

    assert.ok(isPrerollReady(first), "precondition: the variant released first is ready once its encode settles");
    assert.equal(resolved, false, "the boot still waits while the other encode is held");

    encoder.runs.find((run) => run.key.codec === last.codec)?.release();
    await boot;

    assert.ok(isPrerollReady(baseline) && isPrerollReady(effective), "the boot's variants are ready once it resolves");
    assert.equal(encoder.peakInFlight, 2, "and the most encodes held at once was the boot's own");
  } finally {

    // The capabilities read null until detection runs and setGpuCapabilities takes no null, so only capabilities this process had detected are restored.
    if(originalGpu) {

      setGpuCapabilities(originalGpu);
    }

    encoder.releaseAll();
  }
}

describe("the boot's preroll generation with HEVC effective", () => {

  test("at the 4k preset the boot still waits once the baseline's encode settles alone, and resolves when the HEVC encode settles", async () => {

    await assertBootAwaitsEachVariant({ firstReleased: "h264", preset: "4k", surface: { height: 2160, width: 3840 } });
  });

  test("at the 1080p-high preset the boot still waits once the HEVC encode settles alone, and resolves when the baseline's encode settles", async () => {

    await assertBootAwaitsEachVariant({ firstReleased: "hevc", preset: "1080p-high", surface: { height: 1080, width: 1920 } });
  });
});
