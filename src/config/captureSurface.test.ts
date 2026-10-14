/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSurface.test.ts: Tests for the capture-surface decision. The contracts exercised:
 *
 *   1. The fit rounds each delivered dimension up to even, raises it to the smallest preset's, and caps it at the preset's, so against an even preset it never
 *      answers an odd dimension, never a dimension below the delivered one unless the preset is smaller, and never one above the preset's, and a delivered size
 *      beneath the smallest preset fits to the smallest preset.
 *
 *   2. The resolver answers forced at the preset under the capture-at-preset setting; the preset for an ad-hoc stream, a channel with no learned size on its
 *      domain, or a fit that fills the preset; and fitted at the fit otherwise.
 *
 * The resolver rows record their learned sizes through the health store's own verb, with the store established on a test clock, so the decision reads the
 * store as production does.
 */
import { afterEach, beforeEach, describe, test } from "node:test";
import { fitDeliveredSize, resolveCaptureSurface } from "./captureSurface.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { formatResolution } from "../utils/index.ts";
import { recordDeliveredSize } from "./health.ts";
import { useHealthStoreOnClock } from "./health.helpers.ts";

// The presets the rows fit against, named for the height each carries.
const PRESET_480 = { height: 480, width: 854 };
const PRESET_720 = { height: 720, width: 1280 };
const PRESET_1080 = { height: 1080, width: 1920 };
const PRESET_2160 = { height: 2160, width: 3840 };

describe("fitDeliveredSize", () => {

  test("rounds an odd delivered dimension up to the next even one", () => {

    // Both dimensions sit above the smallest preset's, so the answer is the rounding's alone and not the floor's.
    assert.deepEqual(fitDeliveredSize({ height: 539, width: 959 }, PRESET_1080), { height: 540, width: 960 });
  });

  test("keeps an even delivered size beneath the preset as it is", () => {

    assert.deepEqual(fitDeliveredSize({ height: 540, width: 960 }, PRESET_1080), { height: 540, width: 960 });
  });

  test("raises a delivered size beneath the smallest preset to the smallest preset's dimensions", () => {

    assert.deepEqual(fitDeliveredSize({ height: 360, width: 640 }, PRESET_1080), PRESET_480, "a 360p source fits to the smallest preset beneath a larger one");
  });

  test("caps each dimension at the preset's on its own", () => {

    assert.deepEqual(fitDeliveredSize({ height: 2160, width: 3840 }, PRESET_1080), PRESET_1080, "a larger source is capped in width and height");
    assert.deepEqual(fitDeliveredSize({ height: 600, width: 1920 }, PRESET_720), { height: 600, width: 1280 }, "a wider, shorter source is capped in width alone");
    assert.deepEqual(fitDeliveredSize({ height: 1081, width: 1279 }, PRESET_720), { height: 720, width: 1280 }, "rounding up never carries past the cap");
  });

  test("over a grid of delivered sizes and even presets, never odd, never below the delivered size unless the preset is, and never above the preset", () => {

    const dimensions = [ 1, 2, 359, 360, 479, 480, 719, 720, 721, 853, 854, 1079, 1080, 1081, 1279, 1280, 1919, 1920, 2160, 3841 ];
    const presets = [ PRESET_480, PRESET_720, PRESET_1080, PRESET_2160 ];
    let checked = 0;

    for(const preset of presets) {

      for(const width of dimensions) {

        for(const height of dimensions) {

          const fitted = fitDeliveredSize({ height, width }, preset);
          const label = formatResolution(width, height) + " under " + formatResolution(preset.width, preset.height);

          for(const [ dimension, delivered, cap ] of [ [ fitted.width, width, preset.width ], [ fitted.height, height, preset.height ] ] as const) {

            assert.equal(dimension % 2, 0, label + " fits to an even dimension");
            assert.ok(dimension <= cap, label + " fits within the preset");
            assert.ok((dimension >= delivered) || (cap < delivered), label + " fits below the delivered dimension only where the preset is smaller");
          }

          checked++;
        }
      }
    }

    assert.equal(checked, presets.length * dimensions.length * dimensions.length, "every combination was checked");
  });
});

describe("resolveCaptureSurface", () => {

  let dispose: () => Promise<void>;

  beforeEach(async () => {

    dispose = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await dispose();
  });

  test("answers fitted at the fit when a channel's learned size fits beneath the preset", () => {

    recordDeliveredSize("fits", "fits.com", { height: 479, width: 853 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: "fits", domain: "fits.com", preset: PRESET_1080 }),
      { height: 480, reason: "fitted", width: 854 });
  });

  test("answers forced at the preset under the capture-at-preset setting, whatever the channel delivers", () => {

    recordDeliveredSize("forced", "forced.com", { height: 480, width: 854 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: true, channelKey: "forced", domain: "forced.com", preset: PRESET_1080 }),
      { ...PRESET_1080, reason: "forced" });
  });

  test("answers fitted when the fit equals the preset in width only", () => {

    // The fit fills the preset's width and falls short of its height, so only an equality test that requires the width and the height to match answers fitted.
    recordDeliveredSize("wide", "wide.com", { height: 800, width: 1920 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: "wide", domain: "wide.com", preset: PRESET_1080 }),
      { height: 800, reason: "fitted", width: 1920 });
  });

  test("answers fitted when the fit equals the preset in height only", () => {

    // The fit fills the preset's height and falls short of its width, so only an equality test that requires the width and the height to match answers fitted.
    recordDeliveredSize("narrow", "narrow.com", { height: 1080, width: 1440 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: "narrow", domain: "narrow.com", preset: PRESET_1080 }),
      { height: 1080, reason: "fitted", width: 1440 });
  });

  test("answers the preset when the fit of the learned size fills it", () => {

    recordDeliveredSize("larger", "larger.com", PRESET_2160);
    recordDeliveredSize("rounded", "rounded.com", { height: 1079, width: 1919 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: "larger", domain: "larger.com", preset: PRESET_1080 }),
      { ...PRESET_1080, reason: "preset" }, "a source larger than the preset fits to the preset");
    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: "rounded", domain: "rounded.com", preset: PRESET_1080 }),
      { ...PRESET_1080, reason: "preset" }, "a source that rounds up to the preset fits to the preset");
  });

  test("answers the preset for a channel with no learned size on its domain", () => {

    recordDeliveredSize("moved", "before.com", PRESET_480);

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: "unlearned", domain: "unlearned.com", preset: PRESET_720 }),
      { ...PRESET_720, reason: "preset" }, "a channel with no records answers the preset");
    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: "moved", domain: "after.com", preset: PRESET_720 }),
      { ...PRESET_720, reason: "preset" }, "records learned on another domain answer the preset");
  });

  test("answers the preset for an ad-hoc stream, which carries no channel key or no domain", () => {

    recordDeliveredSize("adhoc", "adhoc.com", PRESET_480);

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: null, domain: "adhoc.com", preset: PRESET_720 }),
      { ...PRESET_720, reason: "preset" }, "no channel key answers the preset");
    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: "adhoc", domain: null, preset: PRESET_720 }),
      { ...PRESET_720, reason: "preset" }, "no domain answers the preset");
    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, channelKey: "adhoc", domain: "adhoc.com", preset: PRESET_720 }),
      { ...PRESET_480, reason: "fitted" }, "the same record with the key and the domain present answers fitted, so the missing input is what answered the preset");
  });
});
