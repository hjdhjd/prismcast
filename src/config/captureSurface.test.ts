/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSurface.test.ts: Tests for the capture-surface decision. The contracts exercised:
 *
 *   1. The fit rounds each delivered dimension up to even, raises it to the smallest preset's, and caps it at the preset's, so against an even preset it never
 *      answers an odd dimension, never a dimension below the delivered one unless the preset is smaller, and never one above the preset's, and a delivered size
 *      beneath the smallest preset fits to the smallest preset. A delivered size is below that floor when, rounded up to even as the fit rounds it, it sits
 *      below the smallest preset's dimensions in its width or its height.
 *
 *   2. The resolver answers forced at the preset under the capture-at-preset setting; the preset for an ad-hoc stream or a source with no learned size on its
 *      domain; floored at the fit for a learned size below the smallest preset's dimensions, under every preset, the smallest included; filled at the preset for
 *      a fit that fills the preset; and fitted at the fit otherwise.
 *
 *   3. The composition decides from a stream's settings and the source it tunes alone: it reads the preset and the capture-at-preset setting from the settings
 *      it is handed, derives the source's domain from the source's own URL whatever the channel's selection, and answers what the resolver answers over those
 *      inputs assembled in place.
 *
 * The resolver and composition rows record their learned sizes through the health store's own verb, with the store established on a test clock, so the
 * decision reads the store as production does.
 */

import type { CaptureSurface, CaptureSurfaceOptions } from "./captureSurface.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { buildServiceGroups, getChannelSources, getFirstSource, getSourceDomain, setChannelSources } from "./services/services.ts";
import { deliversBelowFloor, fitDeliveredSize, resolveCaptureSurface, resolveChannelCaptureSurface } from "./captureSurface.ts";
import { CONFIG } from "./settings/configuration.ts";
import type { Nullable } from "../types/index.ts";
import { PREDEFINED_CHANNELS } from "./channels/catalog.ts";
import type { StreamSettings } from "./settings/streamSettings.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { formatResolution } from "../utils/index.ts";
import { getPresetViewportFor } from "./settings/presets.ts";
import { makeStreamSettings } from "./settings/streamSettings.helpers.ts";
import { recordDeliveredSize } from "./services/health/sourceHealth.ts";
import { useHealthStoreOnClock } from "./services/health/healthFile.helpers.ts";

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

describe("deliversBelowFloor", () => {

  test("answers true for a size below the smallest preset's dimensions in its height alone", () => {

    assert.equal(deliversBelowFloor({ height: 360, width: 960 }), true);
  });

  test("answers true for a size below the smallest preset's dimensions in its width alone", () => {

    assert.equal(deliversBelowFloor({ height: 480, width: 640 }), true);
  });

  test("answers true for a size below the smallest preset's dimensions in its width and its height", () => {

    assert.equal(deliversBelowFloor({ height: 360, width: 640 }), true);
  });

  test("answers false for a size exactly at the smallest preset's dimensions", () => {

    assert.equal(deliversBelowFloor(PRESET_480), false);
  });

  test("answers false for a size one odd pixel short of the smallest preset's in one dimension, which rounds up to it", () => {

    // The fit rounds a dimension up to even before it raises it to the floor, so a dimension one odd pixel short of the floor rounds to the floor itself.
    assert.equal(deliversBelowFloor({ height: 479, width: 854 }), false, "an odd height one pixel short of the floor's is at the floor");
    assert.equal(deliversBelowFloor({ height: 480, width: 853 }), false, "an odd width one pixel short of the floor's is at the floor");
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

  test("answers fitted at the fit when a source's learned size fits beneath the preset", () => {

    recordDeliveredSize("fits", "fits.com", { height: 479, width: 853 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "fits.com", preset: PRESET_1080, sourceKey: "fits" }),
      { height: 480, reason: "fitted", width: 854 });
  });

  test("answers forced at the preset under the capture-at-preset setting, whatever the source delivers", () => {

    recordDeliveredSize("forced", "forced.com", { height: 480, width: 854 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: true, domain: "forced.com", preset: PRESET_1080, sourceKey: "forced" }),
      { ...PRESET_1080, reason: "forced" });
  });

  test("answers fitted when the fit equals the preset in width only", () => {

    // The fit fills the preset's width and falls short of its height, so only an equality test that requires the width and the height to match answers fitted.
    recordDeliveredSize("wide", "wide.com", { height: 800, width: 1920 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "wide.com", preset: PRESET_1080, sourceKey: "wide" }),
      { height: 800, reason: "fitted", width: 1920 });
  });

  test("answers fitted when the fit equals the preset in height only", () => {

    // The fit fills the preset's height and falls short of its width, so only an equality test that requires the width and the height to match answers fitted.
    recordDeliveredSize("narrow", "narrow.com", { height: 1080, width: 1440 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "narrow.com", preset: PRESET_1080, sourceKey: "narrow" }),
      { height: 1080, reason: "fitted", width: 1440 });
  });

  test("answers filled at the preset when the fit of the learned size fills it", () => {

    recordDeliveredSize("larger", "larger.com", PRESET_2160);
    recordDeliveredSize("rounded", "rounded.com", { height: 1079, width: 1919 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "larger.com", preset: PRESET_1080, sourceKey: "larger" }),
      { ...PRESET_1080, reason: "filled" }, "a source larger than the preset fits to the preset");
    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "rounded.com", preset: PRESET_1080, sourceKey: "rounded" }),
      { ...PRESET_1080, reason: "filled" }, "a source that rounds up to the preset fits to the preset");
  });

  test("answers floored at the smallest preset's dimensions when a source's learned size sits below them, beneath a larger preset", () => {

    recordDeliveredSize("small", "small.com", { height: 360, width: 640 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "small.com", preset: PRESET_1080, sourceKey: "small" }),
      { height: 480, reason: "floored", width: 854 });
  });

  test("answers floored at the smallest preset's own dimensions under that preset when a source's learned size sits below them", () => {

    recordDeliveredSize("small", "small.com", { height: 360, width: 640 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "small.com", preset: PRESET_480, sourceKey: "small" }),
      { ...PRESET_480, reason: "floored" }, "a channel below the smallest preset reads floored under it, not filled, though its fit is the preset's surface");
  });

  test("answers floored when a source's learned size sits below the smallest preset's dimensions in its width alone", () => {

    recordDeliveredSize("vga", "vga.com", { height: 480, width: 640 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "vga.com", preset: PRESET_720, sourceKey: "vga" }),
      { height: 480, reason: "floored", width: 854 });
  });

  test("answers floored at the fit's own dimensions when a source's learned size sits below the floor in one dimension and above it in the other", () => {

    // The fit raises the short dimension alone to the floor's, so the surface never discards a line or column the channel delivers.
    recordDeliveredSize("pal", "pal.com", { height: 576, width: 720 });
    recordDeliveredSize("letterbox", "letterbox.com", { height: 400, width: 1920 });

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "pal.com", preset: PRESET_1080, sourceKey: "pal" }),
      { height: 576, reason: "floored", width: 854 }, "a size below the floor in its width keeps the height it delivers");
    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "letterbox.com", preset: PRESET_1080, sourceKey: "letterbox" }),
      { height: 480, reason: "floored", width: 1920 }, "a size below the floor in its height keeps the width it delivers");
  });

  test("answers filled under the smallest preset when a source's learned size is exactly its dimensions", () => {

    recordDeliveredSize("floor", "floor.com", PRESET_480);

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "floor.com", preset: PRESET_480, sourceKey: "floor" }),
      { ...PRESET_480, reason: "filled" }, "a channel at the floor fills the smallest preset rather than sitting below it");
  });

  test("answers the preset for a source with no learned size on its domain", () => {

    recordDeliveredSize("moved", "before.com", PRESET_480);

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "unlearned.com", preset: PRESET_720, sourceKey: "unlearned" }),
      { ...PRESET_720, reason: "preset" }, "a source with no records answers the preset");
    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "after.com", preset: PRESET_720, sourceKey: "moved" }),
      { ...PRESET_720, reason: "preset" }, "records learned on another domain answer the preset");
  });

  test("answers the preset for an ad-hoc stream, which carries no source key or no domain", () => {

    recordDeliveredSize("adhoc", "adhoc.com", PRESET_480);

    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "adhoc.com", preset: PRESET_720, sourceKey: null }),
      { ...PRESET_720, reason: "preset" }, "no source key answers the preset");
    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: null, preset: PRESET_720, sourceKey: "adhoc" }),
      { ...PRESET_720, reason: "preset" }, "no domain answers the preset");
    assert.deepEqual(resolveCaptureSurface({ captureAtPreset: false, domain: "adhoc.com", preset: PRESET_720, sourceKey: "adhoc" }),
      { ...PRESET_480, reason: "fitted" }, "the same record with the key and the domain present answers fitted, so the missing input is what answered the preset");
  });
});

describe("resolveChannelCaptureSurface", () => {

  // The source the rows capture, a predefined channel's own entry. Its domain is the one its own URL names, the domain its learned size is held to.
  const SOURCE_KEY = "nbc";

  let dispose: () => Promise<void>;

  beforeEach(async () => {

    dispose = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await dispose();
  });

  /**
   * Returns the source's domain, asserting it resolves to one.
   * @param sourceKey - The source's key. Defaults to the rows' source.
   * @returns The domain.
   */
  function sourceDomain(sourceKey = SOURCE_KEY): string {

    const domain = getSourceDomain(sourceKey);

    assert.ok(domain, "precondition: the source resolves to a domain");

    return domain;
  }

  test("fits a source with a record under the domain its own URL names, beneath the preset its settings name", () => {

    recordDeliveredSize(SOURCE_KEY, sourceDomain(), { height: 479, width: 853 });

    assert.deepEqual(resolveChannelCaptureSurface({ settings: makeStreamSettings({ qualityPreset: "1080p" }), sourceKey: SOURCE_KEY }),
      { height: 480, reason: "fitted", width: 854 });
  });

  test("answers the preset its settings name for an ad-hoc stream, which has no source key", () => {

    recordDeliveredSize(SOURCE_KEY, sourceDomain(), PRESET_480);

    assert.deepEqual(resolveChannelCaptureSurface({ settings: makeStreamSettings({ qualityPreset: "720p" }), sourceKey: null }), { ...PRESET_720, reason: "preset" });
  });

  test("answers the preset its settings name, forced, under the settings' capture-at-preset setting", () => {

    recordDeliveredSize(SOURCE_KEY, sourceDomain(), PRESET_480);

    assert.deepEqual(resolveChannelCaptureSurface({ settings: makeStreamSettings({ captureAtPreset: true, qualityPreset: "1080p" }), sourceKey: SOURCE_KEY }),
      { ...PRESET_1080, reason: "forced" });
  });

  test("reads the preset and the capture-at-preset setting from the settings it is handed, never the running configuration", () => {

    const originalAtPreset = CONFIG.streaming.captureAtPreset;
    const originalPreset = CONFIG.streaming.qualityPreset;

    recordDeliveredSize(SOURCE_KEY, sourceDomain(), PRESET_480);

    try {

      CONFIG.streaming.captureAtPreset = true;
      CONFIG.streaming.qualityPreset = "4k";

      assert.deepEqual(resolveChannelCaptureSurface({ settings: makeStreamSettings({ captureAtPreset: false, qualityPreset: "720p" }), sourceKey: SOURCE_KEY }),
        { ...PRESET_480, reason: "fitted" }, "the settings' preset caps the fit and their capture-at-preset setting leaves it fitted");
    } finally {

      CONFIG.streaming.captureAtPreset = originalAtPreset;
      CONFIG.streaming.qualityPreset = originalPreset;
    }
  });

  test("reads each source's learned size under that source's own domain, whatever source the channel's selection names first", () => {

    /* abc's canonical entry is on abc.com and its Hulu variant on hulu.com, and the selection names the variant first. Each source keeps its own records under
     * its own domain, so the canonical entry's record on abc.com fits a capture of the canonical entry and the variant's record on hulu.com fits a capture of the
     * variant, while the variant's record leaves the canonical entry's standing. A composition that read the domain from the channel's selection would read the
     * canonical entry's record under hulu.com, which deletes it.
     */
    const originalSelections = getChannelSources();
    const settings = makeStreamSettings({ captureAtPreset: false, qualityPreset: "1080p" });

    // A selection ranks only a source its group lists, so the catalog's groups stand behind this row.
    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      setChannelSources({ abc: { first: ["abc-hulu"] } });

      assert.equal(getSourceDomain(getFirstSource("abc")), "hulu.com", "precondition: the selection resolves abc to the Hulu variant's domain");
      assert.equal(getSourceDomain("abc"), "abc.com", "precondition: and the canonical key's own domain is another");

      recordDeliveredSize("abc", "abc.com", PRESET_480);
      recordDeliveredSize("abc-hulu", "hulu.com", { height: 540, width: 960 });

      assert.deepEqual(resolveChannelCaptureSurface({ settings, sourceKey: "abc-hulu" }), { height: 540, reason: "fitted", width: 960 },
        "the variant's record under its own domain fits a capture of the variant");
      assert.deepEqual(resolveChannelCaptureSurface({ settings, sourceKey: "abc" }), { ...PRESET_480, reason: "fitted" },
        "and the canonical entry's record under its own domain still fits a capture of the canonical entry while the variant is selected");
    } finally {

      setChannelSources(originalSelections);
      buildServiceGroups({});
    }
  });

  test("PARITY: answers what the resolver answers over the inputs assembled in place, for a case at each reason the composition answers", () => {

    /* The reference assembles the resolver's inputs the way a caller holding a stream's settings and the source it tunes would: the settings' capture-at-preset
     * setting and preset dimensions, the source key or null, and the domain read apart, the source's own domain. The cases cover each reason the composition can
     * answer, so the parity holds on the fitted, the preset, the forced, the filled and the floored branch alike.
     */
    const reference = ({ settings, sourceKey }: { settings: StreamSettings; sourceKey: Nullable<string> }): CaptureSurface => {

      const inputs: CaptureSurfaceOptions = {

        captureAtPreset: settings.captureAtPreset,
        domain: (sourceKey !== null) ? getSourceDomain(sourceKey) : null,
        preset: getPresetViewportFor(settings.qualityPreset),
        sourceKey
      };

      return resolveCaptureSurface(inputs);
    };

    // A second predefined channel's own source, whose record is the 1080p preset's own dimensions, so its fit fills the preset every case captures at.
    const fillingKey = "cbs";

    // A service variant, whose record sits below the smallest preset's dimensions, so its fit floors at them beneath the preset every case captures at.
    const flooredKey = "abc-hulu";
    const cases: { readonly label: string; readonly settings: StreamSettings; readonly sourceKey: Nullable<string> }[] = [

      { label: "a source", settings: makeStreamSettings({ qualityPreset: "1080p" }), sourceKey: SOURCE_KEY },
      { label: "an ad-hoc stream", settings: makeStreamSettings({ qualityPreset: "1080p" }), sourceKey: null },
      { label: "a forced capture", settings: makeStreamSettings({ captureAtPreset: true, qualityPreset: "1080p" }), sourceKey: SOURCE_KEY },
      { label: "a source that fills the preset", settings: makeStreamSettings({ qualityPreset: "1080p" }), sourceKey: fillingKey },
      { label: "a service variant below the smallest preset", settings: makeStreamSettings({ qualityPreset: "1080p" }), sourceKey: flooredKey }
    ];

    recordDeliveredSize(SOURCE_KEY, sourceDomain(), { height: 540, width: 960 });
    recordDeliveredSize(fillingKey, sourceDomain(fillingKey), PRESET_1080);
    recordDeliveredSize(flooredKey, sourceDomain(flooredKey), { height: 360, width: 640 });

    const answers = cases.map(({ label, settings, sourceKey }) => {

      const answer = resolveChannelCaptureSurface({ settings, sourceKey });

      assert.deepEqual(answer, reference({ settings, sourceKey }), label + " answers what the resolver answers over its inputs assembled in place");

      return answer.reason;
    });

    assert.deepEqual(answers, [ "fitted", "preset", "forced", "filled", "floored" ], "the cases reach each reason the composition answers");
  });
});
