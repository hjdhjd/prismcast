/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settingsLayout.test.ts: Unit tests for settingsLayout.ts - the display formatting of a setting's value and the settings sections reader.
 */

import { CONFIG_METADATA, getSettingByPath } from "./settingsCatalog.ts";
import { SETTINGS_TAB, SETTINGS_TABS } from "./settingsTabs.shared.ts";
import { describe, test } from "node:test";
import { formatDisplayQuantity, formatDisplayValue, formatStorageQuantity, getSettingsSections } from "./settingsLayout.ts";
import { VIDEO_BITRATE_MODES } from "../../types/index.ts";
import assert from "node:assert/strict";

describe("display formatting", () => {

  test("a value just past its limit widens one decimal at a time until it prints apart from the limit, its trailing zeros dropped", () => {

    /* A megabyte is 1048576 bytes and a minute 60000 milliseconds, so a value one stored unit past such a limit prints equal to it at two decimals, and the
     * whole float a division leaves would name digits no operator set. Each value widens only to the first decimal that tells it apart.
     */
    const maxSize = getSettingByPath("logging.maxSize") ?? {};
    const pageReloadWindow = getSettingByPath("playback.pageReloadWindow") ?? {};

    assert.equal(formatDisplayValue(104857601, maxSize, 104857600), "100.000001", "a byte past 100 MB");
    assert.equal(formatDisplayValue(3600001, pageReloadWindow, 3600000), "60.00002", "a millisecond past 60 minutes");
    assert.equal(formatDisplayValue(104857600, maxSize, 104857600), "100", "a value at its limit prints as the limit does");
    assert.equal(formatDisplayValue(100000, pageReloadWindow, 100000), "1.67", "a value at its limit takes no widening even where two decimals round it");
    assert.equal(formatDisplayValue(1572864, maxSize), "1.5", "a value measured against no limit takes at most two decimals");
  });

  test("a value one stored unit past either bound of any bounded setting prints apart from that bound", () => {

    for(const setting of Object.values(CONFIG_METADATA).flat()) {

      for(const [ bound, step ] of [ [ setting.max, 1 ], [ setting.min, -1 ] ] as const) {

        if(bound === undefined) {

          continue;
        }

        assert.notEqual(formatDisplayValue(bound + step, setting, bound), formatDisplayValue(bound, setting), setting.path + " prints apart from its bound");
      }
    }
  });

  test("every unit a setting's sentences name is in the singular map or is an abbreviation that reads alike at any count", () => {

    /* A unit outside the singular map reads the same at a count of one as at two, which is right only for an abbreviation. A setting in a unit such as hours
     * fails here until the map gains it, rather than reading "1 hours" in a sentence.
     */
    const abbreviations = new Set([ "MB", "Mbps", "fps", "kbps" ]);

    for(const setting of Object.values(CONFIG_METADATA).flat()) {

      const unit = (setting.displayDivisor === undefined) ? setting.unit : setting.displayUnit;
      const one = setting.displayDivisor ?? 1;

      if(unit === undefined) {

        continue;
      }

      assert.equal(formatDisplayQuantity(2 * one, setting), "2 " + unit, setting.path + " names its unit in the plural");
      assert.ok((formatDisplayQuantity(one, setting) !== ("1 " + unit)) || abbreviations.has(unit),
        setting.path + "'s " + unit + " is in the singular map or an abbreviation");
    }
  });

  test("a value in its storage units names the exact stored number and the unit as a word, in the plural except at exactly one", () => {

    const videoTimeout = getSettingByPath("streaming.videoTimeout") ?? {};
    const videoBitrate = getSettingByPath("streaming.videoBitsPerSecond") ?? {};
    const maxSize = getSettingByPath("logging.maxSize") ?? {};

    assert.equal(formatStorageQuantity(50000, videoTimeout), "50000 milliseconds", "ms is named as milliseconds, with no display divisor applied");
    assert.equal(formatStorageQuantity(1, videoTimeout), "1 millisecond", "one millisecond reads in the singular");
    assert.equal(formatStorageQuantity(100000, videoBitrate), "100000 bits per second", "bps is named as bits per second");
    assert.equal(formatStorageQuantity(1, videoBitrate), "1 bit per second", "one bit per second reads in the singular");
    assert.equal(formatStorageQuantity(104857600, maxSize), "104857600 bytes", "bytes are named as declared");
    assert.equal(formatStorageQuantity(1, maxSize), "1 byte", "one byte reads in the singular");
    assert.equal(formatStorageQuantity(0.125, getSettingByPath("playback.stallThreshold") ?? {}), "0.125 seconds", "a fraction prints as stored, unrounded");
    assert.equal(formatStorageQuantity(1, getSettingByPath("streaming.frameRate") ?? {}), "1 fps", "fps reads alike at any count");
    assert.equal(formatStorageQuantity(65535, getSettingByPath("server.port") ?? {}), "65535", "a setting with no unit names a bare number");
  });

  test("every unit a setting is stored in is named by a word in the singular map or by an abbreviation that reads alike at any count", () => {

    /* A refusal naming an environment variable names the setting's storage unit, so a storage unit with no word for it, such as "ms", reads the same at a count
     * of one as at two and fails here until it is named as a word, as a word outside the singular map fails rather than reading "1 milliseconds".
     */
    const abbreviations = new Set(["fps"]);

    for(const setting of Object.values(CONFIG_METADATA).flat()) {

      if(setting.unit === undefined) {

        continue;
      }

      const unit = formatStorageQuantity(2, setting).slice("2 ".length);

      assert.ok((formatStorageQuantity(1, setting) !== ("1 " + unit)) || abbreviations.has(unit),
        setting.path + "'s storage unit " + unit + " is in the singular map or an abbreviation");
    }
  });
});

describe("getSettingsSections", () => {

  test("every setting stands in exactly one section of one subtab, and no section stands empty", () => {

    // Every section of every settings tab, read through the one reader the page renders from, with the places each setting stands in. A setting the table left
    // out would show nowhere and one it named again would show its field again under the same name, so each must stand in exactly one place.
    const places = new Map<string, string[]>();

    for(const tab of SETTINGS_TABS) {

      for(const section of getSettingsSections(tab.id)) {

        assert.ok(section.settings.length > 0, tab.id + "/" + section.id + " holds a setting");

        for(const setting of section.settings) {

          places.set(setting.path, [ ...(places.get(setting.path) ?? []), tab.id + "/" + section.id ]);
        }
      }
    }

    for(const setting of Object.values(CONFIG_METADATA).flat()) {

      assert.equal((places.get(setting.path) ?? []).length, 1, setting.path + " stands in exactly one section of one subtab: " +
        JSON.stringify(places.get(setting.path) ?? []));
    }
  });

  test("the video quality section lists the capture-at-preset setting directly after the quality preset", () => {

    // The placement is read from the section General renders the quality preset in.
    const paths = getSettingsSections(SETTINGS_TAB.id).find((s) => s.id === "video-quality")?.settings.map((s) => s.path) ?? [];
    const preset = paths.indexOf("streaming.qualityPreset");

    assert.ok(preset >= 0, "precondition: the video quality section lists the quality preset");
    assert.equal(paths[preset + 1], "streaming.captureAtPreset", "the capture-at-preset setting follows the quality preset");
  });

  test("the Video Bitrate Mode entry declares the modes, the next-stream class and VIDEO_BITRATE_MODE, and follows the video bitrate in the video quality " +
    "section", () => {

    // The entry's valid values are the typed list itself, so the settings form offers exactly the modes the configuration's type holds.
    const setting = getSettingByPath("streaming.videoBitrateMode");
    const paths = getSettingsSections(SETTINGS_TAB.id).find((s) => s.id === "video-quality")?.settings.map((s) => s.path) ?? [];
    const bitrate = paths.indexOf("streaming.videoBitsPerSecond");

    assert.ok(setting, "precondition: the Video Bitrate Mode entry exists");
    assert.deepEqual(setting.validValues, [...VIDEO_BITRATE_MODES], "its valid values are the bitrate modes");
    assert.equal(setting.reactivity, "next-stream", "a saved mode reaches the next stream");
    assert.equal(setting.envVar, "VIDEO_BITRATE_MODE", "and VIDEO_BITRATE_MODE sets it");
    assert.equal(setting.lockoutKey, "videoBitrateMode", "its control is decided by the bitrate mode's lockout provider");
    assert.ok(bitrate >= 0, "precondition: the video quality section lists the video bitrate");
    assert.equal(paths[bitrate + 1], "streaming.videoBitrateMode", "the bitrate mode follows the video bitrate");
  });
});
