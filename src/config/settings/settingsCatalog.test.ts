/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settingsCatalog.test.ts: Unit tests for settingsCatalog.ts - the CONFIG_METADATA structure that drives the UI, each of its paths held to a defined default,
 * and getSettingByPath.
 */

import { CONFIG_METADATA, getSettingByPath } from "./settingsCatalog.ts";
import { DEFAULTS, getNestedValue } from "./userConfig.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

describe("CONFIG_METADATA", () => {

  test("groups settings by category (server, browser, streaming, etc.)", () => {

    assert.ok(Array.isArray(CONFIG_METADATA["server"]));
    assert.ok(Array.isArray(CONFIG_METADATA["streaming"]));
    assert.ok(Array.isArray(CONFIG_METADATA["recovery"]));
  });

  test("every entry has the required path, type, and label fields", () => {

    for(const [ category, settings ] of Object.entries(CONFIG_METADATA)) {

      for(const setting of settings) {

        assert.ok(setting.path, category + " entry missing path");
        assert.ok(setting.type, category + " entry " + setting.path + " missing type");
        assert.ok(setting.label, category + " entry " + setting.path + " missing label");
      }
    }
  });

  test("every metadata path corresponds to a defined value in DEFAULTS", () => {

    // filterDefaults() depends on getNestedValue(DEFAULTS, path) resolving for every CONFIG_METADATA path. A typo here would silently break default-stripping on save.
    for(const settings of Object.values(CONFIG_METADATA)) {

      for(const setting of settings) {

        const value = getNestedValue(DEFAULTS, setting.path);

        assert.notEqual(value, undefined, "DEFAULTS missing path: " + setting.path);
      }
    }
  });
});

describe("getSettingByPath", () => {

  test("looks up a known setting by dotted path", () => {

    const result = getSettingByPath("server.port");

    assert.ok(result, "result is defined");
    assert.equal(result.path, "server.port");
    assert.equal(result.envVar, "PORT");
  });

  test("returns undefined for a path with no metadata entry", () => {

    assert.equal(getSettingByPath("not.a.real.path"), undefined);
  });

  test("looks up a setting in a non-server category by dotted path", () => {

    /* Asserts that the lookup walks every category, not just the first. Picking hls.segmentDuration covers a category beyond the server group and the
     * configuration metadata loop runs through every entry until match.
     */
    const result = getSettingByPath("hls.segmentDuration");

    assert.ok(result, "getSettingByPath should resolve a non-server-category setting path");
    assert.equal(result.envVar, "HLS_SEGMENT_DURATION");
  });
});
