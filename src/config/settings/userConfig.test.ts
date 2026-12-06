/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userConfig.test.ts: Unit tests for the pure-function surface of userConfig.ts - the DEFAULTS shape and the small primitives
 * (getNestedValue/setNestedValue/isEqualToDefault). The merge priority order and env var handling are covered in userConfig.merge.test.ts.
 */

import { DEFAULTS, getNestedValue, isEqualToDefault, setNestedValue } from "./userConfig.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

describe("DEFAULTS", () => {

  test("is a complete Config shape with every top-level group populated", () => {

    // Locking the top-level groups guards against accidental deletion during refactors. The validateConfiguration tests cover field-level rules.
    assert.ok(DEFAULTS.browser, "browser group present");
    assert.ok(DEFAULTS.channels, "channels group present");
    assert.ok(DEFAULTS.hdhr, "hdhr group present");
    assert.ok(DEFAULTS.hls, "hls group present");
    assert.ok(DEFAULTS.logging, "logging group present");
    assert.ok(DEFAULTS.paths, "paths group present");
    assert.ok(DEFAULTS.playback, "playback group present");
    assert.ok(DEFAULTS.recovery, "recovery group present");
    assert.ok(DEFAULTS.server, "server group present");
    assert.ok(DEFAULTS.streaming, "streaming group present");
  });

  test("declares the documented baseline values for the most-checked fields", () => {

    // These are the values production code asserts against in many places; asserting them prevents subtle drift.
    assert.equal(DEFAULTS.server.port, 5589);
    assert.equal(DEFAULTS.streaming.qualityPreset, "720p-high");
    assert.deepEqual(DEFAULTS.streaming.captureCodecs, [ "h264", "hevc" ]);
    assert.equal(DEFAULTS.streaming.captureAtPreset, false);
    assert.equal(DEFAULTS.recovery.circuitBreakerThreshold, 10);
    assert.equal(DEFAULTS.recovery.circuitBreakerWindow, 300000);
    assert.equal(DEFAULTS.hdhr.enabled, true);
  });

  test("declares the recovery and HLS defaults whose specific values downstream behavior depends on", () => {

    /* Asserting these explicitly catches a regression where a release upgrade silently changes a numeric tuning constant. The ones called out here are the defaults whose
     * consumers depend on the specific values rather than just "any positive number".
     */
    assert.equal(DEFAULTS.recovery.maxBackoffDelay, 3000, "recovery backoff cap aligns with the documented 3-second ceiling");
    assert.equal(DEFAULTS.recovery.backoffJitter, 1000, "backoff jitter range is ±1 second");
    assert.equal(DEFAULTS.recovery.stalePageGracePeriod, 30000, "stale-page grace period is 30 seconds");
    assert.equal(DEFAULTS.hls.idleTimeout, 30000, "HLS idle timeout matches the 30-second teardown window");
    assert.equal(DEFAULTS.hls.maxSegments, 10, "HLS rolling-window default is 10 segments");
    assert.equal(DEFAULTS.hls.segmentDuration, 2, "HLS segment duration default is 2 seconds");
    assert.equal(DEFAULTS.browser.executablePath, null, "Chrome path defaults to null (autodetect)");
    assert.equal(DEFAULTS.paths.chromeDataDir, null, "chromeDataDir override defaults to null");
    assert.equal(DEFAULTS.paths.logFile, null, "logFile override defaults to null");
    assert.equal(DEFAULTS.channels.setupCompleted, false, "first-run wizard flag defaults to false");
  });

  test("array fields are arrays (not undefined or other types)", () => {

    assert.ok(Array.isArray(DEFAULTS.channels.disabledPredefined));
    assert.ok(Array.isArray(DEFAULTS.channels.serviceOrder));
    assert.ok(Array.isArray(DEFAULTS.channels.visibleColumns));
    assert.ok(Array.isArray(DEFAULTS.streaming.captureCodecs));
  });
});

describe("getNestedValue", () => {

  test("returns the value at a single-segment path", () => {

    assert.equal(getNestedValue({ a: 1 }, "a"), 1);
  });

  test("returns the value at a multi-segment path", () => {

    assert.equal(getNestedValue({ a: { b: { c: 7 } } }, "a.b.c"), 7);
  });

  test("returns undefined when an intermediate segment is missing", () => {

    assert.equal(getNestedValue({ a: 1 }, "a.b.c"), undefined);
  });

  test("returns undefined when an intermediate segment is null", () => {

    assert.equal(getNestedValue({ a: null }, "a.b"), undefined);
  });

  test("returns undefined when the input itself is null", () => {

    assert.equal(getNestedValue(null, "a"), undefined);
  });

  test("returns undefined for an empty path", () => {

    // Boundary: "".split(".") returns [""], so the function looks for the empty-string key. Most objects don't have one, so undefined is the typical result.
    assert.equal(getNestedValue({}, ""), undefined);
  });
});

describe("setNestedValue", () => {

  test("sets a single-segment value", () => {

    const obj: Record<string, unknown> = {};

    setNestedValue(obj, "a", 1);
    assert.deepEqual(obj, { a: 1 });
  });

  test("creates intermediate objects for missing segments", () => {

    const obj: Record<string, unknown> = {};

    setNestedValue(obj, "a.b.c", 7);
    assert.deepEqual(obj, { a: { b: { c: 7 } } });
  });

  test("preserves existing siblings at each level", () => {

    const obj: Record<string, unknown> = { a: { x: 1 } };

    setNestedValue(obj, "a.b", 2);
    // eslint-disable-next-line sort-keys -- the test asserts that the existing 'x' sibling is preserved alongside the newly-set 'b' field.
    assert.deepEqual(obj, { a: { x: 1, b: 2 } });
  });

  test("overwrites existing values at the leaf", () => {

    const obj: Record<string, unknown> = { a: 1 };

    setNestedValue(obj, "a", 2);
    assert.equal(obj["a"], 2);
  });

  test("throws TypeError when an intermediate segment is a non-object primitive (strict-mode boxing fails)", () => {

    /* Boundary: setNestedValue traverses via `current[part] ??= {}`, which keeps any defined non-nullish intermediate. When that intermediate is a primitive
     * (a string here), `??=` is a no-op (the string is already truthy) and the subsequent `(current as Record<string, unknown>)[part]` cast tries to set a
     * property on the boxed primitive. Strict mode (which ESM source files run under) refuses the assignment with TypeError. Asserting the throw documents the
     * actual contract and protects against a regression that would silently swallow the assignment on a non-strict primitive boxing path.
     */
    const obj: Record<string, unknown> = { a: "primitive" };

    assert.throws(() => { setNestedValue(obj, "a.b", 2); }, /Cannot create property/);
    assert.equal(obj["a"], "primitive", "intermediate value untouched after the throw");
  });
});

describe("isEqualToDefault", () => {

  test("treats both null and undefined as equal to each other", () => {

    assert.equal(isEqualToDefault(null, null), true);
    assert.equal(isEqualToDefault(null, undefined), true);
    assert.equal(isEqualToDefault(undefined, null), true);
    assert.equal(isEqualToDefault(undefined, undefined), true);
  });

  test("treats null/undefined value vs a real default as unequal", () => {

    /* The contract for the value=null path: when value is null/undefined, the function returns whether the default is also null/undefined. The implementation
     * uses `(defaultValue === null) || (defaultValue === undefined)`, so a defined default value (0, "", any literal) yields false.
     */
    assert.equal(isEqualToDefault(null, 0), false);
    assert.equal(isEqualToDefault(undefined, 0), false);
    assert.equal(isEqualToDefault(null, ""), false);
  });

  test("returns false when only the default is null/undefined", () => {

    assert.equal(isEqualToDefault(0, null), false);
    assert.equal(isEqualToDefault("x", undefined), false);
  });

  test("compares primitives via String() so '5' equals 5 (lock the documented coercion)", () => {

    assert.equal(isEqualToDefault("5", 5), true, "string and number with same digits compare equal under String() coercion");
    assert.equal(isEqualToDefault(true, "true"), true);
    assert.equal(isEqualToDefault(0, "0"), true);
  });

  test("returns false for distinct primitive values", () => {

    assert.equal(isEqualToDefault("foo", "bar"), false);
    assert.equal(isEqualToDefault(1, 2), false);
  });

  test("a list compares with the capture codec default by its members in any order", () => {

    // The default written out, so each answer is a known answer for the comparison rather than for whatever DEFAULTS holds.
    const codecDefault = [ "h264", "hevc" ];

    assert.equal(isEqualToDefault([ "hevc", "h264" ], codecDefault), true, "a reordered list holds the default's members");
    assert.equal(isEqualToDefault(["h264"], codecDefault), false, "a subset of the default's members is another set");
    assert.equal(isEqualToDefault([ "h264", "hevc", "av1" ], codecDefault), false, "a superset of the default's members is another set");
  });

  test("a list compares with the empty precache default by its members", () => {

    assert.equal(isEqualToDefault(["hulu"], []), false, "a list with a member differs from the empty default");
    assert.equal(isEqualToDefault([], []), true, "an empty list equals the empty default");
  });

  test("a value without an array default's shape counts as absent, so it equals the default", () => {

    assert.equal(isEqualToDefault("h264", [ "h264", "hevc" ]), true, "a string at an array default");
    assert.equal(isEqualToDefault(null, []), true, "null at an array default");
  });
});
