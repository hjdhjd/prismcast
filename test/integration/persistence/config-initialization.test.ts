/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * config-initialization.test.ts: Integration-tier coverage for the post-merge branches of initializeConfiguration() in src/config/settings/configuration.ts, the branches
 * that run beyond the mergeConfiguration pipeline (covered at unit tier in userConfig.merge.test.ts):
 *
 *   1. Persisted debug filter restoration. When config.json carries a logging.debugFilter and no environment- or CLI-driven debug filter is active,
 *      normalizeConfig() rewrites the in-memory copy to its canonical form via canonicalizeDebugPattern() and the boot's applyPersistedDebugFilter() applies that
 *      pattern to the live runtime filter via initDebugFilter().
 *   2. Quality preset validation gate. An unknown qualityPreset (typo in config.json or a preset removed in a release upgrade) is reset to DEFAULTS with an
 *      operator-visible warning rather than allowed through to the validation layer where it would only surface as a viewport mismatch.
 *   3. Frame rate range clamp. A frame rate outside the floor and ceiling its metadata declares (a hand-edited config.json or a FRAME_RATE value) is clamped to
 *      the nearer bound with an operator-visible warning, so the capture constraint, which holds the track to the configured rate on both bounds, never receives
 *      a rate outside that range, and the server still starts.
 *   4. Page wait cap. A navigation or video wait over PAGE_WAIT_LIMIT_MS is lowered to it with a warning in the file's words or the environment's, the file
 *      taking the limit only when the value is its own, while a quoted or fractional wait still reaches the startup validation and is refused there.
 *
 * Each branch is isolated to its own describe block. Each test runs against its own integration context (an isolated data dir disposed via "await using"),
 * and the debugFilter suite's afterEach restores the PRISMCAST_DEBUG env var and clears the runtime filter so env/CLI debug state does not leak between tests.
 */

import { CONFIG, initializeConfiguration, validateConfiguration } from "../../../src/config/settings/configuration.ts";
import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { createIntegrationContext, readPersistedJson, writePersistedJson } from "../../helpers/integration.helpers.ts";
import { initDebugFilter, isAnyDebugEnabled } from "../../../src/utils/logging/debugFilter.ts";
import { DEFAULTS } from "../../../src/config/settings/userConfig.ts";
import type { IntegrationContext } from "../../helpers/integration.helpers.ts";
import { LOG } from "../../../src/utils/index.ts";
import { PAGE_WAIT_LIMIT_MS } from "../../../src/types/index.ts";
import assert from "node:assert/strict";
import { format } from "node:util";
import { getSettingByPath } from "../../../src/config/settings/settingsCatalog.ts";
import { readConfig } from "../../../src/config/settings/store/configFile.ts";

describe("initializeConfiguration: persisted debugFilter branch", () => {

  /* The branch fires when no env/CLI debug source owns the filter (envOrCliDebugOverride is false, i.e. no PRISMCAST_DEBUG env var and no --debug CLI flag) AND
   * the canonical persisted CONFIG.logging.debugFilter differs from the currently-active runtime pattern (getCurrentPattern()). That difference also covers the
   * empty-clears-an-active-filter case, not merely a non-empty pattern. We seed config.json with a debugFilter, ensure the env-side debug state is clear, and
   * assert the resulting runtime state.
   */
  const ORIGINAL_ENV = process.env["PRISMCAST_DEBUG"];

  beforeEach(() => {

    Reflect.deleteProperty(process.env, "PRISMCAST_DEBUG");
    initDebugFilter("");
  });

  afterEach(() => {

    if(ORIGINAL_ENV === undefined) {

      Reflect.deleteProperty(process.env, "PRISMCAST_DEBUG");
    } else {

      process.env["PRISMCAST_DEBUG"] = ORIGINAL_ENV;
    }

    initDebugFilter("");
  });

  test("applies the persisted logging.debugFilter pattern and canonicalizes the in-memory copy", async () => {

    /* The persisted form may carry user-formatted whitespace (e.g., "tuning:hulu, recovery"); normalizeConfig() rewrites CONFIG.logging.debugFilter via
     * canonicalizeDebugPattern() to its canonical form (the same form getCurrentPattern would yield) so equality checks elsewhere see the parser's exact output,
     * while the boot's applyPersistedDebugFilter() applies that pattern to the live runtime filter via initDebugFilter() as a separate side effect.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { logging: { debugFilter: "tuning:hulu, recovery" } });

    await initializeConfiguration();

    assert.equal(isAnyDebugEnabled(), true, "debug filter must be active after persisted pattern was applied");
    assert.equal(CONFIG.logging.debugFilter, "tuning:hulu,recovery",
      "in-memory debug filter must be the parser's canonical form (no whitespace around the comma)");
  });

  test("does NOT re-apply the persisted filter when isAnyDebugEnabled is already true", async () => {

    /* Pre-condition: any debug pattern is already active at init time. initializeConfiguration captures that into the envOrCliDebugOverride snapshot (from
     * isAnyDebugEnabled() before the persisted filter applies), and applyPersistedDebugFilter() then gates on that snapshot to skip the persisted-pattern apply branch.
     * We simulate by pre-initializing the filter ourselves; the persisted value still flows through mergeConfiguration into CONFIG, but the function does not call
     * initDebugFilter again. The behavioral contract is that the previously-active pattern remains untouched.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { logging: { debugFilter: "tuning:hulu" } });

    initDebugFilter("recovery");

    await initializeConfiguration();

    assert.equal(CONFIG.logging.debugFilter, "tuning:hulu", "merged in-memory filter reflects the persisted value verbatim");
    assert.equal(isAnyDebugEnabled(), true, "the pre-existing debug pattern remains active");
  });
});

describe("readConfig adapter shape", () => {

  /* The readConfig wrapper projects the file-store framework's read result onto the UserConfigLoadResult shape. The contract:
   *   - "config" carries the parsed (and migrated) UserConfig;
   *   - "parseError" / "parseErrorMessage" / "readError" pass through;
   *   - "migrationResult" (which the framework returns alongside data) is intentionally dropped from the wrapper's return shape so callers can't accidentally
   *     act on framework metadata that's already been applied to the data.
   *
   * The drop-migrationResult contract is the part not exercised elsewhere - backup-recovery.test.ts asserts parseError and parseErrorMessage, and this row
   * also asserts that readError is false for a readable file. We seed a plain
   * current-shape config (a single server.port override), run readConfig, and assert the returned keyset matches the documented shape with no migrationResult
   * leakage. The contract is independent of whether a migration actually ran, so no legacy field is needed to exercise it.
   */
  test("returns the documented keyset and drops migrationResult that the framework projects internally", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { server: { port: 9999 } });

    const result = await readConfig();

    const keys = Object.keys(result).toSorted();

    assert.deepEqual(keys, [ "config", "parseError", "parseErrorMessage", "readError" ].toSorted(),
      "readConfig wrapper returns exactly the documented keys; framework's migrationResult is dropped");
    assert.equal(result.config.server?.port, 9999, "config carries the parsed UserConfig content");
    assert.equal(result.parseError, false, "fresh config parses cleanly");
    assert.equal(result.readError, false, "a readable file is no read failure");
  });
});

describe("initializeConfiguration: invalid quality preset reset", () => {

  /* The branch fires when the loaded CONFIG.streaming.qualityPreset is not in getValidPresetIds(). The function resets it to DEFAULTS.streaming.qualityPreset
   * with a LOG.warn naming both values. Operators see one canonical warning rather than a downstream viewport-mismatch error days later.
   */
  let warnSpy: ReturnType<typeof mock.method>;

  beforeEach(() => {

    warnSpy = mock.method(LOG, "warn", () => undefined);
  });

  afterEach(() => {

    warnSpy.mock.restore();
  });

  test("resets an unknown preset to DEFAULTS.streaming.qualityPreset and logs a warning naming both values", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { streaming: { qualityPreset: "nonexistent-preset-xyz" } });

    await initializeConfiguration();

    assert.equal(CONFIG.streaming.qualityPreset, DEFAULTS.streaming.qualityPreset, "unknown preset reset to default");

    const warnings = warnSpy.mock.calls.filter((call) => {

      const arg = call.arguments[0];

      return (typeof arg === "string") && arg.startsWith("The configured quality preset");
    });

    assert.deepEqual(warnings.map((call) => call.arguments),
      [[ "The configured quality preset '%s' is not one the server recognizes, so the default preset '%s' is in use.", "nonexistent-preset-xyz",
        DEFAULTS.streaming.qualityPreset ]],
      "exactly one warning fired for the invalid preset, naming the configured and default presets");
  });
});

describe("initializeConfiguration: out-of-range frame rate clamp", () => {

  /* The branch fires when the loaded CONFIG.streaming.frameRate falls outside the floor and ceiling the streaming.frameRate metadata entry declares. The
   * function clamps it to the nearer bound with a LOG.warn naming the configured rate, the range, and the rate applied, and the load completes. Every expected
   * bound is read from the metadata rather than restated, so the rows follow the range the metadata declares and fail against a clamp carrying its own copy.
   */
  const setting = getSettingByPath("streaming.frameRate");
  let warnSpy: ReturnType<typeof mock.method>;

  beforeEach(() => {

    warnSpy = mock.method(LOG, "warn", () => undefined);
  });

  afterEach(() => {

    warnSpy.mock.restore();
  });

  /**
   * Persists a frame rate to config.json, loads the configuration through initializeConfiguration, and collects the frame-rate warnings the load emitted.
   * @param frameRate - The frame rate to persist.
   * @returns The arguments of each frame-rate warning, its sentence and then the values it places, in call order.
   */
  async function loadFrameRate(frameRate: number): Promise<unknown[][]> {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { streaming: { frameRate } });

    await initializeConfiguration();

    return warnSpy.mock.calls.map((call) => call.arguments).filter(([message]) => (typeof message === "string") && message.startsWith("The configured frame rate"));
  }

  test("clamps a rate below the metadata floor up to the floor and warns once, naming the configured and applied rates", async () => {

    assert.ok((typeof setting?.min === "number") && (typeof setting.max === "number"), "sanity: the metadata declares both frame-rate bounds");

    const warnings = await loadFrameRate(24);

    assert.equal(CONFIG.streaming.frameRate, setting.min, "a rate below the floor is clamped up to it");
    assert.deepEqual(warnings, [[ "The configured frame rate of %d is outside the supported range of %d to %d, so %d is in use.",
      24, setting.min, setting.max, setting.min ]],
    "exactly one warning fired, naming the configured rate, the range, and the rate applied");
  });

  test("clamps a rate above the metadata ceiling down to the ceiling and warns once, naming the configured and applied rates", async () => {

    assert.ok((typeof setting?.min === "number") && (typeof setting.max === "number"), "sanity: the metadata declares both frame-rate bounds");

    const warnings = await loadFrameRate(120);

    assert.equal(CONFIG.streaming.frameRate, setting.max, "a rate above the ceiling is clamped down to it");
    assert.deepEqual(warnings, [[ "The configured frame rate of %d is outside the supported range of %d to %d, so %d is in use.",
      120, setting.min, setting.max, setting.max ]],
    "exactly one warning fired, naming the configured rate, the range, and the rate applied");
  });

  test("leaves a rate inside the metadata range untouched and warns about nothing", async () => {

    assert.ok((typeof setting?.min === "number") && (typeof setting.max === "number"), "sanity: the metadata declares both frame-rate bounds");
    assert.ok((setting.min < 45) && (45 < setting.max), "sanity: the rate this row persists sits inside the declared range");

    const warnings = await loadFrameRate(45);

    assert.equal(CONFIG.streaming.frameRate, 45, "a rate inside the range reaches CONFIG unchanged");
    assert.deepEqual(warnings, [], "no frame-rate warning fired for an in-range rate");
  });
});

describe("initializeConfiguration: page wait cap", () => {

  /* The branch fires when a navigation or video wait is a whole number above PAGE_WAIT_LIMIT_MS, the longest wait the protocol timeout lets run its course. The
   * load lowers it to the limit with one warning, in the file's words when config.json holds the value and in the environment's when NAV_TIMEOUT or
   * VIDEO_TIMEOUT supplies it, and the file is written with the limit only when the value is its own. Each row holds the warning's sentence as an operator reads
   * it. A quoted or fractional wait is no whole number to lower, so it reaches the startup validation as it is and is refused there.
   */
  const FILE_WARNING = "%s was set to %s seconds, above its %s second limit. PrismCast changed it to %s seconds.";
  const ENV_WARNING = "%s is set to %s seconds, above %s's %s second limit. PrismCast uses %s seconds. Set %s to %s or less to stop this warning.";
  const ENV_VARS = [ "NAV_TIMEOUT", "VIDEO_TIMEOUT" ] as const;
  const originalEnv = new Map(ENV_VARS.map((name) => [ name, process.env[name] ]));
  let warnSpy: ReturnType<typeof mock.method>;

  beforeEach(() => {

    warnSpy = mock.method(LOG, "warn", () => undefined);

    for(const name of ENV_VARS) {

      Reflect.deleteProperty(process.env, name);
    }
  });

  afterEach(() => {

    warnSpy.mock.restore();

    for(const [ name, value ] of originalEnv) {

      if(value === undefined) {

        Reflect.deleteProperty(process.env, name);
      } else {

        process.env[name] = value;
      }
    }
  });

  /**
   * Collects the page wait warnings the load emitted, each formatted into the sentence an operator reads.
   * @returns Each page wait warning's sentence, in call order.
   */
  function waitWarnings(): string[] {

    return warnSpy.mock.calls.map((call) => call.arguments).filter(([message]) => (message === FILE_WARNING) || (message === ENV_WARNING))
      .map((args) => format(...args));
  }

  /**
   * Reads the video timeout config.json holds. The boot may also write a generated HDHomeRun DeviceID, so a row reads the one value it is about.
   * @param ctx - The integration context whose data directory holds the file.
   * @returns The stored video timeout, or undefined when the file holds none.
   */
  async function readStoredVideoTimeout(ctx: IntegrationContext): Promise<unknown> {

    const file = await readPersistedJson(ctx, "config.json") as { streaming?: { videoTimeout?: unknown } };

    return file.streaming?.videoTimeout;
  }

  test("lowers a video timeout the file holds over the limit, warns in the file's words, and writes the limit to the file", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { streaming: { videoTimeout: 120000 } });

    await initializeConfiguration();

    assert.equal(CONFIG.streaming.videoTimeout, PAGE_WAIT_LIMIT_MS, "the running wait is the limit");
    assert.deepEqual(waitWarnings(), ["Video Timeout was set to 120 seconds, above its 50 second limit. PrismCast changed it to 50 seconds."],
      "exactly one warning fired, in the file's words");
    assert.equal(await readStoredVideoTimeout(ctx), PAGE_WAIT_LIMIT_MS, "the file holds the limit");
  });

  test("lowers a VIDEO_TIMEOUT over the limit, warns in the environment's words, and leaves the file untouched", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { server: { port: 9999 } });

    process.env["VIDEO_TIMEOUT"] = "120000";

    await initializeConfiguration();

    assert.equal(CONFIG.streaming.videoTimeout, PAGE_WAIT_LIMIT_MS, "the running wait is the limit");
    assert.deepEqual(waitWarnings(), ["VIDEO_TIMEOUT is set to 120 seconds, above Video Timeout's 50 second limit. PrismCast uses 50 seconds. " +
      "Set VIDEO_TIMEOUT to 50000 or less to stop this warning."], "exactly one warning fired, in the environment's words");
    assert.equal(await readStoredVideoTimeout(ctx), undefined, "an environment value is never written to the file");
  });

  test("names a NAV_TIMEOUT just over the limit with the decimals that keep it from reading as the limit", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", {});

    process.env["NAV_TIMEOUT"] = "50001";

    await initializeConfiguration();

    assert.equal(CONFIG.streaming.navigationTimeout, PAGE_WAIT_LIMIT_MS, "the running wait is the limit");
    assert.deepEqual(waitWarnings(), ["NAV_TIMEOUT is set to 50.001 seconds, above Navigation Timeout's 50 second limit. PrismCast uses 50 seconds. " +
      "Set NAV_TIMEOUT to 50000 or less to stop this warning."], "the value takes the decimals that tell it from the limit");
  });

  test("leaves a quoted video timeout unlowered, which the startup validation refuses", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { streaming: { videoTimeout: "120000" } });

    await initializeConfiguration();

    assert.equal(CONFIG.streaming.videoTimeout, "120000", "a quoted wait reaches the running configuration as it is");
    assert.deepEqual(waitWarnings(), [], "a quoted wait is not lowered");
    assert.throws(() => validateConfiguration(), /VIDEO_TIMEOUT must be a number\./u, "the startup validation refuses it");
  });

  test("leaves a fractional video timeout unlowered, which the startup validation refuses", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "config.json", { streaming: { videoTimeout: 120000.5 } });

    await initializeConfiguration();

    assert.equal(CONFIG.streaming.videoTimeout, 120000.5, "a fractional wait reaches the running configuration as it is");
    assert.deepEqual(waitWarnings(), [], "a fractional wait is not lowered");
    assert.throws(() => validateConfiguration(), /VIDEO_TIMEOUT must be an integer\./u, "the startup validation refuses it");
  });
});
