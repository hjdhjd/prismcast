/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * normalize.test.ts: Unit tests for normalize.ts, what a write of the configuration file stores - the capture corrections, whose rule stands in corrections.ts, the
 * DeviceID correction and filterDefaults, with one write through the configuration store itself, which shows the store's write hook storing corrected capture values.
 */

import { DEFAULTS, getNestedValue, mergeConfiguration } from "../userConfig.ts";
import { LOG, validateDeviceId } from "../../../utils/index.ts";
import { collectStoredCorrections, correctStoredDeviceId, filterDefaults, normalizeStoredConfig } from "./normalize.ts";
import { describe, test } from "node:test";
import { mutateConfig, readConfig } from "./configFile.ts";
import { CONFIG } from "../configuration.ts";
import type { Config } from "../../../types/index.ts";
import { SEEDED_DEVICE_ID } from "../configuration.helpers.ts";
import type { UserConfig } from "./configFile.ts";
import assert from "node:assert/strict";
import { correctCaptureValues } from "../corrections.ts";
import { initializeDataDir } from "../../paths.ts";
import os from "node:os";
import { withTempDir } from "../../../testing.helpers.ts";

/* The capture corrections and the store's write normalization. Every expected answer is written out as a literal, so a row reads what the correction produces
 * rather than what a second call of the same code produces.
 */
describe("capture corrections", () => {

  const CORRECTION_LINE = "The configuration file is written with its stored values corrected (%s).";

  test("a codec list drops each identifier the server does not recognize, carrying the ignored identifiers and the list in effect", () => {

    assert.deepEqual(correctCaptureValues({ captureCodecs: [ "h264", "av1" ] }),
      { corrections: [{ configured: [ "h264", "av1" ], ignored: ["av1"], kind: "unrecognizedCodecs", using: ["h264"] }], values: { captureCodecs: ["h264"] } });
  });

  test("a codec list without the H.264 baseline gains it first", () => {

    assert.deepEqual(correctCaptureValues({ captureCodecs: ["hevc"] }),
      { corrections: [{ configured: ["hevc"], kind: "baseline", using: [ "h264", "hevc" ] }], values: { captureCodecs: [ "h264", "hevc" ] } });
  });

  test("every correction a layer needs is made in order, the unrecognized identifiers first and the baseline last, each naming the list in effect", () => {

    assert.deepEqual(correctCaptureValues({ captureCodecs: ["av1"] }), {

      corrections: [ { configured: ["av1"], ignored: ["av1"], kind: "unrecognizedCodecs", using: ["h264"] }, { configured: ["av1"], kind: "baseline", using: ["h264"] } ],
      values: { captureCodecs: ["h264"] }
    });
  });

  test("values that need no correction pass unchanged, and a layer that defines no capture value gains none", () => {

    assert.deepEqual(correctCaptureValues({ captureCodecs: [ "hevc", "h264" ] }), { corrections: [], values: { captureCodecs: [ "hevc", "h264" ] } });
    assert.deepEqual(correctCaptureValues({}), { corrections: [], values: {} });
  });

  test("a stored list with an unrecognized codec normalizes to the list in effect, which differs from the default and is kept", (t) => {

    t.mock.method(LOG, "debug", () => undefined);

    assert.deepEqual(normalizeStoredConfig({ streaming: { captureCodecs: [ "h264", "av1" ] } }), { streaming: { captureCodecs: ["h264"] } });
  });

  test("a stored list without the baseline normalizes to a file with no codec list, because its correction holds the default's members", (t) => {

    t.mock.method(LOG, "debug", () => undefined);

    assert.deepEqual(normalizeStoredConfig({ streaming: { captureCodecs: ["hevc"] } }), {});
  });

  test("normalizing logs one debug line under persistence:write naming the corrections a file needed, and nothing for a file that needs none", (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const info = t.mock.method(LOG, "info", () => undefined);
    const unrecognized = { streaming: { captureCodecs: [ "h264", "av1" ] } };
    const clean = { server: { port: 6000 } };

    assert.deepEqual(collectStoredCorrections(unrecognized), [{ configured: [ "h264", "av1" ], ignored: ["av1"], kind: "unrecognizedCodecs", using: ["h264"] }]);
    assert.deepEqual(collectStoredCorrections(clean), []);

    normalizeStoredConfig(unrecognized);

    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ "persistence:write", CORRECTION_LINE, "unrecognizedCodecs" ]]);
    assert.equal(info.mock.calls.length, 0, "and no information line");

    debug.mock.resetCalls();
    normalizeStoredConfig(clean);

    assert.equal(debug.mock.calls.length, 0, "a file that needs no correction logs nothing");
  });

  test("a file with no capture values normalizes with none while the environment and the running configuration hold capture values", () => {

    /* The codec list chosen here needs a correction whose result, ["h264"], differs from the default, so a normalization that read it from the environment or
     * the running configuration would store that result in the file it returns, where this row would see it.
     */
    const originalEnv = { ...process.env };
    const originalStreaming = structuredClone(CONFIG.streaming);

    try {

      process.env["CAPTURE_CODECS"] = "h264,av1";
      CONFIG.streaming.captureCodecs = [ "h264", "av1" ];

      assert.deepEqual(normalizeStoredConfig({ server: { port: 6000 } }), { server: { port: 6000 } });
    } finally {

      for(const key of Object.keys(process.env)) {

        Reflect.deleteProperty(process.env, key);
      }

      Object.assign(process.env, originalEnv);
      Object.assign(CONFIG.streaming, originalStreaming);
    }
  });

  test("a write through the configuration store stores corrected capture values", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);

    // The row points the data directory at a temporary directory withTempDir removes, so once the row ends the resolver names os.tmpdir() instead, a directory
    // that exists, as the services suite's store row leaves it.
    t.after(() => {

      initializeDataDir(os.tmpdir());
    });

    await withTempDir(async (dir) => {

      initializeDataDir(dir);
      await mutateConfig((current) => { current.streaming = { captureCodecs: [ "h264", "av1" ] }; });

      assert.deepEqual((await readConfig()).config.streaming?.captureCodecs, ["h264"], "the file holds the list in effect");
    });

    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[1] === CORRECTION_LINE).map((call) => [...call.arguments]),
      [[ "persistence:write", CORRECTION_LINE, "unrecognizedCodecs" ]],
      "the write logged its correction once");
  });
});

/* The DeviceID correction reads the candidate the merge builds from a file, so each row builds its candidate from the file it names through mergeConfiguration,
 * the way the boot and a save build theirs, and reads the candidate and the file afterward. No row sets an environment variable, so the merge leaves HDHomeRun
 * enabled by its default unless the file turns it off.
 */
describe("correctStoredDeviceId", () => {

  /**
   * Builds the candidate a file yields and runs the correction on the candidate and the file.
   * @param file - The configuration file, which the correction may write.
   * @param running - The running DeviceID handed to the correction.
   * @returns The correction's answer and the candidate.
   */
  function correct(file: UserConfig, running: string): { candidate: Config; result: ReturnType<typeof correctStoredDeviceId> } {

    const candidate = mergeConfiguration(file);

    return { candidate, result: correctStoredDeviceId({ candidate, file, running }) };
  }

  test("a valid stored id answers null and leaves the candidate and the file unchanged", () => {

    const file: UserConfig = { hdhr: { deviceId: SEEDED_DEVICE_ID } };
    const { candidate, result } = correct(file, "");

    assert.equal(result, null);
    assert.equal(candidate.hdhr.deviceId, SEEDED_DEVICE_ID);
    assert.deepEqual(file, { hdhr: { deviceId: SEEDED_DEVICE_ID } });
  });

  test("a file with no hdhr category gains a DeviceID equal to the candidate's, which passes its checksum", () => {

    const file: UserConfig = {};
    const { candidate, result } = correct(file, "");

    assert.ok(validateDeviceId(candidate.hdhr.deviceId), "the candidate's new id passes its checksum");
    assert.equal(file.hdhr?.deviceId, candidate.hdhr.deviceId, "the file holds the candidate's id");
    assert.deepEqual(result, { configured: "", generated: true, kind: "deviceId", using: candidate.hdhr.deviceId });
  });

  test("a file whose hdhr category is not an object gains an object holding the DeviceID", () => {

    const file = { hdhr: false } as unknown as UserConfig;
    const { candidate } = correct(file, "");

    assert.deepEqual(file.hdhr, { deviceId: candidate.hdhr.deviceId }, "the category is replaced by an object holding the id");
    assert.ok(validateDeviceId(candidate.hdhr.deviceId));
  });

  test("a stored id that fails its checksum takes a valid running id rather than a generated one", () => {

    const file: UserConfig = { hdhr: { deviceId: "10000000" } };
    const { candidate, result } = correct(file, SEEDED_DEVICE_ID);

    assert.deepEqual(result, { configured: "10000000", generated: false, kind: "deviceId", using: SEEDED_DEVICE_ID });
    assert.equal(candidate.hdhr.deviceId, SEEDED_DEVICE_ID);
    assert.equal(file.hdhr?.deviceId, SEEDED_DEVICE_ID);
  });

  test("a stored id that fails its checksum beside a running id that fails too takes a generated id", () => {

    const file: UserConfig = { hdhr: { deviceId: "10000000" } };
    const { candidate, result } = correct(file, "10000000");

    assert.ok(result !== null, "the stored id needs a correction");
    assert.equal(result.generated, true);
    assert.equal(result.configured, "10000000");
    assert.ok(validateDeviceId(result.using), "the generated id passes its checksum");
    assert.equal(candidate.hdhr.deviceId, result.using);
    assert.equal(file.hdhr?.deviceId, result.using);
  });

  test("a disabled emulation answers null and leaves a stored id that fails its checksum as stored", () => {

    const file: UserConfig = { hdhr: { deviceId: "10000000", enabled: false } };
    const { candidate, result } = correct(file, "");

    assert.equal(result, null);
    assert.equal(candidate.hdhr.deviceId, "10000000", "the candidate keeps the stored id");
    assert.equal(file.hdhr?.deviceId, "10000000", "the file keeps the stored id");
  });
});

describe("filterDefaults", () => {

  test("drops fields that match defaults", () => {

    const filtered = filterDefaults({ server: { port: DEFAULTS.server.port } });

    assert.equal(getNestedValue(filtered, "server.port"), undefined, "default value should be dropped");
  });

  test("preserves fields that differ from defaults", () => {

    const filtered = filterDefaults({ server: { port: 9999 } });

    assert.equal(getNestedValue(filtered, "server.port"), 9999);
  });

  test("removes empty parent objects after filtering", () => {

    const filtered = filterDefaults({ server: { host: DEFAULTS.server.host, port: DEFAULTS.server.port } });

    assert.equal("server" in filtered, false, "empty server group is removed");
  });

  test("preserves non-empty array fields even when all entries match defaults set elsewhere", () => {

    // disabledPredefined is not in CONFIG_METADATA, so the metadata loop never compares it; it is kept by its PROCESS_FIELDS state rule, which keeps a
    // non-empty user list while letting an empty list (identical to the empty-array default) collapse.
    const filtered = filterDefaults({ channels: { disabledPredefined: ["nbc"] } });

    assert.deepEqual(getNestedValue(filtered, "channels.disabledPredefined"), ["nbc"]);
  });

  test("drops empty arrays when they equal the empty-array default", () => {

    const filtered = filterDefaults({ channels: { disabledPredefined: [] } });

    assert.equal("channels" in filtered, false, "empty disabledPredefined collapses with empty parent");
  });

  test("preserves channelsDvr.host auto-discovery field", () => {

    /* The rule enforced after the v3 schema migration: channelsDvr.host is host-only, never host:port. The fixture reflects that rule. The migration
     * itself (which splits any legacy host:port into host + port) is covered in migrations.test.ts; this test is about preservation through
     * filterDefaults's PROCESS_FIELDS loop - the auto-discovered host is not in CONFIG_METADATA so the standard metadata loop would drop it without that loop.
     */
    const filtered = filterDefaults({ channelsDvr: { host: "192.168.1.5" } });

    assert.equal((filtered as { channelsDvr?: { host?: string } }).channelsDvr?.host, "192.168.1.5");
  });

  test("preserves schemaVersion and migrationsApplied metadata", () => {

    const filtered = filterDefaults({ migrationsApplied: ["x"], schemaVersion: 2 });

    assert.equal((filtered as { schemaVersion?: number }).schemaVersion, 2);
    assert.deepEqual((filtered as { migrationsApplied?: string[] }).migrationsApplied, ["x"]);
  });

  test("captureCodecs is preserved when it differs from the default", () => {

    /* DEFAULTS.streaming.captureCodecs = [h264, hevc]. A user list with only h264 differs and must be preserved through the filter so the user's choice
     * survives a save/reload cycle.
     */
    const filteredDiff = filterDefaults({ streaming: { captureCodecs: ["h264"] } });

    assert.deepEqual(getNestedValue(filteredDiff, "streaming.captureCodecs"), ["h264"]);
  });

  test("captureCodecs equal to default in same order is dropped", () => {

    // captureCodecs is a metadata setting, so the metadata loop decides it through isEqualToDefault, which compares a list by its members. A user list
    // identical to the default (same elements, same order) holds the default's members and is therefore not preserved.
    const filtered = filterDefaults({ streaming: { captureCodecs: [...DEFAULTS.streaming.captureCodecs] } });

    assert.equal(getNestedValue(filtered, "streaming.captureCodecs"), undefined, "default-equal captureCodecs is dropped");
  });

  test("captureCodecs reordered relative to default is treated as default-equal by its members", () => {

    /* A reordered codec list (e.g., [hevc, h264] vs default [h264, hevc]) is the same set of choices, so it must be stripped from the persisted shape and the
     * on-disk file does not capture a meaningless reorder. The metadata loop's isEqualToDefault compares an array against an array default by its members in
     * any order, so it classifies the reordered list as default-equal and writes nothing.
     */
    const reordered = [...DEFAULTS.streaming.captureCodecs].toReversed();
    const filtered = filterDefaults({ streaming: { captureCodecs: reordered } });

    assert.equal(getNestedValue(filtered, "streaming.captureCodecs"), undefined,
      "reordered captureCodecs treated as default-equal by its members");
  });

  test("captureCodecs with a different content set is preserved (not just reorder)", () => {

    /* Boundary on the members comparison: a user list missing one of the default codecs is a real customization; it must survive the filter even when the
     * survivor codec appears in the default. isEqualToDefault compares the value and the default as sorted sequences, so any difference in the element
     * multiset is preserved.
     */
    const filtered = filterDefaults({ streaming: { captureCodecs: ["h264"] } });

    assert.deepEqual(getNestedValue(filtered, "streaming.captureCodecs"), ["h264"], "single-codec list is a customization and survives");
  });

  test("captureCodecs holding more than the default's members is preserved", () => {

    const filtered = filterDefaults({ streaming: { captureCodecs: [ "h264", "hevc", "av1" ] } });

    assert.deepEqual(getNestedValue(filtered, "streaming.captureCodecs"), [ "h264", "hevc", "av1" ], "a superset of the default is a customization and survives");
  });

  test("a retired precaching list is dropped from every document a write carries, a saved file's or an imported one's, whatever it names", () => {

    /* No setting declares the list, so the write normalization every save and import passes through keeps none of it: a document carrying it beside a real
     * setting is written with the setting and without the list.
     */
    const imported = { channels: { precacheServices: ["hulu"] }, recovery: { backoffJitter: 0 } } as unknown as UserConfig;
    const written = normalizeStoredConfig(imported);

    assert.equal(getNestedValue(written, "channels.precacheServices"), undefined, "the retired list is not written");
    assert.equal(getNestedValue(written, "recovery.backoffJitter"), 0, "while the setting beside it is");
    assert.equal(getNestedValue(filterDefaults(imported), "channels.precacheServices"), undefined, "and the defaults filter alone drops it too");
  });

  test("recursive removeEmptyObjects walks nested mixed levels (some children empty, some populated)", () => {

    /* The recursive cleanup is exercised end-to-end via filterDefaults whenever a nested group has both default-equal and non-default fields. We construct a
     * fixture with two sibling groups - one whose every field equals the default (so it collapses) and one with a real customization - and assert the empty
     * sibling vanishes while the populated one survives.
     */
    const filtered = filterDefaults({

      hls: { segmentDuration: 7 },
      server: { host: DEFAULTS.server.host, port: DEFAULTS.server.port }
    });

    assert.equal("server" in filtered, false, "fully-default server group collapses");
    assert.deepEqual((filtered as { hls?: { segmentDuration?: number } }).hls, { segmentDuration: 7 },
      "populated hls group survives the recursive cleanup");
  });

  test("filterDefaults preserves a non-empty array preserved field while still stripping default-equal sibling fields in the same nested group", () => {

    /* Asserts that one nested group keeps what its PROCESS_FIELDS rules keep and nothing else: a single channels group can contain both a non-empty array
     * the rules keep (channels.disabledPredefined) and a default-equal scalar (channels.channelSortField). The output must keep the array and drop the scalar;
     * the parent group survives because the array kept it non-empty.
     */
    const filtered = filterDefaults({

      channels: {

        channelSortField: DEFAULTS.channels.channelSortField,
        disabledPredefined: ["nbc"]
      }
    });

    const channels = (filtered as { channels?: { channelSortField?: string; disabledPredefined?: string[] } }).channels;

    assert.ok(channels, "channels group survives because the preserved array kept it non-empty");
    assert.deepEqual(channels.disabledPredefined, ["nbc"], "preserved array kept");
    assert.equal(channels.channelSortField, undefined, "default-equal sibling stripped");
  });
});
