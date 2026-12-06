/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hardwareDetection.test.ts: Unit tests for browser/chrome/hardwareDetection.ts. The piece that drives Chrome itself, detectBrowserCapabilities' probing,
 * requires Puppeteer integration, and no automated suite exercises it: the integration tier under test/ never launches Chrome. The unit tests here cover:
 *
 *   - capability detection's late results (a probe page and a GPU session that land after their bound gave up, closed and detached as they land, driven
 *     through the production detection port over browser doubles under mock timers)
 *   - hardwareSupportQueries / decideHardwareEncoding / describeAllowlistWithoutHardware / describeConstantModeWithoutHold (the pure capability decisions
 *     detectBrowserCapabilities calls: which codecs the capture extension is asked about at the reference capture, the hardware answer from the CDP facts and its
 *     replies, the allowlist warning, and the warning for a saved constant bitrate mode this machine cannot hold)
 */

import type { Browser, Page } from "puppeteer-core";
import { CONFIG, getCustomCaptureCodecAllowlist } from "../../config/settings/configuration.ts";
import { decideHardwareEncoding, describeAllowlistWithoutHardware, describeConstantModeWithoutHold, hardwareSupportQueries } from "./hardwareDetection.ts";
import { describe, test } from "node:test";
import { DEFAULTS } from "../../config/settings/userConfig.ts";
import type { EncoderFacts } from "./hardwareDetection.ts";
import { LOG } from "../../utils/index.ts";
import assert from "node:assert/strict";
import { defaultBrowserAdapterPorts } from "./browserAdapter.ts";
import { makeGpuCapabilities } from "./gpuCapabilities.helpers.ts";
import { setGpuCapabilities } from "./gpuCapabilities.ts";
import { until } from "./browserAdapter.helpers.ts";

describe("capability detection's late results", () => {

  /* Detection makes every call into Chrome under the evaluate bound on the system clock, so each row stands one call past that bound under mock timers, over a
   * browser double that answers only what the row's path reads, and holds that what the call hands back after the bound gave up is closed or detached as it
   * lands. A lapse ends the detection without failing it, so each row's detection settles before its late result lands.
   */
  const BOUND_MS = 15000;

  test("closes a probe page that opens after its bound gave up", async (t) => {

    const opening = Promise.withResolvers<Page>();

    let closes = 0;
    let opened = false;

    t.mock.timers.enable({ apis: ["setTimeout"] });
    t.mock.method(LOG, "warn", () => undefined);

    // The browser has no page open, so the probe opens one of its own.
    const browser = {

      newPage: async (): Promise<Page> => {

        opened = true;

        return opening.promise;
      },
      pages: async (): Promise<Page[]> => []
    } as unknown as Browser;
    const detecting = defaultBrowserAdapterPorts.detectCapabilities(browser);

    await until(() => opened, "the probe page to stand opening");

    t.mock.timers.tick(BOUND_MS);
    await detecting;

    assert.equal(closes, 0, "precondition: nothing has landed to close");

    opening.resolve({ close: async (): Promise<void> => { closes++; } } as unknown as Page);

    await until(() => closes === 1, "the probe page that opened late to be closed");
  });

  test("detaches a GPU session that attaches after its bound gave up", async (t) => {

    const attaching = Promise.withResolvers<unknown>();

    let attached = false;
    let detaches = 0;
    let pageSessions = 0;

    t.mock.timers.enable({ apis: ["setTimeout"] });

    // The probe reads the open page by evaluate alone, so a session opened on it would carry a window command the probe has no business sending.
    const page = {

      createCDPSession: async (): Promise<unknown> => {

        pageSessions++;

        return { detach: async (): Promise<void> => undefined, send: async (): Promise<unknown> => ({}) };
      },
      isClosed: (): boolean => false
    } as unknown as Page;
    const browser = {

      pages: async (): Promise<Page[]> => [page],
      target: (): unknown => ({

        createCDPSession: async (): Promise<unknown> => {

          attached = true;

          return attaching.promise;
        }
      })
    } as unknown as Browser;
    const detecting = defaultBrowserAdapterPorts.detectCapabilities(browser);

    await until(() => attached, "the GPU session to stand attaching");

    t.mock.timers.tick(BOUND_MS);
    await detecting;

    assert.equal(detaches, 0, "precondition: nothing has landed to detach");

    attaching.resolve({ detach: async (): Promise<void> => { detaches++; } });

    await until(() => detaches === 1, "the GPU session that attached late to be detached");

    assert.equal(pageSessions, 0, "and the probe sent its page no window command, leaving the window as it found it");
  });
});

describe("the hardware encoding decision", () => {

  // The facts of a platform whose hardware encoding is enabled and whose profile list is empty, as macOS reports them.
  const ENABLED_NO_PROFILES: EncoderFacts = { av1FromProfiles: false, h264FromProfiles: false, hevcFromProfiles: false, profilesReported: false,
    videoEncodeEnabled: true };

  // The reference capture every question is asked at, 1080p at 60 frames a second and 15 Mb/s.
  const REFERENCE = { bitrate: 15000000, frameRate: 60, height: 1080, width: 1920 };

  test("asks the capture extension about HEVC and AV1 at the reference capture where the feature is enabled and the profile list names neither", () => {

    assert.deepEqual(hardwareSupportQueries(ENABLED_NO_PROFILES), [ { codec: "hevc", query: { ...REFERENCE, codec: "hvc1.1.6.L123.B0" } },
      { codec: "av1", query: { ...REFERENCE, codec: "av01.0.08M.08" } } ], "HEVC Main at its derived level and the AV1 reference string");
  });

  test("asks about H.264 only where the profile list is empty and the feature is not enabled, and asks nothing where CDP answers every codec", () => {

    const disabled = { ...ENABLED_NO_PROFILES, videoEncodeEnabled: false };
    const reported = { av1FromProfiles: true, h264FromProfiles: true, hevcFromProfiles: true, profilesReported: true, videoEncodeEnabled: true };

    assert.deepEqual(hardwareSupportQueries(disabled), [{ codec: "h264", query: { ...REFERENCE, codec: "avc1.64002A" } }], "H.264 High at its derived level");
    assert.deepEqual(hardwareSupportQueries(reported), [], "a profile list naming every codec leaves nothing to ask");
  });

  test("reads each codec's hardware answer from the extension where it was asked, a failed ask reading as not reported", () => {

    const hardware = decideHardwareEncoding(ENABLED_NO_PROFILES, { av1: { hardware: false, supported: true }, hevc: { hardware: true, supported: true } });

    assert.deepEqual(hardware, { av1: false, h264: true, hevc: true }, "HEVC in hardware, AV1 in software only, H.264 from the feature flag");
    assert.equal(decideHardwareEncoding(ENABLED_NO_PROFILES, { hevc: null }).hevc, false, "a failed ask is no hardware answer");
    assert.equal(decideHardwareEncoding({ ...ENABLED_NO_PROFILES, videoEncodeEnabled: false }, { h264: { hardware: true, supported: true } }).h264, true,
      "with the feature not enabled and no profiles, H.264 takes the extension's answer");
  });

  test("joins the extension's answers to a populated profile list, so an answer can add a codec and never remove one", () => {

    const facts = { ...ENABLED_NO_PROFILES, hevcFromProfiles: true, profilesReported: true };
    const hardware = decideHardwareEncoding(facts, { av1: { hardware: true, supported: true }, hevc: { hardware: false, supported: false } });

    assert.equal(hardware.hevc, true, "the profile list's HEVC stands against the extension's no");
    assert.equal(hardware.av1, true, "and the extension's AV1 joins it");
  });

  test("keeps a profile-reported AV1 against the extension's no", () => {

    const facts = { ...ENABLED_NO_PROFILES, av1FromProfiles: true, profilesReported: true };

    assert.equal(decideHardwareEncoding(facts, { av1: { hardware: false, supported: true } }).av1, true, "the profile list's AV1 stands");
  });

  test("keeps a profile-reported H.264 against the extension's no where the feature flag is not enabled", () => {

    // The feature flag alone would mark H.264 as hardware, so it is off here and the profile list is the only source that names H.264.
    const facts = { ...ENABLED_NO_PROFILES, h264FromProfiles: true, profilesReported: true, videoEncodeEnabled: false };

    assert.equal(decideHardwareEncoding(facts, { h264: { hardware: false, supported: true } }).h264, true, "the profile list's H.264 stands");
  });

  test("names each allowlisted codec the detection did not mark as hardware, with the reason, for an allowlist of the user's own", () => {

    const hardware = { av1: false, h264: true, hevc: false };
    const named = (answers: Parameters<typeof describeAllowlistWithoutHardware>[0]["answers"]): string[] => describeAllowlistWithoutHardware({ allowlist: ["hevc"],
      answers, hardware });

    assert.notDeepEqual(["hevc"], DEFAULTS.streaming.captureCodecs, "precondition: the allowlist differs from the default");
    assert.deepEqual(named({ hevc: { hardware: false, supported: true } }), ["HEVC (Chrome can encode it only in software)"], "a software-only answer");
    assert.deepEqual(named({ hevc: { hardware: false, supported: false } }), ["HEVC (Chrome cannot encode it at all)"], "an answer of no encoder at all");
    assert.deepEqual(named({}), ["HEVC (Chrome's encoder profiles do not report it)"], "and no answer where the extension was not asked");
    assert.deepEqual(named({ hevc: null }), ["HEVC (Chrome's encoder profiles do not report it)"], "or where its ask failed");
  });

  test("names nothing under the default allowlist in any order, and nothing when every allowlisted codec reads hardware", () => {

    const original = CONFIG.streaming.captureCodecs;

    try {

      CONFIG.streaming.captureCodecs = [...DEFAULTS.streaming.captureCodecs].reverse();

      assert.equal(getCustomCaptureCodecAllowlist(), null, "a reordered default is no choice of the user's");

      CONFIG.streaming.captureCodecs = ["hevc"];

      assert.deepEqual(getCustomCaptureCodecAllowlist(), ["hevc"], "and an allowlist of the user's own is answered");
    } finally {

      CONFIG.streaming.captureCodecs = original;
    }

    assert.deepEqual(describeAllowlistWithoutHardware({ allowlist: ["hevc"], answers: {}, hardware: { av1: false, h264: true, hevc: true } }), [],
      "an allowlist the GPU encodes whole draws nothing");
  });
});

/* The constant-mode warning reads the GPU capabilities through the codec module, so its rows write them, and they sit in the file's last block, after every row
 * that reads the capabilities' state before detection or across a relaunch.
 */
describe("describeConstantModeWithoutHold", () => {

  // The startup warning, verbatim.
  const WARNING = "The configured constant video bitrate mode cannot be held on this machine, because Chrome holds a constant rate only with a hardware " +
    "encoder on Linux or Windows, so captures encode at a variable bitrate.";

  test("answers the warning for a constant mode on macOS, even with a hardware encoder", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: true }));

    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "constant", platform: "darwin" }), WARNING);
  });

  test("answers the warning for a constant mode on Linux when the codec has no hardware encoder", () => {

    setGpuCapabilities(makeGpuCapabilities({ hevcHardwareEncoding: true }));

    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "constant", platform: "linux" }), WARNING);
  });

  test("answers nothing for a variable mode, and nothing for a constant mode on Linux with a hardware encoder", () => {

    setGpuCapabilities(makeGpuCapabilities({ h264HardwareEncoding: true }));

    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "variable", platform: "darwin" }), null, "a variable mode on macOS draws nothing");
    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "variable", platform: "linux" }), null, "nor on Linux");
    assert.equal(describeConstantModeWithoutHold({ codec: "h264", mode: "constant", platform: "linux" }), null, "a constant mode Linux holds draws nothing");
  });
});

/* Not exercised by any automated suite, because the path below requires Puppeteer/Chrome integration and the integration tier under test/ never launches Chrome:
 *
 * - detectBrowserCapabilities' probing (every step here drives Puppeteer or executes JS in a real browser context). The launch sequence that calls it is covered
 *   through createBrowserAdapter over a recording capability port, and its disposal of a page or session that lands after its bound through browser doubles.
 */
