/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.test.ts: Unit tests for the HLS request handler module. The file covers the validation and response helpers (validateChannel, sendValidationError), the
 * capacity predicate (hasStreamCapacity), the capture pipeline label and the native quality suffix the "Streaming..." log line carries
 * (formatCapturePipelineLabel, formatNativeQuality), the segment route over registered entries (handleHLSSegment), buildResumeContinuity including a row over a
 * live segmenter, the setup-failure description and response (describeSetupFailure, sendSetupFailure), the playlist wait's answer to a setup failure
 * (handleHLSPlaylist with handleSetupFailure), and the profile override a stream request names, through readTuneRequest and handlePlayStream's play key, the
 * play request answered before any tune can start. The browser-bound entry points (ensureChannelStream, initializeStream, completeStreamSetup) need a real Chrome
 * browser with the capture extension, and an Express runtime, to exercise as written, so they are left out here.
 *
 * The login-mode 503 branch lives in a sibling file (hls.loginMode.test.ts), which drives the real isLoginModeActive() flag through the setLoginDeps()
 * dependency injection point - the same one browser/index.ts wires at startup - with a stub browser and page, rather than substituting the accessor.
 */
import { BrowserCaptureImpairedError, BrowserUnavailableError } from "../browser/index.ts";
import { LOG, getStreamId, runWithStreamContext } from "../utils/index.ts";
import type { ResumeData, ResumePosition } from "./hlsResume.ts";
import { StreamSetupError, classifyTuneFailure } from "./setup.ts";
import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { buildResumeContinuity, createCaptureSegmenter, createPendingEntry, describeSetupFailure, formatCapturePipelineLabel, formatNativeQuality,
  handleHLSPlaylist, handleHLSSegment, handlePlayStream, handleSetupFailure, hasStreamCapacity, readFallbackOff, readTuneRequest, registerPendingStream,
  sendSetupFailure, sendValidationError, validateChannel } from "./hls.ts";
import { buildServiceGroups, getResolvedChannel, setChannelSources, setServiceOrder } from "../config/services.ts";
import { capturingLog, makeBox, makeCaptureStreamDouble } from "../testing.helpers.ts";
import { createHLSState, getNextStreamId, getStream, makePendingCaptureIdentity, registerStream, unregisterStream } from "./registry.ts";
import { deleteChannelStreamId, setChannelStreamId, terminateStream } from "./lifecycle.ts";
import { deleteResumeData, loadResumeState, peekResumeData, saveResumeState } from "./hlsResume.ts";
import { getCaptureCodecString, resolveVideoBitrateMode } from "./codec.ts";
import { getHealthSnapshot, loadHealthState, subscribeToHealth } from "../config/health.ts";
import { getPlaylist, storeInitSegment, storeNamedInitSegment, storeSegment } from "./hlsSegments.ts";
import { makeRegistryEntry, makeSourceAttempt } from "./registry.helpers.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { recordSourceFailure, resetSourceDemotion } from "../config/demotion.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureStreamDouble } from "../testing.helpers.ts";
import type { CaptureSurface } from "../config/captureSurface.ts";
import { PREDEFINED_CHANNELS } from "../channels/index.ts";
import { PassThrough } from "node:stream";
import type { Response } from "express";
import { StreamLimitError } from "../browser/streamLimit.ts";
import type { StreamSetupResult } from "./setup.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createCaptureSession } from "./captureSession.ts";
import { createFMP4Segmenter } from "./fmp4Segmenter.ts";
import { createHash } from "node:crypto";
import { initializeDataDir } from "../config/paths.ts";
import { makeReqRes } from "../routes/express.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import os from "node:os";
import path from "node:path";
import { useStreamsOnClock } from "./streamClock.helpers.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

describe("validateChannel", () => {

  // Snapshot CONFIG.channels.disabledPredefined and restore it in afterEach, and reset the service selections to empty after each row. Module-level state is
  // shared across the test process; without restoration, sibling tests in this file (or sibling test files) would observe leaked state.
  let savedDisabled: string[] = [];

  beforeEach(() => {

    savedDisabled = [...CONFIG.channels.disabledPredefined];
  });

  afterEach(() => {

    CONFIG.channels.disabledPredefined = savedDisabled;
    setChannelSources({});
  });

  test("returns valid: false with status 404 for an unknown channel", () => {

    // Negative test: a totally unknown channel must produce a 404 with a textual body.
    const result = validateChannel("totally-not-a-real-channel-x9z2");

    assert.equal(result.valid, false);

    // The result type is a discriminated union: when valid is false the body is Record<string, string> | string and the status code is the HTTP code. We cast
    // explicitly here so the type system surfaces the body as the string variant rather than relying on String() coercion which would stringify a record as
    // "[object Object]".
    const failure = result as { body: Record<string, string> | string; statusCode: number };

    assert.equal(failure.statusCode, 404);
    assert.equal(typeof failure.body, "string");

    if(typeof failure.body === "string") {

      assert.match(failure.body, /not found/i);
    }
  });

  test("answers 'Channel not found.' for a name every object inherits, constructor among them", () => {

    // The name comes from the request URL, so a name the channel maps hold only through their prototype names no channel at any lookup.
    for(const name of [ "constructor", "toString", "__proto__" ]) {

      const result = validateChannel(name);

      assert.equal(result.valid, false, name + " is not a valid channel");
      assert.equal(result.statusCode, 404, name + " answers 404");
      assert.equal(result.body, "Channel not found.", name + " answers the not-found body");
    }
  });

  test("returns valid: false with status 404 'Channel is disabled.' when the predefined channel is in disabledPredefined", () => {

    /* The disabled-channel arm of the discriminated union. We mutate CONFIG.channels.disabledPredefined to include a known predefined channel ("abc") and call
     * validateChannel against it. isPredefinedChannelDisabled is the first check in validateChannel so this branch fires before any service-resolution work,
     * keeping the test independent of serviceGroups state.
     */
    CONFIG.channels.disabledPredefined = ["abc"];

    const result = validateChannel("abc");

    // assert.equal narrows the discriminated union via its `asserts` overload, so the failure-arm fields below are accessible without an additional if guard.
    assert.equal(result.valid, false);
    assert.equal(result.statusCode, 404);
    assert.equal(result.body, "Channel is disabled.");
  });

  test("returns valid: true with the resolved sources for a known enabled predefined channel (success path)", () => {

    /* The discriminated-union success arm: a predefined channel that is not disabled, has at least one variant whose service tag is enabled, and is not
     * blocked by login mode. With CONFIG.channels.disabledPredefined empty, no service list active, and login mode off, "abc" resolves cleanly. The success
     * branch returns { sources, valid: true }; we lock each source's projections so a future change that drops a field surfaces here.
     */
    const result = validateChannel("abc");

    assert.equal(result.valid, true);
    assert.deepEqual(result.sources.map((source) => source.key), ["abc"], "no list saved -> the head alone, the canonical key");
    assert.ok(result.sources[0].channel, "resolved channel surfaced");
  });

  test("answers every source the walk names, each resolved under its own key, and the head alone while no list is saved", () => {

    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      const unlisted = validateChannel("cnn");

      assert.equal(unlisted.valid, true);
      assert.deepEqual(unlisted.sources.map((source) => source.key), ["cnn"], "no list means no fallback, whatever sources the channel has");

      setServiceOrder([ "direct", "hulu" ]);

      const listed = validateChannel("cnn");

      assert.equal(listed.valid, true);
      assert.deepEqual(listed.sources.map((source) => source.key), [ "cnn", "cnn-hulu" ], "a saved list walks every source it holds, in rank order");
      assert.equal(listed.sources[1]?.channel.url, PREDEFINED_CHANNELS["cnn-hulu"]?.url, "each source resolves under its own key");
    } finally {

      setServiceOrder([]);
      buildServiceGroups({});
    }
  });

  test("a profile override tunes the head of the rank alone", () => {

    buildServiceGroups(PREDEFINED_CHANNELS);
    setServiceOrder([ "direct", "hulu" ]);

    try {

      const overridden = validateChannel("cnn", { profileOverride: "standard" });

      assert.equal(overridden.valid, true);
      assert.deepEqual(overridden.sources.map((source) => source.key), ["cnn"], "a profile chosen for one source's site tries that source alone");
    } finally {

      setServiceOrder([]);
      buildServiceGroups({});
    }
  });

  test("fallback turned off tunes the head of the rank alone, even while it probably cannot play", () => {

    buildServiceGroups(PREDEFINED_CHANNELS);
    setServiceOrder([ "direct", "hulu" ]);

    try {

      const head = getResolvedChannel("cnn");

      assert.ok(head, "precondition: the catalog holds the channel");
      recordSourceFailure({ channel: head, phrase: "did not find the channel", sourceKey: "cnn" });

      const walking = validateChannel("cnn");
      const held = validateChannel("cnn", { fallbackOff: true });

      assert.equal(walking.valid && walking.sources[0].key, "cnn-hulu", "precondition: an ordinary tune tries the failed head last");
      assert.equal(held.valid, true);
      assert.deepEqual(held.sources.map((source) => source.key), ["cnn"], "fallback turned off tries the head of the rank alone");
    } finally {

      setServiceOrder([]);
      buildServiceGroups({});
    }
  });

  test("a stored name its group does not list ranks nothing, and the canonical tunes with no warning", () => {

    /* buildServiceGroups prunes such a name at every rebuild, and the rank reads only the sources a group lists, so a tune finds a real first source whichever the
     * selection names. A first source always exists, so no warning has anything to say.
     */
    setChannelSources({ abc: { first: ["abc-nonexistent-variant"] } });

    const warnSpy = mock.method(LOG, "warn", () => undefined);

    try {

      const result = validateChannel("abc");

      assert.equal(result.valid, true, "the channel validates");
      assert.equal(result.sources[0].key, "abc", "the first source is the canonical");
      assert.ok(result.sources[0].channel, "the channel is populated");
      assert.equal(warnSpy.mock.callCount(), 0, "nothing warns");
    } finally {

      warnSpy.mock.restore();
    }
  });

  test("a variant key in the URL tunes itself alone while it is eligible, and otherwise the head of the rank alone", () => {

    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      const variant = validateChannel("cnn-yttv");

      assert.equal(variant.valid, true);
      assert.deepEqual(variant.sources.map((source) => source.key), ["cnn-yttv"], "the variant key answers itself");
      assert.equal(variant.sources[0].channel.url, PREDEFINED_CHANNELS["cnn-yttv"]?.url, "the tune reads the variant's own URL");

      setServiceOrder([ "direct", "hulu", "yttv" ]);

      const listed = validateChannel("cnn-yttv");

      assert.equal(listed.valid, true);
      assert.deepEqual(listed.sources.map((source) => source.key), ["cnn-yttv"], "a URL naming an eligible source tunes it alone, whatever follows it");

      setServiceOrder([ "direct", "hulu" ]);

      const filtered = validateChannel("cnn-yttv");

      assert.equal(filtered.valid, true);
      assert.deepEqual(filtered.sources.map((source) => source.key), ["cnn"], "a variant off the list gives way to the channel's head alone");
    } finally {

      setServiceOrder([]);
      buildServiceGroups({});
    }
  });
});

describe("readFallbackOff", () => {

  test("reads off in any case as fallback turned off, no option, an empty one or one that is not text as none, and any other value as refused", () => {

    for(const [ value, expected ] of [ [ "off", true ], [ "OFF", true ], [ " Off ", true ], [ undefined, false ], [ "", false ], [ ["off"], false ],
      [ "on", undefined ], [ "false", undefined ] ] as const) {

      assert.equal(readFallbackOff(value), expected, "the option " + JSON.stringify(value));
    }
  });
});

describe("the profile override a stream request names", () => {

  // The warning a stream URL naming a former builtin profile name draws. Each row names a former name no other row in this process names, because the warning
  // is given once per name for the life of the process.
  const FORMER_NAME_WARNING = "A stream URL names the former profile name '%s'. Update the URL to name '%s', because former profile names stop resolving in a " +
    "future release.";

  /**
   * Reads the profile override a channel stream request names, as the HLS playlist route and the MPEG-TS route each read it.
   * @param profile - The request's profile query field.
   * @returns The override the tune takes.
   */
  function overrideOf(profile: unknown): string | undefined {

    return readTuneRequest(makeReqRes({ query: { profile } as unknown as Record<string, string> }).req, makeReqRes().res)?.profileOverride;
  }

  // The lines the former-name warning wrote, each as the former name and the current one it names.
  const formerNameWarnings = (warn: ReturnType<typeof mock.method>): unknown[][] => warn.mock.calls.filter((call) => call.arguments[0] === FORMER_NAME_WARNING)
    .map((call) => call.arguments.slice(1));

  test("a channel stream request's former builtin name takes the current one, with one warning however often a URL names it", (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    assert.equal(overrideOf("keyboardMultiVideo"), "multiVideo", "the former name reaches the builtin it became");
    assert.equal(overrideOf("keyboardMultiVideo"), "multiVideo", "on every request");
    assert.deepEqual(formerNameWarnings(warn), [[ "keyboardMultiVideo", "multiVideo" ]], "and the URL draws one warning naming the former name and the current one");
  });

  test("a current builtin name reaches that builtin, and an inherited name passes through, each with no warning", (t) => {

    // A stream URL cannot say whether it meant a custom profile the stored-data rename moved, so a current builtin name always reaches the builtin.
    const warn = t.mock.method(LOG, "warn", () => undefined);

    assert.equal(overrideOf("dynamic"), "dynamic", "the current name names the builtin");
    assert.equal(overrideOf("toString"), "toString", "an inherited name reads no entry of the former-name map");
    assert.deepEqual(formerNameWarnings(warn), [], "and neither draws the warning");
  });

  test("a profile field that is empty or not text reads as no override", () => {

    assert.equal(overrideOf(undefined), undefined, "no field");
    assert.equal(overrideOf(""), undefined, "an empty one");
    assert.equal(overrideOf([ "dynamic", "standard" ]), undefined, "and a repeated one");
  });

  test("a play request naming a former builtin name and one naming its current name share one stream", async (t) => {

    /* The play key hashes the request's options, the profile among them, so the key a request naming the current name derives is restated here and given a
     * stream: a request naming the former name reaches it only when its profile was read as the current name before the hash. The URL's scheme is one the play
     * route refuses, so a request whose key finds no stream answers 400 before anything is reserved, and no tune can start.
     */
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const url = "ftp://play-key.invalid/stream";
    const key = "play-" + createHash("sha256").update(url + "\nmultiChannelTiles\n\n\n").digest("hex").slice(0, 8);

    // Plays the URL under the given profile and answers each redirect the request drew.
    const play = async (profile: string): Promise<unknown[][]> => {

      const { req, res } = makeReqRes({ query: { profile, url } });
      const redirect = mock.fn((_status: number, _path: string): undefined => undefined);

      Object.assign(res, { redirect });

      await handlePlayStream(req, res);

      return redirect.mock.calls.map((call) => call.arguments);
    };

    setChannelStreamId(key, 9491);

    try {

      assert.deepEqual(await play("multiChannelTiles"), [[ 302, "/hls/" + key + "/stream.m3u8" ]], "precondition: the current name reaches the stream");
      assert.deepEqual(await play("apiMultiVideo"), [[ 302, "/hls/" + key + "/stream.m3u8" ]], "the former name reaches the same stream");
      assert.deepEqual(formerNameWarnings(warn), [[ "apiMultiVideo", "multiChannelTiles" ]], "and draws its warning");
    } finally {

      deleteChannelStreamId(key);
    }
  });
});

describe("sendValidationError", () => {

  test("uses res.send for plain-string body", () => {

    // The handler dispatches based on typeof body. A string body must go through res.send, not res.json.
    const { res, send, status } = makeReqRes();

    sendValidationError({ body: "Channel is disabled.", statusCode: 404 }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 404);
    assert.equal(send.mock.calls[0]?.arguments[0], "Channel is disabled.");
  });

  test("uses res.json for object body", () => {

    // Login-mode rejection bodies are objects. They must go through res.json so Channels DVR clients can parse the structured error.
    const { json, res, status } = makeReqRes();
    const body = { error: "Login in progress", message: "Please finish logging in before starting new streams." };

    sendValidationError({ body, statusCode: 503 }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 503);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], body);
  });

  test("forwards the statusCode from the validation result verbatim", () => {

    const { res, status } = makeReqRes();

    sendValidationError({ body: "Forbidden.", statusCode: 403 }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 403);
  });

  test("does NOT crash when the response double is non-fluent (does not return self)", () => {

    // Defensive: verify sendValidationError tolerates a response whose terminal setters return undefined. This minimal inline double chains through status()
    // and type(), where sendValidationError chains, and returns undefined from the terminal json() and send(), so the row checks that nothing reads the terminal
    // result.
    const captured = { body: undefined as unknown, status: 0 };

    const res = {

      json: (b: unknown) => { captured.body = b; },
      send: (b: unknown) => { captured.body = b; },
      status: (s: number) => {

        captured.status = s;

        return res;
      },
      type: () => res
    } as unknown as Response;

    assert.doesNotThrow(() => {

      sendValidationError({ body: "x", statusCode: 418 }, res);
    });

    assert.equal(captured.status, 418);
    assert.equal(captured.body, "x");
  });
});

describe("hasStreamCapacity", () => {

  /* hasStreamCapacity is the pure single source of truth for the concurrent-stream capacity decision, a standalone predicate, so the boundary arithmetic can
   * be asserted without a browser. The reservation it backs (reserveStreamSlot) is evaluated at the registration site BEFORE the new stream's pending entry is
   * registered, so the count passed in always excludes the stream being admitted. Because the decision is centralized here and evaluated on that self-excluded
   * count, the final free slot is always admitted rather than rejected.
   */

  test("admits the final slot - activeCount one below the limit returns true (the boundary regression)", () => {

    // The regression case: with the limit at 4 and three streams already active, a fourth stream (excluded from this count) must be admitted rather than
    // rejected with a 503 after a preroll has already been sent.
    assert.equal(hasStreamCapacity(3, 4), true, "the last free slot is admitted, not rejected");

    // The same boundary at a limit of 1: zero active streams must admit the first stream.
    assert.equal(hasStreamCapacity(0, 1), true, "the first stream is admitted when the limit is 1");
  });

  test("rejects when the registry is already full - activeCount equal to the limit returns false", () => {

    // At the limit with no slot to spare, the new stream cannot be admitted (the caller then attempts an idle reclaim before issuing a 503).
    assert.equal(hasStreamCapacity(4, 4), false, "a full registry rejects the new stream");
    assert.equal(hasStreamCapacity(1, 1), false, "a single-slot limit rejects a second stream");
  });

  test("rejects when the registry is over the limit - activeCount above the limit returns false", () => {

    // Over-capacity is reachable when the operator lowers maxConcurrentStreams while streams are running. The predicate must keep rejecting until the count drains
    // back below the limit.
    assert.equal(hasStreamCapacity(6, 4), false, "an over-capacity registry keeps rejecting");
  });

  test("admits freely below the limit", () => {

    // Well below the limit, every new stream is admitted.
    assert.equal(hasStreamCapacity(0, 10), true);
    assert.equal(hasStreamCapacity(5, 10), true);
  });
});

describe("formatCapturePipelineLabel", () => {

  /* The label is the capture half of the "Streaming..." log line. Each expected string is spelled out whole, the glyph as its escape, so a stray space, a lost
   * bracket or a dropped glyph fails here rather than in a log line no row reads. Every row passes a rate and a mode, whole and fractional rates and each mode
   * among them, so each bracket reads the rate's form and the mode's abbreviation.
   */

  test("names a fitted surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 1080, reason: "fitted", width: 1920 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 12000000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: false, surface }),
      "Capture [HEVC, 12 Mbps CBR] at 1080p (matched to the channel)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 12000000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 HEVC, 12 Mbps CBR] at 1080p (matched to the channel)");
  });

  test("names a preset surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 576, reason: "preset", width: 1024 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 12500000, bitrateMode: "variable", codec: "hevc", hardwareAccelerated: false, surface }),
      "Capture [HEVC, 12.5 Mbps VBR] at 1024x576 (at the preset, no recorded size)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 12500000, bitrateMode: "variable", codec: "hevc", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 HEVC, 12.5 Mbps VBR] at 1024x576 (at the preset, no recorded size)");
  });

  test("names a forced surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 720, reason: "forced", width: 1280 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 8000000, bitrateMode: "variable", codec: "h264", hardwareAccelerated: false, surface }),
      "Capture [H264, 8 Mbps VBR] at 720p (Always Capture at Preset is on)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 8000000, bitrateMode: "variable", codec: "h264", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 H264, 8 Mbps VBR] at 720p (Always Capture at Preset is on)");
  });

  test("names a filled surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 1080, reason: "filled", width: 1920 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 20000000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: false, surface }),
      "Capture [HEVC, 20 Mbps CBR] at 1080p (the channel fills the preset)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 20000000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 HEVC, 20 Mbps CBR] at 1080p (the channel fills the preset)");
  });

  test("names a floored surface and its reason, with the glyph only when the codec encodes in hardware", () => {

    const surface: CaptureSurface = { height: 480, reason: "floored", width: 854 };

    assert.equal(formatCapturePipelineLabel({ bitrate: 3500000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: false, surface }),
      "Capture [HEVC, 3.5 Mbps CBR] at 480p (below the smallest preset)");
    assert.equal(formatCapturePipelineLabel({ bitrate: 3500000, bitrateMode: "constant", codec: "hevc", hardwareAccelerated: true, surface }),
      "Capture [\u26A1 HEVC, 3.5 Mbps CBR] at 480p (below the smallest preset)");
  });
});

describe("createPendingEntry: the codec string", () => {

  test("computes the codec string once at registration, at the level the stream's surface, frame rate and bitrate derive for its codec", () => {

    // The entry carries the string beside the codec and the surface, so every capture the stream establishes reads the one string rather than deriving its own.
    const entry = createPendingEntry({ channelName: "pending-codec-test", hls: createHLSState(), numericStreamId: getNextStreamId(), streamIdStr: "pending-codec",
      url: "https://adhoc.example/live" });

    try {

      assert.equal(entry.codecString, getCaptureCodecString(entry.codec, { bitrate: entry.settings.videoBitsPerSecond, frameRate: entry.settings.frameRate,
        height: entry.surface.height, width: entry.surface.width }), "the string is the codec's profile at the level the entry's capture derives");
    } finally {

      unregisterStream(entry.id);
      deleteChannelStreamId(entry.info.storeKey);
    }
  });
});

describe("createPendingEntry: the stream's starts", () => {

  test("reads the entry's wall-clock start and its monotonic start each from the clock it is handed", () => {

    // A clock whose wall time stepped back an hour after it started. The double holds its wall and monotonic readings decades apart and the step moves the wall
    // one alone, so they differ and a start read from the wrong one shows.
    const clock = new TestClock(1700000000000);

    clock.stepWall(-3600000);

    const entry = createPendingEntry({ channelName: "pending-starts-test", clock, hls: createHLSState(), numericStreamId: getNextStreamId(),
      streamIdStr: "pending-starts", url: "https://adhoc.example/live" });

    try {

      assert.notEqual(clock.monotonic(), clock.now(), "precondition: the clock's readings differ");
      assert.equal(entry.startTime, clock.now(), "the wall-clock start is the clock's now()");
      assert.equal(entry.startMonotonic, clock.monotonic(), "and the monotonic start its monotonic()");
      assert.equal(entry.info.lastPlaylistRequest, entry.startMonotonic, "and the access stamp the monotonic start, the reading the idle sweep counts from");
    } finally {

      unregisterStream(entry.id);
      deleteChannelStreamId(entry.info.storeKey);
    }
  });

  test("registerPendingStream stamps the entry's two starts and its access stamp from the stream clock", () => {

    // The stream clock stepped back an hour after it started, so its readings differ, and a start or a stamp read from the system clock would differ from both.
    const clock = new TestClock(1700000000000);
    const restore = useStreamsOnClock(clock);

    try {

      clock.stepWall(-3600000);

      const validation = validateChannel("abc");

      assert.ok(validation.valid, "precondition: the channel validates");

      const entry = registerPendingStream({ channelName: "abc", clientAddress: null, req: makeReqRes({ headers: { host: "registration.test" } }).req,
        sources: validation.sources });

      try {

        assert.equal(entry.startTime, clock.now(), "the wall-clock start is the stream clock's now()");
        assert.equal(entry.startMonotonic, clock.monotonic(), "the monotonic start its monotonic()");
        assert.equal(entry.info.lastPlaylistRequest, clock.monotonic(), "and the access stamp the same monotonic reading");
      } finally {

        unregisterStream(entry.id);
        deleteChannelStreamId(entry.info.storeKey);
      }
    } finally {

      restore();
    }
  });
});

describe("createPendingEntry: the bitrate mode", () => {

  test("decides the bitrate mode once at registration, the resolver's answer for the stream's saved mode and codec", () => {

    // A saved constant mode is the case the decision changes on a machine that cannot hold it, so the running configuration asks for constant while the entry
    // registers, and the entry carries whatever this machine's answer is beside the codec it was decided for.
    const original = CONFIG.streaming.videoBitrateMode;

    CONFIG.streaming.videoBitrateMode = "constant";

    const entry = createPendingEntry({ channelName: "pending-mode-test", hls: createHLSState(), numericStreamId: getNextStreamId(), streamIdStr: "pending-mode",
      url: "https://adhoc.example/live" });

    try {

      assert.equal(entry.settings.videoBitrateMode, "constant", "precondition: the stream's saved mode is constant");
      assert.equal(entry.bitrateMode, resolveVideoBitrateMode("constant", entry.codec), "the entry carries the resolver's answer for its saved mode and codec");
    } finally {

      CONFIG.streaming.videoBitrateMode = original;
      unregisterStream(entry.id);
      deleteChannelStreamId(entry.info.storeKey);
    }
  });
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

describe("handleHLSSegment: named init segments (T5)", () => {

  test("serves a relay-minted init segment through the generic segment route", () => {

    /* The names a native fMP4 relay mints for upstream initialization segments are requested on the same route as media segments. Without the init store in the
     * generic lookup chain, every one of those references would 404 and the playlist would point at nothing.
     */
    const entry = makeRegistryEntry({ channelName: "named-init-channel" });

    registerStream(entry);
    setChannelStreamId("named-init-channel", entry.id);

    const videoInit = Buffer.from("relay-video-init");

    storeNamedInitSegment(entry.id, "video", "init-v0.mp4", videoInit);

    try {

      const { req, res, send, setHeader } = makeReqRes({ params: { name: "named-init-channel", segment: "init-v0.mp4" } });

      handleHLSSegment(req, res);

      assert.deepEqual(send.mock.calls[0]?.arguments[0], videoInit, "the relay's init is served");
      assert.ok(setHeader.mock.calls.some((call) => (call.arguments[0] === "Content-Type") && (call.arguments[1] === "video/mp4")),
        "an init segment is served as video/mp4");
    } finally {

      terminateStream(entry.id, "named-init-channel", "test cleanup");
      unregisterStream(entry.id);
    }
  });

  test("the capture path's literal init.mp4 branch still resolves the single slot", () => {

    // The literal branch belongs to capture's own init slot and must keep answering independently of the relay store.
    const entry = makeRegistryEntry({ channelName: "capture-init-channel" });

    registerStream(entry);
    setChannelStreamId("capture-init-channel", entry.id);

    const captureInit = Buffer.from("capture-moov");

    storeInitSegment(entry.id, captureInit);

    try {

      const { req, res, send } = makeReqRes({ params: { name: "capture-init-channel", segment: "init.mp4" } });

      handleHLSSegment(req, res);

      assert.deepEqual(send.mock.calls[0]?.arguments[0], captureInit, "the capture slot answers the literal name");
    } finally {

      terminateStream(entry.id, "capture-init-channel", "test cleanup");
      unregisterStream(entry.id);
    }
  });

  test("serves .m4s media segments as video/mp4 and .ts media segments as video/MP2T", () => {

    // Container-true naming only helps if the Content-Type follows it, so both extensions are asserted on the same route.
    const entry = makeRegistryEntry({ channelName: "content-type-channel" });

    registerStream(entry);
    setChannelStreamId("content-type-channel", entry.id);

    storeSegment(entry.id, "segment0.m4s", Buffer.from("fmp4-fragment"));
    storeSegment(entry.id, "segment1.ts", Buffer.from("ts-fragment"));

    try {

      const fmp4 = makeReqRes({ params: { name: "content-type-channel", segment: "segment0.m4s" } });

      handleHLSSegment(fmp4.req, fmp4.res);

      assert.ok(fmp4.setHeader.mock.calls.some((call) => (call.arguments[0] === "Content-Type") && (call.arguments[1] === "video/mp4")),
        "an .m4s fragment is served as video/mp4");

      const ts = makeReqRes({ params: { name: "content-type-channel", segment: "segment1.ts" } });

      handleHLSSegment(ts.req, ts.res);

      assert.ok(ts.setHeader.mock.calls.some((call) => (call.arguments[0] === "Content-Type") && (call.arguments[1] === "video/MP2T")),
        "a .ts fragment keeps video/MP2T");
    } finally {

      terminateStream(entry.id, "content-type-channel", "test cleanup");
      unregisterStream(entry.id);
    }
  });

  test("returns 404 for a name that matches no segment and no init", () => {

    const entry = makeRegistryEntry({ channelName: "missing-name-channel" });

    registerStream(entry);
    setChannelStreamId("missing-name-channel", entry.id);

    try {

      const { req, res, send, status } = makeReqRes({ params: { name: "missing-name-channel", segment: "init-v9.mp4" } });

      handleHLSSegment(req, res);

      assert.equal(status.mock.calls[0]?.arguments[0], 404);
      assert.equal(send.mock.calls[0]?.arguments[0], "Segment not found.");
    } finally {

      terminateStream(entry.id, "missing-name-channel", "test cleanup");
      unregisterStream(entry.id);
    }
  });
});

describe("buildResumeContinuity", () => {

  /* The derivation reads as a set of conditional arms and the rows walk every one of them, because the segmenter reads this object by key presence rather than
   * by value: a member that is absent and a member set to a zero or empty stand-in mean different things to it. So every row reads the returned object's own keys
   * with the "in" operator rather than comparing values, which is the only way to tell an absent member from one present and undefined.
   */

  // The prior session a resume carries back from disk. One literal, reused by the rows that resume, so a shape change lands in one place.
  const resumed: ResumeData = {

    discontinuityCount: 3,
    initSegment: Buffer.from([ 1, 2, 3 ]),
    initVersion: 7,
    segmentIndex: 42,
    trackTimestamps: new Map([[ 1, 90000n ]])
  };

  /* The positions the choice rows tell apart: the registration's read and the creation's own peek, which the preroll count and each other never equal, so a
   * swapped or inverted choice, a dropped base, or a marker placed at the starting index each reads a figure no correct derivation gives.
   */
  const registered: ResumePosition = { discontinuityCount: 3, segmentIndex: 40 };
  const peeked: ResumeData = { ...resumed, discontinuityCount: 6, segmentIndex: 70 };

  test("a resume with no preroll ahead of it carries the whole prior session, and no session statistics", () => {

    /* The both-spreads arm, and the row the absence assertion is really for. A resume from disk has no session statistics at all, so the object must not carry
     * the member: present-but-empty would tell the segmenter a live prior session is continuing and mint a tab replacement that never happened into the resumed
     * stream's summary.
     */
    const result = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: { discontinuityCount: 3, segmentIndex: 42 }, resumeData: resumed });

    assert.equal(result.initialTrackTimestamps, resumed.trackTimestamps, "the prior session's timestamps, by reference");
    assert.equal(result.previousInitSegment, resumed.initSegment, "and its init segment, because no preroll window precedes this one");
    assert.equal(result.startingInitVersion, 7, "and its init version");
    assert.equal(result.startingSegmentIndex, 42, "starting where the resume left off, with no preroll range to add");
    assert.equal("priorSessionStats" in result, false, "and no session statistics member at all, not an empty one");
  });

  test("a resume behind a preroll window drops the init segment and offsets the index by the preroll range", () => {

    /* The inner-conditional arm. The preroll init differs from the real one, so handing the prior init segment across a preroll boundary would let a byte match
     * suppress a discontinuity the boundary genuinely needs - the member is withheld rather than nulled.
     */
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: { discontinuityCount: 3, segmentIndex: 42 }, resumeData: resumed });

    assert.equal("previousInitSegment" in result, false, "the init segment is withheld across a preroll boundary");
    assert.equal(result.startingSegmentIndex, 47, "and the index accounts for the resume offset and the preroll range together");
    assert.equal(result.initialTrackTimestamps, resumed.trackTimestamps, "the timestamps still continue");
    assert.equal(result.startingInitVersion, 7, "and so does the init version");
    assert.equal("priorSessionStats" in result, false, "with no session statistics here either");
  });

  test("a fresh stream behind a preroll window carries the preroll offset and nothing else", () => {

    // The index-only arm: there is no prior session to continue, but the preroll segments still occupy the range the real ones start after.
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: null, resumeData: null });

    assert.deepEqual(Object.keys(result), ["startingSegmentIndex"], "exactly one member, and it is the index");
    assert.equal(result.startingSegmentIndex, 5, "which is the preroll range the real segments follow");
  });

  test("a fresh stream with no preroll continues from nothing at all", () => {

    // The empty arm. A stream that starts from nothing must hand the segmenter an object with no members, so every default the segmenter owns stays in force.
    const result = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: null, resumeData: null });

    assert.equal(Object.keys(result).length, 0, "nothing to continue from, so nothing is carried");
  });

  test("behind a preroll the registered position starts the segmenter and places the preroll's marker, the counters still coming from the peek", () => {

    // The preroll playlist served from the registered position, so the segmenter continues it: the starting index is the registered index past the preroll range,
    // and the history holds the registered count as pruned and the marker the preroll playlist put on its first entry, at the registered index.
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: registered, resumeData: peeked });

    assert.equal(result.startingSegmentIndex, 45, "the registered index plus the preroll range");
    assert.deepEqual(result.priorSegmentHistory, { discontinuityIndices: new Set([40]), prunedDiscontinuityCount: 3, segmentDurations: new Map(),
      segmentTimestamps: new Map() }, "the marker at the registered index, no listed segment, and the registered count as pruned");
    assert.equal(result.initialTrackTimestamps, peeked.trackTimestamps, "the counters come from the creation's peek");
    assert.equal(result.startingInitVersion, peeked.initVersion, "and so does the init version");
  });

  test("without a preroll the creation's own peek is the position, its count carried with no marker", () => {

    // No preroll playlist was served, so there is nothing to agree with but the entry the creation reads: its index and count, and its init segment.
    const result = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: registered, resumeData: peeked });

    assert.equal(result.startingSegmentIndex, 70, "the peeked index, with no preroll range to add");
    assert.deepEqual(result.priorSegmentHistory, { discontinuityIndices: new Set(), prunedDiscontinuityCount: 6, segmentDurations: new Map(),
      segmentTimestamps: new Map() }, "no listed marker, and the peeked count as pruned");
    assert.equal(result.previousInitSegment, peeked.initSegment, "and the peeked init segment, no preroll window preceding it");
  });

  test("behind a preroll whose entry expired after the registration read it, the registered position still seeds the segmenter", () => {

    // The peek at the segmenter's creation finds nothing, but the preroll playlist has served from the registered position, so the index, the marker and the
    // count come from it while the counters, which only the persisted entry holds, are absent.
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: registered, resumeData: null });

    assert.equal(result.startingSegmentIndex, 45, "the registered index plus the preroll range");
    assert.deepEqual(result.priorSegmentHistory, { discontinuityIndices: new Set([40]), prunedDiscontinuityCount: 3, segmentDurations: new Map(),
      segmentTimestamps: new Map() }, "the marker at the registered index and the registered count as pruned");
    assert.equal("initialTrackTimestamps" in result, false, "and no counters, the peek having found no entry");
  });

  test("a registered position at a count of zero behind a preroll still places the preroll's marker", () => {

    // A resume at count 0 is still a resume: its preroll opens a new timeline, so the marker is seeded and the count it holds is 0.
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: { discontinuityCount: 0, segmentIndex: 40 }, resumeData: null });

    assert.deepEqual(result.priorSegmentHistory, { discontinuityIndices: new Set([40]), prunedDiscontinuityCount: 0, segmentDurations: new Map(),
      segmentTimestamps: new Map() }, "the marker at the registered index, with nothing pruned");
  });

  test("carries no segment history where a fresh segmenter's state already holds everything it would", () => {

    // A fresh stream, a preroll-only stream with no registered position, and a resume with no preroll at a count of 0 each continue no marker and no count.
    const fresh = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: null, resumeData: null });
    const prerollOnly = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: null, resumeData: null });
    const uncounted = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: null, resumeData: { ...peeked, discontinuityCount: 0 } });

    assert.equal("priorSegmentHistory" in fresh, false, "a fresh stream carries none");
    assert.equal("priorSegmentHistory" in prerollOnly, false, "nor does a preroll-only stream with no registered position");
    assert.equal("priorSegmentHistory" in uncounted, false, "nor a resume with no preroll at a count of 0");
  });

  test("a segmenter resumed without a preroll continues the persisted discontinuity sequence", () => {

    /* The resume persisted a count of 3 and its init segment matches the new capture's byte for byte, so the resume's own marker is suppressed and the sequence
     * the first playlist reports comes from the carried count alone. A continuity that dropped the count would leave the segmenter no discontinuity history, and
     * its playlist would omit the tag.
     */
    const entry = makeRegistryEntry();
    const init = Buffer.concat([ makeBox("ftyp", Buffer.from("isom")), makeBox("moov") ]);

    registerStream(entry);

    try {

      const segmenter = createFMP4Segmenter({

        continuity: buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: null, resumeData: { ...resumed, initSegment: init } }),
        onError: mock.fn(),
        onStop: mock.fn(),
        pendingDiscontinuity: true,
        prerollVariant: null,
        segmentDuration: makeStreamSettings().segmentDuration,
        streamId: entry.id
      });
      const readable = new PassThrough();

      segmenter.pipe(readable);
      readable.write(init);
      readable.write(makeBox("moof"));
      readable.write(makeBox("mdat", Buffer.from("m42")));
      readable.write(makeBox("moof"));

      assert.equal(segmenter.getSegmentIndex(), resumed.segmentIndex + 1, "precondition: the resumed segmenter produced its first segment");
      assert.match(getPlaylist(entry.id) ?? "", /^#EXT-X-DISCONTINUITY-SEQUENCE:3$/m, "the first playlist continues the persisted discontinuity sequence");
      segmenter.stop();
    } finally {

      unregisterStream(entry.id);
    }
  });
});

describe("describeSetupFailure", () => {

  test("a StreamSetupError answers with its own status and user-facing message, whatever the status", () => {

    /* The setup paths assign a failure its meaning by choosing the status and the message a client should read, so the description must carry both through
     * untouched. The rows walk the statuses the setup paths actually produce - a capacity or recovery refusal, an upstream failure, and a flat rejection - because
     * a description that special-cased one status would collapse the others onto it.
     */
    assert.deepEqual(describeSetupFailure(new StreamSetupError("Chrome temporarily unavailable.", 503, "The capture system is recovering. Please retry shortly.")),
      { statusCode: 503, userMessage: "The capture system is recovering. Please retry shortly." });

    assert.deepEqual(describeSetupFailure(new StreamSetupError("Upstream refused.", 502, "The service is not responding.")),
      { statusCode: 502, userMessage: "The service is not responding." });

    assert.deepEqual(describeSetupFailure(new StreamSetupError("Setup rejected.", 500, "This channel could not be tuned.")),
      { statusCode: 500, userMessage: "This channel could not be tuned." });
  });

  test("anything else is a 500 that tells the client nothing about the failure", () => {

    // An unexpected error's message was written for an operator reading logs, never for a client, so the description substitutes the generic text.
    assert.deepEqual(describeSetupFailure(new Error("ECONNREFUSED 127.0.0.1:9222")), { statusCode: 500, userMessage: "Internal server error." });
  });
});

describe("sendSetupFailure", () => {

  test("a 503 carries both back-off headers along with the status and message", () => {

    /* The pair of headers is what makes a 503 useful to the clients this server has: Channels DVR waits on Retry-After rather than retrying immediately, and an
     * HDHomeRun client reads X-HDHomeRun-Error to tell a busy tuner apart from a broken one. Both are asserted here because the responder is the only place
     * either is written.
     */
    const { res, send, setHeader, status } = makeReqRes();

    sendSetupFailure({ statusCode: 503, userMessage: "Maximum concurrent streams (4) reached. Try again later." }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 503);
    assert.equal(send.mock.calls[0]?.arguments[0], "Maximum concurrent streams (4) reached. Try again later.");
    assert.ok(setHeader.mock.calls.some((call) => (call.arguments[0] === "Retry-After") && (call.arguments[1] === "10")), "the back-off interval is set");
    assert.ok(setHeader.mock.calls.some((call) => (call.arguments[0] === "X-HDHomeRun-Error") && (call.arguments[1] === "All Tuners In Use")),
      "and the HDHomeRun tuner-busy header with it");
  });

  test("a status other than 503 carries neither header", () => {

    // The headers mean "come back later", which is false of a failure that will not resolve on its own, so nothing but a 503 may carry them.
    const { res, send, setHeader, status } = makeReqRes();

    sendSetupFailure({ statusCode: 500, userMessage: "Internal server error." }, res);

    assert.equal(status.mock.calls[0]?.arguments[0], 500);
    assert.equal(send.mock.calls[0]?.arguments[0], "Internal server error.");
    assert.equal(setHeader.mock.calls.length, 0, "a non-503 sets no back-off headers");
  });

  test("a response whose headers are already flushed is ended rather than given a status", () => {

    /* The MPEG-TS route flushes a 200 before setup runs, so by the time a failure arrives there is no status left to send - writing one would throw and the
     * client would be left holding an open socket. Ending the response is the whole answer available on that route.
     */
    const { res, end, send, status } = makeReqRes();

    Object.assign(res, { headersSent: true });

    sendSetupFailure({ statusCode: 503, userMessage: "The capture system is recovering. Please retry shortly." }, res);

    assert.equal(end.mock.calls.length, 1, "the connection is closed");
    assert.equal(status.mock.calls.length, 0, "and no status is written onto a flushed response");
    assert.equal(send.mock.calls.length, 0);
  });
});

describe("handleHLSPlaylist: a setup failure before the first playlist", () => {

  /* The window these rows read is the one a refused tune lands in: a pending entry is registered, a client's playlist request is already parked in the wait, and
   * setup fails before either the preroll timer or the segmenter produced anything. handleSetupFailure runs the production ordering - record the status on the
   * entry, then terminate - and terminateStream wakes the parked request in the same synchronous run in which it unregisters the entry, which is the ordering the
   * status has to survive. Each row leaves its request un-awaited until the failure has landed, because awaiting first would settle the response before the
   * scenario exists.
   */

  test("the waiting request is answered with the failure's status, message, and both back-off headers", async () => {

    const entry = makeRegistryEntry({ channelName: "setup-failure-channel" });

    registerStream(entry);
    setChannelStreamId("setup-failure-channel", entry.id);

    try {

      const { req, res, send, setHeader, status } = makeReqRes({ ip: "192.168.1.50", params: { name: "setup-failure-channel" } });
      const pending = handleHLSPlaylist(req, res);

      // One turn of the microtask queue puts the request inside the playlist wait, where a real client sits while setup runs behind it.
      await Promise.resolve();

      handleSetupFailure(entry.id, "setup-failure-channel",
        new StreamSetupError("Chrome temporarily unavailable.", 503, "The capture system is recovering. Please retry shortly."));

      await pending;

      assert.equal(status.mock.calls[0]?.arguments[0], 503, "the refusal's own status reaches the client, not a 404");
      assert.equal(send.mock.calls[0]?.arguments[0], "The capture system is recovering. Please retry shortly.");
      assert.ok(setHeader.mock.calls.some((call) => (call.arguments[0] === "Retry-After") && (call.arguments[1] === "10")), "Channels DVR is told to wait");
      assert.ok(setHeader.mock.calls.some((call) => (call.arguments[0] === "X-HDHomeRun-Error") && (call.arguments[1] === "All Tuners In Use")),
        "and an HDHomeRun client reads the tuner-busy header");
    } finally {

      unregisterStream(entry.id);
    }
  });

  test("a stream terminated for any other reason still answers 404", async () => {

    /* The control that gives the row above its distinguishing power. The same entry, the same parked request, the same wake - only the recorded status is absent,
     * because nothing failed setup here. A change that answered every terminated stream with a status rather than a 404 would pass the row above and fail here.
     */
    const entry = makeRegistryEntry({ channelName: "plain-termination-channel" });

    registerStream(entry);
    setChannelStreamId("plain-termination-channel", entry.id);

    try {

      const { req, res, send, status } = makeReqRes({ ip: "192.168.1.50", params: { name: "plain-termination-channel" } });
      const pending = handleHLSPlaylist(req, res);

      await Promise.resolve();

      terminateStream(entry.id, "plain-termination-channel", "test termination");

      await pending;

      assert.equal(status.mock.calls[0]?.arguments[0], 404, "a termination that is not a setup failure keeps the existing answer");
      assert.equal(send.mock.calls[0]?.arguments[0], "Stream not found.");
    } finally {

      unregisterStream(entry.id);
    }
  });
});

describe("handleSetupFailure: a failure that follows the stream's own termination", () => {

  test("a failure on an unregistered stream records no result, terminates nothing, and is noted at debug", async (t) => {

    /* A stream terminated mid-setup is gone from the registry by the time its setup's failure arrives, the termination's abort having ended the setup's waits.
     * That failure is the termination's consequence, so it records no result against a tune that never got to finish and logs no second termination. The row
     * reads the health store's own events for a result; the store is loaded on a test clock in a scratch data directory, so even a result could write nothing.
     */
    const tempDir = await mkdtemp(path.join(os.tmpdir(), "prismcast-hls-health-"));

    initializeDataDir(tempDir);
    await loadHealthState(null, new TestClock());

    const marks: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { marks.push(event.channelKey); });
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const error = t.mock.method(LOG, "error", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const log = capturingLog();
    const streamId = getNextStreamId();

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    try {

      handleSetupFailure(streamId, "terminated-setup-channel",
        new StreamSetupError("Stream error.", 500, "Failed to start stream.", { cause: new DOMException("This operation was aborted", "AbortError") }));

      const endedLines = debug.mock.calls.filter((call) => (call.arguments[0] === "streaming:setup") &&
        String(call.arguments[1]).startsWith("Stream setup for %s ended with the stream's termination"));

      assert.equal(marks.length, 0, "no result was recorded");
      assert.equal(log.lines().filter(({ level }) => level === "info").length, 0, "no termination was logged");
      assert.equal(warn.mock.calls.length + error.mock.calls.length, 0, "and the failure was not logged as a setup failure");
      assert.equal(endedLines.length, 1, "it was noted once, at debug");
    } finally {

      unsubscribe();
      await rm(tempDir, { force: true, recursive: true });
    }
  });
});

describe("handleSetupFailure: a tune the browser refused", () => {

  /**
   * Runs one setup failure for a predefined channel on a registered pending entry whose one attempt tried the channel's Hulu source and settled as the walk
   * reads the failure, over a health store loaded on a test clock in a scratch data directory, and reads what the failure did: the status it recorded on the
   * entry, whether it terminated the entry, the channels the health store's own events named, the results the store holds, and the lines it logged at debug
   * and at warn.
   * @param t - The test context whose mock registry restores the log methods at row end.
   * @param failure - The setup failure the row hands over.
   * @returns What the failure did.
   */
  async function runFailure(t: TestContext, failure: StreamSetupError): Promise<{ debugLines: unknown[][]; marks: string[]; recorded: boolean;
    results: string[]; terminated: boolean; warnings: number; }> {

    const tempDir = await mkdtemp(path.join(os.tmpdir(), "prismcast-hls-refusal-"));

    initializeDataDir(tempDir);
    await loadHealthState(null, new TestClock());

    const marks: string[] = [];
    const unsubscribe = subscribeToHealth((event) => { marks.push(event.channelKey); });
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const entry = makeRegistryEntry({ channelName: "refused-tune-channel",
      sourceAttempts: [makeSourceAttempt({ key: "refused-tune-channel-hulu", outcome: classifyTuneFailure(failure), settledAt: 0 })] });

    t.mock.method(LOG, "withStreamId", capturingLog().logger.withStreamId);
    registerStream(entry);

    try {

      handleSetupFailure(entry.id, "refused-tune-channel", failure);

      return {

        debugLines: debug.mock.calls.filter((call) => call.arguments[0] === "streaming:setup").map((call) => call.arguments),
        marks,
        recorded: entry.hls.setupFailure !== null,
        results: Object.keys(getHealthSnapshot().sources),
        terminated: getStream(entry.id) === undefined,
        warnings: warn.mock.callCount()
      };
    } finally {

      unregisterStream(entry.id);
      unsubscribe();
      await rm(tempDir, { force: true, recursive: true });
    }
  }

  test("a refusal by a browser marked unable to start captures records no result and is noted at debug, its status and termination standing", async (t) => {

    // The attempt's own settle wrote its result, and the mark's alarm already told the operator once, so a refusal that recurs on every client retry records
    // nothing more and warns about nothing. What the client reads, and the entry's end, stand as for every failure.
    const outcome = await runFailure(t, new StreamSetupError("Chrome temporarily unavailable.", 503, "Please retry shortly.",
      { cause: new BrowserCaptureImpairedError({ reason: "Could not start video source", since: 0 }) }));

    assert.equal(outcome.recorded, true, "the failure's status is recorded on the entry");
    assert.equal(outcome.terminated, true, "the entry is terminated");
    assert.deepEqual(outcome.marks, [], "no result was recorded");
    assert.equal(outcome.warnings, 0, "no warning was logged");
    assert.equal(outcome.debugLines.length, 1, "the refusal was noted once, at debug");
    assert.equal(outcome.debugLines[0]?.[1], "The browser refused the tune for %s: %s.", "in the refusal's own line");
  });

  test("a refusal by a browser that is unavailable reads the same", async (t) => {

    const outcome = await runFailure(t, new StreamSetupError("Chrome temporarily unavailable.", 503, "The capture system is recovering. Please retry shortly.",
      { cause: new BrowserUnavailableError(0) }));

    assert.equal(outcome.recorded, true, "the failure's status is recorded on the entry");
    assert.equal(outcome.terminated, true, "the entry is terminated");
    assert.deepEqual(outcome.marks, [], "no result was recorded");
    assert.equal(outcome.warnings, 0, "no warning was logged");
    assert.equal(outcome.debugLines.length, 1, "the refusal was noted once, at debug");
  });

  test("a service's stream limit records no result at the walk's end, its status, termination and one warning standing", async (t) => {

    // The attempt's own settle wrote its excused result, so the walk's end records nothing more, and its one line is the warning that reports the tune's failure.
    const outcome = await runFailure(t, new StreamSetupError("Tune failed: Stub TV is at its stream limit.", 503, "Stub TV is at its stream limit. Try again " +
      "once a stream on it ends.", { cause: new StreamLimitError("Stub TV") }));

    assert.equal(outcome.recorded, true, "the failure's status is recorded on the entry");
    assert.equal(outcome.terminated, true, "the entry is terminated");
    assert.deepEqual(outcome.marks, [], "no result was recorded");
    assert.equal(outcome.warnings, 1, "the failure was warned about once");
    assert.equal(outcome.debugLines.length, 0, "with no refusal line");
  });

  test("a setup failure with no refusal behind it warns and records no result of its own, its attempt having written one as it settled", async (t) => {

    const outcome = await runFailure(t, new StreamSetupError("Stream error.", 500, "Failed to start stream.", { cause: new Error("navigation refused") }));

    assert.equal(outcome.recorded, true, "the failure's status is recorded on the entry");
    assert.equal(outcome.terminated, true, "the entry is terminated");
    assert.deepEqual(outcome.marks, [], "the walk's end records nothing, each attempt writing its own result as it settles");
    assert.deepEqual(outcome.results, [], "so the store holds no result the attempts did not write");
    assert.equal(outcome.warnings, 1, "and the failure was warned about once");
    assert.equal(outcome.debugLines.length, 0, "with no refusal line");
  });
});

describe("createCaptureSegmenter: the end handlers observe, and the setup answers a recording that ended before the attach", () => {

  /* The handlers a capture segmenter is built with decide nothing about a recording's end: the monitor's ladder reads the session's ended flag once the segmenter
   * is attached, and the setup terminates a stream whose recording ended before it. Every row runs the real segmenter over a real capture session, whose stream
   * double is a PassThrough, so the stream's own end and error events are what reach the handlers.
   */

  /**
   * Builds a capture stream double whose recording completes only on the row's word.
   * @returns The stream and a handle that completes its recording, the way the recording's socket closing would.
   */
  function makeRecording(): { complete: () => void; stream: CaptureStreamDouble } {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const stopped = Promise.withResolvers<void>();

    return { complete: (): void => { stopped.resolve(); }, stream: makeCaptureStreamDouble({ stopped: stopped.promise }) };
  }

  /**
   * Registers an entry whose capture session is the real one over a fresh recording double, under a store key of the row's own, and builds the setup result the
   * segmenter's creation reads that session from.
   * @param storeKey - The key the entry is registered and terminated under.
   * @returns The entry, its recording, its session, and the setup result.
   */
  function registerRecordingEntry(storeKey: string): { entry: ReturnType<typeof makeRegistryEntry>; recording: ReturnType<typeof makeRecording>;
    session: ReturnType<typeof createCaptureSession>; setup: StreamSetupResult; } {

    const recording = makeRecording();
    const session = createCaptureSession({ rawCaptureStream: recording.stream });
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession: session }, info: { lastPlaylistRequest: 0, storeKey } });

    registerStream(entry);

    return { entry, recording, session, setup: { captureSession: session } as unknown as StreamSetupResult };
  }

  // Lets every promise continuation and stream event queued so far run, so an ended or failed stream has reached the segmenter and the session.
  async function settleEvents(): Promise<void> {

    await new Promise<void>((resolve) => { setImmediate(resolve); });
  }

  test("the segmenter's stop on a live stream is noted at debug in the stream's context and leaves the stream registered for the monitor to answer",
    async (t) => {

      // A recording's end reaches the segmenter's stop, and the stop decides nothing: the monitor's ladder reads the session on its next tick and replaces the tab
      // or terminates through the breaker, so the handler leaves the entry exactly where the ladder will find it. The segmenter is piped inside the stream's
      // context and the recording's end arrives outside it, so the line's stream ID is the one the bound end listener carried.
      const stopLines: { args: unknown[]; streamId: string | undefined }[] = [];
      const warn = t.mock.method(LOG, "warn", () => undefined);

      t.mock.method(LOG, "debug", (...args: unknown[]) => {

        if((args[0] === "streaming:segmenter") && String(args[1]).startsWith("The capture's segmenter stopped")) {

          stopLines.push({ args, streamId: getStreamId() });
        }
      });

      const log = capturingLog();
      const { entry, recording, session, setup } = registerRecordingEntry("lifecycle-stop");

      t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

      try {

        assert.equal(await runWithStreamContext({ streamId: "nbc-stop" }, async () => Promise.resolve(createCaptureSegmenter({ entry, now: Date.now(), setup }))),
          true, "precondition: the segmenter attached");

        recording.stream.push(null);
        await settleEvents();

        assert.equal(stopLines.length, 1, "the segmenter's stop was noted once");
        assert.equal(stopLines[0]?.streamId, "nbc-stop", "in the context the segmenter was piped under");
        assert.equal(warn.mock.calls.filter((call) => String(call.arguments[0]).startsWith("The capture's segmenter stopped")).length, 0, "and not at warn level");
        assert.equal(getStream(entry.id), entry, "and the stream is still registered, its end left to the monitor's ladder");
        assert.equal(log.lines().filter(({ level }) => level === "info").length, 0, "with no termination");
      } finally {

        session.dispose();
        unregisterStream(entry.id);
      }
    });

  test("the segmenter's error on a live stream faults the session, which reads ended, and leaves the stream registered", async (t) => {

    // A failed stream reaches the segmenter's error, which hands it to the session's fault rather than terminating. With a segmenter attached the session's own
    // listener reports nothing, so the one line is fault's, and the ended flag it leaves is what the monitor's ladder answers.
    const error = t.mock.method(LOG, "error", () => undefined);
    const log = capturingLog();
    const { entry, recording, session, setup } = registerRecordingEntry("lifecycle-error");

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    try {

      assert.equal(createCaptureSegmenter({ entry, now: Date.now(), setup }), true, "precondition: the segmenter attached");

      recording.stream.destroy(new Error("The capture muxer refused a sample out of order."));
      await settleEvents();

      const faultLines = error.mock.calls.filter((call) => String(call.arguments[0]).startsWith("The capture stream failed"));

      assert.equal(faultLines.length, 1, "the fault was reported once, through the session");
      assert.equal(session.ended, true, "and the session reads the recording's death");
      assert.equal(getStream(entry.id), entry, "the stream is still registered, its end left to the monitor's ladder");
      assert.equal(log.lines().filter(({ level }) => level === "info").length, 0, "with no termination");
    } finally {

      session.dispose();
      unregisterStream(entry.id);
    }
  });

  test("a recording that ended before the attach terminates the stream during setup and leaves the resume data for the channel's next stream", async (t) => {

    /* The setup's half of a dead recording's ownership. The monitor answers a dead recording only once the segmenter is attached, so the setup terminates a stream
     * whose recording ended before it, with the reason that says so, and consumes nothing: the channel carries resume data from a previous shutdown, and the next
     * stream for the channel must still find it.
     */
    const storeKey = "lifecycle-ended";
    const tempDir = await mkdtemp(path.join(os.tmpdir(), "prismcast-hls-resume-"));
    const now = Date.now();

    initializeDataDir(tempDir);
    saveResumeState([{ channelName: storeKey, discontinuityCount: 0, initSegment: null, initVersion: 1, segmentIndex: 40, trackTimestamps: new Map() }], now);
    loadResumeState(now);

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const log = capturingLog();
    const { entry, recording, session, setup } = registerRecordingEntry(storeKey);

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    try {

      recording.complete();
      await settleEvents();

      assert.equal(session.ended, true, "precondition: the recording ended before the segmenter attached");
      assert.equal(createCaptureSegmenter({ entry, now, setup }), false, "the setup reports that no segmenter attached");

      const endedLines = warn.mock.calls.filter((call) => call.arguments[0] === "The tab's recording ended before the stream could use it, so the stream cannot " +
        "start.");

      assert.equal(endedLines.length, 1, "the death was named once");
      const summaries = log.lines().filter(({ level }) => level === "info");

      assert.equal(getStream(entry.id), undefined, "the stream was terminated");
      assert.equal(summaries.length, 1, "once");
      assert.match(summaries[0]?.message ?? "", /\(recording ended during setup\)\.$/, "with the reason that says the recording ended during setup");
      assert.equal(peekResumeData(storeKey, now)?.segmentIndex, 40, "and the channel's resume data is still there for its next stream");
    } finally {

      deleteResumeData(storeKey);
      session.dispose();
      unregisterStream(entry.id);
      await rm(tempDir, { force: true, recursive: true });
    }
  });
});
