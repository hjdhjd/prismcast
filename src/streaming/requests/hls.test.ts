/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.test.ts: Unit tests for the HLS request handler module. The file covers channel validation (validateChannel), the fallback option's reading (readFallbackOff), the
 * segment route over registered entries (handleHLSSegment), the playlist wait's answer to a setup failure (handleHLSPlaylist with handleSetupFailure), and the profile
 * override a stream request names, through readTuneRequest and handlePlayStream's play key, the play request answered before any tune can start. The browser-bound entry
 * point, ensureChannelStream, needs a real Chrome browser with the capture extension, and an Express runtime, to exercise as written, so it is left out here.
 *
 * The login-mode 503 branch lives in a sibling file (hls.loginMode.test.ts), which drives the real isLoginModeActive() flag through the setLoginDeps()
 * dependency injection point - the same one browser/chrome/browserAdapter.ts wires at startup - with a stub browser and page, rather than substituting the accessor.
 */

import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { buildServiceGroups, getResolvedChannel, setChannelSources, setServiceOrder } from "../../config/services/services.ts";
import { deleteChannelStreamId, setChannelStreamId, terminateStream } from "../lifecycle.ts";
import { handleHLSPlaylist, handleHLSSegment, handlePlayStream, readFallbackOff, readTuneRequest, validateChannel } from "./hls.ts";
import { recordSourceFailure, resetSourceDemotion } from "../../config/services/demotion.ts";
import { registerStream, unregisterStream } from "../registry.ts";
import { storeInitSegment, storeNamedInitSegment, storeSegment } from "../hlsSegments.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { LOG } from "../../utils/index.ts";
import { PREDEFINED_CHANNELS } from "../../config/channels/catalog.ts";
import { StreamSetupError } from "../setup/setupFailure.ts";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { handleSetupFailure } from "../setup/registration.ts";
import { makeRegistryEntry } from "../registry.helpers.ts";
import { makeReqRes } from "../../routes/http/express.helpers.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

describe("validateChannel", () => {

  // Snapshot CONFIG.channels.disabledPredefined and restore it in afterEach, and reset the service selections to empty after each row. Module-level state is
  // shared across the test process; without restoration, sibling tests in this file would observe leaked state.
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
