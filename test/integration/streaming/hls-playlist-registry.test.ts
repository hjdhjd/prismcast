/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls-playlist-registry.test.ts: HTTP-level integration coverage for the playlist served from registry-backed HLS state. The integration boundary tested
 * here is seeded registry state on one side and the m3u8 body emitted by GET /hls/:name/stream.m3u8 on the other - the wire-facing contract that Channels
 * DVR consumes. This suite asserts these failure classes:
 *
 *   1. Wire-level drift between buildPlaylist's output and what the route actually serves. Anything that would mangle the body in transit (encoding, header
 *      mismatch, premature truncation, accidental rewrite) shows up here as a body assertion miss.
 *   2. Resume-position regressions at the playlist layer. The segment-index decrement that keeps the last completed segment in the resumed playlist lives in
 *      src/exitSequence.ts's collectResumeEntries(); hlsResume.ts only persists whatever segmentIndex value it is given. This suite complements hls-resume.test.ts by
 *      asserting that the saved position materializes in the preroll playlist the route regenerates for a resumed stream - its MEDIA-SEQUENCE, its
 *      DISCONTINUITY-SEQUENCE and its opening discontinuity - the operational symptom Channels DVR sees when the resume contract breaks.
 *
 * Why HTTP instead of driving buildPlaylist directly: the suite is hls-playlist-registry.test.ts (describe block "HLS playlist served from
 * registry-backed state") and the architectural integration point is the route handler reading registry state and emitting bytes. Calling buildPlaylist
 * directly would prove only the formatter's pure-function behavior - which is unit-tier coverage. Driving fmp4Segmenter directly would test the segmenter,
 * not the registry-to-route path. The registry-to-route entry point used here (register a stream entry with seeded HLSState, set the channel-to-stream
 * index, GET) is the same entry point every production caller traverses; it bypasses only the browser/ffmpeg setup the integration tier deliberately does
 * not host.
 *
 * Note on the resume test: the production code that reads the resume position into a stream entry lives inside registerPendingStream(), and its consumer is
 * the preroll playlist the route regenerates on every poll until real content arrives. Driving registerPendingStream() directly would require a full Express
 * Request and the deferred-timer machinery, which is browser/FFmpeg territory. Instead, the test readies, on the synthetic encoder port, the preset's preroll
 * variant through the boot's generatePreroll and the variant the stream carries through the scheduler's ensurePrerollVariant, reads the position through the
 * public getResumePosition() accessor the registration calls, and seeds an entry the way a pending registration leaves it: no real playlist, the preroll fields,
 * and that position. What the route then serves is generatePrerollPlaylist's own output, so the assertions read the production consumer rather than a playlist
 * the test built.
 */

import type { Browser, Page } from "puppeteer-core";
import { ESTABLISHED_PAGE, lastSweepShortOf, makeRegistryEntry } from "../../../src/streaming/registry.helpers.ts";
import type { Request, Response } from "express";
import { SETUP_CEILING_MS, cleanupIdleStreams } from "../../../src/streaming/capacity.ts";
import { TestClock, waitUntil } from "homebridge-plugin-utils/testing";
import { bootApp, createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { deleteResumeData, getResumePosition, loadResumeState, saveResumeState } from "../../../src/streaming/packaging/hlsResume.ts";
import { describe, test } from "node:test";
import { endLoginMode, setLoginDeps, startLoginMode } from "../../../src/browser/window/loginMode.ts";
import { ensurePrerollVariant, generatePreroll, isPrerollReady, prerollVariantId } from "../../../src/streaming/packaging/preroll.ts";
import { getBrowserInstance, restartBrowserIfImpairedAndIdle } from "../../../src/browser/chrome/browserAccess.ts";
import { getStream, getStreamCount, registerStream } from "../../../src/streaming/registry.ts";
import { makeSyntheticFmp4, makeSyntheticPrerollEncoder, presetVariantKey } from "../../../src/streaming/packaging/preroll.helpers.ts";
import { openLoginPage, prepareLoginPage } from "../../../src/browser/window/loginTab.ts";
import { setChannelStreamId, terminateStream } from "../../../src/streaming/lifecycle.ts";
import { storeInitSegment, storeSegment, updateAudioPlaylist, updatePlaylist, updateVideoPlaylist } from "../../../src/streaming/hlsSegments.ts";
import { CONFIG } from "../../../src/config/settings/configuration.ts";
import type { MonitorHandle } from "../../../src/streaming/recovery/recovery.ts";
import type { PrerollVariantKey } from "../../../src/streaming/packaging/preroll.ts";
import assert from "node:assert/strict";
import { buildPlaylist } from "../../../src/streaming/packaging/playlistBuilder.ts";
import { createRecoveryMetrics } from "../../../src/streaming/recovery/recovery.ts";
import { fillPendingEntry } from "../../../src/streaming/setup/completion.ts";
import { getStreamClock } from "../../../src/streaming/streamClock.ts";
import { handleHLSSegment } from "../../../src/streaming/requests/hls.ts";
import { makeCaptureSessionDouble } from "../../../src/testing.helpers.ts";
import { snapshotStreamSettings } from "../../../src/config/settings/streamSettings.ts";
import { syncWindowVisibility } from "../../../src/browser/window/sharedWindow.ts";
import { useStreamsOnClock } from "../../../src/streaming/streamClock.helpers.ts";

// The step of the time of day the wall-step rows take, an hour each way.
const WALL_STEP_MS = 3600000;

describe("HLS playlist served from registry-backed state", () => {

  test("a seeded playlist with N segments serves with the correct MEDIA-SEQUENCE and TARGETDURATION", async () => {

    /* The baseline wire contract: when the registry holds a playlist string built from N entries, the route serves that string verbatim with the headers
     * Channels DVR expects. We seed mediaSequence at a non-trivial value (100) so a regression that hard-codes zero or off-by-one would surface. The
     * targetDuration of 4 is the maximum of the supplied floor (4) and the longest entry duration (4.0), rounded up per RFC 8216. We assert on body content, status, and
     * Content-Type because all three are part of the contract clients depend on.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const entry = makeRegistryEntry({ channelName: "abc" });

    registerStream(entry);
    setChannelStreamId("abc", entry.id);

    ctx.registerCleanup(() => { terminateStream(entry.id, "abc", "test cleanup"); });

    const playlist = buildPlaylist({ mediaSequence: 100, targetDuration: 4, version: 7 }, [
      { duration: 4, url: "segment100.m4s" },
      { duration: 4, url: "segment101.m4s" },
      { duration: 4, url: "segment102.m4s" },
      { duration: 4, url: "segment103.m4s" }
    ]);

    updatePlaylist(entry.id, playlist);

    const response = await fetch(urlFor("/hls/abc/stream.m3u8"));
    const body = await response.text();

    assert.equal(response.status, 200, "playlist should serve 200; body: " + body.slice(0, 200));
    // Express appends "; charset=utf-8" to text responses; the integration contract is the MIME type prefix, not the full header value.
    assert.match(response.headers.get("content-type") ?? "", /^application\/vnd\.apple\.mpegurl(;|$)/, "Content-Type must declare the HLS MIME type");
    assert.match(body, /^#EXTM3U$/m, "body opens with the EXTM3U tag");
    assert.match(body, /^#EXT-X-MEDIA-SEQUENCE:100$/m, "MEDIA-SEQUENCE reflects the seeded starting sequence");
    assert.match(body, /^#EXT-X-TARGETDURATION:4$/m, "TARGETDURATION ceilings the longest entry duration");
    assert.match(body, /^segment100\.m4s$/m, "first segment URL appears in the body");
    assert.match(body, /^segment103\.m4s$/m, "last segment URL appears in the body");
  });

  test("advancing the playlist window updates MEDIA-SEQUENCE and segment URLs on the next serve", async () => {

    /* The sliding-window contract: after the segmenter shifts entries off the front and appends new ones, the next playlist served reflects both the new
     * starting sequence and the new segment list. Old URLs must not appear in the new body. This catches the regression class where stale playlist content
     * leaks past a window advance - a client that reads it would request segments that no longer exist in storage.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const entry = makeRegistryEntry({ channelName: "abc" });

    registerStream(entry);
    setChannelStreamId("abc", entry.id);

    ctx.registerCleanup(() => { terminateStream(entry.id, "abc", "test cleanup"); });

    // Initial window: sequence 0 with three segments.
    const initial = buildPlaylist({ mediaSequence: 0, targetDuration: 4, version: 7 }, [
      { duration: 4, url: "segment0.m4s" },
      { duration: 4, url: "segment1.m4s" },
      { duration: 4, url: "segment2.m4s" }
    ]);

    updatePlaylist(entry.id, initial);

    const firstResponse = await fetch(urlFor("/hls/abc/stream.m3u8"));
    const firstBody = await firstResponse.text();

    assert.match(firstBody, /^#EXT-X-MEDIA-SEQUENCE:0$/m, "first serve reflects the initial sequence");
    assert.match(firstBody, /^segment0\.m4s$/m, "first serve includes the initial first segment");

    // Window advances by three: all three earlier segments shift off and three new ones are appended, so the sequence advances to 3.
    const advanced = buildPlaylist({ mediaSequence: 3, targetDuration: 4, version: 7 }, [
      { duration: 4, url: "segment3.m4s" },
      { duration: 4, url: "segment4.m4s" },
      { duration: 4, url: "segment5.m4s" }
    ]);

    updatePlaylist(entry.id, advanced);

    const secondResponse = await fetch(urlFor("/hls/abc/stream.m3u8"));
    const secondBody = await secondResponse.text();

    assert.match(secondBody, /^#EXT-X-MEDIA-SEQUENCE:3$/m, "second serve reflects the advanced sequence");
    assert.match(secondBody, /^segment3\.m4s$/m, "second serve includes the new first segment");
    assert.doesNotMatch(secondBody, /^segment0\.m4s$/m, "old segment must NOT leak into the advanced window");
  });

  test("a discontinuity flag on an entry emits EXT-X-DISCONTINUITY immediately before that segment", async () => {

    /* HLS clients use EXT-X-DISCONTINUITY to know that codec parameters or PTS may reset at that boundary. A regression that swallows the flag, emits it
     * twice, or places it on the wrong segment causes clients to either glitch through a real discontinuity or insert a synthetic gap mid-stream. We assert
     * that the tag appears exactly once and that it sits on the line immediately preceding the second segment's EXTINF.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const entry = makeRegistryEntry({ channelName: "abc" });

    registerStream(entry);
    setChannelStreamId("abc", entry.id);

    ctx.registerCleanup(() => { terminateStream(entry.id, "abc", "test cleanup"); });

    const playlist = buildPlaylist({ mediaSequence: 0, targetDuration: 4, version: 7 }, [
      { duration: 4, url: "segment0.m4s" },
      { discontinuity: true, duration: 4, url: "segment1.m4s" },
      { duration: 4, url: "segment2.m4s" }
    ]);

    updatePlaylist(entry.id, playlist);

    const response = await fetch(urlFor("/hls/abc/stream.m3u8"));
    const body = await response.text();

    const discontinuityMatches = body.match(/^#EXT-X-DISCONTINUITY$/gm) ?? [];

    assert.equal(discontinuityMatches.length, 1, "exactly one discontinuity tag should appear");

    // Locate the discontinuity tag and the segment that follows it. The tag must sit on the line immediately above segment1's EXTINF, not segment0's or
    // segment2's. Use line-by-line indexing rather than regex distance because the builder emits one tag per line.
    const lines = body.split("\n");
    const discontinuityIndex = lines.indexOf("#EXT-X-DISCONTINUITY");

    assert.notEqual(discontinuityIndex, -1, "discontinuity tag should be a standalone line in the body");
    assert.match(lines[discontinuityIndex + 1] ?? "", /^#EXTINF:/, "the line after the tag must be the EXTINF for the discontinuous segment");
    assert.equal(lines[discontinuityIndex + 2], "segment1.m4s", "segment1 must be the segment immediately following the discontinuity");
  });

  test("a saved resume position materializes in the preroll playlist's MEDIA-SEQUENCE, DISCONTINUITY-SEQUENCE and opening discontinuity", async () => {

    /* The resume contract at the wire layer: after a restart, the next playlist served for a previously-streamed channel must start at the saved
     * sequence so Channels DVR's recording continues from where it left off, and its discontinuity sequence must continue from the saved count so it never
     * falls below what a client last read. The preroll that plays while the tune starts opens a new timeline, so its first entry carries a discontinuity. The
     * persistence side (save/load round-trip) is covered in hls-resume.test.ts; this test asserts the consumption side.
     *
     * The flow mirrors production: the resume map is populated through saveResumeState and loadResumeState (the save that runs at shutdown and the load that
     * runs at the next startup), the entry's hls.resumePosition is read from the public getResumePosition() accessor - the exact same call
     * registerPendingStream() makes - and the playlist the route serves is the one it regenerates through generatePrerollPlaylist for an entry with no real
     * playlist yet. A position dropped by the save, the load, the peek, the copy or the regeneration reads 0 here.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Preroll variants readied in this process through the encoder port, so the route has a real variant to regenerate the playlist from: the boot's at the
    // preset's surface, and a 1920x1080 one on the same encoder for the stream to carry. The carried surface is not the default preset's, so a route that
    // regenerated the playlist from the preset's key in place of the carried one would serve other URLs.
    const encoder = makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4([ 2, 2, 2, 2, 2, 2 ]) });
    const prerollVariant: PrerollVariantKey = { cadence: 2, codec: "h264", height: 1080, level: "4.2", width: 1920 };

    await generatePreroll(snapshotStreamSettings(CONFIG), encoder);
    await ensurePrerollVariant(prerollVariant, encoder);

    assert.ok(isPrerollReady(presetVariantKey("h264")) && isPrerollReady(prerollVariant),
      "precondition: the synthetic encodes readied the baseline variant at the preset's surface and at 1920x1080");
    assert.notDeepEqual(prerollVariant, presetVariantKey("h264"), "precondition: the carried variant is not the preset's");

    // An arbitrary large, non-zero index, chosen so an off-by-one or a zeroed value surfaces here as a wrong sequence on the wire.
    const priorIndex = 1589811;
    const priorCount = 5;

    saveResumeState([{ channelName: "abc", discontinuityCount: priorCount, initSegment: null, initVersion: 1, segmentIndex: priorIndex, trackTimestamps: new Map() }],
      Date.now());
    loadResumeState(Date.now());

    ctx.registerCleanup(() => { deleteResumeData("abc"); });

    // Read the resume position via the public accessor, the read registerPendingStream makes.
    const resumePosition = getResumePosition("abc", Date.now());

    assert.deepEqual(resumePosition, { discontinuityCount: priorCount, segmentIndex: priorIndex }, "the resume map round-trip must surface the saved position");

    // The entry as a pending registration leaves it once the deferred preroll timer has fired: the preroll fields and the timer's seeded playlist are set, and no
    // real playlist has arrived, so the route regenerates the preroll playlist on the poll. The seeded text stands in for the timer's and is never served.
    const baseUrl = "http://preroll.test:5589";
    const entry = makeRegistryEntry({ channelName: "abc" });

    entry.hls.playlist = "#EXTM3U\n";
    entry.hls.prerollBaseUrl = baseUrl;
    entry.hls.prerollStartTime = getStreamClock().monotonic();
    entry.hls.prerollVariant = prerollVariant;
    entry.hls.prerollLooping = true;
    entry.hls.resumePosition = resumePosition;

    registerStream(entry);
    setChannelStreamId("abc", entry.id);

    ctx.registerCleanup(() => { terminateStream(entry.id, "abc", "test cleanup"); });

    const response = await fetch(urlFor("/hls/abc/stream.m3u8"));
    const body = await response.text();
    const lines = body.split("\n");
    const firstEntryIndex = lines.findIndex((line) => line.startsWith("#EXTINF:"));

    assert.equal(response.status, 200, "the preroll playlist serves 200; body: " + body.slice(0, 200));
    assert.match(body, new RegExp("^#EXT-X-MEDIA-SEQUENCE:" + String(priorIndex) + "$", "m"),
      "the served playlist's MEDIA-SEQUENCE must equal the saved resume index");
    assert.match(body, new RegExp("^#EXT-X-DISCONTINUITY-SEQUENCE:" + String(priorCount) + "$", "m"),
      "the served playlist's DISCONTINUITY-SEQUENCE must equal the saved discontinuity count");
    assert.ok(firstEntryIndex > 0, "the served playlist lists preroll entries");
    assert.equal(lines[firstEntryIndex - 1], "#EXT-X-DISCONTINUITY", "the first preroll entry opens the resumed stream's new timeline with a discontinuity");
    assert.equal(lines[firstEntryIndex + 1], baseUrl + "/preroll/" + prerollVariantId(prerollVariant) + "/segment0.m4s",
      "and it is the first preroll segment, at the carried variant's codec, surface, cadence and level");
  });

  test("a playlist request waiting on a stream's first playlist stamps the stream's access with the stream clock's monotonic reading", async () => {

    // The stream has no playlist yet and its access stamp is the entry's default, so the request waits on the first playlist and its arrival alone stamps the
    // access. The stream clock stands still through the wait, so the arrival's stamp is its reading.
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const clock = new TestClock();
    const restore = useStreamsOnClock(clock);

    try {

      const entry = makeRegistryEntry({ channelName: "wait-stamp" });

      registerStream(entry);
      setChannelStreamId("wait-stamp", entry.id);
      ctx.registerCleanup(() => { terminateStream(entry.id, "wait-stamp", "test cleanup"); });

      const waiting = fetch(urlFor("/hls/wait-stamp/stream.m3u8"));

      void waiting.catch(() => { /* Read below. */ });
      await waitUntil(() => entry.info.lastPlaylistRequest !== 0, { description: "the request to reach its wait on the stream's first playlist" });

      assert.equal(entry.info.lastPlaylistRequest, clock.monotonic(), "the waiting request stamps the stream's access with the stream clock's monotonic reading");

      updatePlaylist(entry.id, buildPlaylist({ mediaSequence: 0, targetDuration: 4, version: 7 }, [{ duration: 4, url: "segment0.m4s" }]));

      const response = await waiting;

      await response.text();

      assert.equal(response.status, 200, "and the playlist's arrival serves the request");
    } finally {

      restore();
    }
  });
});

describe("HLS segment serving from registry-backed state", () => {

  test("stored init, .m4s, and .ts segments serve with the correct status, Content-Type, and bytes", async () => {

    /* The segment wire contract: handleHLSSegment resolves the channel-to-stream mapping, reads the requested segment from the registry-backed HLSState, and emits
     * it with a codec-appropriate Content-Type. The fMP4 init segment and capture-mode .m4s segments carry video/mp4; native-mode .ts segments carry video/MP2T
     * (an HLS client parses the container from that header). We seed one of each through the same storeInitSegment/storeSegment path the production pipeline uses and
     * assert status, Content-Type prefix, and byte-for-byte body identity - a regression that mangles the buffer or mislabels the container surfaces on all three.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const entry = makeRegistryEntry({ channelName: "seg" });

    registerStream(entry);
    setChannelStreamId("seg", entry.id);

    ctx.registerCleanup(() => { terminateStream(entry.id, "seg", "test cleanup"); });

    // Distinct payloads per segment so a routing regression that returned the wrong buffer would fail the byte-identity assertions rather than passing by coincidence.
    const initData = Buffer.from([ 0x00, 0x00, 0x00, 0x18, 0x66, 0x74, 0x79, 0x70 ]);
    const mediaData = Buffer.from("fmp4-media-segment-bytes");
    const nativeData = Buffer.from("mpegts-native-segment-bytes");

    storeInitSegment(entry.id, initData);
    storeSegment(entry.id, "segment0.m4s", mediaData);
    storeSegment(entry.id, "segment1.ts", nativeData);

    const initResponse = await fetch(urlFor("/hls/seg/init.mp4"));

    assert.equal(initResponse.status, 200, "the stored init segment must serve 200");
    assert.match(initResponse.headers.get("content-type") ?? "", /^video\/mp4/, "the init segment must declare the fMP4 MIME type");
    assert.ok(Buffer.from(await initResponse.arrayBuffer()).equals(initData), "the init segment body must equal the stored bytes");

    const mediaResponse = await fetch(urlFor("/hls/seg/segment0.m4s"));

    assert.equal(mediaResponse.status, 200, "a stored .m4s media segment must serve 200");
    assert.match(mediaResponse.headers.get("content-type") ?? "", /^video\/mp4/, "an fMP4 media segment must declare video/mp4");
    assert.ok(Buffer.from(await mediaResponse.arrayBuffer()).equals(mediaData), "the .m4s segment body must equal the stored bytes");

    const nativeResponse = await fetch(urlFor("/hls/seg/segment1.ts"));

    assert.equal(nativeResponse.status, 200, "a stored .ts native segment must serve 200");
    assert.match(nativeResponse.headers.get("content-type") ?? "", /^video\/MP2T/, "an MPEG-TS segment must declare video/MP2T");
    assert.ok(Buffer.from(await nativeResponse.arrayBuffer()).equals(nativeData), "the .ts segment body must equal the stored bytes");
  });

  test("an unknown segment, missing init, or unknown stream each yield 404", async () => {

    /* The 404 boundary: each not-found condition must answer 404. A known stream missing the requested media segment and a known stream that has no init
     * segment stored yet pass the channel-to-stream lookup and fail the segment-store read; a request for a channel with no registered stream fails the
     * channel-to-stream lookup itself. This asserts that each answers 404 and none of them leaks a 200 with an empty or stale body.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const entry = makeRegistryEntry({ channelName: "seg404" });

    registerStream(entry);
    setChannelStreamId("seg404", entry.id);

    ctx.registerCleanup(() => { terminateStream(entry.id, "seg404", "test cleanup"); });

    // A mapped stream that never stored the requested media segment. The body tells the not-found branches apart where the shared status cannot.
    const unknownSegment = await fetch(urlFor("/hls/seg404/segment9.m4s"));

    assert.equal(unknownSegment.status, 404, "an unknown segment on a known stream must yield 404");
    assert.equal(await unknownSegment.text(), "Segment not found.", "and its body names the missing segment");

    // A mapped stream with no init segment stored.
    const missingInit = await fetch(urlFor("/hls/seg404/init.mp4"));

    assert.equal(missingInit.status, 404, "a known stream with no stored init segment must yield 404");
    assert.equal(await missingInit.text(), "Init segment not found.", "and its body names the missing init segment");

    // A channel with no registered stream at all.
    const unknownStream = await fetch(urlFor("/hls/no-such-channel/segment0.m4s"));

    assert.equal(unknownStream.status, 404, "a request for an unmapped channel must yield 404");
    assert.equal(await unknownStream.text(), "Stream not found.", "and its body names the missing stream");
  });

  test("handleHLSSegment answers 400 when a route parameter is empty", () => {

    /* The empty-parameter guard fires before any registry lookup. Express's path-to-regexp never produces an empty :name or :segment over the wire - a URL with an
     * empty path segment simply fails to match the route - so this branch is only reachable by invoking the exported handler directly. We drive it with minimal
     * Request/Response doubles that capture the status and body the guard writes; the cast is confined to the members the guard touches, the response's type
     * chaining as its status does.
     */
    const captured: { body: unknown; status: number } = { body: undefined, status: 0 };
    const res = {

      send(payload: unknown): void { captured.body = payload; },
      status(code: number): Response {

        captured.status = code;

        return res;
      },
      type(): Response {

        return res;
      }
    } as unknown as Response;

    const req = { params: { name: "", segment: "init.mp4" } } as unknown as Request;

    handleHLSSegment(req, res);

    assert.equal(captured.status, 400, "an empty channel name must yield a 400");
    assert.equal(captured.body, "Channel name and segment name are required.", "the 400 body must state the missing-parameter reason");
  });
});

describe("HLS variant playlist serving for separate-audio streams", () => {

  test("video.m3u8 and audio.m3u8 serve their respective stored variant playlists", async () => {

    /* Streams with separate audio renditions store two variant playlists; the route resolves which one to serve by parsing the filename from req.path (there is no
     * :playlist route parameter). We store distinct video and audio variant bodies and assert each URL returns its own body with the HLS MIME type, which asserts both
     * that the correct playlist is selected and that the filename-from-path parse routes video.m3u8 and audio.m3u8 independently.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const entry = makeRegistryEntry({ channelName: "var" });

    registerStream(entry);
    setChannelStreamId("var", entry.id);

    ctx.registerCleanup(() => { terminateStream(entry.id, "var", "test cleanup"); });

    updateVideoPlaylist(entry.id, "#EXTM3U\n#EXT-X-VERSION:7\n#VARIANT-VIDEO\n");
    updateAudioPlaylist(entry.id, "#EXTM3U\n#EXT-X-VERSION:7\n#VARIANT-AUDIO\n");

    const videoResponse = await fetch(urlFor("/hls/var/video.m3u8"));
    const videoBody = await videoResponse.text();

    assert.equal(videoResponse.status, 200, "the video variant playlist must serve 200");
    assert.match(videoResponse.headers.get("content-type") ?? "", /^application\/vnd\.apple\.mpegurl(;|$)/, "the video variant must declare the HLS MIME type");
    assert.match(videoBody, /^#VARIANT-VIDEO$/m, "video.m3u8 must serve the stored video variant body");

    const audioResponse = await fetch(urlFor("/hls/var/audio.m3u8"));
    const audioBody = await audioResponse.text();

    assert.equal(audioResponse.status, 200, "the audio variant playlist must serve 200");
    assert.match(audioBody, /^#VARIANT-AUDIO$/m, "audio.m3u8 must serve the stored audio variant body");
  });

  test("a served variant playlist stamps the stream's access with the stream clock's monotonic reading", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const clock = new TestClock();
    const restore = useStreamsOnClock(clock);

    try {

      const entry = makeRegistryEntry({ channelName: "var-stamp" });

      registerStream(entry);
      setChannelStreamId("var-stamp", entry.id);
      ctx.registerCleanup(() => { terminateStream(entry.id, "var-stamp", "test cleanup"); });
      updateVideoPlaylist(entry.id, "#EXTM3U\n#EXT-X-VERSION:7\n#VARIANT-VIDEO\n");

      const response = await fetch(urlFor("/hls/var-stamp/video.m3u8"));

      await response.text();

      assert.equal(response.status, 200, "precondition: the video variant playlist serves");
      assert.equal(entry.info.lastPlaylistRequest, clock.monotonic(), "and its serve stamps the stream's access with the stream clock's monotonic reading");
    } finally {

      restore();
    }
  });

  test("a stream without a stored variant playlist, or an unmapped channel, yields 404", async () => {

    /* When a stream has no separate-audio renditions, no variant playlist is stored and the route must answer 404 rather than serving an empty body. The same 404
     * applies when the channel has no registered stream at all. Both branches are asserted so a regression that returned 200 with an empty playlist (which a client
     * would treat as an ended stream) surfaces here.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const entry = makeRegistryEntry({ channelName: "plainvar" });

    registerStream(entry);
    setChannelStreamId("plainvar", entry.id);

    ctx.registerCleanup(() => { terminateStream(entry.id, "plainvar", "test cleanup"); });

    const noVideo = await fetch(urlFor("/hls/plainvar/video.m3u8"));

    assert.equal(noVideo.status, 404, "a stream without a stored video variant must yield 404");
    assert.equal(await noVideo.text(), "Playlist not found.", "and its body names the missing playlist");

    const noAudio = await fetch(urlFor("/hls/plainvar/audio.m3u8"));

    assert.equal(noAudio.status, 404, "a stream without a stored audio variant must yield 404");
    assert.equal(await noAudio.text(), "Playlist not found.", "and its body names the missing playlist");

    const unknownStream = await fetch(urlFor("/hls/no-such-channel/video.m3u8"));

    assert.equal(unknownStream.status, 404, "a request for an unmapped channel must yield 404");
    assert.equal(await unknownStream.text(), "Stream not found.", "and its body names the missing stream");
  });
});

describe("cleanupIdleStreams idle reclamation", () => {

  test("terminates only idle capture streams, excluding fresh, preTuned, and MPEG-TS-attached streams", async () => {

    /* The idle-reclamation contract, driven directly through the exported cleanupIdleStreams without a browser. An established stream is idle when its last
     * playlist request is older than CONFIG.hls.idleTimeout AND it has zero MPEG-TS clients AND it is not preTuned. We seed one established stream in each state -
     * stale-and-plain, freshly-requested, stale-but-preTuned, and stale-but-MPEG-TS-attached - and assert exactly the stale-and-plain stream is terminated while
     * every other survives. Each holds a page, so the exemption a stream still in setup carries, which the rows below read, keeps none of
     * them. preTuned streams have no clients by design and the pretune module owns their lifecycle; MPEG-TS clients are connection-tracked, not TTL-tracked, so a
     * positive count keeps the stream alive.
     *
     * Note on ordering: getIdleStreams sorts oldest-lastPlaylistRequest first, but that ordering is only observable through reclaimIdleStream (which picks idle[0]),
     * neither of which is exported; cleanupIdleStreams terminates every idle stream regardless of order, so the ordering rule is not independently assertable
     * through the exported surface. This test asserts the selection and exclusion branches, which are.
     */
    await using ctx = await createIntegrationContext();

    // The stream clock's monotonic reading, the timeline the access stamps are written on and the sweep reads.
    const now = getStreamClock().monotonic();

    // Comfortably past the idle threshold so a small clock drift between seeding and the cleanup call cannot flip the branch.
    const staleTs = now - (CONFIG.hls.idleTimeout + 60000);

    const idleEntry = makeRegistryEntry({ channelName: "idle-plain", info: { lastPlaylistRequest: staleTs, storeKey: "idle-plain" }, page: ESTABLISHED_PAGE });
    const freshEntry = makeRegistryEntry({ channelName: "idle-fresh", info: { lastPlaylistRequest: now, storeKey: "idle-fresh" }, page: ESTABLISHED_PAGE });
    const preTunedEntry = makeRegistryEntry({ channelName: "idle-pretuned", info: { lastPlaylistRequest: staleTs, storeKey: "idle-pretuned" }, page: ESTABLISHED_PAGE,
      preTuned: true });
    const mpegTsEntry = makeRegistryEntry({ channelName: "idle-mpegts", info: { lastPlaylistRequest: staleTs, storeKey: "idle-mpegts" }, mpegTsClientCount: 1,
      page: ESTABLISHED_PAGE });

    for(const entry of [ idleEntry, freshEntry, preTunedEntry, mpegTsEntry ]) {

      registerStream(entry);
      setChannelStreamId(entry.info.storeKey, entry.id);

      // terminateStream is safe to call more than once, so cleaning up the already-terminated idle stream here is a safe no-op.
      ctx.registerCleanup(() => { terminateStream(entry.id, entry.info.storeKey, "test cleanup"); });
    }

    cleanupIdleStreams();

    assert.equal(getStream(idleEntry.id), undefined, "a stale capture stream with no clients must be terminated");
    assert.notEqual(getStream(freshEntry.id), undefined, "a stream requested within the idle window must survive");
    assert.notEqual(getStream(preTunedEntry.id), undefined, "a preTuned stream is exempt from idle cleanup");
    assert.notEqual(getStream(mpegTsEntry.id), undefined, "a stream with an active MPEG-TS client is exempt from idle cleanup");
  });

  /* The rows below seed streams still in setup the way makeRegistryEntry leaves an entry by default, with no page, each registered from an instant the row
   * chooses. Every one is past the idle timeout by its last playlist request, so only its setup decides whether the sweep or the reclaim takes it.
   */

  /**
   * Registers the row's entries under their channel keys, each terminated when the row's context closes.
   * @param ctx - The row's integration context.
   * @param ctx.registerCleanup - Registers a teardown the context runs as it closes.
   * @param entries - The entries to register.
   */
  const registerAll = (ctx: { registerCleanup: (cleanup: () => void) => void }, entries: ReturnType<typeof makeRegistryEntry>[]): void => {

    for(const entry of entries) {

      registerStream(entry);
      setChannelStreamId(entry.info.storeKey, entry.id);

      // terminateStream is safe to call more than once, so cleaning up a stream a row already terminated is a no-op.
      ctx.registerCleanup(() => { terminateStream(entry.id, entry.info.storeKey, "test cleanup"); });
    }
  };

  test("keeps a stream still in setup past the idle timeout while it is inside the setup ceiling", async () => {

    await using ctx = await createIntegrationContext();

    const staleTs = getStreamClock().monotonic() - (CONFIG.hls.idleTimeout + 60000);
    const settingUp = makeRegistryEntry({ channelName: "setup-waiting", info: { lastPlaylistRequest: staleTs, storeKey: "setup-waiting" }, startMonotonic: staleTs });

    registerAll(ctx, [settingUp]);
    cleanupIdleStreams();

    assert.notEqual(getStream(settingUp.id), undefined, "a stream whose client is waiting on its setup is not idle");
  });

  test("reaps a stream that has been setting up far past the setup ceiling", async () => {

    await using ctx = await createIntegrationContext();

    // An hour is far past any setup the sweep waits out, so a setup that hung this long still ends.
    const hourAgo = getStreamClock().monotonic() - 3600000;
    const hung = makeRegistryEntry({ channelName: "setup-hung", info: { lastPlaylistRequest: hourAgo, storeKey: "setup-hung" }, startMonotonic: hourAgo });

    registerAll(ctx, [hung]);
    cleanupIdleStreams();

    assert.equal(getStream(hung.id), undefined, "a setup that never ends is reaped as an idle stream is");
  });

  test("keeps a stream a second inside SETUP_CEILING_MS and reaps one whose setup has run exactly that long", async () => {

    // The stream clock stands still, so each stream's setup has run exactly as long as the row seeds and the sweep reads the ceiling's own instant.
    await using ctx = await createIntegrationContext();

    const clock = new TestClock();
    const restore = useStreamsOnClock(clock);

    try {

      const now = clock.monotonic();
      const staleTs = now - (CONFIG.hls.idleTimeout + 60000);
      const inside = makeRegistryEntry({ channelName: "ceiling-inside", info: { lastPlaylistRequest: staleTs, storeKey: "ceiling-inside" },
        startMonotonic: now - SETUP_CEILING_MS + 1000 });
      const reached = makeRegistryEntry({ channelName: "ceiling-reached", info: { lastPlaylistRequest: staleTs, storeKey: "ceiling-reached" },
        startMonotonic: now - SETUP_CEILING_MS });

      registerAll(ctx, [ inside, reached ]);
      cleanupIdleStreams();

      assert.notEqual(getStream(inside.id), undefined, "a setup a second inside the ceiling is still the client's to wait on");
      assert.equal(getStream(reached.id), undefined, "and one that has run the whole ceiling is reaped");
    } finally {

      restore();
    }
  });

  test("keeps an established stream whose last access is fresh, however long its setup ran", async () => {

    await using ctx = await createIntegrationContext();

    // Registered a minute past the idle timeout, and stamped at its completion a moment ago, as completeStreamSetup leaves a slow setup's entry.
    const now = getStreamClock().monotonic();
    const completed = makeRegistryEntry({ channelName: "setup-completed", info: { lastPlaylistRequest: now, storeKey: "setup-completed" }, page: ESTABLISHED_PAGE,
      startMonotonic: now - (CONFIG.hls.idleTimeout + 60000) });

    registerAll(ctx, [completed]);
    cleanupIdleStreams();

    assert.notEqual(getStream(completed.id), undefined, "a stream established a moment ago has not been idle, however long its setup ran");
  });

  test("starts a completed setup's idle clock at its completion, however long ago its entry registered", async () => {

    await using ctx = await createIntegrationContext();

    // Registered a minute past the idle timeout, with its last access still at its registration, as a setup that ran that long leaves its entry.
    const registeredAt = getStreamClock().monotonic() - (CONFIG.hls.idleTimeout + 60000);
    const pending = makeRegistryEntry({ channelName: "setup-filled", info: { lastPlaylistRequest: registeredAt, storeKey: "setup-filled" },
      startMonotonic: registeredAt });

    registerAll(ctx, [pending]);

    // What setup produced. The teardown reads the session's segmenter and the monitor's metrics and disposes each, so the monitor double answers those calls
    // alone, and the session double has no segmenter.
    const monitor: MonitorHandle = { deliveryWindowOpen: (): boolean => false, dispose: (): void => undefined, getMetrics: createRecoveryMetrics,
      holdReadyTab: (): Disposable => ({ [Symbol.dispose]: (): void => undefined }), [Symbol.dispose]: (): void => undefined };
    const captureSession = makeCaptureSessionDouble({ segmenter: null });
    const completedAt = getStreamClock().monotonic();

    fillPendingEntry({ now: completedAt, setup: { captureSession, monitor, page: ESTABLISHED_PAGE, probeIdentity: { key: "setup-filled", stamp: "" },
      url: pending.url }, stream: pending });

    assert.equal(getStream(pending.id)?.info.lastPlaylistRequest, completedAt, "the entry's last access reads the completion instant");

    cleanupIdleStreams();

    assert.notEqual(getStream(pending.id), undefined, "so the sweep keeps the stream its setup has just established");
  });

  test("refuses a new stream at the limit rather than reclaiming a stream still in setup", async () => {

    /* Every slot holds a stream still in setup and past the idle timeout, so the only stream the reclaim could take for the new request is one whose client is
     * waiting on it. The request is answered with the limit's refusal instead, and every stream in setup is still registered.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const staleTs = getStreamClock().monotonic() - (CONFIG.hls.idleTimeout + 60000);

    assert.equal(getStreamCount(), 0, "precondition: no stream is running");

    const settingUp = Array.from({ length: CONFIG.streaming.maxConcurrentStreams }, (_unused, index) => makeRegistryEntry({ channelName: "reclaim-" + String(index),
      info: { lastPlaylistRequest: staleTs, storeKey: "reclaim-" + String(index) }, startMonotonic: staleTs }));

    registerAll(ctx, settingUp);

    const response = await fetch(urlFor("/play?url=" + encodeURIComponent("https://example.test/watch")), { redirect: "manual" });

    assert.equal(response.status, 503, "the new stream is refused at the limit");
    assert.match(await response.text(), /Maximum concurrent streams/, "with the limit's own message");
    assert.ok(settingUp.every((entry) => getStream(entry.id) !== undefined), "and no stream still in setup was reclaimed for it");
  });

  test("answers an MPEG-TS request at the limit as a busy tuner, reclaiming no stream an MPEG-TS client is watching", async () => {

    /* Every slot holds an established stream past the idle timeout whose MPEG-TS client is still connected, so the reclaim can take none of them for the new
     * request. The MPEG-TS route answers the limit's refusal as a status, with the back-off headers an HDHomeRun client reads to tell a busy tuner apart from a
     * broken one, before it flushes any of the headers a new stream's client is sent.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const limit = CONFIG.streaming.maxConcurrentStreams;
    const staleTs = getStreamClock().monotonic() - (CONFIG.hls.idleTimeout + 60000);

    assert.equal(getStreamCount(), 0, "precondition: no stream is running");

    const watched = Array.from({ length: limit }, (_unused, index) => makeRegistryEntry({ channelName: "watched-" + String(index),
      info: { lastPlaylistRequest: staleTs, storeKey: "watched-" + String(index) }, mpegTsClientCount: 1, page: ESTABLISHED_PAGE }));

    registerAll(ctx, watched);

    const response = await fetch(urlFor("/stream/abc"), { redirect: "manual" });

    assert.equal(response.status, 503, "the new stream is refused at the limit");
    assert.equal(response.headers.get("retry-after"), "10", "with the back-off a busy tuner answers");
    assert.equal(response.headers.get("x-hdhomerun-error"), "All Tuners In Use", "and the header that names a busy tuner to an HDHomeRun client");
    assert.equal(await response.text(), "Maximum concurrent streams (" + String(limit) + ") reached. Try again later.", "with the limit's own message");
    assert.ok(watched.every((entry) => getStream(entry.id) !== undefined), "and no stream a client is watching was reclaimed for it");
    assert.equal(getStreamCount(), limit, "and the refused request registered no stream of its own");
  });

  /**
   * Requests a registered stream's init segment through the segment handler, as a client's request does, which stamps the stream's access on the stream clock.
   * @param channelName - The channel key the stream is registered under.
   */
  const requestInit = (channelName: string): void => {

    const res = { send: (): Response => res, setHeader: (): Response => res } as unknown as Response;

    handleHLSSegment({ params: { name: channelName, segment: "init.mp4" } } as unknown as Request, res);
  };

  /* The sweep and the reclaim read each stream's last access and its setup's start against the stream clock's monotonic reading, so a step of the time of day
   * neither reaps a watched stream or a stream its client waits on nor keeps an abandoned one. A window the sweep reads has its two points on the sweep's cadence,
   * the last sweep short of the window and the first at it, and the reclaim's, read on demand at a request, has them a millisecond apart.
   */
  for(const [ direction, stepMs ] of [ [ "forward", WALL_STEP_MS ], [ "back", -WALL_STEP_MS ] ] as const) {

    test("reaps an established stream at the idle timeout from its client's last request and not before when the time of day steps " + direction + " an hour",
      async () => {

        await using ctx = await createIntegrationContext();

        const clock = new TestClock();
        const restore = useStreamsOnClock(clock);

        try {

          const entry = makeRegistryEntry({ channelName: "idle-requested", info: { lastPlaylistRequest: 0, storeKey: "idle-requested" }, page: ESTABLISHED_PAGE });

          registerAll(ctx, [entry]);
          storeInitSegment(entry.id, Buffer.from("init"));
          requestInit("idle-requested");
          clock.stepWall(stepMs);
          clock.advance(lastSweepShortOf(CONFIG.hls.idleTimeout));
          cleanupIdleStreams();

          assert.notEqual(getStream(entry.id), undefined, "the last sweep short of the idle timeout keeps the stream");

          clock.advance(CONFIG.hls.idleTimeout - lastSweepShortOf(CONFIG.hls.idleTimeout));
          cleanupIdleStreams();

          assert.equal(getStream(entry.id), undefined, "and the sweep at it reaps the stream");
        } finally {

          restore();
        }
      });

    test("reaps a stream still in setup at SETUP_CEILING_MS from its registration and not before when the time of day steps " + direction + " an hour",
      async () => {

        await using ctx = await createIntegrationContext();

        const clock = new TestClock();
        const restore = useStreamsOnClock(clock);

        try {

          // The entry registers on the stream clock with no page, its access long ago, so only its setup's age decides the sweep.
          const entry = makeRegistryEntry({ channelName: "setup-ceiling", info: { lastPlaylistRequest: 0, storeKey: "setup-ceiling" } });

          registerAll(ctx, [entry]);
          clock.stepWall(stepMs);
          clock.advance(lastSweepShortOf(SETUP_CEILING_MS));
          cleanupIdleStreams();

          assert.notEqual(getStream(entry.id), undefined, "the last sweep short of the setup ceiling keeps the stream its client waits on");

          clock.advance(SETUP_CEILING_MS - lastSweepShortOf(SETUP_CEILING_MS));
          cleanupIdleStreams();

          assert.equal(getStream(entry.id), undefined, "and the sweep at it reaps the stream");
        } finally {

          restore();
        }
      });

    test("a tune at the stream limit reclaims the idle stream at the idle timeout from its client's last request and not before when the time of day steps " +
      direction + " an hour", async () => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const { urlFor } = await bootApp(ctx);
      const clock = new TestClock();
      const restore = useStreamsOnClock(clock);

      try {

        const realFetch = globalThis.fetch;

        // The tune the reclaim admits fails its setup with no browser installed, and reaches no host but the booted app on its way.
        globalThis.fetch = async (input: Parameters<typeof fetch>[0], init?: RequestInit): Promise<globalThis.Response> => {

          if(!String((input instanceof globalThis.Request) ? input.url : input).startsWith("http://127.0.0.1")) {

            throw new Error("The row reaches no host but the booted app.");
          }

          return realFetch(input, init);
        };

        try {

          const idle = makeRegistryEntry({ channelName: "reclaim-idle", info: { lastPlaylistRequest: 0, storeKey: "reclaim-idle" }, page: ESTABLISHED_PAGE });
          const watched = Array.from({ length: CONFIG.streaming.maxConcurrentStreams - 1 }, (_unused, index) => "reclaim-watched-" + String(index))
            .map((key) => makeRegistryEntry({ channelName: key, info: { lastPlaylistRequest: 0, storeKey: key }, mpegTsClientCount: 1, page: ESTABLISHED_PAGE }));

          registerAll(ctx, [ idle, ...watched ]);
          storeInitSegment(idle.id, Buffer.from("init"));
          requestInit("reclaim-idle");
          clock.stepWall(stepMs);
          clock.advance(CONFIG.hls.idleTimeout - 1);

          const short = await fetch(urlFor("/play?url=" + encodeURIComponent("https://example.test/watch")), { redirect: "manual" });

          await short.text();

          assert.equal(short.status, 503, "a millisecond short of the idle timeout the new stream is refused at the limit");
          assert.notEqual(getStream(idle.id), undefined, "and the stream whose client last asked is kept");

          clock.advance(1);
          await (await fetch(urlFor("/play?url=" + encodeURIComponent("https://example.test/watch")), { redirect: "manual" })).text();

          assert.equal(getStream(idle.id), undefined, "and at it the new stream reclaims the idle stream");
        } finally {

          globalThis.fetch = realFetch;
        }
      } finally {

        restore();
      }
    });
  }
});

describe("handlePlayStream request guards", () => {

  test("answers 400 when the url query parameter is missing or blank", async () => {

    /* The ad-hoc /play endpoint requires a non-blank url before it derives the synthetic stream key. A missing parameter and a whitespace-only parameter (which
     * trims to empty) must both be rejected with 400 before any stream setup is attempted. This asserts the entry guard so a regression that proceeded to hash an empty
     * URL - producing a shared synthetic key across every blank request - surfaces here.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const missing = await fetch(urlFor("/play"));

    assert.equal(missing.status, 400, "a missing url parameter must yield 400");
    assert.match(await missing.text(), /url query parameter is required/, "the 400 body must name the required parameter");

    const blank = await fetch(urlFor("/play?url=%20%20%20"));

    assert.equal(blank.status, 400, "a whitespace-only url trims to empty and must yield 400");
  });

  test("answers 503 with the login-mode body while login mode is active", async () => {

    /* When login mode is active, new ad-hoc streams must be blocked so the authentication tab is not disrupted. We drive login mode active through the production
     * accessor: startLoginMode requires a connected browser and drives the window through the injected sync, neither of which the integration tier hosts, so we
     * inject a minimal browser double through the same setLoginDeps port browser/chrome/browserAdapter.ts wires at startup. Cleanup calls endLoginMode (clearing the
     * 15-minute safety timer and resetting the module singleton) and restores the real accessors so no later test observes the double.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const fakePage = {

      goto: async (): Promise<void> => { /* The login page load is irrelevant to the 503 guard under test. */ },
      isClosed: (): boolean => true,
      off: (): void => { /* The login page load's listener removal is irrelevant to the 503 guard under test. */ },
      on: (): void => { /* The close-detection handler is never exercised by this test. */ }
    };

    const fakeBrowser = { connected: true, newPage: async (): Promise<unknown> => fakePage } as unknown as Browser;

    setLoginDeps({

      getBrowserInstance: (): Browser => fakeBrowser,
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on the fake login page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch in tests. */ },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive in tests. */ }
    });

    ctx.registerCleanup(async () => {

      await endLoginMode();
      setLoginDeps({ getBrowserInstance, openLoginPage, prepareLoginPage, restartBrowserIfImpairedAndIdle, syncWindowVisibility });
    });

    const started = await startLoginMode("https://example.test/login");

    assert.equal(started.success, true, "login mode must start against the injected browser double");

    const response = await fetch(urlFor("/play?url=" + encodeURIComponent("https://example.test/video")));

    assert.equal(response.status, 503, "an active login session must block new ad-hoc streams");

    const body = await response.json() as { error?: string; message?: string };

    assert.equal(body.error, "Login in progress", "the 503 body must carry the login-mode error label");
    assert.equal(body.message, "Please finish logging in before starting new streams.", "the 503 body must carry the login-mode guidance message");
  });
});
