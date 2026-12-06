/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hlsPlaylistObserver.test.ts: Unit tests for the HLS-aware observer layered on the tab-wide network observer. The observer's contract:
 * (1) it filters network responses to `.m3u8` URLs and ignores everything else; (2) it fetches each manifest body via chromeFetch (Node-side, not CDP) and
 * classifies it via classifyHlsPlaylist(); (3) it dedups by URL so a repeatedly-polled chunklist fires the callback exactly once and is fetched exactly once;
 * (4) disposal is safe to call more than once and matches the project's dispose() + Symbol.dispose convention; (5) a playlist the server refused is reported
 * with its sequence and status rather than fetched, and kept out of the dedup set so the same URL served later is fetched as any other. The fixture
 * (FakeCdpSession, FakeConnection, makeFakeCdpPage) is shared via src/testing/cdp.helpers.ts with the other observers in the stack; globalThis.fetch is mocked
 * locally to feed synthetic manifest bodies into classifyHlsPlaylist.
 */

import { FakeCdpSession, FakeConnection, makeFakeCdpPage, noop, pendingBodyFetch } from "../../testing.helpers.ts";
import type { ObservedHlsPlaylist, ObservedHlsRefusal } from "./hlsPlaylistObserver.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, describe, mock, test } from "node:test";
import assert from "node:assert/strict";
import { observeHlsPlaylists } from "./hlsPlaylistObserver.ts";

// The manifest body fetch's own window, mirrored from hlsPlaylistObserver.ts so a row advances exactly the bound the module arms.
const MANIFEST_BODY_FETCH_TIMEOUT = 5000;

// Synthetic manifest bodies. Master declares one variant; media declares one segment; the VOD media adds an ENDLIST so its liveness is false; junk is body content
// that classifyHlsPlaylist returns "unknown" for.
const MASTER_BODY = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000000\nvariant.m3u8\n";
const MEDIA_BODY = "#EXTM3U\n#EXTINF:6,\nsegment.ts\n";
const MEDIA_VOD_BODY = "#EXTM3U\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXTINF:6,\nsegment.ts\n#EXT-X-ENDLIST\n";
const UNKNOWN_BODY = "<html><body>not an HLS playlist</body></html>";

/* makeFetchCounter installs a globalThis.fetch mock that returns a configurable body per URL and counts invocations per URL. Tests use it to assert that the
 * HLS observer issued exactly one fetch for a deduped URL while still serving a recognizable manifest body.
 */
function makeFetchCounter(bodies: Record<string, string>): { counts: Map<string, number> } {

  const counts = new Map<string, number>();

  mock.method(globalThis, "fetch", async (input: string | URL): Promise<Response> => {

    const url = input.toString();

    counts.set(url, (counts.get(url) ?? 0) + 1);

    const body = bodies[url];

    if(body === undefined) {

      return new Response("not found", { status: 404 });
    }

    return new Response(body, { status: 200 });
  });

  return { counts };
}

describe("observeHlsPlaylists", () => {

  afterEach(() => {

    mock.reset();
  });

  test("returns null when the underlying tab observer cannot be installed (closed page)", async () => {

    // Boundary: the HLS observer is a layered consumer of the tab observer. If the tab observer fails to install (e.g., the page is closed), the HLS observer
    // must propagate the failure rather than returning a half-initialized handle.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession, true), { logCategory: "test:hls", onPlaylist: noop });

    assert.equal(observer, null, "closed page propagates null up through the HLS layer");
  });

  test("ignores responses for non-.m3u8 URLs", async () => {

    // The URL filter is the first gate: anything that does not end in .m3u8 (ignoring query string) must not trigger a body fetch and must not produce a callback.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const { counts } = makeFetchCounter({});
    const observed: ObservedHlsPlaylist[] = [];

    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse("https://cdn.test/page.html");
    rootSession.emitResponse("https://cdn.test/segment.ts");
    rootSession.emitResponse("https://cdn.test/poster.jpg");

    // Allow body fetch promises to settle even though none should be issued.
    await Promise.resolve();

    assert.equal(counts.size, 0, "no body fetches issued for non-.m3u8 URLs");
    assert.equal(observed.length, 0, "no callbacks fired for non-.m3u8 URLs");

    observer.dispose();
  });

  test("delivers a master playlist callback for a master manifest body", async () => {

    // Happy path: a .m3u8 URL whose body parses as a master playlist (`#EXT-X-STREAM-INF` present) must fire the callback with kind="master".
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const masterUrl = "https://cdn.test/master.m3u8";

    makeFetchCounter({ [masterUrl]: MASTER_BODY });

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(masterUrl);

    // Spin the microtask queue to let the async chromeFetch resolve and the classify dispatch complete.
    await new Promise((r) => setTimeout(r, 10));

    assert.equal(observed.length, 1, "master manifest fires exactly one callback");

    const first = observed[0];

    assert.ok(first, "callback captured");
    assert.equal(first.kind, "master", "kind classified as master");
    assert.equal(first.url, masterUrl, "URL forwarded verbatim");

    observer.dispose();
  });

  test("delivers a media playlist callback for a media manifest body", async () => {

    // Happy path: a .m3u8 URL whose body parses as a media playlist (`#EXTINF` present, no `#EXT-X-STREAM-INF`) must fire the callback with kind="media".
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const mediaUrl = "https://cdn.test/media.m3u8";

    makeFetchCounter({ [mediaUrl]: MEDIA_BODY });

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(mediaUrl);
    await new Promise((r) => setTimeout(r, 10));

    assert.equal(observed.length, 1, "media manifest fires exactly one callback");

    const first = observed[0];

    assert.ok(first, "callback captured");
    assert.equal(first.kind, "media", "kind classified as media");

    observer.dispose();
  });

  test("skips responses whose body classifies as unknown (no HLS directives)", async () => {

    // Boundary: a .m3u8 URL whose body has no recognizable HLS directives (e.g., the CDN served an error page with HTML body and .m3u8-extension URL) must not
    // fire the callback. The probe gate at classifyHlsPlaylist() is the authority here.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const junkUrl = "https://cdn.test/error.m3u8";

    makeFetchCounter({ [junkUrl]: UNKNOWN_BODY });

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(junkUrl);
    await new Promise((r) => setTimeout(r, 10));

    assert.equal(observed.length, 0, "unknown body produces no callback");

    observer.dispose();
  });

  test("deduplicates per URL: duplicate observations of the same URL fire the callback exactly once", async () => {

    // The dedup contract that motivates this module's existence as its own layer. hls.js inside an OOPIF polls its chunklist every ~2 seconds; without dedup we
    // would fire the callback once per poll, wasting consumer-side bookkeeping and re-classifying identical bodies. The first observation of a URL triggers the
    // full pipeline; subsequent observations of the same URL are silently dropped.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const chunklistUrl = "https://cdn.test/chunklist.m3u8";

    const { counts } = makeFetchCounter({ [chunklistUrl]: MEDIA_BODY });

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(chunklistUrl);
    rootSession.emitResponse(chunklistUrl);
    rootSession.emitResponse(chunklistUrl);
    rootSession.emitResponse(chunklistUrl);

    await new Promise((r) => setTimeout(r, 20));

    assert.equal(observed.length, 1, "duplicate URL observations fire the callback exactly once");
    assert.equal(counts.get(chunklistUrl), 1, "duplicate URL observations issue exactly one body fetch");

    observer.dispose();
  });

  test("reports a refused .m3u8 through onRefused with its sequence and status, and never fetches it", async () => {

    // A playlist the server refused carries nothing to classify, so it is reported in place of the body fetch: the consumer reads its wire-arrival sequence and
    // the status, no fetch goes out, and no playlist is delivered for it.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const refusedUrl = "https://cdn.test/refused.m3u8?token=corrupted";
    const { counts } = makeFetchCounter({ [refusedUrl]: MASTER_BODY });
    const observed: ObservedHlsPlaylist[] = [];
    const refusals: ObservedHlsRefusal[] = [];

    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); },
      onRefused: (r): void => { refusals.push(r); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(refusedUrl, undefined, 403);

    await new Promise((r) => setTimeout(r, 20));

    assert.deepEqual(refusals, [{ sequence: 1, status: 403, url: refusedUrl }], "the refusal is reported once with its sequence and status");
    assert.equal(counts.get(refusedUrl), undefined, "no body fetch goes out for a refused playlist");
    assert.equal(observed.length, 0, "and no playlist is delivered for it");
    assert.equal(observer.currentSequence(), 1, "the refusal took the wire-arrival ordinal");

    observer.dispose();
  });

  test("fetches a refused URL served afterward as any other, and the dedup still applies to it", async () => {

    // A refused URL is kept out of the dedup set, so the same URL requested again after a page reload, and served this time, is fetched and delivered with the
    // next ordinal; a further observation of the served URL is then deduplicated as any other.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const playlistUrl = "https://cdn.test/master.m3u8?token=signed";
    const { counts } = makeFetchCounter({ [playlistUrl]: MASTER_BODY });
    const observed: ObservedHlsPlaylist[] = [];
    const refusals: ObservedHlsRefusal[] = [];

    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); },
      onRefused: (r): void => { refusals.push(r); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(playlistUrl, undefined, 403);
    rootSession.emitResponse(playlistUrl);
    rootSession.emitResponse(playlistUrl);

    await new Promise((r) => setTimeout(r, 20));

    assert.equal(refusals.length, 1, "the refused response is reported");
    assert.equal(counts.get(playlistUrl), 1, "the served URL is fetched once, its repeat deduplicated");
    assert.equal(observed.length, 1, "the served URL is delivered once");
    assert.equal(observed[0]?.sequence, 2, "with the ordinal after the refusal's");

    observer.dispose();
  });

  test("treats two tokenized URLs to the same playlist as distinct (full-URL key, not pathname)", async () => {

    // Boundary: dedup keys on the full URL including query string. Two requests to the same logical playlist but with different signed-token query strings are
    // observed as distinct because the body returned could differ (e.g., a refresh after a token expired returns a new chunklist with newer segments). This is
    // intentional: the consumer of this module decides whether to collapse them at the URL-canonicalization layer.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const urlA = "https://cdn.test/master.m3u8?token=alpha";
    const urlB = "https://cdn.test/master.m3u8?token=beta";

    makeFetchCounter({ [urlA]: MASTER_BODY, [urlB]: MASTER_BODY });

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(urlA);
    rootSession.emitResponse(urlB);

    await new Promise((r) => setTimeout(r, 20));

    assert.equal(observed.length, 2, "differently-tokenized URLs each fire a callback");

    observer.dispose();
  });

  test("delivers no playlist when the body-fetch bound lapses with the body still open", async () => {

    /* A manifest whose headers arrive and whose body then stalls must end at the observer's own bound rather than holding the observation open for the life of
     * the tab. The bound has to span the text() read for that to happen, which is what this row drives: the stub errors its body only when the request's signal
     * aborts, so a bound cancelled at header arrival would leave the read pending and this row waiting.
     */
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const url = "https://cdn.test/stalled.m3u8";
    const clock = new TestClock();

    mock.method(globalThis, "fetch", async (_url: string | URL, init?: RequestInit): Promise<Response> => pendingBodyFetch(init));

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      clock,
      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(url);

    assert.equal(clock.pending, 1, "the body-fetch bound is armed on the clock the options carry");
    assert.deepEqual(clock.requested, [MANIFEST_BODY_FETCH_TIMEOUT], "and it waits the manifest body fetch's own window");

    // Let the headers land and the body read begin, so the advance below lapses a bound that is spanning an open body rather than an unstarted request.
    await settle();

    clock.advance(MANIFEST_BODY_FETCH_TIMEOUT);

    await settle();

    assert.equal(observed.length, 0, "a body the bound abandoned delivers no playlist");
    assert.equal(clock.pending, 0, "and the bound was cancelled rather than left armed");

    observer.dispose();
  });

  test("does not fire the callback for a response that arrives after dispose", async () => {

    // Race-safety contract: a response in flight (chromeFetch issued) may resolve after the observer is disposed. The disposed flag inside the body-fetch path
    // gates the callback to prevent ghost deliveries after teardown.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const url = "https://cdn.test/race.m3u8";

    // Slow-fetch mock: hold the response until we manually resolve, so the test can dispose between observation and resolution.
    let resolveFetch!: (response: Response) => void;
    const pending = new Promise<Response>((resolve) => { resolveFetch = resolve; });

    mock.method(globalThis, "fetch", async (): Promise<Response> => pending);

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(url);

    // Dispose while the fetch is still pending.
    observer.dispose();

    // Now resolve the fetch. The disposed guard inside the body-fetch path must drop the response.
    resolveFetch(new Response(MASTER_BODY, { status: 200 }));

    await new Promise((r) => setTimeout(r, 20));

    assert.equal(observed.length, 0, "post-dispose response is not delivered");
  });

  test("dispose() can be called more than once - a second call is a safe no-op", async () => {

    // Boundary: cleanup paths may invoke dispose from multiple code paths. Locking the no-op contract prevents double-disabling errors that would mask real bugs.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), { logCategory: "test:hls", onPlaylist: noop });

    assert.ok(observer, "observer installed");
    assert.doesNotThrow(() => {

      observer.dispose();
      observer.dispose();
    });
  });

  test("[Symbol.dispose] is wired and identical to dispose()", async () => {

    // Identity contract: dispose() and Symbol.dispose are the same function reference. Same expectation as on TabNetworkObserver; this is what makes the "using"
    // keyword work without behavioral surprises.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), { logCategory: "test:hls", onPlaylist: noop });

    assert.ok(observer, "observer installed");
    assert.equal(typeof observer[Symbol.dispose], "function", "Symbol.dispose hook present");
    assert.equal(observer[Symbol.dispose], observer.dispose, "Symbol.dispose is the same function reference as dispose");

    observer.dispose();
  });

  test("the using keyword triggers disposal at scope exit (normal path)", async () => {

    // End-to-end TC39 ERM contract: at scope exit, V8/Node invokes Symbol.dispose, which calls dispose(), which tears down the underlying tab observer. The
    // observable side effect is Network.disable on the root CDP session, propagated by the tab observer's own disposal path.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);

    {

      using observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), { logCategory: "test:hls", onPlaylist: noop });

      assert.ok(observer, "observer installed inside the using scope");
    }

    const networkDisable = rootSession.sent.find((c) => c.method === "Network.disable");

    assert.ok(networkDisable, "using-scope exit propagates Network.disable through to the root CDP session");
  });

  test("the using keyword triggers disposal even when the scope exits via thrown exception", async () => {

    // Exception-safety contract: TC39 ERM guarantees disposal on the throw path. Same expectation as on TabNetworkObserver - the HLS layer must propagate the
    // guarantee to its underlying observer.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);

    await assert.rejects(async () => {

      using observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), { logCategory: "test:hls", onPlaylist: noop });

      assert.ok(observer, "observer installed inside the using scope");

      throw new Error("simulated failure inside the using scope");
    }, /simulated failure/);

    const networkDisable = rootSession.sent.find((c) => c.method === "Network.disable");

    assert.ok(networkDisable, "throw-path scope exit still propagates Network.disable through to the root CDP session");
  });

  test("does not retry the body fetch when the first fetch fails (failed-fetch-no-retry dedup rule)", async () => {

    // The dedup design keeps a URL in seenUrls across both successful and failed fetches, so a transient network blip on the first observation does not trigger
    // an immediate retry on the next observation of the same URL. The interceptor timeout in the consumer is the safety net for genuinely missed manifests; the
    // alternative ("only add to seenUrls on success") would invite thrashing on a URL that fails repeatedly. This test locks the chosen semantics so a refactor
    // that flipped the order would fail here.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const url = "https://cdn.test/transient-fail.m3u8";

    // Empty map - all fetches return 404 from the mock.
    const { counts } = makeFetchCounter({});

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    // First observation: fetch returns 404, callback NOT fired, but URL is in seenUrls.
    rootSession.emitResponse(url);
    await new Promise((r) => setTimeout(r, 20));

    assert.equal(observed.length, 0, "404 fetch produces no callback");
    assert.equal(counts.get(url), 1, "first observation triggered exactly one fetch");

    // Second observation of the same URL: must NOT retry the fetch even though the first attempt failed.
    rootSession.emitResponse(url);
    await new Promise((r) => setTimeout(r, 20));

    assert.equal(observed.length, 0, "repeat observation still produces no callback");
    assert.equal(counts.get(url), 1, "repeat observation issues NO additional fetch (dedup gate held)");

    observer.dispose();
  });

  test("a master observation carries its declared child URLs resolved against the observed URL", async () => {

    // The master arm carries childUrls for the interceptor's membership judgment. The single-variant fixture's URI resolves relative to the observed master URL.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const masterUrl = "https://cdn.test/dir/master.m3u8";

    makeFetchCounter({ [masterUrl]: MASTER_BODY });

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(masterUrl);
    await new Promise((r) => setTimeout(r, 20));

    const first = observed[0];

    assert.ok(first, "callback captured");
    assert.ok(first.kind === "master", "kind classified as master");
    assert.deepEqual(first.childUrls, ["https://cdn.test/dir/variant.m3u8"], "the variant URI is resolved against the master URL");

    observer.dispose();
  });

  test("a media observation carries live=true for a sliding-window playlist and live=false for a VOD/ENDLIST playlist", async () => {

    // The media arm carries liveness, computed by isLiveMediaPlaylist. Both polarities are asserted: the bare media body is live, the VOD/ENDLIST body is not.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const liveUrl = "https://cdn.test/live.m3u8";
    const vodUrl = "https://cdn.test/vod.m3u8";

    makeFetchCounter({ [liveUrl]: MEDIA_BODY, [vodUrl]: MEDIA_VOD_BODY });

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    rootSession.emitResponse(liveUrl);
    rootSession.emitResponse(vodUrl);
    await new Promise((r) => setTimeout(r, 20));

    const live = observed.find((p) => p.url === liveUrl);
    const vod = observed.find((p) => p.url === vodUrl);

    assert.ok(live?.kind === "media", "live media delivered");
    assert.equal(live.live, true, "the sliding-window playlist is live");
    assert.ok(vod?.kind === "media", "vod media delivered");
    assert.equal(vod.live, false, "the VOD/ENDLIST playlist is not live");

    observer.dispose();
  });

  test("currentSequence() is 0 before any observation and tracks the wire-arrival ordinal in observation order", async () => {

    // Sequences start at 1, so currentSequence() is 0 before any observation. Two distinct URLs observed in order carry ordinals 1 and 2, and currentSequence
    // reflects the most recently assigned. The double in manifestInterceptor.test.ts mirrors this convention.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const urlOne = "https://cdn.test/one.m3u8";
    const urlTwo = "https://cdn.test/two.m3u8";

    makeFetchCounter({ [urlOne]: MASTER_BODY, [urlTwo]: MEDIA_BODY });

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");
    assert.equal(observer.currentSequence(), 0, "no observation yet, so currentSequence is 0");

    rootSession.emitResponse(urlOne);
    rootSession.emitResponse(urlTwo);
    await new Promise((r) => setTimeout(r, 20));

    assert.equal(observed.find((p) => p.url === urlOne)?.sequence, 1, "the first-observed URL carries wire-arrival ordinal 1");
    assert.equal(observed.find((p) => p.url === urlTwo)?.sequence, 2, "the second-observed URL carries wire-arrival ordinal 2");
    assert.equal(observer.currentSequence(), 2, "currentSequence tracks the most recently assigned ordinal");

    observer.dispose();
  });

  test("assigns wire-arrival sequences synchronously even when body fetches resolve out of order", async () => {

    // The sequence is assigned at the dedup gate, before the async body fetch, so a fetch that resolves late does not reorder the ordinals. The first-observed
    // URL's fetch is held until the second-observed URL has already delivered; the held URL then delivers last but still carries the lower ordinal.
    const connection = new FakeConnection();
    const rootSession = new FakeCdpSession(connection);
    const urlFirst = "https://cdn.test/first.m3u8";
    const urlSecond = "https://cdn.test/second.m3u8";

    let releaseFirst!: (response: Response) => void;
    const firstPending = new Promise<Response>((resolve) => { releaseFirst = resolve; });

    mock.method(globalThis, "fetch", async (input: string | URL): Promise<Response> => {

      const url = input.toString();

      if(url === urlFirst) {

        return firstPending;
      }

      return new Response(MEDIA_BODY, { status: 200 });
    });

    const observed: ObservedHlsPlaylist[] = [];
    const observer = await observeHlsPlaylists(makeFakeCdpPage(rootSession), {

      logCategory: "test:hls",
      onPlaylist: (p): void => { observed.push(p); }
    });

    assert.ok(observer, "observer installed");

    // Observe first, then second - fixing their wire-arrival ordinals (1 then 2) synchronously, before either fetch resolves.
    rootSession.emitResponse(urlFirst);
    rootSession.emitResponse(urlSecond);

    await new Promise((r) => setTimeout(r, 20));

    assert.equal(observed.length, 1, "only the second URL has delivered so far - its fetch resolved first");

    const secondDelivery = observed[0];

    assert.ok(secondDelivery, "the second URL's observation captured");
    assert.equal(secondDelivery.url, urlSecond, "the second-observed URL delivered first");
    assert.equal(secondDelivery.sequence, 2, "it carries wire-arrival ordinal 2, not a delivery-order 1");

    releaseFirst(new Response(MASTER_BODY, { status: 200 }));
    await new Promise((r) => setTimeout(r, 20));

    assert.equal(observed.length, 2, "the first URL delivers after its held fetch resolves");

    const firstDelivery = observed[1];

    assert.ok(firstDelivery, "the first URL's observation captured");
    assert.equal(firstDelivery.url, urlFirst, "the first-observed URL delivered second");
    assert.equal(firstDelivery.sequence, 1, "it carries wire-arrival ordinal 1 despite delivering last");

    observer.dispose();
  });
});
