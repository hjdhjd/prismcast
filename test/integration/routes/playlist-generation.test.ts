/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * playlist-generation.test.ts: HTTP-level integration coverage for the M3U playlist endpoint. The unit tier (routes/endpoints/playlist.test.ts) covers the playlist
 * generators and validation paths against a synthetic server with default predefined channels. This suite tests the live interaction with mutated channel
 * state - a user-set channelNumber surfacing in the playlist, the request-derived host prefixing the stream URLs, the canonical M3U structure (paired EXTINF
 * and URL lines), and the fallback option carried on every listed channel's own URL - confirming the runtime composition behaves as documented.
 *
 * Why integration coverage adds value: the playlist endpoint reads CONFIG.channels.disabledPredefined, the tag registry, the resolved channel map, and applies
 * filter/sort transformations. A regression where any of those layers stops being read correctly would still pass the unit tier but produce a wrong playlist
 * for users. This suite stresses the cross-layer composition.
 */

import { afterEach, describe, test } from "node:test";
import { bootApp, createIntegrationContext, initializePersistence, writePersistedJson } from "../../helpers/integration.helpers.ts";
import assert from "node:assert/strict";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { promoteSource } from "../../../src/config/channels/store/storedSources.ts";
import { setServiceOrder } from "../../../src/config/services/services.ts";

describe("GET /playlist?service= - the source the next tune tries first", () => {

  afterEach(() => {

    setServiceOrder([]);
  });

  /**
   * Fetches the playlist for a service filter.
   * @param urlFor - The booted app's URL builder.
   * @param service - The filter's value.
   * @returns The channel keys its stream URLs name.
   */
  async function playlistKeys(urlFor: (route: string) => string, service: string): Promise<string[]> {

    const body = await (await fetch(urlFor("/playlist?service=" + service))).text();

    return Array.from(body.matchAll(/\/hls\/([^/]+)\/stream\.m3u8/g)).map((match) => match[1] ?? "");
  }

  test("a saved filter on a channel website's own tag keeps its channels", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const keys = await playlistKeys(urlFor, "usa");

    assert.equal(keys.includes("e"), true, "the first source's own tag still answers");
  });

  test("the Channel Website filter also finds a channel's own website on a tagged domain", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const keys = await playlistKeys(urlFor, "direct");

    assert.equal(keys.includes("e"), true, "the first source's list tag answers");
    assert.equal(keys.includes("abc"), true, "an untagged own website still answers");
    assert.equal(keys.includes("amcthrillers"), false, "a channel on a service does not");
  });

  test("the filter reads the first source and not the canonical", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateChannels((data) => { promoteSource(data, "cnn", "cnn-yttv"); });

    assert.equal((await playlistKeys(urlFor, "yttv")).includes("cnn"), true, "the channel's first source is on the filter's service");
    assert.equal((await playlistKeys(urlFor, "direct")).includes("cnn"), false, "its own website is no longer first");
  });

  test("a chosen list moves the first source the filter reads", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    setServiceOrder([ "yttv", "direct" ]);

    assert.equal((await playlistKeys(urlFor, "yttv")).includes("cnn"), true, "the list's first service leads the channel");
  });
});

describe("GET /playlist?fallback=off - each listed channel's own stream URL carries the option", () => {

  afterEach(() => {

    setServiceOrder([]);
  });

  /**
   * Fetches a playlist and pairs each channel-id with the stream URL listed under it.
   * @param urlFor - The booted app's URL builder.
   * @param query - The playlist's query string.
   * @returns The channel-id and stream URL of each listed channel, in playlist order.
   */
  async function playlistEntries(urlFor: (route: string) => string, query: string): Promise<{ id: string; url: string }[]> {

    const body = await (await fetch(urlFor("/playlist" + query))).text();

    return Array.from(body.matchAll(/channel-id="([^"]+)".*\n([^\n]+)/g), (match) => ({ id: match[1] ?? "", url: match[2] ?? "" }));
  }

  test("every listed channel's stream URL is its own with the option, its channel-id the channel key, and a playlist without the option carries none",
    async () => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const { urlFor } = await bootApp(ctx);

      setServiceOrder([ "yttv", "direct" ]);

      const optioned = await playlistEntries(urlFor, "?fallback=off");

      assert.ok(optioned.some(({ id }) => id === "cnn"), "precondition: the playlist lists a channel whose first source is a service");
      assert.ok(optioned.every(({ id, url }) => url === urlFor("/hls/" + id + "/stream.m3u8?fallback=off")), "each URL is the channel's own with the option");
      assert.ok((await playlistEntries(urlFor, "")).every(({ id, url }) => url === urlFor("/hls/" + id + "/stream.m3u8")), "and without the option none carries it");
    });

  test("a filtered playlist with the option lists the filter's own channels for each shape: a service, a tag, each left out, and a service with a tag", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    setServiceOrder([ "yttv", "direct" ]);

    const unfiltered = await playlistEntries(urlFor, "?fallback=off");

    for(const query of [ "", "?service=yttv", "?service=-yttv", "?tag=news", "?tag=-news", "?service=yttv&tag=news" ]) {

      // eslint-disable-next-line no-await-in-loop -- each filter shape is read in turn, on the one booted app.
      const plain = (await playlistEntries(urlFor, query)).map(({ id }) => id);
      // eslint-disable-next-line no-await-in-loop -- the optioned playlist is read beside the plain one.
      const optioned = (await playlistEntries(urlFor, query + (query ? "&" : "?") + "fallback=off")).map(({ id }) => id);

      assert.deepEqual(optioned, plain, (query || "no filter") + " lists the same channels with the option");
      assert.ok((query === "") || ((optioned.length > 0) && (optioned.length < unfiltered.length)), (query || "no filter") + " lists some channels and not all");
    }
  });
});

describe("GET /playlist - integration with mutated state", () => {

  test("a user-set channelNumber on a canonical surfaces in the M3U playlist", async () => {

    /* The user sets channelNumber=7 on abc; the playlist's EXTINF line for abc must carry channel-number="7". The wire format is M3U; we assert
     * via substring that the number appears in the playlist body.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7 };
    });

    const response = await fetch(urlFor("/playlist"));

    assert.equal(response.status, 200);

    const body = await response.text();

    /* The user's channelNumber should appear in the abc EXTINF line. The M3U attribute key is channel-number per Channels DVR's M3U conventions. We scope the
     * assertion to the abc line so a channel-number on a different channel doesn't accidentally pass.
     */
    const abcLine = body.split("\n").find((l) => l.includes("ABC") && l.startsWith("#EXTINF"));

    assert.ok(abcLine, "the abc EXTINF line should be present");
    assert.match(abcLine, /channel-number="7"/, "the user-set channelNumber 7 should surface in the EXTINF line");
  });

  test("a tag holding a space filters the playlist as the hint encodes it: its channel listed by the tag and left out by the tag's exclusion", async () => {

    /* The playlist address hint encodes a tag's space, which the query parser decodes back, so the route matches the tag as the registry holds it. The exclusion
     * is read by its status and its channels as well as by the tagged one's absence, so a filter the route refuses never reads as a channel left out.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { tags: ["Synthetic Tag"] };
      data.tagRegistry = { deletedTags: [], tags: ["Synthetic Tag"] };
    });

    const playlistFor = async (query: string): Promise<{ keys: string[]; status: number }> => {

      const response = await fetch(urlFor("/playlist" + query));
      const body = await response.text();

      return { keys: Array.from(body.matchAll(/\/hls\/([^/]+)\/stream\.m3u8/g), (match) => match[1] ?? ""), status: response.status };
    };

    const included = await playlistFor("?tag=Synthetic%20Tag");
    const excluded = await playlistFor("?tag=-Synthetic%20Tag");

    assert.equal(included.status, 200, "the tag's filter answers a playlist");
    assert.deepEqual(included.keys, ["abc"], "which lists the tagged channel alone");
    assert.equal(excluded.status, 200, "the tag's exclusion answers a playlist");
    assert.ok((excluded.keys.length > 0) && !excluded.keys.includes("abc"), "which lists the other channels and leaves the tagged one out");
  });

  test("a channel whose stored key holds a space lists its channel-id and its stream URL with the key as stored", async () => {

    /* The channels file takes a key as stored, whatever its form, and the playlist writes it into the channel's stream URL byte for byte, as it writes the
     * channel-id, so the address Channels DVR holds for the channel names the key exactly as the file does.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "channels.json", { "a b": { name: "Synthetic Spaced", url: "https://www.example.test/live" }, schemaVersion: 6 });
    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const body = await (await fetch(urlFor("/playlist"))).text();
    const entry = Array.from(body.matchAll(/channel-id="([^"]+)".*\n([^\n]+)/g), (match) => ({ id: match[1] ?? "", url: match[2] ?? "" }))
      .find(({ id }) => id === "a b");

    assert.equal(entry?.url, urlFor("/hls/a b/stream.m3u8"), "the stream URL names the key as stored");
  });

  test("the playlist URL prefix uses the request-derived host (not a hardcoded value)", async () => {

    /* resolveBaseUrl in playlist.ts derives the URL prefix from req.protocol + Host header (or X-Forwarded-Host). Listening on an ephemeral port, the playlist
     * URLs should reference 127.0.0.1:<port> matching urlFor's composition. A regression that hardcoded the host (or read from a stale config) would surface
     * here as URL prefix mismatch.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { port, urlFor } = await bootApp(ctx);

    const body = await (await fetch(urlFor("/playlist"))).text();
    const expectedPrefix = "http://127.0.0.1:" + String(port) + "/hls/";

    assert.match(body, new RegExp(expectedPrefix.replace(/\./g, "\\.")), "playlist URLs should reference the actual listener address");
  });

  test("the playlist passes the canonical M3U structure (EXTM3U header, paired EXTINF and URL lines)", async () => {

    /* Structural integrity: the playlist must start with #EXTM3U and have one URL line per #EXTINF line. A regression that produces unpaired lines would
     * break clients that consume the M3U strictly.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const body = await (await fetch(urlFor("/playlist"))).text();

    assert.match(body, /^#EXTM3U/, "playlist starts with EXTM3U header");

    const extinfCount = (body.match(/^#EXTINF:/gm) ?? []).length;
    const urlCount = (body.match(/^http/gm) ?? []).length;

    assert.equal(urlCount, extinfCount, "every EXTINF line must be paired with one URL line");
    assert.ok(extinfCount > 0, "at least one channel should be in the playlist (predefined defaults are non-empty)");
  });
});
