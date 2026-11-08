/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tune-walk.test.ts: Integration coverage for a channel tune's walk over its sources on each route that starts one, over the assembled application. With no browser
 * adapter installed every attempt fails the same way, a setup failure the walk tries the next source on, so each row reads the walk through what a client and the
 * log see: with no list saved a route tries one source and writes no fallback line, and with a list it tries every source, one fallback line per source it moves
 * past, and answers the walk's last failure. The blocking HLS arm answers that failure's status, the MPEG-TS arm flushes its 200 and its headers before the walk
 * begins and closes with no data once it fails, and the placeholder arm's waiting request hears the failure the walk ended on, its next poll walking again from
 * the head. A channel with no eligible source is refused before anything registers. The ad-hoc route redirects a request for a stream already registered under
 * its key, answers a setup failure with its status, and writes its unexpected-error line only for a failure setup did not shape.
 *
 * Each row boots the app on a temporary data directory and reads its responses over HTTP, with the log's warn, error and debug methods counted. Outbound fetches
 * are refused for the suite's life, so nothing a tune reaches leaves the machine. The placeholder rows ready a synthetic preroll, which no reset undoes within a
 * process, so they run last.
 */
import { after, before, describe, test } from "node:test";
import { bootApp, createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { enablePredefinedChannels, getAllChannels } from "../../../src/config/userChannels.ts";
import { getChannelStreamId, setChannelStreamId, terminateStream } from "../../../src/streaming/lifecycle.ts";
import { getDemotionReasons, mutateServiceOrder } from "../../../src/config/services.ts";
import { getStreamCount, registerStream } from "../../../src/streaming/registry.ts";
import { makeSyntheticFmp4, makeSyntheticPrerollEncoder } from "../../../src/streaming/preroll.helpers.ts";
import { CONFIG } from "../../../src/config/index.ts";
import { LOG } from "../../../src/utils/index.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { generatePreroll } from "../../../src/streaming/preroll.ts";
import { makeRegistryEntry } from "../../../src/streaming/registry.helpers.ts";
import { snapshotStreamSettings } from "../../../src/config/streamSettings.ts";

// The channel every walking row tunes. With the rows' list saved its walk names its own website, then Hulu, then YouTube TV.
const CHANNEL = "abc";

// The list a walking row saves.
const LIST = [ "hulu", "yttv" ];

// The fetch the suite restores, and a loopback-only one in its place, so a row reaches the booted app and nothing else.
const realFetch = globalThis.fetch;

before(() => {

  globalThis.fetch = async (input: Parameters<typeof fetch>[0], init?: RequestInit): Promise<Response> => {

    const url = (input instanceof Request) ? input.url : String(input);

    if(!url.startsWith("http://127.0.0.1")) {

      throw new Error("The suite reaches no host but the booted app.");
    }

    return realFetch(input, init);
  };
});

after(() => {

  globalThis.fetch = realFetch;
});

/**
 * Counts the lines a row's routes log: the fallback warnings, the other warnings and the error lines, each by its format string.
 * @param t - The row's test context, which restores the log methods.
 * @returns Readers of the counted lines.
 */
function countLines(t: TestContext): { errors: () => string[]; fallbacks: () => number; warnings: () => string[] } {

  const warn = t.mock.method(LOG, "warn", () => undefined);
  const error = t.mock.method(LOG, "error", () => undefined);

  t.mock.method(LOG, "debug", () => undefined);

  const formats = (calls: { arguments: unknown[] }[]): string[] => calls.map((call) => String(call.arguments[0]));

  return {

    errors: (): string[] => formats(error.mock.calls),
    fallbacks: (): number => formats(warn.mock.calls).filter((format) => format === "Falling back to %s for %s: %s %s.").length,
    warnings: (): string[] => formats(warn.mock.calls).filter((format) => format !== "Falling back to %s for %s: %s %s.")
  };
}

/**
 * Boots the app on a fresh data directory, saving the walking rows' list when the row asks for one, and registers the list's reset.
 * @param ctx - The row's integration context.
 * @param withList - Whether the row saves the list.
 * @returns The booted app's URL builder.
 */
async function boot(ctx: Awaited<ReturnType<typeof createIntegrationContext>>, withList: boolean): Promise<(path: string) => string> {

  await initializePersistence(ctx);

  const { urlFor } = await bootApp(ctx);

  if(withList) {

    await mutateServiceOrder(LIST);

    ctx.registerCleanup(async () => {

      await mutateServiceOrder([]);
    });
  }

  return urlFor;
}

describe("a tune's walk on the blocking and MPEG-TS routes", () => {

  for(const withList of [ false, true ]) {

    const label = withList ? "with a list saved" : "with no list saved";
    const fallbacks = withList ? 2 : 0;

    test("the blocking HLS route " + label + " tries " + (withList ? "every source" : "its one source") + " and answers the walk's last failure", async (t) => {

      await using ctx = await createIntegrationContext();

      const urlFor = await boot(ctx, withList);
      const lines = countLines(t);
      const response = await fetch(urlFor("/hls/" + CHANNEL + "/stream.m3u8"), { redirect: "manual" });

      assert.equal(response.status, 500, "the client hears the walk's last failure");
      assert.equal(await response.text(), "Failed to start stream.");
      assert.equal(lines.fallbacks(), fallbacks, "one fallback line per source the walk moved past");
      assert.ok(!lines.errors().includes("Unexpected error during HLS stream setup: %s."), "and a setup failure is no unexpected error");
      assert.equal(getChannelStreamId(CHANNEL), undefined, "nothing is left registered under the channel");
      assert.equal(getStreamCount(), 0, "and no stream is left");
    });

    test("the MPEG-TS route " + label + " flushes its 200 and its headers before the walk, and closes with no data once it fails", async (t) => {

      await using ctx = await createIntegrationContext();

      const urlFor = await boot(ctx, withList);
      const lines = countLines(t);
      const response = await fetch(urlFor("/stream/" + CHANNEL), { redirect: "manual" });

      assert.equal(response.status, 200, "the headers were flushed before the walk's first attempt, so the walk's failure can carry no status");
      assert.equal(response.headers.get("cache-control"), "no-cache");
      assert.equal(response.headers.get("connection"), "close");
      assert.equal(response.headers.get("content-type"), "video/mpeg");
      assert.equal(response.headers.get("transfermode.dlna.org"), "Streaming");
      assert.equal((await response.arrayBuffer()).byteLength, 0, "and the connection closes with no data");
      assert.equal(lines.fallbacks(), fallbacks, "one fallback line per source the walk moved past");
      assert.deepEqual(lines.warnings(), ["MPEG-TS stream startup failed for %s: %s."], "and the route's own failure line, once");
      assert.equal(getChannelStreamId(CHANNEL), undefined, "nothing is left registered under the channel");
    });
  }

  test("a channel with no source the list holds is refused before anything registers, on each route", async () => {

    await using ctx = await createIntegrationContext();

    const urlFor = await boot(ctx, false);

    // ABC News has no website of its own, so a list naming none of its services leaves it no source to try.
    await enablePredefinedChannels(["abcnews"]);
    await mutateServiceOrder(["paramountplus"]);

    ctx.registerCleanup(async () => {

      await mutateServiceOrder([]);
    });

    assert.ok(getAllChannels()["abcnews"] === undefined, "precondition: the list leaves the channel out");

    for(const path of [ "/hls/abcnews/stream.m3u8", "/stream/abcnews" ]) {

      // eslint-disable-next-line no-await-in-loop -- each route is asked in turn, on the one booted app.
      const response = await fetch(urlFor(path), { redirect: "manual" });

      assert.equal(response.status, 404, path + " is refused");
      // eslint-disable-next-line no-await-in-loop -- the body is read before the next route is asked.
      assert.equal(await response.text(), "Channel not available.", path + " says why");
      assert.equal(getStreamCount(), 0, path + " registers nothing");
    }
  });
});

describe("a tune on the ad-hoc route", () => {

  // An unlisted site's URL, which no profile maps, so its tune is the one ad-hoc attempt.
  const AD_HOC_URL = "https://unlisted.example.test/live";

  test("a play request for a stream already registered under its key is redirected to that stream's playlist", async () => {

    await using ctx = await createIntegrationContext();

    const urlFor = await boot(ctx, false);

    // The route keys a play request by a hash of its URL and its options, so a stream registered under that key is the stream the request asks for.
    const key = "play-" + createHash("sha256").update(AD_HOC_URL + "\n\n\n\n").digest("hex").slice(0, 8);
    const entry = makeRegistryEntry({ info: { lastPlaylistRequest: Date.now(), storeKey: key } });

    registerStream(entry);
    setChannelStreamId(key, entry.id);
    ctx.registerCleanup(() => { terminateStream(entry.id, key, "test cleanup"); });

    const response = await fetch(urlFor("/play?url=" + encodeURIComponent(AD_HOC_URL)), { redirect: "manual" });

    assert.equal(response.status, 302, "the request is redirected");
    assert.equal(response.headers.get("location"), "/hls/" + key + "/stream.m3u8", "to the registered stream's playlist");
    assert.equal(getStreamCount(), 1, "and starts no stream of its own");
  });

  test("a play request whose tune fails answers the setup failure's status, writing no unexpected-error line", async (t) => {

    await using ctx = await createIntegrationContext();

    const urlFor = await boot(ctx, false);
    const lines = countLines(t);
    const response = await fetch(urlFor("/play?url=" + encodeURIComponent(AD_HOC_URL)), { redirect: "manual" });

    assert.equal(response.status, 500, "the client hears the setup failure's status");
    assert.equal(await response.text(), "Failed to start stream.");
    assert.ok(!lines.errors().includes("Unexpected error during ad-hoc stream setup: %s."), "and a setup failure is no unexpected error");
    assert.equal(getStreamCount(), 0, "and no stream is left");
  });

  test("a play request whose tune throws a failure setup did not shape answers 500 with one unexpected-error line", async (t) => {

    await using ctx = await createIntegrationContext();

    const urlFor = await boot(ctx, false);
    const error = t.mock.method(LOG, "error", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    // The warning a profile naming none writes throws here, a failure setup does not shape, so it reaches the route as an unexpected one.
    t.mock.method(LOG, "warn", (format: string): void => {

      if(format === "Unknown profile override '%s', using resolved profile.") {

        throw new Error("The warning refused.");
      }
    });

    const response = await fetch(urlFor("/play?url=" + encodeURIComponent(AD_HOC_URL) + "&profile=noSuchProfile"), { redirect: "manual" });
    const unexpected = error.mock.calls.filter((call) => call.arguments[0] === "Unexpected error during ad-hoc stream setup: %s.");

    assert.equal(response.status, 500, "the client hears a 500");
    assert.equal(await response.text(), "Internal server error.", "which says nothing of the failure");
    assert.equal(unexpected.length, 1, "and the route writes one unexpected-error line");
    assert.equal(getStreamCount(), 0, "and no stream is left");
  });
});

describe("a tune's walk on the placeholder route", () => {

  before(async () => {

    await generatePreroll(snapshotStreamSettings(CONFIG), makeSyntheticPrerollEncoder({ output: makeSyntheticFmp4([ 2, 2, 2, 2, 2, 2 ]) }));
  });

  for(const withList of [ false, true ]) {

    const label = withList ? "with a list saved" : "with no list saved";

    test("the placeholder route " + label + " walks behind the waiting request, which hears the failure the walk ended on", async (t) => {

      await using ctx = await createIntegrationContext();

      const urlFor = await boot(ctx, withList);
      const lines = countLines(t);
      const response = await fetch(urlFor("/hls/" + CHANNEL + "/stream.m3u8"), { redirect: "manual" });

      assert.equal(response.status, 500, "the waiting request hears the walk's last failure");
      assert.equal(await response.text(), "Failed to start stream.");
      assert.equal(lines.fallbacks(), withList ? 2 : 0, "one fallback line per source the walk moved past");
      assert.deepEqual(lines.warnings(), ["Stream setup failed for %s: %s."], "and the stream's failure line, once at the walk's end");
      assert.equal(getChannelStreamId(CHANNEL), undefined, "nothing is left registered under the channel");
    });
  }

  test("the placeholder route polled again after a failed walk walks again from the head, with every source failed recently", async (t) => {

    await using ctx = await createIntegrationContext();

    const urlFor = await boot(ctx, true);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "error", () => undefined);

    const answers: string[] = [];

    for(const poll of [ "first", "second" ]) {

      // eslint-disable-next-line no-await-in-loop -- each poll is made once the one before it has been answered, as a client polls.
      const response = await fetch(urlFor("/hls/" + CHANNEL + "/stream.m3u8"), { redirect: "manual" });

      // eslint-disable-next-line no-await-in-loop -- the body is read before the next poll is made.
      answers.push(poll + " " + String(response.status) + " " + (await response.text()));
    }

    // The source each fallback line moves past, read off the line's arguments in order.
    const movedPast = warn.mock.calls.filter((call) => call.arguments[0] === "Falling back to %s for %s: %s %s.").map((call) => call.arguments[3]);

    assert.deepEqual(answers, [ "first 500 Failed to start stream.", "second 500 Failed to start stream." ], "each poll hears the failure its walk ended on");
    assert.deepEqual(movedPast, [ "ABC.com", "Hulu", "ABC.com", "Hulu" ], "the second poll walks again, moving past the head first as the first poll's walk did");
    assert.deepEqual([ CHANNEL, "abc-hulu", "abc-yttv" ].map((sourceKey) => getDemotionReasons(sourceKey)),
      [ ["failedRecently"], ["failedRecently"], ["failedRecently"] ], "though every source the walks tried failed recently, the demoted part keeping its rank order");
    assert.equal(getChannelStreamId(CHANNEL), undefined, "and nothing is left registered under the channel");
  });
});
