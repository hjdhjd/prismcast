/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * stream-refusals.test.ts: HTTP-level integration coverage for how the stream routes refuse a request with a sentence. A refusal's sentence can carry a channel's
 * name or a request's address, and a person can open a stream's address in a browser, so each refusal goes out as plain text the browser shows as written and
 * never draws as a page. The row reads refusals of the HLS route and the play route over the booted app, each by its status, its sentence and its type.
 */

import { bootApp, createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

// The type every refusal's sentence is answered with, as Express writes plain text: the type and the character set of the sentence's bytes.
const PLAIN_TEXT = "text/plain; charset=utf-8";

/**
 * A refusal as a client reads it: its status, its sentence and the type the answer declares.
 */
interface Refusal {

  readonly sentence: string;
  readonly status: number;
  readonly type: string;
}

describe("the stream routes' refusals", () => {

  test("an HLS playlist asked for a name no channel holds, a segment of a stream that is not running and a play request with no address each answer their " +
    "status and their sentence as plain text", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const refuse = async (path: string): Promise<Refusal> => {

      const response = await fetch(urlFor(path));

      return { sentence: await response.text(), status: response.status, type: response.headers.get("content-type") ?? "" };
    };

    assert.deepEqual(await refuse("/hls/no-such-channel/stream.m3u8"), { sentence: "Channel not found.", status: 404, type: PLAIN_TEXT },
      "a playlist for a name no channel holds is refused as plain text");
    assert.deepEqual(await refuse("/hls/no-such-channel/segment0.m4s"), { sentence: "Stream not found.", status: 404, type: PLAIN_TEXT },
      "a segment of a stream that is not running is refused as plain text");
    assert.deepEqual(await refuse("/play"), { sentence: "The url query parameter is required.", status: 400, type: PLAIN_TEXT },
      "a play request with no address is refused as plain text");
  });
});
