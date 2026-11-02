/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streams.test.ts: HTTP-level integration coverage for the stream-management routes (src/routes/streams.ts). GET /streams projects the live registry into a JSON
 * row per stream; DELETE /streams/:id routes through the authoritative terminateStream() and returns the success envelope. The registry is the single source of
 * truth these routes read, so we seed it directly with makeRegistryEntry + registerStream (the same synthetic-stream pattern test/e2e/streaming/lifecycle.test.ts
 * uses) rather than launching a real capture.
 *
 * The projection's default-fill path is the detail this suite exists to assert: a freshly registered stream has never emitted a status, so getStreamStatus() returns
 * undefined and every status-derived field must fall back through its ?? default (health "healthy", clientCount 0, clients [], escalationLevel 0, logoUrl "",
 * recoveryAttempts 0, showName ""). The 400 (NaN id) and 404 (missing id) DELETE branches are asserted by the cross-tree envelope sweep in
 * routes/error-envelope.test.ts; this suite adds the populated GET projection and the DELETE success path those do not exercise. GET /streams/status is read for
 * its first frame, the snapshot, carrying the login checks in progress.
 */
import { bootApp, createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { registerStream, unregisterStream } from "../../../src/streaming/registry.ts";
import { renderLoginCheck, reportLoginCheck } from "../../../src/routes/root/loginAlert.ts";
import assert from "node:assert/strict";
import { makeRegistryEntry } from "../../../src/streaming/registry.helpers.ts";

interface StreamRow {

  channel: string | null;
  clientCount: number;
  clients: unknown[];
  duration: number;
  escalationLevel: number;
  health: string;
  id: number;
  logoUrl: string;
  recoveryAttempts: number;
  showName: string;
  startTime: string;
  url: string;
}

interface StreamsResponse {

  count: number;
  limit: number;
  streams: StreamRow[];
}

describe("GET /streams - populated projection", () => {

  test("projects a registered stream with every status-derived field defaulted when no status has been emitted", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    // Seed the entry sixty-five seconds in the past so the row's duration and ISO start both carry a value the epoch math has to have got right, rather than the
    // zero a fresh entry would report either way.
    const entry = makeRegistryEntry({ channelName: "abc", startTime: Date.now() - 65000, url: "https://origin.test/abc.m3u8" });

    registerStream(entry);

    try {

      const response = await fetch(urlFor("/streams"));

      assert.equal(response.status, 200, "the streams listing responds 200");

      const body = await response.json() as StreamsResponse;

      assert.equal(body.count, 1, "the registered stream is counted");
      assert.equal(body.streams.length, 1, "one row is projected");

      const [row] = body.streams;

      assert.ok(row, "the projected row is present");
      assert.equal(row.id, entry.id, "the row carries the registry id");
      assert.equal(row.channel, "abc", "the row carries the channel name");
      assert.equal(row.url, "https://origin.test/abc.m3u8", "the row carries the source url");

      // The default-fill path: with no status emitted, getStreamStatus() is undefined and each field must resolve to its ?? default. A regression that dropped
      // any default (for example, reading an undefined status field straight into the response) would surface here as an undefined or missing field.
      assert.equal(row.clientCount, 0, "clientCount defaults to 0");
      assert.deepEqual(row.clients, [], "clients defaults to an empty array");
      assert.equal(row.escalationLevel, 0, "escalationLevel defaults to 0");
      assert.equal(row.health, "healthy", "health defaults to healthy");
      assert.equal(row.logoUrl, "", "logoUrl defaults to an empty string");
      assert.equal(row.recoveryAttempts, 0, "recoveryAttempts defaults to 0");
      assert.equal(row.showName, "", "showName defaults to an empty string");
      assert.equal(row.startTime, new Date(entry.startTime).toISOString(), "startTime is the entry's instant in ISO form");

      // The e2e tier runs on real time, so the window absorbs the request's own latency around the sixty-five seconds the entry was seeded with.
      assert.ok((row.duration >= 63) && (row.duration <= 67), "duration is whole seconds since the entry's start");
    } finally {

      unregisterStream(entry.id);
    }
  });
});

describe("GET /streams/status - the snapshot", () => {

  test("the snapshot a connecting client receives carries the Checking views of the login checks in progress", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const controller = new AbortController();

    // The check is reported through the login alert module the booted app composes its snapshot from, and answered once the row ends, so nothing after it
    // finds the check in progress.
    reportLoginCheck({ service: "fios", state: "checking" });

    try {

      const response = await fetch(urlFor("/streams/status"), { signal: controller.signal });
      const reader = response.body?.getReader();

      assert.ok(reader, "the status stream has a readable body");

      // The snapshot is the first frame the stream sends, so the row reads until that frame's data line has ended.
      const decoder = new TextDecoder();
      const marker = "event: snapshot\ndata: ";

      let buffer = "";

      while(!buffer.includes(marker) || !buffer.slice(buffer.indexOf(marker)).includes("\n\n")) {

        // eslint-disable-next-line no-await-in-loop
        const chunk = await reader.read();

        assert.equal(chunk.done, false, "the stream sends its snapshot before it ends");

        buffer += decoder.decode(chunk.value, { stream: true });
      }

      const frame = buffer.slice(buffer.indexOf(marker) + marker.length);
      const snapshot = JSON.parse(frame.slice(0, frame.indexOf("\n\n"))) as { loginChecks?: unknown[] };

      assert.deepEqual(snapshot.loginChecks, [renderLoginCheck({ service: "fios", state: "checking" })], "the snapshot carries the check's Checking view");
    } finally {

      controller.abort();
      reportLoginCheck({ service: "fios", state: "confirmed" });
    }
  });
});

describe("DELETE /streams/:id - success path", () => {

  test("terminates a registered stream, returns the success envelope, and removes it from the listing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const entry = makeRegistryEntry({ channelName: "nbc" });

    registerStream(entry);

    const response = await fetch(urlFor("/streams/" + String(entry.id)), { method: "DELETE" });

    assert.equal(response.status, 200, "deleting a live stream responds 200");

    // sendSuccess spreads the payload's data fields at the top level of the envelope (alongside success/message), so streamId is a top-level field, not nested.
    const body = await response.json() as { message: string; streamId: number; success: boolean };

    assert.equal(body.success, true, "the response carries the success envelope marker");
    assert.equal(body.streamId, entry.id, "the terminated stream id is echoed back");
    assert.equal(body.message, "Stream terminated.", "the success message is the documented copy");

    // terminateStream() is the authoritative cleanup path; a follow-up listing must no longer show the stream, proving the route unregistered it rather than just
    // replying success.
    const listing = await (await fetch(urlFor("/streams"))).json() as StreamsResponse;

    assert.equal(listing.streams.some((row) => row.id === entry.id), false, "the terminated stream no longer appears in the listing");
  });
});
