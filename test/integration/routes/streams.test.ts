/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streams.test.ts: HTTP-level integration coverage for the stream-management routes (src/routes/endpoints/streams.ts). GET /streams projects the live registry into a
 * JSON row per stream; DELETE /streams/:id routes through the authoritative terminateStream() and returns the success envelope. The registry is the single source of
 * truth these routes read, so we seed it directly with makeRegistryEntry + registerStream (the same synthetic-stream pattern test/integration/streaming/lifecycle.test.ts
 * uses) rather than launching a real capture.
 *
 * The projection's default-fill path is the detail this suite exists to assert: a freshly registered stream has never emitted a status, so getStreamStatus() returns
 * undefined and every status-derived field must fall back through its ?? default (health "healthy", clientCount 0, clients [], escalationLevel 0, logoUrl "",
 * recoveryAttempts 0, showName ""). The 400 (NaN id) and 404 (missing id) DELETE branches are asserted by the cross-tree envelope sweep in
 * routes/error-envelope.test.ts; this suite adds the populated GET projection and the DELETE success path those do not exercise. GET /streams/status is read for
 * its first frame, the snapshot, carrying the login checks in progress, and for the Overview's facts its snapshot carries and its later events keep current, and
 * the system status timer is read on a test clock while pages hold the stream.
 */

import { bootApp, createIntegrationContext, initializePersistence, postJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { getChannelListing, isVisibleChannel } from "../../../src/config/channels/userChannels.ts";
import { installOverviewFactsBridge, refreshOverviewFacts } from "../../../src/routes/root/overview/overviewFacts.ts";
import { registerStream, unregisterStream } from "../../../src/streaming/registry.ts";
import { renderLoginCheck, reportLoginCheck } from "../../../src/routes/root/loginAlert.ts";
import type { AddressInfo } from "node:net";
import type { OverviewFacts } from "../../../src/routes/root/overview/overviewFacts.shared.ts";
import type { Server } from "node:http";
import type { SnapshotEvent } from "../../../src/routes/endpoints/streams.shared.ts";
import type { SystemStatus } from "../../../src/streaming/statusEmitter.shared.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { closeServer } from "../../../src/testing.helpers.ts";
import express from "express";
import { makeRegistryEntry } from "../../../src/streaming/registry.helpers.ts";
import { setChannelsWriteObserver } from "../../../src/config/channels/store/loadedChannels.ts";
import { setConfigurationWriteObserver } from "../../../src/config/settings/configuration.ts";
import { setupStreamsEndpoint } from "../../../src/routes/endpoints/streams.ts";
import { systemClock } from "homebridge-plugin-utils";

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

// One frame of a status stream: the event it names and its data, parsed.
interface StatusFrame {

  data: unknown;
  event: string;
}

/**
 * Reads a status stream's frames as they arrive, each by the event its frame names and its data parsed, in the order the stream sends them.
 * @param response - The status stream's response.
 * @returns The frames, ending when the stream does.
 */
async function *readStatusFrames(response: Response): AsyncGenerator<StatusFrame> {

  const reader = response.body?.getReader();

  assert.ok(reader, "the status stream has a readable body");

  const decoder = new TextDecoder();

  let buffer = "";

  for(;;) {

    const end = buffer.indexOf("\n\n");

    // A frame ends at its blank line, and one that names no event or carries no data, as a heartbeat does, is no event the rows read.
    if(end >= 0) {

      const frame = buffer.slice(0, end);
      const event = /^event: (.*)$/m.exec(frame)?.[1];
      const data = /^data: (.*)$/m.exec(frame)?.[1];

      buffer = buffer.slice(end + 2);

      if((event !== undefined) && data) {

        yield { data: JSON.parse(data), event };
      }

      continue;
    }

    // eslint-disable-next-line no-await-in-loop
    const chunk = await reader.read();

    if(chunk.done) {

      return;
    }

    buffer += decoder.decode(chunk.value, { stream: true });
  }
}

/**
 * Reads frames until one names the event asked for, passing over the frames ahead of it.
 * @param frames - The stream's frames.
 * @param event - The event to read.
 * @returns The event's data.
 */
async function nextEvent(frames: AsyncGenerator<StatusFrame>, event: string): Promise<unknown> {

  for(;;) {

    // eslint-disable-next-line no-await-in-loop
    const next = await frames.next();

    if(next.done === true) {

      assert.fail("The status stream ended before it sent a " + event + " event.");
    }

    if(next.value.event === event) {

      return next.value.data;
    }
  }
}

describe("GET /streams - populated projection", () => {

  test("projects a registered stream with every status-derived field defaulted when no status has been emitted", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    // Seed the entry sixty-five seconds in the past on the system clock's wall time and its monotonic reading alike, so the row's duration and ISO start each
    // carry a value the math has to have got right, rather than the zero a fresh entry would report either way.
    const entry = makeRegistryEntry({ channelName: "abc", startMonotonic: systemClock.monotonic() - 65000, startTime: Date.now() - 65000,
      url: "https://origin.test/abc.m3u8" });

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

      // The integration tier runs on real time, so the window absorbs the request's own latency around the sixty-five seconds the entry was seeded with.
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

describe("GET /streams/status - the Overview's facts", () => {

  test("a connecting page's snapshot carries the facts, and a predefined channel turned off reaches the open stream as a facts event with the new channel count",
    async () => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const app = await bootApp(ctx);

      // The booted app runs no composition root, so the row wires the facts as app.ts wires them, and leaves no observer refreshing them for the rows after it.
      const uninstall = installOverviewFactsBridge();

      setConfigurationWriteObserver(refreshOverviewFacts);
      setChannelsWriteObserver(refreshOverviewFacts);

      ctx.registerCleanup(() => {

        uninstall();
        setConfigurationWriteObserver(() => { /* No observer between rows. */ });
        setChannelsWriteObserver(() => { /* No observer between rows. */ });
      });

      // The playlist's own count of what it lists is what the facts' count stands for.
      const countPlaylist = async (): Promise<number> => (await (await fetch(app.urlFor("/playlist"))).text()).split("\n")
        .filter((line) => line.startsWith("#EXTINF")).length;
      const listed = await countPlaylist();
      const channel = getChannelListing().find((entry) => (entry.source === "predefined") && isVisibleChannel(entry));

      assert.ok(channel, "precondition: the playlist lists a predefined channel");

      // The bound ends the stream, and the row with it, if the event the row waits for never arrives.
      const controller = new AbortController();
      const response = await fetch(app.urlFor("/streams/status"), { signal: AbortSignal.any([ controller.signal, AbortSignal.timeout(10000) ]) });
      const frames = readStatusFrames(response);

      try {

        const snapshot = await nextEvent(frames, "snapshot") as SnapshotEvent;

        assert.equal(snapshot.overviewFacts.channels, listed, "the snapshot's facts count the channels the playlist lists");

        assert.equal((await postJson(app, "/config/channels/toggle-predefined", { enabled: false, key: channel.key })).status, 200,
          "precondition: the channel turns off");

        const facts = await nextEvent(frames, "overviewFacts") as OverviewFacts;

        assert.equal(facts.channels, listed - 1, "the facts event counts one channel fewer once the channel is off");
        assert.equal(await countPlaylist(), listed - 1, "and the playlist lists one channel fewer");
      } finally {

        controller.abort();

        // The disabled list lives in the running configuration, which outlives the context, so the row turns the channel back on.
        await postJson(app, "/config/channels/toggle-predefined", { enabled: true, key: channel.key });
      }
    });
});

describe("GET /streams/status - the system status timer", () => {

  test("while a page holds the status stream the system status is sent each minute, and the timer stops when the last page closes", async () => {

    /* The streams route arms its timer on the clock it is handed, so the row serves the route on a test clock and advances it a minute at a time. A stream
     * registered while the pages hold the stream announces no system status of its own, so the count the open page reads a minute later is the timer's send.
     * Each page holds its heartbeat on the same clock, so the clock's pending timers read the minute timer beside the heartbeats of the pages still open.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const clock = new TestClock();
    const app = express();

    setupStreamsEndpoint(app, clock);

    const server: Server = await new Promise((resolve) => {

      const listening = app.listen(0, "127.0.0.1", () => { resolve(listening); });
    });

    ctx.registerCleanup(async () => { await closeServer(server); });

    const url = "http://127.0.0.1:" + String((server.address() as AddressInfo).port) + "/streams/status";
    const first = new AbortController();
    const second = new AbortController();
    const frames = readStatusFrames(await fetch(url, { signal: AbortSignal.any([ first.signal, AbortSignal.timeout(10000) ]) }));
    const others = readStatusFrames(await fetch(url, { signal: AbortSignal.any([ second.signal, AbortSignal.timeout(10000) ]) }));
    const entry = makeRegistryEntry({ channelName: "abc" });

    // Waits until the clock holds the timers asked for, as the route's close of a page lands a moment after its request ends.
    const settle = async (pending: number): Promise<void> => {

      for(let tries = 0; (clock.pending !== pending) && (tries < 200); tries++) {

        // eslint-disable-next-line no-await-in-loop -- Each try waits for the server's own turn.
        await new Promise((resolve) => { setTimeout(resolve, 10); });
      }
    };

    await nextEvent(frames, "snapshot");
    await nextEvent(others, "snapshot");
    registerStream(entry);

    try {

      assert.equal(clock.requested.filter((ms) => ms === 60000).length, 1, "the pages share one minute timer");

      clock.advance(60000);

      assert.equal(((await nextEvent(frames, "systemStatusChanged")) as SystemStatus).streams.active, 1, "a minute on, the open page hears the current status");

      first.abort();
      await settle(2);

      assert.equal(clock.pending, 2, "with one page left, its heartbeat and the minute timer still run");

      second.abort();
      await settle(0);

      assert.equal(clock.pending, 0, "the timer stops with the last page");
    } finally {

      unregisterStream(entry.id);
      first.abort();
      second.abort();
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
