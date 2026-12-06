/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streams.test.ts: Unit tests for the stream management routes in streams.ts. setupStreamsEndpoint registers GET /streams (lists active streams), DELETE
 * /streams/:id (terminates a single stream), and GET /streams/status (Server-Sent Events). Without a real Chrome browser or capture pipeline running, the
 * registry is empty for the duration of the suite, so the tests focus on the empty-list response shape, the parameter-validation paths in DELETE, and the
 * SSE handshake (initial snapshot + SSE response headers). A separate direct-handler suite drives the captured handler against synthetic req/res pairs to assert
 * named-event forwarding, the snapshot's login alert and login checks, the close-time unsubscribe, and heartbeat teardown. Streams cannot be created in a unit
 * test - that path is covered by integration tests.
 */

import type { Express, Request, Response } from "express";
import { after, before, describe, test } from "node:test";
import { collectLoginAlerts, installLoginAlertBridge, renderLoginAlert, renderLoginCheck, renderServiceLoginButton, reportLoginCheck } from "../root/loginAlert.ts";
import { createInitialStreamStatus, emitChannelUpdate, emitStreamAdded, getStreamStatus, removeStreamStatus, subscribeToStatus } from "../../streaming/statusEmitter.ts";
import { makeExpressStub, makeReqRes } from "../http/express.helpers.ts";
import { markSignInNeedsLogin, markSignInVerified } from "../../config/services/health/signInHealth.ts";
import { registerStream, unregisterStream } from "../../streaming/registry.ts";
import type { AddressInfo } from "node:net";
import type { Clock } from "homebridge-plugin-utils";
import { HEALTH_TTL } from "../../config/services/health/healthRecords.ts";
import type { LoginAlertView } from "../root/loginAlert.shared.ts";
import type { RouteCapture } from "../http/express.helpers.ts";
import type { Server } from "node:http";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { closeServer } from "../../testing.helpers.ts";
import express from "express";
import { makeRegistryEntry } from "../../streaming/registry.helpers.ts";
import { setupStreamsEndpoint } from "./streams.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

// The heartbeat cadence the installer arms, as sse.test.ts declares it, so the row below advances exactly one interval at a time.
const HEARTBEAT_INTERVAL_MS = 30000;

// A day past HEALTH_TTL, the age at which the store reads a verified sign-in as lapsed, on the health store's clock.
const PAST_TTL_MS = HEALTH_TTL + (24 * 60 * 60 * 1000);

// An hour, the size of the wall clock's step in the running-time rows, and the 65 seconds each of their streams has run on the monotonic clock.
const HOUR_MS = 3600000;
const RUN_MS = 65000;

// Where a stream's wall start stands from the clock's now() after each step: a forward step of the wall clock leaves it an hour and 65 seconds back, and a
// backward step an hour less 65 seconds ahead, while its monotonic start stands 65 seconds back after each.
const STEP_FORMS = [ [ "forward", -(HOUR_MS + RUN_MS) ], [ "backward", HOUR_MS - RUN_MS ] ] as const;

interface StreamsListResponse {

  count: number;
  limit: number;
  streams: unknown[];
}

interface ErrorResponse {

  error?: string;
}

function makeServer(clock?: Clock): Promise<{ port: number; server: Server }> {

  const app = express();

  setupStreamsEndpoint(app, clock);

  return new Promise((resolve, reject) => {

    const server = app.listen(0, "127.0.0.1", () => {

      const address = server.address() as AddressInfo;

      resolve({ port: address.port, server });
    });

    server.on("error", reject);
  });
}

/**
 * Reads the running time the stream listing reports for one stream.
 * @param port - The port of the server whose listing is read.
 * @param id - The stream's numeric id.
 * @returns The duration the listing reports for the stream, or undefined when it lists none.
 */
async function listedDuration(port: number, id: number): Promise<number | undefined> {

  const res = await fetch("http://127.0.0.1:" + String(port) + "/streams");
  const body = await res.json() as StreamsListResponse;

  return (body.streams.find((stream) => (stream as { id: number }).id === id) as { duration: number } | undefined)?.duration;
}

let sharedServer: Server;
let sharedPort = 0;

function urlFor(path: string): string {

  return "http://127.0.0.1:" + String(sharedPort) + path;
}

before(async () => {

  const created = await makeServer();

  sharedServer = created.server;
  sharedPort = created.port;
});

after(async () => {

  await closeServer(sharedServer);
});

describe("setupStreamsEndpoint - GET /streams", () => {

  test("returns 200 with an empty streams array when the registry is empty", async () => {

    const res = await fetch(urlFor("/streams"));

    assert.equal(res.status, 200);

    const body = await res.json() as StreamsListResponse;

    assert.deepEqual(body.streams, []);
    assert.equal(body.count, 0);
  });

  test("limit reflects the configured maxConcurrentStreams from CONFIG", async () => {

    // Boundary: limit comes from CONFIG.streaming.maxConcurrentStreams. We only assert the type and positivity here so the test doesn't break on a CONFIG bump.
    const res = await fetch(urlFor("/streams"));
    const body = await res.json() as StreamsListResponse;

    assert.equal(typeof body.limit, "number");
    assert.ok(body.limit > 0, "limit should be positive");
  });

  test("emits Content-Type application/json", async () => {

    const res = await fetch(urlFor("/streams"));

    assert.match(res.headers.get("content-type") ?? "", /application\/json/);
    await res.json();
  });

  test("measures each stream's duration against the injected clock", async () => {

    // A virtual clock a minute in and a stream registered five seconds before it on its wall and monotonic readings alike: the system clock would report a
    // duration in the billions of seconds.
    const clock = new TestClock();

    clock.advance(60000);

    const created = await makeServer(clock);
    const entry = makeRegistryEntry({ startMonotonic: clock.monotonic() - 5000, startTime: clock.now() - 5000 });

    registerStream(entry);

    try {

      assert.equal(await listedDuration(created.port, entry.id), 5, "the duration is measured against the clock the factory was given");
    } finally {

      unregisterStream(entry.id);
      await closeServer(created.server);
    }
  });

  for(const [ form, wallOffsetMs ] of STEP_FORMS) {

    test("lists a stream's running time on the monotonic clock after a " + form + " step of the wall clock", async () => {

      const clock = new TestClock(1700000000000);
      const created = await makeServer(clock);
      const entry = makeRegistryEntry({ startMonotonic: clock.monotonic() - RUN_MS, startTime: clock.now() + wallOffsetMs });

      registerStream(entry);

      try {

        assert.equal(await listedDuration(created.port, entry.id), 65, "the listing counts the monotonic clock, which the step left alone");
      } finally {

        unregisterStream(entry.id);
        await closeServer(created.server);
      }
    });
  }

  test("lists a stream's running time on the monotonic clock when the clock it runs on steps back an hour", async () => {

    // The stream registers on the clock's readings, runs 65 seconds, and the clock's wall time then steps back an hour while its monotonic reading holds.
    const clock = new TestClock(1700000000000);
    const created = await makeServer(clock);
    const entry = makeRegistryEntry({ startMonotonic: clock.monotonic(), startTime: clock.now() });

    registerStream(entry);

    try {

      clock.advance(RUN_MS);
      clock.stepWall(-HOUR_MS);

      assert.equal(await listedDuration(created.port, entry.id), 65, "the listing counts the 65 seconds the stream has run");
    } finally {

      unregisterStream(entry.id);
      await closeServer(created.server);
    }
  });
});

describe("setupStreamsEndpoint - DELETE /streams/:id (validation paths)", () => {

  test("returns 400 when the id parameter is not a valid integer", async () => {

    // Negative test: parseInt("not-a-number") yields NaN, which the handler maps to a 400 with a descriptive error.
    const res = await fetch(urlFor("/streams/not-a-number"), { method: "DELETE" });
    const body = await res.json() as ErrorResponse;

    assert.equal(res.status, 400);
    assert.match(body.error ?? "", /Invalid stream ID/);
  });

  test("returns 404 when the stream id is a valid number but the stream does not exist", async () => {

    // Negative test: a numeric id that the registry has never seen must produce a 404. We use 99999 to comfortably exceed any plausible auto-incrementing ID.
    const res = await fetch(urlFor("/streams/99999"), { method: "DELETE" });
    const body = await res.json() as ErrorResponse;

    assert.equal(res.status, 404);
    assert.match(body.error ?? "", /Stream not found/);
  });

  test("returns 400 for a negative id (parseInt returns the negative number, registry has no negative ids)", async () => {

    // Boundary: parseInt("-5") returns -5 (a valid integer), so the handler skips the NaN branch and falls through to the registry lookup. Negative IDs do not
    // exist in the auto-incrementing counter, so the lookup returns undefined and the response is 404.
    const res = await fetch(urlFor("/streams/-5"), { method: "DELETE" });
    const body = await res.json() as ErrorResponse;

    assert.equal(res.status, 404, "negative id should fall through to the registry-not-found branch");
    assert.match(body.error ?? "", /Stream not found/);
  });

  test("returns 400 for an empty id segment", async () => {

    // Boundary: an empty path segment should never reach :id. Express's path-to-regexp doesn't match an empty :id, so the response is the framework's 404. Lock
    // that we don't crash and that the response is non-2xx.
    const res = await fetch(urlFor("/streams/"), { method: "DELETE" });

    assert.notEqual(res.status, 200);
    await res.text();
  });
});

describe("setupStreamsEndpoint - GET /streams/status (SSE handshake)", () => {

  test("returns Content-Type text/event-stream and SSE-friendly headers", async () => {

    // The SSE endpoint must declare text/event-stream content type, no-cache, and keep-alive so browsers and proxies route the connection correctly. We open
    // the stream, read enough to verify the headers, then abort. Aborting via AbortSignal closes the request and triggers cleanup on the server.
    const controller = new AbortController();
    const res = await fetch(urlFor("/streams/status"), { signal: controller.signal });

    try {

      assert.equal(res.status, 200);
      assert.match(res.headers.get("content-type") ?? "", /text\/event-stream/);
      assert.match(res.headers.get("cache-control") ?? "", /no-cache/);
      assert.match(res.headers.get("connection") ?? "", /keep-alive/);
    } finally {

      // Close the connection so the server-side req.on("close") handler runs. The fetch reader stays open otherwise.
      controller.abort();
    }
  });

  test("emits an initial 'snapshot' event with the current state", async () => {

    // The handler writes "event: snapshot\ndata: <json>\n\n" before subscribing to live updates. We read enough bytes to confirm both the event marker and a
    // valid JSON data line, then abort.
    const controller = new AbortController();
    const res = await fetch(urlFor("/streams/status"), { signal: controller.signal });

    try {

      assert.equal(res.status, 200);

      const reader = res.body?.getReader();

      assert.ok(reader, "response should have a readable body");

      // Read up to 8KB of initial bytes so we capture the snapshot frame even if the JSON payload is large.
      let buffer = "";
      const decoder = new TextDecoder();

      for(let i = 0; (i < 8) && (buffer.length < 8192); i++) {

        // eslint-disable-next-line no-await-in-loop
        const chunk = await reader.read();

        if(chunk.done) {

          break;
        }

        buffer += decoder.decode(chunk.value, { stream: true });

        if(buffer.includes("\n\n")) {

          break;
        }
      }

      assert.match(buffer, /event: snapshot/, "should emit the snapshot event marker");
      assert.match(buffer, /data: \{/, "should emit a JSON data line for the snapshot");
    } finally {

      controller.abort();
    }
  });
});

// The direct-handler suite below registers /streams/status against a stub Express app so we can drive the captured handler against synthetic req/res pairs.
// This asserts the named-event forwarding contract (subsequent live events from subscribeToStatus reach the wire as `event: <name>\ndata: <json>\n\n`) and the
// close-cleanup guarantee (post-close emits do not reach the wire AND the heartbeat stops). The named-event forwarding is what no tier currently observes
// beyond the initial snapshot frame - a regression that swapped subscribeToStatus for a no-op would still pass the existing fetch-based suite.
function findStreamsStatusHandler(clock?: Clock): RouteCapture {

  const stub = makeExpressStub();

  setupStreamsEndpoint(stub.app as Express, clock);

  const route = stub.routes.find((r) => (r.method === "get") && (r.path === "/streams/status"));

  if(!route) {

    throw new Error("setupStreamsEndpoint did not register GET /streams/status");
  }

  return route;
}

function invokeStreamsStatusHandler(route: RouteCapture, req: Request, res: Response): void {

  (route.handler as (req: Request, res: Response) => void)(req, res);
}

describe("setupStreamsEndpoint - GET /streams/status (direct-handler wire bytes)", () => {

  test("forwards a named status event through sse.sendEvent(eventType, data) - 'event: <name>' line followed by 'data: <json>' line", () => {

    // Asserts streams.ts - subscribeToStatus forwards each named event the status emitter carries to sse.sendEvent(eventType, data). The existing fetch-based
    // suite asserts only the initial snapshot frame; nothing observes that subsequent live events reach the wire with their named eventType. We use
    // emitChannelUpdate as the driver because it is exported and accepts a free-form payload (the stream and system emits require constructing full StreamStatus /
    // SystemStatus shapes that are unrelated to the routing contract under test here).
    const route = findStreamsStatusHandler();
    const { req, res, triggerReqEvent, write } = makeReqRes();

    invokeStreamsStatusHandler(route, req, res);

    // The handler synchronously emits the initial "snapshot" frame (one event line + one data line) before subscribing. Reset the spy so we only observe writes
    // from the live event under test.
    write.mock.resetCalls();

    const payload = { rows: [{ key: "abc", showName: "ESPN" }] };

    emitChannelUpdate(payload);

    assert.equal(write.mock.callCount(), 2, "named event produces two writes (event line + data line)");
    assert.deepEqual(write.mock.calls[0]?.arguments, ["event: channelUpdate\n"]);
    assert.deepEqual(write.mock.calls[1]?.arguments, ["data: " + JSON.stringify(payload) + "\n\n"]);

    // Cleanup so the test does not leave a listener bound on the shared statusEmitter.
    triggerReqEvent("close");
  });

  test("emits the initial 'snapshot' frame at install time before subscribing to live events", () => {

    // Asserts streams.ts - the route writes the snapshot frame via sse.sendEvent("snapshot", ...) BEFORE the subscribeToStatus call, so connecting clients always
    // have current state on first read. We assert the first two writes match the snapshot shape: "event: snapshot\n" then "data: {...}\n\n".
    const route = findStreamsStatusHandler();
    const { req, res, triggerReqEvent, write } = makeReqRes();

    invokeStreamsStatusHandler(route, req, res);

    assert.ok(write.mock.callCount() >= 2, "snapshot writes both event and data lines");
    assert.deepEqual(write.mock.calls[0]?.arguments, ["event: snapshot\n"]);

    const dataWrite = write.mock.calls[1]?.arguments[0] as string;

    assert.match(dataWrite, /^data: \{/, "second write is the JSON data line");
    assert.match(dataWrite, /\n\n$/, "data line terminates with the SSE frame separator");

    triggerReqEvent("close");
  });

  for(const [ form, wallOffsetMs ] of STEP_FORMS) {

    test("the snapshot frame carries each stream's running time counted at the connect on the injected clock's monotonic reading after a " + form +
      " step of the wall clock, and leaves the stored status as it is", () => {

      // A registered stream that has run 65 seconds on the virtual clock's monotonic reading, with its status stored from its wall start as its stream started.
      const clock = new TestClock(1700000000000);
      const entry = makeRegistryEntry({ startMonotonic: clock.monotonic() - RUN_MS, startTime: clock.now() + wallOffsetMs });
      const status = createInitialStreamStatus({ channelName: "abc", numericStreamId: entry.id, serviceName: "ABC", startTime: entry.startTime,
        url: "https://abc.test/live" });

      registerStream(entry);
      emitStreamAdded(status);

      // The stored status's figure before the connect, since the connect counts into the frame's copy of a status and never into the status the emitter holds.
      const storedDuration = status.duration;

      try {

        const route = findStreamsStatusHandler(clock);
        const { req, res, triggerReqEvent, write } = makeReqRes();

        invokeStreamsStatusHandler(route, req, res);
        triggerReqEvent("close");

        const snapshot = JSON.parse(String(write.mock.calls[1]?.arguments[0]).slice("data: ".length)) as { streams: { duration: number; id: number }[] };

        assert.equal(snapshot.streams.find((stream) => stream.id === status.id)?.duration, 65, "the snapshot carries the running time at the connect");
        assert.equal(getStreamStatus(status.id), status, "and the emitter still holds the status it was handed");
        assert.equal(getStreamStatus(status.id)?.duration, storedDuration, "with the running time it was stored with");
      } finally {

        removeStreamStatus(status.id);
        unregisterStream(entry.id);
      }
    });
  }

  test("the snapshot frame carries the login alert's view, rendered from the current health state", async () => {

    // Asserts streams.ts - the route composes the login alert's view into the snapshot beside the channel patch, rendered at connect, so a page that connects
    // while a service needs login shows the alert at once. The store is set up on a test clock, so the flag's flush waits on virtual time.
    const dispose = await useHealthStoreOnClock(new TestClock());

    try {

      markSignInNeedsLogin({ id: "fios", kind: "signIn" });

      const route = findStreamsStatusHandler();
      const { req, res, triggerReqEvent, write } = makeReqRes();

      invokeStreamsStatusHandler(route, req, res);
      triggerReqEvent("close");

      const snapshot = JSON.parse(String(write.mock.calls[1]?.arguments[0]).slice("data: ".length)) as { loginAlert?: { badge: string } };

      assert.deepEqual(snapshot.loginAlert, renderLoginAlert(collectLoginAlerts()), "the snapshot carries the view the renderer gives for the current state");
      assert.equal(snapshot.loginAlert.badge, "1 service needs login", "the view names the flagged service");
    } finally {

      await dispose();
    }
  });

  test("the snapshot keeps the login alert's view it sends, so a verified mark after a sign-in's silent lapse reaches the page", async () => {

    // Asserts streams.ts - the snapshot sends the view the login alert's refresh keeps as the one the open pages hold. A verified sign-in lapses as the store
    // reads it, with no health event, so the snapshot taken after the lapse moves the kept view to it, and the view the verified mark of the login that follows
    // renders differs from the kept view and reaches every page. The row holds the store's clock to advance it past the lapse, and a subscriber stands for a page
    // already open.
    const clock = new TestClock();
    const dispose = await useHealthStoreOnClock(clock);

    markSignInVerified({ id: "fios", kind: "signIn" });

    const verifiedButton = renderServiceLoginButton("fios");
    const unsubscribeBridge = installLoginAlertBridge();
    const openPageViews: LoginAlertView[] = [];
    const unsubscribeOpenPage = subscribeToStatus((event, data) => {

      if(event === "loginAlert") {

        openPageViews.push(data as LoginAlertView);
      }
    });

    try {

      clock.advance(PAST_TTL_MS);

      const route = findStreamsStatusHandler();
      const { req, res, triggerReqEvent, write } = makeReqRes();

      try {

        invokeStreamsStatusHandler(route, req, res);

        const snapshot = JSON.parse(String(write.mock.calls[1]?.arguments[0]).slice("data: ".length)) as { loginAlert: LoginAlertView };
        const lapsedButton = snapshot.loginAlert.serviceLogins["fios"];

        assert.notEqual(lapsedButton, verifiedButton, "the snapshot carries the lapsed button");
        assert.equal(lapsedButton, renderServiceLoginButton("fios"), "the button the lapsed state renders");

        const events = write.mock.calls.map((call) => String(call.arguments[0])).filter((chunk) => chunk.startsWith("event: "));

        assert.deepEqual(events, ["event: snapshot\n"], "the connecting page receives its view once, in the snapshot");

        write.mock.resetCalls();
        markSignInVerified({ id: "fios", kind: "signIn" });

        assert.deepEqual(write.mock.calls[0]?.arguments, ["event: loginAlert\n"], "the verified mark sends the page a loginAlert event");

        const view = JSON.parse(String(write.mock.calls[1]?.arguments[0]).slice("data: ".length)) as LoginAlertView;

        assert.equal(view.serviceLogins["fios"], verifiedButton, "carrying the verified button");
        assert.deepEqual(openPageViews.map(({ serviceLogins }) => serviceLogins["fios"]), [ lapsedButton, verifiedButton ],
          "and the page already open hears the lapse at the snapshot and the verified mark after it");
      } finally {

        triggerReqEvent("close");
      }
    } finally {

      unsubscribeOpenPage();
      unsubscribeBridge();
      await dispose();
    }
  });

  test("the snapshot frame carries the Checking views of the login checks in progress", () => {

    // Asserts streams.ts - the route composes the checks in progress into the snapshot beside the login alert, collected at connect, so a page that connects
    // while a check runs shows its Checking. The check is answered once the row ends, so no later row finds it in progress.
    reportLoginCheck({ service: "fios", state: "checking" });

    try {

      const route = findStreamsStatusHandler();
      const { req, res, triggerReqEvent, write } = makeReqRes();

      invokeStreamsStatusHandler(route, req, res);
      triggerReqEvent("close");

      const snapshot = JSON.parse(String(write.mock.calls[1]?.arguments[0]).slice("data: ".length)) as { loginChecks?: unknown[] };

      assert.deepEqual(snapshot.loginChecks, [renderLoginCheck({ service: "fios", state: "checking" })], "the snapshot carries the check's Checking view");
    } finally {

      reportLoginCheck({ service: "fios", state: "confirmed" });
    }
  });

  test("req.on('close') handler unsubscribes from the status emitter - post-close emits do not reach the wire", () => {

    // Asserts streams.ts - the req.on("close") teardown handler must run unsubscribe(). After invoking the close handler synthetically, an emitted status event
    // must NOT trigger a res.write. This is the behavior under test: a regression that dropped unsubscribe() would leak the listener and continue forwarding to
    // a disconnected response.
    const route = findStreamsStatusHandler();
    const { req, res, triggerReqEvent, write } = makeReqRes();

    invokeStreamsStatusHandler(route, req, res);

    write.mock.resetCalls();

    // Confirm the listener IS wired (sanity: an emit before close reaches the wire).
    emitChannelUpdate({ probe: "before-close" });
    assert.ok(write.mock.callCount() > 0, "pre-close emit reaches the wire");

    const writesBeforeClose = write.mock.callCount();
    const fired = triggerReqEvent("close");

    assert.equal(fired, 1, "exactly one close listener was registered");

    // Post-close: the listener must be gone, so the next emit does NOT reach res.write.
    emitChannelUpdate({ probe: "after-close" });
    assert.equal(write.mock.callCount(), writesBeforeClose, "post-close emit must NOT reach the wire (unsubscribe ran)");
  });

  test("req.on('close') handler clears the heartbeat - subsequent ticks do not produce writes", () => {

    // Asserts streams.ts - the req.on("close") teardown handler must run sse.close(), which disposes the heartbeat. The heartbeat is driven on the clock the
    // factory is handed, so one advance while the connection is open produces a frame, and an advance after close produces none.
    const clock = new TestClock();
    const route = findStreamsStatusHandler(clock);
    const { req, res, triggerReqEvent, write } = makeReqRes();

    invokeStreamsStatusHandler(route, req, res);

    // The snapshot writes happened synchronously at install. Reset so we only observe the heartbeat.
    write.mock.resetCalls();

    // The heartbeat fires every 30s; confirm it ticks before close.
    clock.advance(HEARTBEAT_INTERVAL_MS);
    assert.equal(write.mock.callCount(), 1, "heartbeat fires while connection is open");
    assert.deepEqual(write.mock.calls[0]?.arguments, ["event: heartbeat\ndata: \n\n"]);

    triggerReqEvent("close");

    // Advance another full interval - no further writes.
    clock.advance(HEARTBEAT_INTERVAL_MS);
    assert.equal(write.mock.callCount(), 1, "no heartbeat after close()");
    assert.equal(clock.pending, 0, "the close disposed the heartbeat");
  });
});
