/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cdp.helpers.test.ts: Unit tests for the shared puppeteer CDP stubs. The fixtures themselves carry no production logic - their value rests on the contracts
 * we lock here: (1) FakeCdpSession records send/detach calls and the listener add/remove operations the observer issues, answers each method its answer
 * map or setAnswer() names with that answer and every other method with undefined, and answers id() with its constructor's id, (2) FakeConnection's
 * register/session roundtrip behaves like puppeteer's flatten-mode
 * session lookup, (3) makeFakeCdpPage returns a Page whose createCDPSession and isClosed methods reflect the constructor arguments. Locking these contracts here
 * prevents drift surfacing as inscrutable failures inside the observer test files that consume the stubs.
 */

import { FakeCdpSession, FakeConnection, driveProtocolTimeout, makeFakeCdpPage } from "./cdp.helpers.ts";
import { ProtocolError, TimeoutError } from "puppeteer-core";
import { describe, test } from "node:test";
import type { CDPSession } from "puppeteer-core";
import type { CapturedCdpCommand } from "./cdp.helpers.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";

describe("FakeCdpSession", () => {

  test("records every send() call with method and params", async () => {

    // Contract: the sent array is the canonical observation channel for "what commands did the code under test issue?". Every send must surface here in
    // order, with the exact method name and params value the caller passed.
    const session = new FakeCdpSession(null);

    await session.send("Network.enable");
    await session.send("Target.setAutoAttach", { autoAttach: true, flatten: true });

    assert.equal(session.sent.length, 2, "two send calls recorded");

    const first = session.sent[0];
    const second = session.sent[1];

    assert.ok(first, "first call captured");
    assert.ok(second, "second call captured");
    assert.equal(first.method, "Network.enable", "first method recorded verbatim");
    assert.equal(first.params, undefined, "params absent when caller passes nothing");
    assert.equal(second.method, "Target.setAutoAttach", "second method recorded verbatim");
    assert.deepEqual(second.params, { autoAttach: true, flatten: true }, "params object forwarded verbatim");
  });

  test("send() resolves with undefined", async () => {

    // Contract: a session built with no answer map answers every command with undefined, for the code under test that awaits send() for completion alone. A
    // row whose code reads a command's reply gives the session an answer for that method.
    const session = new FakeCdpSession(null);
    const result = await session.send("Browser.getVersion");

    assert.equal(result, undefined, "send resolves with undefined");
  });

  test("send() answers a method its answer map names with that answer, given the call's params, after recording the call and yielding a microtask", async () => {

    // Contract: the answer runs after the record and after the yield the session puts between a call and its reply, so a row reads the call as sent while the
    // reply is still out, and the reply is whatever the row's answer makes of the params.
    const answered: unknown[] = [];
    const session = new FakeCdpSession(null, { "Storage.getCookies": async (params: unknown): Promise<unknown> => {

      answered.push(params);

      return { cookies: [], echoed: params };
    } });
    const sending = session.send("Storage.getCookies", { browserContextId: "context" });

    assert.deepEqual(session.sent, [{ method: "Storage.getCookies", params: { browserContextId: "context" } }], "the call is recorded as it is sent");
    assert.deepEqual(answered, [], "and its answer has not run within the caller's own turn");
    assert.deepEqual(await sending, { cookies: [], echoed: { browserContextId: "context" } }, "the send resolves with the answer, which read the call's params");
    assert.deepEqual(answered, [{ browserContextId: "context" }], "the answer ran once");
  });

  test("send() rejects with a rejecting answer's error, the call still recorded", async () => {

    // Contract: a row stands in for a command Chrome refuses by giving it an answer that rejects, and the refusal reaches the caller as the send's rejection.
    const session = new FakeCdpSession(null, { "Fetch.fulfillRequest": async (): Promise<never> => { throw new Error("The session refused Fetch.fulfillRequest."); } });

    await assert.rejects(session.send("Fetch.fulfillRequest", { requestId: "paused" }), /The session refused Fetch\.fulfillRequest\./, "the send rejects");
    assert.deepEqual(session.sent, [{ method: "Fetch.fulfillRequest", params: { requestId: "paused" } }], "and the refused call is recorded");
  });

  test("send() stays pending while its answer never settles, the call still recorded", async () => {

    // Contract: a row stands in for a command Chrome never answers by giving it an answer that never settles, and the send adopts that answer rather than
    // settling past it, so the caller's await holds while the call reads as sent. The row reads the send a full turn of the event loop after its answer was
    // asked for, so a send that gave up on its answer within that turn reads as settled.
    const asked = Promise.withResolvers<undefined>();
    const session = new FakeCdpSession(null, { "Browser.close": async (): Promise<never> => {

      asked.resolve(undefined);

      return Promise.withResolvers<never>().promise;
    } });

    let settled = false;

    void session.send("Browser.close").then(() => { settled = true; }, () => { settled = true; });

    await asked.promise;
    await immediate();

    assert.deepEqual(session.sent, [{ method: "Browser.close", params: undefined }], "the call is recorded");
    assert.equal(settled, false, "and the send is still pending a turn of the event loop after its answer was asked for");
  });

  test("send() resolves with undefined for a method its answer map does not name", async () => {

    // Boundary: an answer map covers the methods it names and no others, so every other command answers as a session built with no map answers it.
    const session = new FakeCdpSession(null, { "Browser.close": async (): Promise<unknown> => ({}) });

    assert.equal(await session.send("Network.enable"), undefined, "an unnamed method resolves with undefined");
    assert.deepEqual(await session.send("Browser.close"), {}, "while the named method answers as its answer decides");
  });

  test("setAnswer() gives a method an answer after construction, replacing the constructor's for every send whose answer has not yet run", async () => {

    // Contract: a row that builds its sessions before it knows each answer, or changes one midway, sets it where it needs to. A send reads its answer after
    // the microtask it yields, so a send made just before the replacement reads it too.
    const session = new FakeCdpSession(null, { "Browser.close": async (): Promise<unknown> => "first" });
    const earlier = session.send("Browser.close");

    session.setAnswer("Browser.close", async (): Promise<unknown> => "second");
    session.setAnswer("Network.enable", async (params: unknown): Promise<unknown> => ({ echoed: params }));

    assert.equal(await earlier, "second", "a send whose answer had not yet run reads the replacement");
    assert.equal(await session.send("Browser.close"), "second", "a later send reads the replacement");
    assert.deepEqual(await session.send("Network.enable", { maxTotalBufferSize: 1 }), { echoed: { maxTotalBufferSize: 1 } }, "a method the map never named answers");
  });

  test("id() answers the id the session was constructed with, and an empty string when none was given", () => {

    // Contract: id() mirrors puppeteer's CDPSession.id(), the id code under test names a session by when it detaches it through another session.
    assert.equal(new FakeCdpSession(null, {}, "session-1").id(), "session-1", "the constructor's id");
    assert.equal(new FakeCdpSession(null).id(), "", "an empty string with none given");
  });

  test("detach() increments detachCalls", async () => {

    // Contract: the observer's disposal path calls detach() in fire-and-forget mode. The counter is how tests verify the call happened (and how many times -
    // typically once per session for normal disposal).
    const session = new FakeCdpSession(null);

    assert.equal(session.detachCalls, 0, "starts at zero");

    await session.detach();
    assert.equal(session.detachCalls, 1, "one detach recorded");

    await session.detach();
    assert.equal(session.detachCalls, 2, "second detach recorded (counter is monotonic)");
  });

  test("connection() returns the FakeConnection passed at construction", () => {

    // Contract: connection() mirrors puppeteer's CDPSession.connection() shape. When a FakeConnection is supplied, the stub returns that same instance so the
    // observer's Connection.session(sessionId) lookup works against the same map the test populated.
    const conn = new FakeConnection();
    const session = new FakeCdpSession(conn);

    assert.equal(session.connection(), conn, "connection identity preserved");
  });

  test("connection() returns null when constructed without one (Connection | undefined branch)", () => {

    // Contract: the observer's null-connection branch (puppeteer's CDPSession.connection(): Connection | undefined) is exercised when the stub returns null.
    // Without this branch, tests cannot drive the observer's no-connection cleanup path.
    const session = new FakeCdpSession(null);

    assert.equal(session.connection(), null, "no-connection case returns null");
  });

  test("listenerOps records on() calls with the event name", () => {

    // Contract: the observer installs listeners; tests assert that disposal removes them. The listenerOps log is the observation channel for both halves of
    // that contract. on() must record with op="on" and the event name as a plain string.
    const session = new FakeCdpSession(null);

    session.on("Network.responseReceived", () => undefined);
    session.on("Target.attachedToTarget", () => undefined);

    const onOps = session.listenerOps.filter((op) => op.op === "on");

    assert.equal(onOps.length, 2, "two on() calls recorded");
    assert.deepEqual(onOps.map((op) => op.event), [ "Network.responseReceived", "Target.attachedToTarget" ], "events recorded in registration order");
  });

  test("listenerOps records removeAllListeners() with the event name when one is provided", () => {

    // Contract: the observer's disposal calls removeAllListeners("Network.responseReceived") etc. The log captures the event name so tests can verify each
    // expected event was cleared. The shorthand "*" applies only when called without arguments (tested separately below).
    const session = new FakeCdpSession(null);

    session.removeAllListeners("Network.responseReceived");

    const removeOps = session.listenerOps.filter((op) => op.op === "removeAll");

    assert.equal(removeOps.length, 1, "one removeAll call recorded");
    assert.equal(removeOps[0]?.event, "Network.responseReceived", "event recorded verbatim");
  });

  test("listenerOps records removeAllListeners() with no argument as '*'", () => {

    // Boundary: EventEmitter.removeAllListeners() with no argument removes listeners for every event. The log uses "*" as the sentinel for this all-events
    // form so test assertions can distinguish a per-event clear from a sweep.
    const session = new FakeCdpSession(null);

    session.removeAllListeners();

    const removeOps = session.listenerOps.filter((op) => op.op === "removeAll");

    assert.equal(removeOps[0]?.event, "*", "no-argument call recorded as '*'");
  });

  test("emitResponse() dispatches a Network.responseReceived event with the supplied URL", () => {

    // Contract: emitResponse is the test-friendly helper that wraps the EventEmitter primitive with the exact payload shape the observer expects to parse out
    // of CDP. The URL surfaces inside params.response.url; headers default to an empty object when the test does not pass them.
    const session = new FakeCdpSession(null);
    const captured: { url: string; headers: Record<string, string> }[] = [];

    session.on("Network.responseReceived", (params: { response: { url: string; headers: Record<string, string> } }) => {

      captured.push({ headers: params.response.headers, url: params.response.url });
    });

    session.emitResponse("https://example.test/asset.m3u8");

    assert.equal(captured.length, 1, "one event delivered");

    const first = captured[0];

    assert.ok(first, "event captured");
    assert.equal(first.url, "https://example.test/asset.m3u8", "URL forwarded verbatim");
    assert.deepEqual(first.headers, {}, "headers default to empty record");
  });

  test("emitResponse() forwards the supplied headers when provided", () => {

    // Contract: when headers are explicitly passed, they reach the consumer unchanged. The observer's normalize-missing-headers path is separate; this stub
    // honors whatever the test passes.
    const session = new FakeCdpSession(null);
    const captured: { headers: Record<string, string> }[] = [];

    session.on("Network.responseReceived", (params: { response: { headers: Record<string, string> } }) => {

      captured.push({ headers: params.response.headers });
    });

    session.emitResponse("https://example.test/asset.m3u8", { "content-type": "application/vnd.apple.mpegurl" });

    assert.equal(captured[0]?.headers["content-type"], "application/vnd.apple.mpegurl", "headers forwarded verbatim");
  });

  test("emitResponse() carries a status of 200 unless one is passed", () => {

    // Contract: the observer forwards the server's HTTP status, so every response the stub emits carries one. A row that never names a status reads a served
    // response, and a row that passes one reads that status unchanged.
    const session = new FakeCdpSession(null);
    const statuses: number[] = [];

    session.on("Network.responseReceived", (params: { response: { status: number } }) => {

      statuses.push(params.response.status);
    });

    session.emitResponse("https://example.test/asset.m3u8");
    session.emitResponse("https://example.test/asset.m3u8", undefined, 403);

    assert.deepEqual(statuses, [ 200, 403 ], "the status defaults to 200 and a passed status arrives unchanged");
  });

  test("emitAttached() dispatches a Target.attachedToTarget event with the supplied sessionId and type", () => {

    // Contract: emitAttached is the canonical way for tests to drive the observer's child-attach handler. The payload includes a deterministic targetId derived
    // from the sessionId so tests do not need to invent one.
    const session = new FakeCdpSession(null);
    const captured: { sessionId: string; targetInfo: { type: string; targetId: string } }[] = [];

    session.on("Target.attachedToTarget", (params: { sessionId: string; targetInfo: { type: string; targetId: string } }) => {

      captured.push(params);
    });

    session.emitAttached("child-1", "iframe");

    const first = captured[0];

    assert.ok(first, "event captured");
    assert.equal(first.sessionId, "child-1", "sessionId forwarded");
    assert.equal(first.targetInfo.type, "iframe", "target type forwarded");
    assert.equal(first.targetInfo.targetId, "target-child-1", "targetId derived from sessionId");
  });

  test("emitDetached() dispatches a Target.detachedFromTarget event with the supplied sessionId", () => {

    // Contract: emitDetached drives the observer's detach handler. The payload carries only the sessionId; the observer is responsible for resolving it
    // back to a session via the connection.
    const session = new FakeCdpSession(null);
    const captured: { sessionId: string }[] = [];

    session.on("Target.detachedFromTarget", (params: { sessionId: string }) => {

      captured.push(params);
    });

    session.emitDetached("child-1");

    assert.equal(captured[0]?.sessionId, "child-1", "sessionId forwarded");
  });

  test("emitRequestPaused() dispatches a Fetch.requestPaused event with the supplied request id and URL", () => {

    // Contract: emitRequestPaused drives a Fetch pause handler. The handler answers the pause by the request id and decides between a fulfil and a continue by
    // the request's URL, so each arrives where CDP puts it: the id at the top of the payload and the URL inside its request.
    const session = new FakeCdpSession(null);
    const captured: { request: { url: string }; requestId: string }[] = [];

    session.on("Fetch.requestPaused", (params: { request: { url: string }; requestId: string }) => {

      captured.push(params);
    });

    session.emitRequestPaused("paused-request", "https://example.test/lineup");

    assert.equal(captured.length, 1, "one event delivered");
    assert.equal(captured[0]?.requestId, "paused-request", "request id forwarded");
    assert.equal(captured[0].request.url, "https://example.test/lineup", "URL forwarded inside the request");
  });
});

describe("FakeConnection", () => {

  test("session() returns the FakeCdpSession registered under the given sessionId", () => {

    // Contract: the observer calls connection.session(sessionId) to resolve a freshly-attached child target's sessionId into a CDPSession. The stub mirrors
    // puppeteer's flatten-mode lookup behavior.
    const conn = new FakeConnection();
    const child = new FakeCdpSession(conn);

    conn.register("child-1", child as unknown as CDPSession);

    assert.equal(conn.session("child-1"), child as unknown as CDPSession, "registered session resolves by sessionId");
  });

  test("session() returns null for an unregistered sessionId", () => {

    // Contract: puppeteer's Connection.session(sessionId) returns null when the sessionId is not in its multiplex table. The stub matches so the observer's
    // race-condition handling (child detached between attach event and our lookup) is exercised when the test does not register the child.
    const conn = new FakeConnection();

    assert.equal(conn.session("nonexistent"), null, "unregistered sessionId resolves to null");
  });

  test("register() overwrites a prior entry for the same sessionId", () => {

    // Boundary: sessionIds are unique per connection in puppeteer, but tests may want to swap which session a sessionId resolves to. The stub honors the last
    // write, matching map semantics.
    const conn = new FakeConnection();
    const first = new FakeCdpSession(null);
    const second = new FakeCdpSession(null);

    conn.register("child-1", first as unknown as CDPSession);
    conn.register("child-1", second as unknown as CDPSession);

    assert.equal(conn.session("child-1"), second as unknown as CDPSession, "last write wins");
  });
});

describe("makeFakeCdpPage", () => {

  test("createCDPSession() resolves with the supplied root session", async () => {

    // Contract: the observer calls page.createCDPSession() to obtain its root session. The stub returns whatever the test passed in, so observer behavior is
    // driven by the test's session not by a separately-constructed default.
    const root = new FakeCdpSession(null);
    const page = makeFakeCdpPage(root);
    const session = await page.createCDPSession();

    assert.equal(session, root as unknown as CDPSession, "supplied root session returned");
  });

  test("isClosed() returns false by default", () => {

    // Boundary: the closed flag defaults to false, matching the typical fresh-page state. Tests that exercise the closed-page early-exit branch must opt in.
    const root = new FakeCdpSession(null);
    const page = makeFakeCdpPage(root);

    assert.equal(page.isClosed(), false, "default isClosed is false");
  });

  test("isClosed() returns true when the closed flag is set", () => {

    // Contract: tests exercising the observer's closed-page bail-out pass closed=true. The stub honors the flag.
    const root = new FakeCdpSession(null);
    const page = makeFakeCdpPage(root, true);

    assert.equal(page.isClosed(), true, "closed flag honored");
  });
});

describe("driveProtocolTimeout", () => {

  test("answers the ProtocolError Puppeteer rejects an unanswered command with, naming the command and the protocol timeout", async () => {

    // The value is Puppeteer's own, so a row reading it holds the class and the wording a real lapse carries rather than a copy of either.
    const lapse = await driveProtocolTimeout("Page.setBypassCSP");

    assert.ok(lapse instanceof ProtocolError, "the lapse is a ProtocolError");
    assert.ok(!(lapse instanceof TimeoutError), "and not the TimeoutError a wait's timeout raises");
    assert.equal(lapse.message, "Page.setBypassCSP timed out. Increase the 'protocolTimeout' setting in launch/connect calls for a higher timeout if needed.",
      "its message names the command and the setting that bounds it");
  });
});

describe("CapturedCdpCommand type", () => {

  test("is structurally satisfied by an inline object literal", () => {

    // Type-shape check: external tests construct CapturedCdpCommand-typed values when filtering session.sent. The structural assignability is the contract -
    // not a class, not a brand. This test exists to surface accidental tightening of the type (e.g., adding required fields) at the unit tier.
    const command: CapturedCdpCommand = { method: "Network.enable", params: undefined };

    assert.equal(command.method, "Network.enable");
    assert.equal(command.params, undefined);
  });
});
