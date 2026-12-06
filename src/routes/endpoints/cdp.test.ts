/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cdp.test.ts: Unit tests for the Chrome DevTools Protocol proxy. The proxy's contract is "translate inbound CDP wire traffic into Puppeteer CDPSession calls
 * and back" - a regression in command routing, event forwarding, lifecycle cleanup, the Target-domain synthesis, or the routing of the child sessions Chrome
 * attaches under a client's sessions would silently break every external CDP client or hold a frame of a page PrismCast streams, so we exercise each branch
 * through the public WS-facing surface.
 *
 * Test doubles. The CdpProxySession class is constructed directly with a synthetic WebSocket and Browser, and every CDP session and the Connection are the
 * shared FakeCdpSession and FakeConnection - none of those interact with the real ws library, Puppeteer, or any I/O. The browser double's sessions answer a
 * mint, Target.attachToTarget, as Chrome does: a session attached under the next real id, registered in the connection ahead of the answer that names it. A
 * detach the proxy sends through a session is that session's Target.detachFromTarget, so a row reads which session a detach went through from what was sent
 * on it. Each fake records what was asked of it so assertions can verify both the wire frames sent to the client and the CDP commands forwarded into Puppeteer.
 */

import type { Browser, CDPSession, Protocol } from "puppeteer-core";
import { FakeCdpSession, FakeConnection } from "../../testing.helpers.ts";
import { LOG, initDebugFilter } from "../../utils/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { CdpProxySession } from "./cdp.ts";
import { EventEmitter } from "node:events";
import type { TestContext } from "node:test";
import type { WebSocket } from "ws";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";

/* The WebSocket OPEN readyState constant. The ws library sets WebSocket.OPEN = 1; we hardcode the literal here to avoid pulling the real ws into the test harness
 * (the proxy reads readyState via a numeric comparison).
 */
const WS_OPEN = 1;

/**
 * A test double for the ws library's WebSocket. EventEmitter for the `message`/`close`/`error` handlers the proxy registers, plus the `send`/`close`/`readyState`
 * surface the proxy uses to write frames and probe state. Captured frames are appended to `sent` in send order, each handed to the onSend hook as it is sent so a
 * row can act at the moment a frame reaches the client, and a close records its code. The double models the ws pause contract the proxy relies on: a paused
 * socket emits no message events, and resume emits the buffered ones in arrival order.
 */
class FakeWebSocket extends EventEmitter {

  closeCode: number | null = null;
  isPaused = false;
  onSend: ((frame: unknown) => void) | null = null;
  pauseCount = 0;
  readyState = WS_OPEN;
  readonly sent: unknown[] = [];

  // Frames delivered while the socket was paused, held in arrival order until resume releases them.
  private readonly buffered: unknown[] = [];

  send(data: string): void {

    const frame: unknown = JSON.parse(data);

    this.sent.push(frame);
    this.onSend?.(frame);
  }

  close(code?: number): void {

    this.closeCode = code ?? null;
    this.readyState = 3;
    this.emit("close");
  }

  pause(): void {

    this.isPaused = true;
    this.pauseCount++;
  }

  resume(): void {

    this.isPaused = false;

    for(const frame of this.buffered.splice(0)) {

      this.emitFrame(frame);
    }
  }

  // Helper for tests to deliver a wire frame as if the remote client sent it.
  deliver(frame: unknown): void {

    if(this.isPaused) {

      this.buffered.push(frame);

      return;
    }

    this.emitFrame(frame);
  }

  // Returns the most recent frame whose method matches the predicate.
  lastEvent(method: string): unknown {

    return this.sent.findLast((frame) => (frame as { method?: string }).method === method);
  }

  // Returns every frame with the given method, in send order.
  eventsNamed(method: string): WireEvent[] {

    return this.sent.filter((frame) => (frame as { method?: string }).method === method) as WireEvent[];
  }

  // Returns the response frame carrying the given id, or undefined when none was sent.
  responseTo(id: number): WireResponse | undefined {

    return this.sent.find((frame) => (frame as { id?: number }).id === id) as WireResponse | undefined;
  }

  // Emits a frame the way the ws library hands one to the proxy, as the utf8 buffer the proxy decodes.
  private emitFrame(frame: unknown): void {

    this.emit("message", Buffer.from(JSON.stringify(frame), "utf8"));
  }
}

// An event frame as the client reads it.
interface WireEvent {

  readonly method: string;
  readonly params: { readonly sessionId?: string; readonly targetId?: string; readonly targetInfo?: { readonly targetId: string } };
  readonly sessionId?: string;
}

// A response frame as the client reads it.
interface WireResponse {

  readonly error?: { readonly code: number; readonly message: string };
  readonly id: number;
  readonly result?: { readonly sessionId?: string };
  readonly sessionId?: string;
}

/**
 * Builds the CDP TargetInfo of a page for a target id, the info the browser double answers Target.getTargetInfo with.
 * @param targetId - The target's id.
 * @returns The target's info.
 */
function pageInfo(targetId: string): Protocol.Target.TargetInfo {

  return { attached: false, browserContextId: "ctx", canAccessOpener: false, targetId, title: "Page " + targetId, type: "page", url: "https://" + targetId + "/" };
}

// What a browser double is built with, each defaulting to the straight-through behavior every other test wants.
interface FakeBrowserOptions {

  // False builds the browser sessions with no connection, the branch for a session that reports none.
  readonly connected?: boolean;

  // An error the browser session's creation fails with.
  readonly sessionError?: Error;

  // A gate the browser session's creation is held behind.
  readonly sessionGate?: Promise<void>;
}

/**
 * A test double for puppeteer-core's Browser. Its target's createCDPSession answers with the next browser-level FakeCdpSession, the first built at construction
 * so a row can set its answers before start() and each later one built as another proxy opens one, every one on the same FakeConnection. Each browser session
 * answers Target.getTargetInfo with a page's info for the id it names and a mint as Chrome does, through mint(). A session gate holds creation open so a test
 * can drive the window between start()'s handler wiring and the session it opens; a session error makes creation fail so a test can drive the failure branch.
 * A mint gate holds every mint's answer open until the test releases it, so a test can order a mint against cleanup(), and a held mint enters `minted` only
 * once the gate releases it.
 */
class FakeBrowser extends EventEmitter {

  readonly browserSessions: FakeCdpSession[] = [];
  readonly connection = new FakeConnection();
  mintGate: Promise<void> | null = null;
  readonly minted: FakeCdpSession[] = [];

  private opened = 0;
  private readonly options: FakeBrowserOptions;

  constructor(options: FakeBrowserOptions = {}) {

    super();

    this.options = options;
    this.browserSessions.push(this.makeBrowserSession());
  }

  // The browser session the first proxy opens.
  get browserSession(): FakeCdpSession {

    const [first] = this.browserSessions;

    assert.ok(first, "the browser double holds a browser session");

    return first;
  }

  target(): { createCDPSession: () => Promise<CDPSession> } {

    return {

      createCDPSession: async (): Promise<CDPSession> => {

        if(this.options.sessionGate) {

          await this.options.sessionGate;
        }

        if(this.options.sessionError) {

          throw this.options.sessionError;
        }

        if(this.opened === this.browserSessions.length) {

          this.browserSessions.push(this.makeBrowserSession());
        }

        const session = this.browserSessions[this.opened++];

        assert.ok(session, "a browser session stands for each proxy that opens one");

        return session as unknown as CDPSession;
      }
    };
  }

  // Builds a browser session answering Target.getTargetInfo and a mint, on this browser's connection unless the browser was built with none.
  private makeBrowserSession(): FakeCdpSession {

    return new FakeCdpSession((this.options.connected === false) ? null : this.connection, {

      "Target.attachToTarget": async (): Promise<unknown> => this.mint(),
      "Target.getTargetInfo": async (params: unknown): Promise<unknown> => ({ targetInfo: pageInfo((params as { targetId: string }).targetId) })
    }, "browser-session-" + String(this.browserSessions.length + 1));
  }

  // Chrome's answer to a mint: a session attached under the next real id, registered in the connection before the answer, as Chrome's Target.attachedToTarget
  // reaches Puppeteer's Connection ahead of it.
  private async mint(): Promise<{ sessionId: string }> {

    if(this.mintGate) {

      await this.mintGate;
    }

    const sessionId = "real-" + String(this.minted.length + 1);
    const session = new FakeCdpSession(this.connection, {}, sessionId);

    this.connection.register(sessionId, session as unknown as CDPSession);
    this.minted.push(session);

    return { sessionId };
  }
}

/**
 * Helper: constructs a fully-wired proxy session ready for tests to drive. Returns the proxy and the fakes the test will assert against.
 * @param browser - The browser double the proxy attaches to, a fresh one by default.
 * @returns The proxy and its fakes.
 */
async function makeProxy(browser = new FakeBrowser()): Promise<{ browser: FakeBrowser; proxy: CdpProxySession; ws: FakeWebSocket }> {

  const ws = new FakeWebSocket();
  const proxy = new CdpProxySession(ws as unknown as WebSocket, browser as unknown as Browser);

  await proxy.start();

  return { browser, proxy, ws };
}

/**
 * Helper: attaches the client to a page target through a browser-level Target.attachToTarget, and answers the synthetic id the proxy handed back with the
 * session the browser double minted for it.
 * @param fakes - The proxy's browser and socket fakes, as makeProxy() returns them.
 * @param targetId - The target to attach to.
 * @param id - The command's id.
 * @returns The minted session and the synthetic id the client addresses it by.
 */
async function attachPage(fakes: { browser: FakeBrowser; ws: FakeWebSocket }, targetId: string, id: number): Promise<{ minted: FakeCdpSession; sessionId: string }> {

  const { browser, ws } = fakes;
  const before = browser.minted.length;

  ws.deliver({ id, method: "Target.attachToTarget", params: { flatten: true, targetId } });
  await immediate();

  const sessionId = ws.responseTo(id)?.result?.sessionId;
  const minted = browser.minted[before];

  assert.ok((sessionId !== undefined) && minted, "precondition: the attach minted a session and answered its synthetic id");

  return { minted, sessionId };
}

/**
 * Helper: has Chrome attach a child session under a parent the client set to auto-attach, a frame or worker of its page: the child is registered in the
 * connection under its real id, as Puppeteer's Connection makes its session, and Chrome's Target.attachedToTarget is emitted on the parent.
 * @param browser - The browser double whose connection holds the child.
 * @param parent - The session the child is attached under.
 * @param childId - The child's real session id.
 * @returns The child session.
 */
function attachChild(browser: FakeBrowser, parent: FakeCdpSession, childId: string): FakeCdpSession {

  const child = new FakeCdpSession(browser.connection, {}, childId);

  browser.connection.register(childId, child as unknown as CDPSession);
  parent.emitAttached(childId, "iframe");

  return child;
}

/**
 * Helper: turns target discovery on with no target standing, so the client hears Target.* events.
 * @param fakes - The proxy's browser and socket fakes, as makeProxy() returns them.
 * @param id - The command's id.
 */
async function discover(fakes: { browser: FakeBrowser; ws: FakeWebSocket }, id: number): Promise<void> {

  fakes.browser.browserSession.setAnswer("Target.getTargets", async (): Promise<unknown> => ({ targetInfos: [] }));
  fakes.ws.deliver({ id, method: "Target.setDiscoverTargets", params: { discover: true } });
  await immediate();
}

/**
 * Helper: the session ids a session was asked to detach with Target.detachFromTarget, in send order.
 * @param session - The session the detaches were sent through.
 * @returns The ids.
 */
function detachesThrough(session: FakeCdpSession): string[] {

  return session.sent.filter((command) => command.method === "Target.detachFromTarget").map((command) => (command.params as { sessionId: string }).sessionId);
}

// The proxy's routing maps, by name, which a row reads to hold that a teardown left every one of them empty.
type RoutingMap = "childParents" | "originalEmits" | "sessionToTargetId" | "sessions";

/**
 * Helper: the size of each of the proxy's routing maps. The maps are the proxy's own, so this reads them through the instance rather than any surface.
 * @param proxy - The proxy.
 * @returns Each map's size by name.
 */
function routingSizes(proxy: CdpProxySession): Record<RoutingMap, number> {

  const state = proxy as unknown as Record<RoutingMap, ReadonlyMap<unknown, unknown>>;

  return { childParents: state.childParents.size, originalEmits: state.originalEmits.size, sessionToTargetId: state.sessionToTargetId.size,
    sessions: state.sessions.size };
}

// Every routing map empty, what a finished teardown leaves.
const EMPTY_ROUTING = { childParents: 0, originalEmits: 0, sessionToTargetId: 0, sessions: 0 };

/**
 * Helper: maps one sub-session through Target.attachToTarget, then holds every later mint behind a gate that the mapped session's detach releases. cleanup()
 * detaches that session first, through the browser session, so a mint held when cleanup begins resolves while cleanup's detach loop is still running rather
 * than after it has returned.
 * @param fakes - The proxy's browser and socket fakes, as makeProxy() returns them.
 * @returns The mapped sub-session whose detach releases the gate.
 */
async function holdMintsUntilCleanupDetaches(fakes: { browser: FakeBrowser; ws: FakeWebSocket }): Promise<FakeCdpSession> {

  const { browser } = fakes;
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const gate = Promise.withResolvers<void>();
  const { minted } = await attachPage(fakes, "t0", 100);

  browser.browserSession.setAnswer("Target.detachFromTarget", async (params: unknown): Promise<unknown> => {

    if((params as { sessionId: string }).sessionId === minted.id()) {

      gate.resolve();
    }

    return {};
  });
  browser.mintGate = gate.promise;

  return minted;
}

/**
 * Helper: mocks the logger's warn for a row and answers the mock, so a row reads the warn lines the proxy logs and the run prints none.
 * @param t - The row's test context.
 * @returns The warn mock.
 */
function mockWarn(t: TestContext): { mock: { calls: { arguments: unknown[] }[] } } {

  return t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
}

/* The proxy logs at info level on attach and detach. Tests don't assert on logs but the file logger may complain about a missing data directory; we suppress
 * those side effects by leaving the file logger uninitialized (which routes log calls to a buffer that drains on process exit). Each test resets the debug filter
 * so the proxy's gated forwarding behaves identically regardless of any prior debug state.
 */
beforeEach(() => {

  initDebugFilter("");
});

afterEach(() => {

  initDebugFilter("");
});

describe("CdpProxySession - browser-level command routing", () => {

  test("passes a browser-level command through to the browser session and forwards the response with the same id", async () => {

    const { browser, ws } = await makeProxy();

    // Stage the response Chrome would return for Browser.getVersion.
    browser.browserSession.setAnswer("Browser.getVersion", async (): Promise<unknown> => ({ product: "TestChrome/1.0", protocolVersion: "1.3" }));

    ws.deliver({ id: 42, method: "Browser.getVersion", params: {} });

    // Wait for the async dispatch.
    await immediate();

    const call = browser.browserSession.sent.find((c) => c.method === "Browser.getVersion");

    assert.ok(call, "Browser.getVersion was forwarded to the browser session");

    const response = ws.responseTo(42);

    assert.ok(response, "response was sent back to the client");
    assert.deepEqual(response.result, { product: "TestChrome/1.0", protocolVersion: "1.3" });
  });

  test("forwards CDP errors back to the client as { error } frames", async () => {

    const { browser, ws } = await makeProxy();

    browser.browserSession.setAnswer("Browser.getVersion", async (): Promise<never> => { throw new Error("boom"); });

    ws.deliver({ id: 7, method: "Browser.getVersion", params: {} });

    await immediate();

    const response = ws.responseTo(7);

    assert.ok(response?.error, "error frame was emitted");
    assert.equal(response.error.message, "boom");
  });
});

describe("CdpProxySession - Target domain synthesis", () => {

  test("Target.setDiscoverTargets enumerates existing targets and emits Target.targetCreated for each", async () => {

    const { browser, ws } = await makeProxy();
    const targetInfos = [ pageInfo("t1"), pageInfo("t2") ];

    browser.browserSession.setAnswer("Target.getTargets", async (): Promise<unknown> => ({ targetInfos }));

    ws.deliver({ id: 1, method: "Target.setDiscoverTargets", params: { discover: true } });

    await immediate();

    assert.equal(ws.eventsNamed("Target.targetCreated").length, 2, "one Target.targetCreated event per existing target");
  });

  test("Target.* events are NOT forwarded to the client when discoverTargets is off", async () => {

    const { browser, ws } = await makeProxy();

    // Without calling Target.setDiscoverTargets, the client should not receive Target.targetCreated events even when the underlying session emits them.
    browser.browserSession.emit("Target.targetCreated", { targetInfo: { targetId: "t1", type: "page", url: "https://example/" } });

    const targetEvents = ws.sent.filter((frame) => {

      const method = (frame as { method?: string }).method;

      return (typeof method === "string") && method.startsWith("Target.");
    });

    assert.equal(targetEvents.length, 0, "no Target.* events leaked to the client");
  });

  test("Target.setAutoAttach creates a sub-session per existing target and emits Target.attachedToTarget for each", async () => {

    const { browser, ws } = await makeProxy();

    browser.browserSession.setAnswer("Target.getTargets", async (): Promise<unknown> => ({ targetInfos: [ pageInfo("t1"), pageInfo("t2") ] }));

    ws.deliver({ id: 1, method: "Target.setAutoAttach", params: { autoAttach: true, flatten: true } });

    await immediate();

    const attached = ws.eventsNamed("Target.attachedToTarget");

    assert.equal(attached.length, 2, "one Target.attachedToTarget per existing target");
    assert.equal(browser.minted.length, 2, "two sub-sessions minted through the browser session");

    const sessionIds = attached.map((frame) => frame.params.sessionId);

    assert.equal(new Set(sessionIds).size, 2, "each attached event carries a unique sessionId");
  });

  test("Target.attachToTarget routes through getTargetInfo and returns the synthetic sessionId", async () => {

    const { browser, ws } = await makeProxy();

    ws.deliver({ id: 9, method: "Target.attachToTarget", params: { flatten: true, targetId: "tX" } });

    await immediate();

    const response = ws.responseTo(9);

    assert.ok(response, "response was sent");
    assert.ok(typeof response.result?.sessionId === "string", "response contains a sessionId");
    assert.deepEqual(browser.browserSession.sent.filter((c) => c.method === "Target.getTargetInfo").map((c) => c.params), [{ targetId: "tX" }],
      "the target's info was looked up through the browser session");
    assert.equal(browser.minted.length, 1, "exactly one sub-session was created");
  });

  test("a target created while auto-attach is on is minted through the browser session and announced with a synthetic sessionId", async () => {

    const { browser, ws } = await makeProxy();

    // Auto-attach with no existing targets, so the only attach this case can observe is the one the created event drives.
    browser.browserSession.setAnswer("Target.getTargets", async (): Promise<unknown> => ({ targetInfos: [] }));

    ws.deliver({ id: 1, method: "Target.setAutoAttach", params: { autoAttach: true, flatten: true } });
    await immediate();

    // The proxy subscribed to Target.targetCreated on the browser session during setup, and the handler takes its attachment from that closure.
    browser.browserSession.emit("Target.targetCreated", { targetInfo: pageInfo("t9") });
    await immediate();

    assert.equal(browser.minted.length, 1, "the created target was minted through the attachment captured at setup");

    const attached = ws.lastEvent("Target.attachedToTarget") as WireEvent | undefined;

    assert.ok(attached, "the attach was announced to the client");
    assert.equal(attached.params.targetInfo?.targetId, "t9", "the announcement names the created target");
    assert.equal(typeof attached.params.sessionId, "string", "the announcement carries a synthetic sessionId");
  });
});

describe("CdpProxySession - minting through the browser session", () => {

  test("a manual attach is announced in a Target.attachedToTarget ahead of its answer, carrying the id the answer hands back", async () => {

    // Discovery stays off: a manual attach is announced as Chrome announces one, whatever the client asked to discover.
    const { ws } = await makeProxy();

    ws.deliver({ id: 9, method: "Target.attachToTarget", params: { flatten: true, targetId: "tX" } });
    await immediate();

    const announced = ws.sent.findIndex((frame) => (frame as { method?: string }).method === "Target.attachedToTarget");
    const answered = ws.sent.findIndex((frame) => (frame as { id?: number }).id === 9);
    const response = ws.responseTo(9);

    assert.ok((announced >= 0) && (answered > announced), "the announcement went out ahead of the answer");
    assert.deepEqual(ws.sent[announced], { method: "Target.attachedToTarget",
      params: { sessionId: response?.result?.sessionId, targetInfo: pageInfo("tX"), waitingForDebugger: false } },
    "the announcement names the answered session, the target and no wait, at browser level");
  });

  test("a mint sends Target.attachToTarget with flatten on the browser session and routes the session the connection holds under Chrome's answer", async () => {

    // The shared connection double has no root attach of its own, so a mint that reached past the browser session would fail the row outright.
    const fakes = await makeProxy();
    const { browser, ws } = fakes;
    const { minted, sessionId } = await attachPage(fakes, "tA", 1);

    assert.deepEqual(browser.browserSession.sent.filter((c) => c.method === "Target.attachToTarget").map((c) => c.params), [{ flatten: true, targetId: "tA" }],
      "the attach went out on the browser session, flattened, naming the target");

    minted.setAnswer("Runtime.evaluate", async (): Promise<unknown> => ({ result: { type: "number", value: 1 } }));
    ws.deliver({ id: 2, method: "Runtime.evaluate", params: { expression: "1" }, sessionId });
    await immediate();

    assert.deepEqual(minted.sent, [{ method: "Runtime.evaluate", params: { expression: "1" } }],
      "the synthetic id routes to the session registered under Chrome's id");
    assert.deepEqual(ws.responseTo(2)?.result, { result: { type: "number", value: 1 } }, "and its answer reaches the client");
  });

  test("a client's attach whose answer names a session the connection does not hold is refused, announced nowhere and released through the browser session",
    async (t) => {

      const warn = mockWarn(t);
      const { browser, ws } = await makeProxy();

      browser.browserSession.setAnswer("Target.attachToTarget", async (): Promise<unknown> => ({ sessionId: "unheld" }));

      ws.deliver({ id: 9, method: "Target.attachToTarget", params: { flatten: true, targetId: "tX" } });
      await immediate();

      assert.deepEqual(ws.responseTo(9)?.error, { code: -32603, message: "attached session not found" }, "the attach is refused with an error");
      assert.equal(ws.eventsNamed("Target.attachedToTarget").length, 0, "nothing was announced");
      assert.deepEqual(detachesThrough(browser.browserSession), ["unheld"], "the id Chrome answered was released through the browser session");
      assert.deepEqual(warn.mock.calls.map((call) => call.arguments),
        [[ "CDP proxy could not route the session Chrome attached to target %s, so it released the session.", "tX" ]], "one warn line names the target");
    });

  test("an auto-attach whose answer names a session the connection does not hold announces nothing, releases it with one warn line, and the next target mints",
    async (t) => {

      const warn = mockWarn(t);
      const { browser, ws } = await makeProxy();

      let attaches = 0;

      browser.browserSession.setAnswer("Target.getTargets", async (): Promise<unknown> => ({ targetInfos: [ pageInfo("t1"), pageInfo("t2") ] }));
      browser.browserSession.setAnswer("Target.attachToTarget", async (): Promise<unknown> => {

        attaches++;

        if(attaches === 1) {

          return { sessionId: "unheld" };
        }

        const session = new FakeCdpSession(browser.connection, {}, "real-t2");

        browser.connection.register("real-t2", session as unknown as CDPSession);

        return { sessionId: "real-t2" };
      });

      ws.deliver({ id: 1, method: "Target.setAutoAttach", params: { autoAttach: true, flatten: true } });
      await immediate();

      const announced = ws.eventsNamed("Target.attachedToTarget");

      assert.deepEqual(announced.map((frame) => frame.params.targetInfo?.targetId), ["t2"], "only the routed target was announced");
      assert.deepEqual(detachesThrough(browser.browserSession), ["unheld"], "the unrouted id was released through the browser session");
      assert.equal(warn.mock.calls.length, 1, "with one warn line");
    });

  test("the browser session's own Target.attachedToTarget and Target.detachedFromTarget reach no client, while its other Target.* events still do",
    async () => {

      const fakes = await makeProxy();
      const { browser, ws } = fakes;

      await discover(fakes, 1);

      // A mint raises Chrome's attach on the browser session under the real id, which the client never addresses.
      browser.browserSession.emitAttached("real-9", "page");
      browser.browserSession.emitDetached("real-9");
      browser.browserSession.emit("Target.targetCreated", { targetInfo: pageInfo("t9") });

      assert.equal(ws.eventsNamed("Target.attachedToTarget").length, 0, "the attach was withheld");
      assert.equal(ws.eventsNamed("Target.detachedFromTarget").length, 0, "the detach was withheld");
      assert.equal(ws.eventsNamed("Target.targetCreated").length, 1, "a created target still reaches the client under discovery");
    });

  test("a client's detach of a minted session goes through the browser session with Target.detachFromTarget and never through the session's own detach",
    async () => {

      const fakes = await makeProxy();
      const { browser, ws } = fakes;
      const { minted, sessionId } = await attachPage(fakes, "tA", 1);

      ws.deliver({ id: 2, method: "Target.detachFromTarget", params: { sessionId } });
      await immediate();

      assert.deepEqual(detachesThrough(browser.browserSession), [minted.id()], "the browser session detached the session by its real id");
      assert.equal(minted.detachCalls, 0, "the session's own root detach was never called");
      assert.deepEqual(ws.eventsNamed("Target.detachedFromTarget"), [{ method: "Target.detachedFromTarget", params: { sessionId, targetId: "tA" } }],
        "the detach was announced once at browser level under the synthetic id");
      assert.deepEqual(ws.responseTo(2)?.result, {}, "and the command was answered");
    });

  test("every session-addressed Target.setAutoAttach, a minted session's and a child's, reaches Chrome with waitForDebuggerOnStart false", async () => {

    const fakes = await makeProxy();
    const { browser, ws } = fakes;
    const { minted, sessionId } = await attachPage(fakes, "tA", 1);
    const child = attachChild(browser, minted, "child-1");
    const sent = { autoAttach: true, filter: [{}], flatten: true, waitForDebuggerOnStart: true };
    const forwarded = { autoAttach: true, filter: [{}], flatten: true, waitForDebuggerOnStart: false };

    ws.deliver({ id: 2, method: "Target.setAutoAttach", params: sent, sessionId });
    ws.deliver({ id: 3, method: "Target.setAutoAttach", params: sent, sessionId: "child-1" });
    await immediate();

    assert.deepEqual(minted.sent.filter((c) => c.method === "Target.setAutoAttach").map((c) => c.params), [forwarded], "the minted session's was rewritten");
    assert.deepEqual(child.sent.filter((c) => c.method === "Target.setAutoAttach").map((c) => c.params), [forwarded], "and so was the child's");
    assert.deepEqual([ ws.responseTo(2), ws.responseTo(3) ].map((frame) => frame?.sessionId), [ sessionId, "child-1" ], "each answer reached the client");
  });
});

describe("CdpProxySession - sub-session routing", () => {

  test("a command with sessionId routes to the right sub-session", async () => {

    const fakes = await makeProxy();
    const { ws } = fakes;
    const { minted: subSession, sessionId } = await attachPage(fakes, "tA", 1);

    subSession.setAnswer("Runtime.evaluate", async (): Promise<unknown> => ({ result: { type: "string", value: "hello" } }));

    ws.deliver({ id: 2, method: "Runtime.evaluate", params: { expression: "1" }, sessionId });
    await immediate();

    const evalResponse = ws.responseTo(2);

    assert.equal(evalResponse?.sessionId, sessionId, "response echoes the client's sessionId");
    assert.deepEqual(evalResponse.result, { result: { type: "string", value: "hello" } });
    assert.equal(subSession.sent.length, 1, "sub-session received the command");
  });

  test("a command targeting an unknown sessionId returns an error frame", async () => {

    const { ws } = await makeProxy();

    ws.deliver({ id: 99, method: "Runtime.evaluate", params: { expression: "1" }, sessionId: "nonexistent" });
    await immediate();

    const response = ws.responseTo(99);

    assert.ok(response?.error, "error frame returned");
    assert.match(response.error.message, /session not attached/);
  });
});

describe("CdpProxySession - child sessions", () => {

  test("a child's Target.attachedToTarget on a minted session routes the child under its real id before the client hears it, its events forwarded under it",
    async () => {

      const fakes = await makeProxy();
      const { browser, ws } = fakes;

      await discover(fakes, 1);

      const { minted, sessionId } = await attachPage(fakes, "tA", 2);

      // At the moment the attach reaches the client, a command addressed to the child is dispatched, and routing reads the map in that same turn.
      ws.onSend = (frame: unknown): void => {

        if((frame as { method?: string }).method === "Target.attachedToTarget") {

          ws.onSend = null;
          ws.deliver({ id: 3, method: "Runtime.enable", sessionId: "child-1" });
        }
      };

      const child = attachChild(browser, minted, "child-1");

      assert.deepEqual(child.sent, [{ method: "Runtime.enable", params: undefined }], "the child was routable as its attach reached the client");

      await immediate();

      assert.equal(ws.responseTo(3)?.error, undefined, "the command was answered without error");
      assert.deepEqual(ws.eventsNamed("Target.attachedToTarget").at(-1), { method: "Target.attachedToTarget",
        params: { sessionId: "child-1", targetInfo: { targetId: "target-child-1", type: "iframe" }, waitingForDebugger: false }, sessionId },
      "Chrome's attach reached the client on the minted session's id, naming the child's real id");

      child.emit("Page.loadEventFired", { timestamp: 1 });

      assert.deepEqual(ws.lastEvent("Page.loadEventFired"), { method: "Page.loadEventFired", params: { timestamp: 1 }, sessionId: "child-1" },
        "the child's own events reach the client under its real id");
    });

  test("a repeated attach of a routed child patches its emit once, so each of its events reaches the client once and none after it is dropped", async () => {

    const fakes = await makeProxy();
    const { browser, ws } = fakes;
    const { minted } = await attachPage(fakes, "tA", 1);
    const child = attachChild(browser, minted, "child-1");

    minted.emitAttached("child-1", "iframe");
    child.emit("Page.loadEventFired", { timestamp: 1 });

    assert.equal(ws.eventsNamed("Page.loadEventFired").length, 1, "the child's event reached the client once");

    minted.emitDetached("child-1");
    child.emit("Page.loadEventFired", { timestamp: 2 });

    assert.equal(ws.eventsNamed("Page.loadEventFired").length, 1, "and none once the child was dropped, its emit restored");
  });

  test("Chrome's Target.detachedFromTarget for a child on its parent drops the child with no detach of its own and reaches the client once, on the parent's id",
    async () => {

      const fakes = await makeProxy();
      const { browser, ws } = fakes;

      await discover(fakes, 1);

      const { minted, sessionId } = await attachPage(fakes, "tA", 2);

      attachChild(browser, minted, "child-1");
      minted.emitDetached("child-1");

      ws.deliver({ id: 3, method: "Runtime.enable", sessionId: "child-1" });
      await immediate();

      assert.deepEqual(ws.eventsNamed("Target.detachedFromTarget"), [{ method: "Target.detachedFromTarget", params: { sessionId: "child-1" }, sessionId }],
        "Chrome's own detach reached the client once, on the parent's id");
      assert.match(ws.responseTo(3)?.error?.message ?? "", /session not attached/, "the child's id answers as unattached");
      assert.deepEqual([ detachesThrough(minted), detachesThrough(browser.browserSession) ], [ [], [] ], "and no detach was sent for it");
    });

  test("a client's detach of a child goes through its parent's session, and the child's detach reaches the client once, on its parent's id", async () => {

    const fakes = await makeProxy();
    const { browser, ws } = fakes;

    await discover(fakes, 1);

    const { minted, sessionId } = await attachPage(fakes, "tA", 2);
    const child = attachChild(browser, minted, "child-1");

    ws.deliver({ id: 3, method: "Target.detachFromTarget", params: { sessionId: "child-1" } });
    await immediate();

    // Chrome's own detach for the child arrives on the parent once the parent's detach command lands, and the proxy announced the child already.
    minted.emitDetached("child-1");

    assert.deepEqual(detachesThrough(minted), ["child-1"], "the parent's session detached the child");
    assert.deepEqual(detachesThrough(browser.browserSession), [], "the browser session detached nothing");
    assert.equal(child.detachCalls, 0, "the child's own root detach was never called");
    assert.deepEqual(ws.eventsNamed("Target.detachedFromTarget"), [{ method: "Target.detachedFromTarget",
      params: { sessionId: "child-1", targetId: "target-child-1" }, sessionId }], "the child's detach reached the client once, on the parent's id");
    assert.deepEqual(ws.responseTo(3)?.result, {}, "and the command was answered");
  });

  test("a parent's detach drops its child and grandchild deepest first with no detach of their own, announcing each on its parent's id ahead of the parent",
    async () => {

      const fakes = await makeProxy();
      const { browser, proxy, ws } = fakes;

      await discover(fakes, 1);

      const { minted, sessionId } = await attachPage(fakes, "tA", 2);
      const child = attachChild(browser, minted, "child-1");

      attachChild(browser, child, "grand-1");

      const sentBefore = ws.sent.length;

      ws.deliver({ id: 3, method: "Target.detachFromTarget", params: { sessionId } });
      await immediate();

      assert.deepEqual(ws.sent.slice(sentBefore), [
        { method: "Target.detachedFromTarget", params: { sessionId: "grand-1", targetId: "target-grand-1" }, sessionId: "child-1" },
        { method: "Target.detachedFromTarget", params: { sessionId: "child-1", targetId: "target-child-1" }, sessionId },
        { method: "Target.detachedFromTarget", params: { sessionId, targetId: "tA" } },
        { id: 3, result: {} }
      ], "the grandchild, then the child, then the parent, then the answer");
      assert.deepEqual(detachesThrough(browser.browserSession), [minted.id()], "the parent alone was detached, through the browser session");
      assert.deepEqual([ detachesThrough(minted), detachesThrough(child) ], [ [], [] ], "no detach went out for the child or the grandchild");
      assert.deepEqual(routingSizes(proxy), { childParents: 0, originalEmits: 1, sessionToTargetId: 0, sessions: 0 },
        "only the browser session's emit stays patched");
    });

  test("a child's target destroyed drops the child, a crashed child's among them, announced once on its parent's id though Chrome's own detach follows",
    async () => {

      const fakes = await makeProxy();
      const { browser, ws } = fakes;

      await discover(fakes, 1);

      const { minted, sessionId } = await attachPage(fakes, "tA", 2);

      attachChild(browser, minted, "child-1");
      browser.browserSession.emit("Target.targetDestroyed", { targetId: "target-child-1" });
      await immediate();
      minted.emitDetached("child-1");

      ws.deliver({ id: 3, method: "Runtime.enable", sessionId: "child-1" });
      ws.deliver({ id: 4, method: "Runtime.enable", sessionId });
      await immediate();

      assert.deepEqual(ws.eventsNamed("Target.detachedFromTarget"), [{ method: "Target.detachedFromTarget",
        params: { sessionId: "child-1", targetId: "target-child-1" }, sessionId }], "the child's detach reached the client once, on the parent's id");
      assert.deepEqual(detachesThrough(minted), ["child-1"], "the release went through the parent");
      assert.match(ws.responseTo(3)?.error?.message ?? "", /session not attached/, "the child's id answers as unattached");
      assert.equal(ws.responseTo(4)?.error, undefined, "while its parent still does");
    });

  test("a child Chrome dropped before its target's destruction is announced once, and the destruction finds nothing to detach", async () => {

    const fakes = await makeProxy();
    const { browser, ws } = fakes;

    await discover(fakes, 1);

    const { minted } = await attachPage(fakes, "tA", 2);

    attachChild(browser, minted, "child-1");
    minted.emitDetached("child-1");
    browser.browserSession.emit("Target.targetDestroyed", { targetId: "target-child-1" });
    await immediate();

    assert.equal(ws.eventsNamed("Target.detachedFromTarget").length, 1, "the child's detach reached the client once");
    assert.deepEqual([ detachesThrough(minted), detachesThrough(browser.browserSession) ], [ [], [] ], "and no detach was sent for it");
  });

  test("with discovery off, a child is routed and dropped while its attach and the detach announcements on its parent's id are withheld", async () => {

    const fakes = await makeProxy();
    const { browser, ws } = fakes;
    const { minted, sessionId } = await attachPage(fakes, "tA", 1);
    const child = attachChild(browser, minted, "child-1");

    ws.deliver({ id: 2, method: "Runtime.enable", sessionId: "child-1" });
    await immediate();

    assert.equal(child.sent.length, 1, "the child is routed");
    assert.equal(ws.eventsNamed("Target.attachedToTarget").length, 1, "and only the minted session's own attach reached the client");

    attachChild(browser, minted, "child-2");
    minted.emitDetached("child-2");
    ws.deliver({ id: 3, method: "Target.detachFromTarget", params: { sessionId } });
    await immediate();

    assert.deepEqual(ws.eventsNamed("Target.detachedFromTarget"), [{ method: "Target.detachedFromTarget", params: { sessionId, targetId: "tA" } }],
      "neither child's detach reached the client, the minted session's own at browser level alone");
  });

  test("a child attach arriving once cleanup has taken the attachment routes nothing", async () => {

    const fakes = await makeProxy();
    const { browser, proxy } = fakes;
    const first = await attachPage(fakes, "tA", 1);
    const second = await attachPage(fakes, "tB", 2);

    // cleanup() is parked at the first session's detach here, with the second session still routed and its emit patched.
    const cleaning = proxy.cleanup();

    assert.doesNotThrow(() => { attachChild(browser, second.minted, "child-1"); }, "the attach arrived without fault");
    await cleaning;

    assert.deepEqual(routingSizes(proxy), EMPTY_ROUTING, "nothing was routed behind cleanup");
    assert.deepEqual(detachesThrough(browser.browserSession), [ first.minted.id(), second.minted.id() ], "and the minted sessions alone were detached");
  });
});

describe("CdpProxySession - event forwarding", () => {

  test("a CDP-domain event emitted by the browser session is forwarded to the client", async () => {

    const { browser, ws } = await makeProxy();

    browser.browserSession.emit("Network.requestWillBeSent", { request: { url: "https://example/" }, requestId: "r1" });

    const event = ws.lastEvent("Network.requestWillBeSent") as { method: string; params: unknown } | undefined;

    assert.ok(event, "Network.requestWillBeSent was forwarded");
    assert.deepEqual(event.params, { request: { url: "https://example/" }, requestId: "r1" });
  });

  test("an event emitted by a sub-session is forwarded with the corresponding sessionId", async () => {

    const fakes = await makeProxy();
    const { ws } = fakes;
    const { minted: subSession, sessionId } = await attachPage(fakes, "tA", 1);

    subSession.emit("Page.loadEventFired", { timestamp: 1234 });

    const event = ws.lastEvent("Page.loadEventFired") as WireEvent | undefined;

    assert.ok(event, "Page.loadEventFired was forwarded");
    assert.equal(event.sessionId, sessionId, "event carries the right sessionId");
  });

  test("non-CDP events (no dot-named domain) are not forwarded", async () => {

    const { browser, ws } = await makeProxy();

    browser.browserSession.emit("sessiondetached", {});
    browser.browserSession.emit("disconnect", {});

    const forwarded = ws.sent.filter((frame) => {

      const method = (frame as { method?: string }).method;

      return (method === "sessiondetached") || (method === "disconnect");
    });

    assert.equal(forwarded.length, 0, "lifecycle events were not forwarded as CDP events");
  });
});

describe("CdpProxySession - commands that arrive during setup", () => {

  test("a command delivered before the browser session exists is answered after setup, never refused", async () => {

    const ws = new FakeWebSocket();
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const gate = Promise.withResolvers<void>();
    const browser = new FakeBrowser({ sessionGate: gate.promise });
    const proxy = new CdpProxySession(ws as unknown as WebSocket, browser as unknown as Browser);

    browser.browserSession.setAnswer("Target.getBrowserContexts", async (): Promise<unknown> => ({ browserContextIds: ["ctx"] }));

    // start() is left un-awaited so the test can drive the window between the handler wiring and the browser session.
    const started = proxy.start();

    assert.equal(ws.isPaused, true, "the socket is paused before setup's first await");

    ws.deliver({ id: 1, method: "Target.getBrowserContexts" });

    assert.equal(ws.sent.length, 0, "nothing answered the command while the socket was paused");

    gate.resolve();
    await started;

    // Let the released command's dispatch settle.
    await immediate();

    const response = ws.sent[0] as { error?: unknown; id?: number; result?: unknown } | undefined;

    assert.ok(response, "the buffered command was answered once setup completed");
    assert.equal(response.id, 1);
    assert.ok("result" in response, "the answer carries a result");
    assert.deepEqual(response.result, { browserContextIds: ["ctx"] }, "the answer carries the command's real result");
    assert.equal("error" in response, false, "the answer carries no error");
    assert.equal(ws.isPaused, false, "the socket resumed at the end of setup");
  });

  test("commands delivered during setup are answered in delivery order", async () => {

    const ws = new FakeWebSocket();
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const gate = Promise.withResolvers<void>();
    const browser = new FakeBrowser({ sessionGate: gate.promise });
    const proxy = new CdpProxySession(ws as unknown as WebSocket, browser as unknown as Browser);

    browser.browserSession.setAnswer("Browser.getVersion", async (): Promise<unknown> => ({ product: "TestChrome/1.0" }));
    browser.browserSession.setAnswer("Target.getBrowserContexts", async (): Promise<unknown> => ({ browserContextIds: [] }));

    const started = proxy.start();

    ws.deliver({ id: 1, method: "Browser.getVersion" });
    ws.deliver({ id: 2, method: "Target.getBrowserContexts" });

    gate.resolve();
    await started;
    await immediate();

    const responses = ws.sent.filter((frame) => typeof (frame as { id?: number }).id === "number") as { error?: unknown; id: number; result?: unknown }[];

    assert.deepEqual(responses.map((frame) => frame.id), [ 1, 2 ], "the answers arrived in the order the commands were delivered");

    for(const frame of responses) {

      assert.ok("result" in frame, "each answer carries a result");
      assert.equal("error" in frame, false, "no answer carries an error");
    }
  });

  test("the socket resumes only after target discovery is enabled", async () => {

    const ws = new FakeWebSocket();
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const gate = Promise.withResolvers<void>();
    const browser = new FakeBrowser({ sessionGate: gate.promise });
    const proxy = new CdpProxySession(ws as unknown as WebSocket, browser as unknown as Browser);
    const started = proxy.start();

    ws.deliver({ id: 1, method: "Target.getBrowserContexts" });

    gate.resolve();
    await started;
    await immediate();

    const calls = browser.browserSession.sent;

    assert.equal(calls[0]?.method, "Target.setDiscoverTargets", "the proxy's own discovery enable was the session's first command");

    const early = calls.findIndex((call) => call.method === "Target.getBrowserContexts");

    assert.ok(early > 0, "the client's early command reached the session after the discovery enable");
  });

  test("a failed browser session creation resumes the socket so the close can finish", async (t) => {

    mockWarn(t);

    const ws = new FakeWebSocket();
    const browser = new FakeBrowser({ sessionError: new Error("session creation refused") });
    const proxy = new CdpProxySession(ws as unknown as WebSocket, browser as unknown as Browser);

    await proxy.start();

    assert.equal(ws.pauseCount, 1, "setup paused the socket exactly once, so the resume is what cleared it");
    assert.equal(ws.isPaused, false, "the failure path resumed the socket so the close handshake can finish");
    assert.equal(ws.readyState, 3, "the failure path closed the socket");
  });

  test("a browser session that reports no connection closes the socket and announces nothing", async () => {

    const ws = new FakeWebSocket();

    /* The abstract CDPSession type admits a session that reports no connection, and no session created through the browser target reaches that state: puppeteer
     * returns the connection captured at construction. The fake can construct it, so this case asserts the branch's one observable effect.
     */
    const browser = new FakeBrowser({ connected: false });
    const proxy = new CdpProxySession(ws as unknown as WebSocket, browser as unknown as Browser);

    await proxy.start();

    assert.equal(ws.readyState, 3, "the branch closed the socket");
    assert.equal(ws.pauseCount, 1, "setup paused the socket exactly once, so the resume is what cleared it");
    assert.equal(ws.isPaused, false, "the branch resumed the socket so the close handshake can finish");
    assert.equal(browser.browserSession.sent.length, 0, "the discovery enable was never sent");

    ws.deliver({ id: 1, method: "Browser.getVersion" });
    await immediate();

    assert.equal(browser.browserSession.sent.length, 0, "a command delivered afterward reached nothing");
    assert.equal(ws.sent.length, 0, "no frame answered it");
  });

  test("a browser disconnect during session creation answers no command and detaches the late session", async () => {

    const ws = new FakeWebSocket();
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const gate = Promise.withResolvers<void>();
    const browser = new FakeBrowser({ sessionGate: gate.promise });
    const proxy = new CdpProxySession(ws as unknown as WebSocket, browser as unknown as Browser);
    const started = proxy.start();

    ws.deliver({ id: 1, method: "Target.getBrowserContexts" });
    browser.emit("disconnected");

    gate.resolve();
    await started;
    await immediate();

    assert.equal(ws.sent.length, 0, "the buffered command was dropped rather than refused");
    assert.equal(ws.readyState, 3, "the disconnect closed the socket");
    assert.equal(ws.isPaused, false, "closing the socket resumed it so the close handshake can finish");
    assert.equal(browser.browserSession.detachCalls, 1, "the session opened after the close was detached");
    assert.equal(browser.listenerCount("disconnected"), 0, "the disconnect listener was unsubscribed");
  });

  test("a command arriving on a closed socket is dropped and never forwarded to the browser", async () => {

    const { browser, ws } = await makeProxy();

    browser.browserSession.setAnswer("Browser.getVersion", async (): Promise<unknown> => ({ product: "TestChrome/1.0" }));

    ws.close();
    ws.deliver({ id: 1, method: "Browser.getVersion" });

    // Let any dispatch the drop was meant to prevent settle.
    await immediate();

    const methods = browser.browserSession.sent.map((call) => call.method);

    assert.equal(methods.includes("Browser.getVersion"), false, "the command was never forwarded to the browser session");
    assert.deepEqual(methods, ["Target.setDiscoverTargets"], "the proxy's own discovery enable stayed the session's only command");
    assert.equal(ws.responseTo(1), undefined, "no frame answered the command");
  });
});

describe("CdpProxySession - lifecycle", () => {

  test("Target.targetDestroyed detaches matching sub-sessions and emits Target.detachedFromTarget when discoverTargets is on", async () => {

    const fakes = await makeProxy();
    const { browser, ws } = fakes;

    // Enable discovery so the client will receive Target.* events.
    browser.browserSession.setAnswer("Target.getTargets", async (): Promise<unknown> => ({ targetInfos: [pageInfo("tA")] }));
    ws.deliver({ id: 1, method: "Target.setDiscoverTargets", params: { discover: true } });
    await immediate();

    const { minted: subSession } = await attachPage(fakes, "tA", 2);

    browser.browserSession.emit("Target.targetDestroyed", { targetId: "tA" });
    await immediate();

    const detached = ws.lastEvent("Target.detachedFromTarget") as WireEvent | undefined;

    assert.ok(detached, "Target.detachedFromTarget emitted");
    assert.equal(detached.params.targetId, "tA");
    assert.deepEqual(detachesThrough(browser.browserSession), [subSession.id()], "sub-session was detached");
  });

  test("WS close detaches every sub-session and the browser session", async () => {

    const fakes = await makeProxy();
    const { browser, ws } = fakes;
    const { minted: subSession } = await attachPage(fakes, "tA", 1);

    ws.close();

    // Let async cleanup settle.
    await immediate();

    assert.deepEqual(detachesThrough(browser.browserSession), [subSession.id()], "sub-session was detached on WS close");
    assert.equal(browser.browserSession.detachCalls, 1, "browser session was detached on WS close");
  });

  test("browser 'disconnected' triggers session teardown (per-session lifecycle ownership)", async () => {

    // The session subscribes to its own browser's "disconnected" event in start() and unsubscribes in cleanup(). This asserts the contract that a disconnected
    // browser tears down its attached session without any module-level broadcast or shared registry.
    const { browser, ws } = await makeProxy();

    // Sanity: while attached, the WS has not received a close. The fake captures sent frames; close is observed via readyState transition (set by ws.close()).
    assert.notEqual(ws.readyState, 3, "WS open before disconnect");
    assert.equal(browser.listenerCount("disconnected"), 1, "session subscribed exactly one disconnect listener");

    browser.emit("disconnected");

    // Let the WS close handler and async cleanup settle.
    await immediate();

    assert.equal(ws.readyState, 3, "WS closed when its browser disconnected");
    assert.equal(browser.browserSession.detachCalls, 1, "browser-level CDPSession detached during cleanup");
    assert.equal(browser.listenerCount("disconnected"), 0, "session unsubscribed its disconnect listener on cleanup");
  });

  test("subsequent browser 'disconnected' events after cleanup do not throw or re-trigger close", async () => {

    // After cleanup() runs, the session must be fully detached from its browser. A late "disconnected" arrival (e.g., a second emit by Puppeteer during teardown)
    // must be a structural no-op - otherwise we have re-entry into an already-cleaned session, which is the exact class of bug per-session ownership eliminates.
    const { browser, ws } = await makeProxy();

    ws.close();
    await immediate();

    assert.equal(browser.listenerCount("disconnected"), 0, "no disconnect listener after cleanup");

    // Emitting again must not throw and must not re-close (already closed) or otherwise mutate state.
    assert.doesNotThrow(() => browser.emit("disconnected"));
    assert.equal(ws.readyState, 3, "WS stays closed");
  });

  test("a Target.targetCreated emitted during cleanup's detaches under auto-attach mints nothing and announces nothing", async () => {

    /* cleanup() detaches the sub-sessions across sequential awaits while the browser session can still emit. One sub-session is mapped, so the loop has a
     * detach to wait on, and the created target is emitted while cleanup is parked there. cleanup() is called directly with the socket open, so any frame the
     * proxy sends after cleanup began reaches the wire to be read.
     */
    const { browser, proxy, ws } = await makeProxy();

    browser.browserSession.setAnswer("Target.getTargets", async (): Promise<unknown> => ({ targetInfos: [pageInfo("t1")] }));

    ws.deliver({ id: 1, method: "Target.setAutoAttach", params: { autoAttach: true, flatten: true } });
    await immediate();

    assert.equal(browser.minted.length, 1, "auto-attach minted a sub-session for the existing target");

    const sentBeforeCleanup = ws.sent.length;
    const cleaning = proxy.cleanup();

    // cleanup() is parked at its first detach here, so the event lands inside the teardown.
    browser.browserSession.emit("Target.targetCreated", { targetInfo: pageInfo("t2") });
    await cleaning;
    await immediate();

    const announced = ws.sent.slice(sentBeforeCleanup).filter((frame) => (frame as { method?: string }).method === "Target.attachedToTarget");

    assert.equal(browser.minted.length, 1, "the target created during cleanup minted no sub-session");
    assert.equal(announced.length, 0, "no attach was announced after cleanup began");
    assert.deepEqual(detachesThrough(browser.browserSession), browser.minted.map((session) => session.id()), "every sub-session the proxy minted is detached");
  });

  test("a sub-session creation in flight when cleanup starts is detached when it resolves and announced nothing", async () => {

    /* Auto-attach is enumerating when cleanup begins, its first mint held by the gate, and cleanup's detach of the mapped sub-session releases it, so the mint's
     * answer arrives while the detach loop is still running. The mint finds the attachment gone and releases the session through the browser session it took,
     * and the enumeration stops there, so the next target is never minted.
     */
    const fakes = await makeProxy();
    const { browser, proxy, ws } = fakes;
    const mapped = await holdMintsUntilCleanupDetaches(fakes);

    browser.browserSession.setAnswer("Target.getTargets", async (): Promise<unknown> => ({ targetInfos: [ pageInfo("t1"), pageInfo("t2") ] }));

    ws.deliver({ id: 1, method: "Target.setAutoAttach", params: { autoAttach: true, flatten: true } });
    await immediate();

    assert.equal(browser.minted.length, 1, "only the mapped sub-session exists while the first target's mint is held");

    const sentBeforeCleanup = ws.sent.length;

    await proxy.cleanup();
    await immediate();

    const minted = browser.minted;
    const announced = ws.sent.slice(sentBeforeCleanup).filter((frame) => (frame as { method?: string }).method === "Target.attachedToTarget");

    assert.equal(detachesThrough(browser.browserSession)[0], mapped.id(), "cleanup's loop detached the mapped sub-session, which released the gate");
    assert.equal(minted.length, 2, "the held mint resolved, and the enumeration minted nothing after it");
    assert.deepEqual(detachesThrough(browser.browserSession), [ mapped.id(), minted[1]?.id() ], "the session that resolved during cleanup's loop was released");
    assert.equal(announced.length, 0, "no attach was announced after cleanup began");
  });

  test("a Target.attachToTarget whose creation resolves after cleanup began answers an error frame and holds no session", async () => {

    // cleanup's detach of the mapped sub-session releases the held mint, so the attach's answer arrives while the detach loop is still running.
    const fakes = await makeProxy();
    const { browser, proxy, ws } = fakes;
    const mapped = await holdMintsUntilCleanupDetaches(fakes);

    ws.deliver({ id: 9, method: "Target.attachToTarget", params: { flatten: true, targetId: "tX" } });
    await immediate();

    assert.equal(ws.responseTo(9), undefined, "the attach is unanswered while its mint is held");

    await proxy.cleanup();
    await immediate();

    const response = ws.responseTo(9);
    const minted = browser.minted;

    assert.ok(response, "the attach was answered");
    assert.equal("result" in response, false, "the answer carries no sessionId");
    assert.deepEqual(response.error, { code: -32603, message: "browser attachment closed" }, "the answer is an error naming the closed attachment");
    assert.equal(detachesThrough(browser.browserSession)[0], mapped.id(), "cleanup's loop detached the mapped sub-session, which released the gate");
    assert.equal(minted.length, 2, "the held mint resolved");
    assert.deepEqual(detachesThrough(browser.browserSession), [ mapped.id(), minted[1]?.id() ], "the session it resolved with was released rather than held");
    assert.deepEqual(routingSizes(proxy), EMPTY_ROUTING, "and nothing stays routed");
  });

  test("cleanup takes every target listener it registered off the browser session", async () => {

    // The listeners are counted per event, so a removal that dropped one of them would show here even while every sub-session is still detached by the loop.
    const { browser, proxy } = await makeProxy();
    const session = browser.browserSession;

    assert.equal(session.listenerCount("Target.targetCreated"), 1, "setup registered one created listener");
    assert.equal(session.listenerCount("Target.targetDestroyed"), 1, "setup registered one destroyed listener");

    await proxy.cleanup();

    assert.equal(session.listenerCount("Target.targetCreated"), 0, "the created listener is gone after cleanup");
    assert.equal(session.listenerCount("Target.targetDestroyed"), 0, "the destroyed listener is gone after cleanup");
  });

  test("a late release whose detach rejects still answers the attach with the closed-attachment error", async () => {

    /* The session a mint's answer names after cleanup began goes through the same best-effort detach as every other release, so its rejection is absorbed
     * there. A rejection that escaped would reach the attach handler's catch, which answers with the rejection's own message, so the frame reads which happened.
     */
    const { browser, proxy, ws } = await makeProxy();
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const gate = Promise.withResolvers<void>();

    browser.mintGate = gate.promise;
    browser.browserSession.setAnswer("Target.detachFromTarget", async (): Promise<never> => { throw new Error("synthetic detach rejection"); });

    ws.deliver({ id: 9, method: "Target.attachToTarget", params: { flatten: true, targetId: "tX" } });
    await immediate();

    await proxy.cleanup();
    gate.resolve();
    await immediate();

    const response = ws.responseTo(9);

    assert.ok(response, "the attach was answered");
    assert.deepEqual(response.error, { code: -32603, message: "browser attachment closed" }, "the answer names the closed attachment, never the detach's rejection");
    assert.deepEqual(detachesThrough(browser.browserSession), [browser.minted[0]?.id()], "the release was attempted on the session the mint resolved with");
  });

  test("a detach that rejects, a child's through its parent and a minted session's through the browser session, leaves the teardown to finish whole",
    async () => {

      const fakes = await makeProxy();
      const { browser, proxy, ws } = fakes;
      const rejects = async (): Promise<never> => { throw new Error("synthetic detach rejection"); };
      const { minted } = await attachPage(fakes, "tA", 1);

      attachChild(browser, minted, "child-1");
      attachChild(browser, minted, "child-2");
      minted.setAnswer("Target.detachFromTarget", rejects);
      browser.browserSession.setAnswer("Target.detachFromTarget", rejects);

      ws.deliver({ id: 2, method: "Target.detachFromTarget", params: { sessionId: "child-1" } });
      await immediate();

      assert.deepEqual(ws.responseTo(2)?.result, {}, "the client's detach of the child was answered");

      await proxy.cleanup();

      assert.deepEqual([ detachesThrough(minted), detachesThrough(browser.browserSession) ], [ ["child-1"], [minted.id()] ], "each detach was attempted once");
      assert.equal(browser.browserSession.detachCalls, 1, "the browser session was detached after them");
      assert.deepEqual(routingSizes(proxy), EMPTY_ROUTING, "and every routing map is empty");
    });
});

describe("CdpProxySession - teardown", () => {

  test("cleanup takes the attachment first, detaches the browser session after every minted session, and leaves every routing map empty", async () => {

    const fakes = await makeProxy();
    const { browser, proxy, ws } = fakes;
    const browserDetachesAtEachRelease: number[] = [];

    browser.browserSession.setAnswer("Target.detachFromTarget", async (): Promise<unknown> => {

      browserDetachesAtEachRelease.push(browser.browserSession.detachCalls);

      return {};
    });

    const first = await attachPage(fakes, "tA", 1);
    const second = await attachPage(fakes, "tB", 2);

    attachChild(browser, attachChild(browser, first.minted, "child-1"), "grand-1");

    const sentBeforeCleanup = ws.sent.length;
    const cleaning = proxy.cleanup();

    // The attachment is gone before cleanup's first await, so a command arriving while cleanup runs is dropped rather than answered.
    ws.deliver({ id: 3, method: "Runtime.enable", sessionId: second.sessionId });
    await cleaning;
    await immediate();

    assert.equal(ws.sent.slice(sentBeforeCleanup).some((frame) => (frame as { id?: number }).id === 3), false, "the command met no attachment");
    assert.deepEqual(detachesThrough(browser.browserSession), [ first.minted.id(), second.minted.id() ], "each minted session detached through the browser session");
    assert.deepEqual(browserDetachesAtEachRelease, [ 0, 0 ], "while the browser session was still attached");
    assert.equal(browser.browserSession.detachCalls, 1, "which detached last");
    assert.deepEqual(routingSizes(proxy), EMPTY_ROUTING, "every routing map is empty");
  });

  // Each way a socket's teardown starts, and the close code the socket ends with, the browser's disconnect closing it with 1001.
  const teardowns: readonly (readonly [ string, (fakes: { browser: FakeBrowser; proxy: CdpProxySession; ws: FakeWebSocket }) => void, number | null ])[] = [

    [ "a client's disconnect", ({ ws }): void => { ws.close(); }, null ],
    [ "a socket error", ({ ws }): void => { ws.emit("error", new Error("synthetic socket error")); }, null ],
    [ "closeWith()", ({ proxy }): void => { proxy.closeWith(1011, "synthetic close"); }, 1011 ],
    [ "the browser's disconnect", ({ browser }): void => { browser.emit("disconnected"); }, 1001 ]
  ];

  for(const [ name, start, closeCode ] of teardowns) {

    test("a teardown driven by " + name + " detaches the minted sessions, drops their children and leaves every routing map empty", async (t) => {

      mockWarn(t);

      const fakes = await makeProxy();
      const { browser, proxy, ws } = fakes;
      const { minted } = await attachPage(fakes, "tA", 1);
      const child = attachChild(browser, minted, "child-1");

      start(fakes);
      await immediate();

      assert.equal(ws.closeCode, closeCode, "the socket's close code is the one this way of tearing down sets, if any");
      assert.deepEqual(detachesThrough(browser.browserSession), [minted.id()], "the minted session detached through the browser session");
      assert.deepEqual([ detachesThrough(minted), child.detachCalls ], [ [], 0 ], "the child was dropped with no detach of its own");
      assert.equal(browser.browserSession.detachCalls, 1, "the browser session detached");
      assert.deepEqual(routingSizes(proxy), EMPTY_ROUTING, "every routing map is empty");
    });
  }

  test("clients over one browser share no routing, and one client's teardown leaves another's whole", async () => {

    const browser = new FakeBrowser();
    const one = await makeProxy(browser);
    const other = await makeProxy(browser);
    const { minted, sessionId } = await attachPage(one, "tA", 1);

    attachChild(browser, minted, "child-1");

    other.ws.deliver({ id: 2, method: "Runtime.enable", sessionId });
    other.ws.deliver({ id: 3, method: "Runtime.enable", sessionId: "child-1" });
    await immediate();

    assert.deepEqual([ other.ws.responseTo(2), other.ws.responseTo(3) ].map((frame) => frame?.error?.code), [ -32602, -32602 ],
      "one client's minted session and child are unattached for the other");

    const theirs = await attachPage(other, "tB", 4);

    one.ws.close();
    await immediate();

    other.ws.deliver({ id: 5, method: "Runtime.enable", sessionId: theirs.sessionId });
    await immediate();

    assert.equal(other.ws.responseTo(5)?.error, undefined, "the other's session still routes after the first client's teardown");
    assert.deepEqual(routingSizes(one.proxy), EMPTY_ROUTING, "the first client's routing is empty");
    assert.deepEqual(routingSizes(other.proxy), { childParents: 0, originalEmits: 2, sessionToTargetId: 1, sessions: 1 }, "while the other's stands");
    assert.equal(browser.listenerCount("disconnected"), 1, "and the other's disconnect listener stays subscribed");
  });
});
