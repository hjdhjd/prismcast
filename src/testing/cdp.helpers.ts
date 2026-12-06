/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cdp.helpers.ts: Shared structural stubs for puppeteer's CDP surface, used by the tests that drive CDP commands and events through a shared session double: those of
 * browser/network/tabNetworkObserver.ts and of the modules layered on top of it (browser/network/hlsPlaylistObserver.ts; manifestInterceptor.ts's own tests inject a fake
 * observe factory instead of driving raw CDP events through these stubs), the shared tuning tests of the guide recovery's site-data clear, the Comcast Polymer tests
 * of the channelmap replay, which hand their session to the general page double in page.helpers.ts through its cdpSession option, the tests of Chrome's
 * graceful close, which answer its cookie read and sets method by method, and the debugging proxy's tests, which answer its attaches and detaches on the
 * browser session and route the sessions it attaches by their ids. It also drives Puppeteer's own protocol timeout for the tests that classify one.
 */

import type { CDPSession, Page } from "puppeteer-core";
import { CallbackRegistry } from "puppeteer-core/internal/common/CallbackRegistry.js";
import { EventEmitter } from "node:events";

/* Why this module exists. The puppeteer surface our observers depend on - CDPSession.send/detach/on/off/emit/removeAllListeners/connection() and the
 * Connection.session(sessionId) lookup - is the same regardless of which observer is being tested, so the FakeCdpSession + FakeConnection + makeFakeCdpPage
 * trio lives here as the single source of truth rather than as a near-identical fixture in every observer test file, where such copies drift each time
 * puppeteer's surface changes. Centralizing the stubs means a puppeteer-rename or addition is one edit, not N.
 *
 * What's stubbed.
 *
 *   - FakeCdpSession extends EventEmitter and adds: a record of every send(method, params) call (sent), an optional per-method answer map the constructor
 *     takes, whose answer for a method send() returns once the call is recorded (undefined for a method the map does not name), setAnswer() to set or replace
 *     a method's answer after construction, a detach() call counter, a per-event listener-op spy (listenerOps) that records every on/off/removeAllListeners
 *     invocation the observer makes, a connection() method returning the constructor's connection (mirroring puppeteer's nullable Connection | undefined
 *     contract), an id() method returning the id the constructor was given, and named emit helpers for each CDP event its consumers read
 *     (Network.responseReceived, Target.attachedToTarget, Target.detachedFromTarget, Fetch.requestPaused).
 *   - FakeConnection holds a register/session map so tests can wire up child CDPSessions and have them resolved by sessionId in the way puppeteer's flatten
 *     mode does.
 *   - makeFakeCdpPage returns a Page-shaped object whose createCDPSession resolves with the supplied root session and whose isClosed() reflects the closed
 *     constructor flag - the minimum surface our observers touch on a Page.
 *   - driveProtocolTimeout is no stub: it runs Puppeteer's own callback registry to the protocol timeout, so a row holds the real error a command Chrome never
 *     answers rejects with rather than a copy of its message.
 *
 * The classes carry the full feature set (listener-op spying, null-connection support, every emit helper); consumers that don't need a given field simply
 * never read it. This keeps the stub as one shape, avoiding a second near-identical fixture that would drift from it.
 */

/**
 * One captured CDP send() invocation. Tests inspect this list to assert that the observer issued the expected commands (Target.setAutoAttach, Network.enable,
 * Network.disable). The method name is the CDP method string; params is whatever the observer passed.
 */
export interface CapturedCdpCommand {

  // CDP method name (e.g., "Network.enable", "Target.setAutoAttach").
  method: string;

  // Whatever params object the observer passed; opaque to the stub.
  params: unknown;
}

/**
 * One listener-registration operation observed on a FakeCdpSession. Tests assert that disposal removes every listener the observer installed, which the
 * tabNetworkObserver tests verify by inspecting the recorded "removeAll" entries.
 */
export interface CdpSessionListenerOp {

  // Event name passed to on / off / removeAllListeners. The literal "*" is used for the all-events form of removeAllListeners().
  event: string;

  // Which operation: a listener was added (on), removed (off), or all-removed (removeAll).
  op: "on" | "off" | "removeAll";
}

/**
 * How a FakeCdpSession answers one method: given the call's params, the promise its send() settles as, which may be one that never settles, the stand-in for a
 * command Chrome never answers.
 */
export type CdpAnswer = (params: unknown) => Promise<unknown>;

/**
 * Structural stub of puppeteer's CDPSession. Carries the public surface the observers use - send(), detach(), connection(), and the EventEmitter contract
 * inherited from node:events. The constructor accepts a FakeConnection or null so tests can exercise both the connected-session happy path and the puppeteer
 * "no connection (session detached)" branch.
 *
 * The constructor's optional second argument answers commands method by method: a map from a CDP method to the answer its send() returns, given the call's
 * params, so a row decides for each method whether Chrome resolves the command, refuses it, or never answers it. A method the map does not name answers
 * undefined, every send is recorded before its answer runs, and setAnswer() sets or replaces one method's answer after construction, for a row that builds
 * its sessions before it knows each answer. The optional third argument is the id id() answers, the id Chrome attached the session under.
 *
 * The class spies on on/off/removeAllListeners through a wrap-at-construction technique: it captures the EventEmitter's original methods bound to this and
 * replaces the public methods with wrappers that record the operation into listenerOps before delegating. This lets tests assert disposal removed every
 * listener the observer installed without relying on EventEmitter internals.
 */
export class FakeCdpSession extends EventEmitter {

  // Counter incremented on each detach() call. The observer's disposal path calls detach in best-effort fire-and-forget mode; tests assert this counter
  // equals the expected number of detach calls (typically 1 for normal disposal).
  public detachCalls = 0;

  // Append-only listener-operation log. The observer's disposal path is expected to call removeAllListeners on every event it subscribed to; tests inspect
  // this list to confirm those operations happened.
  public listenerOps: CdpSessionListenerOp[] = [];

  // Append-only record of every send() call. Tests inspect this to verify the observer issued the expected CDP commands.
  public readonly sent: CapturedCdpCommand[] = [];

  // The answer for each method the constructor's map or setAnswer() names. It is held as a Map rather than the object it was given, so a method name never
  // reaches a member the object inherits.
  readonly #answers: Map<string, CdpAnswer>;

  // Private connection reference. Exposed via the connection() method below, matching puppeteer's instance-method shape rather than a public field.
  readonly #connection: FakeConnection | null;

  // The session's id, exposed via the id() method below as puppeteer's is.
  readonly #id: string;

  public constructor(connection: FakeConnection | null, answers: Readonly<Record<string, CdpAnswer>> = {}, id = "") {

    super();

    this.#answers = new Map(Object.entries(answers));
    this.#connection = connection;
    this.#id = id;

    // Spy on add/remove operations so tests can assert that disposal removes every listener installed by the observer. The wrappers preserve the original
    // EventEmitter behavior - they just record the operation before delegating to the bound originals.
    const originalOn = this.on.bind(this);
    const originalOff = this.off.bind(this);
    const originalRemoveAll = this.removeAllListeners.bind(this);

    this.on = (event: string | symbol, handler: (...args: unknown[]) => void): this => {

      this.listenerOps.push({ event: String(event), op: "on" });

      return originalOn(event, handler);
    };

    this.off = (event: string | symbol, handler: (...args: unknown[]) => void): this => {

      this.listenerOps.push({ event: String(event), op: "off" });

      return originalOff(event, handler);
    };

    this.removeAllListeners = (event?: string | symbol): this => {

      this.listenerOps.push({ event: String(event ?? "*"), op: "removeAll" });

      return originalRemoveAll(event);
    };
  }

  // CDP send() - records the call, yields a microtask, then answers with the method's answer from the constructor's map, or undefined for a method the map does
  // not name. The yield keeps the microtask boundary at the call site that puppeteer's real send() puts there by awaiting a wire roundtrip, rather than
  // collapsing it into a synchronous resolution, and an answer that rejects rejects the send.
  public async send(method: string, params?: unknown): Promise<unknown> {

    this.sent.push({ method, params });

    await Promise.resolve();

    return this.#answers.get(method)?.(params);
  }

  // Sets the answer send() returns for one method, replacing any the constructor's map or an earlier call gave it. A send reads its answer after the microtask
  // it yields, so the replacement reaches every send whose answer has not yet run.
  public setAnswer(method: string, answer: CdpAnswer): void {

    this.#answers.set(method, answer);
  }

  // CDP detach() - records the call via detachCalls and resolves. The observer's dispose path treats detach failures as benign, so the stub never rejects.
  // Same async-with-microtask pattern as send() above for parity with puppeteer's real detach().
  public async detach(): Promise<void> {

    this.detachCalls++;

    await Promise.resolve();
  }

  // CDP connection() - returns the FakeConnection passed at construction, or null when constructed without one. Mirrors puppeteer's Connection | undefined
  // contract so the observer's null-branch is exercised when the test constructs the session with null.
  public connection(): FakeConnection | null {

    return this.#connection;
  }

  // CDP id() - returns the id passed at construction, an empty string when none was, matching puppeteer's CDPSession.id(): the id Chrome attached the session
  // under, which a session attached through another one is detached by.
  public id(): string {

    return this.#id;
  }

  /* Named emit helpers - tests use these instead of raw emit() so the event payload shape is centralized here, not duplicated at every emit site. The payloads
   * match the structural shapes the observers parse out of the CDP protocol. */

  // Emits a Network.responseReceived event with the supplied URL, optional headers and HTTP status. Headers default to an empty object, matching CDP's behavior
  // when the response carries no headers, and the status to 200, so a row that does not exercise a server's refusal reads a served response.
  public emitResponse(url: string, headers?: Record<string, string>, status = 200): void {

    this.emit("Network.responseReceived", { response: { headers: headers ?? {}, status, url } });
  }

  // Emits a Target.attachedToTarget event for a child target with the supplied sessionId and CDP target type ("page", "iframe", "service_worker", "worker",
  // "shared_worker", "browser", etc.). The targetId is derived deterministically from the sessionId so tests do not need to construct it manually.
  public emitAttached(sessionId: string, type: string): void {

    this.emit("Target.attachedToTarget", { sessionId, targetInfo: { targetId: "target-" + sessionId, type }, waitingForDebugger: false });
  }

  // Emits a Target.detachedFromTarget event for the supplied sessionId. The observer responds by removing its listeners from the corresponding child session.
  public emitDetached(sessionId: string): void {

    this.emit("Target.detachedFromTarget", { sessionId });
  }

  // Emits a Fetch.requestPaused event for a request paused at the request stage, carrying the supplied request id and URL, the fields a pause handler reads to
  // decide whether it fulfils the request or continues it.
  public emitRequestPaused(requestId: string, url: string): void {

    this.emit("Fetch.requestPaused", { request: { url }, requestId });
  }
}

/**
 * Structural stub of puppeteer's Connection. Provides the session(sessionId) lookup the code under test uses to resolve a freshly-attached target's sessionId
 * into a CDPSession. Tests register sessions via register() before emitting the corresponding Target.attachedToTarget event, or before answering the attach
 * that names them, so the lookup succeeds.
 */
export class FakeConnection {

  // Private sessionId -> CDPSession map. Tests populate via register() before driving the observer.
  readonly #sessions = new Map<string, CDPSession>();

  // Registers a child session under the given sessionId. The observer will resolve the child via session() after receiving Target.attachedToTarget.
  public register(sessionId: string, session: CDPSession): void {

    this.#sessions.set(sessionId, session);
  }

  // Returns the CDPSession registered for the supplied sessionId, or null if none is registered. Matches puppeteer's Connection.session(sessionId) shape.
  public session(sessionId: string): CDPSession | null {

    return this.#sessions.get(sessionId) ?? null;
  }
}

/**
 * Returns a Page-shaped object whose createCDPSession() resolves with the supplied root FakeCdpSession and whose isClosed() returns the supplied closed flag.
 * This is the minimum surface the observers touch on a Page; everything else is unused and intentionally absent.
 *
 * @param rootSession - The FakeCdpSession returned by createCDPSession().
 * @param closed - Whether isClosed() should report true. Defaults to false. Tests exercising the closed-page branch pass true.
 * @returns A Page-shaped object suitable for passing to observers under test.
 */
export function makeFakeCdpPage(rootSession: FakeCdpSession, closed = false): Page {

  return {

    // Declared async with an await for parity with puppeteer's real createCDPSession() (which awaits a wire roundtrip). Collapsing to a synchronous Promise
    // would hide a microtask boundary that production code path crosses, which can mask order-of-operations bugs in tests.
    createCDPSession: async (): Promise<CDPSession> => {

      await Promise.resolve();

      return rootSession as unknown as CDPSession;
    },
    isClosed: (): boolean => closed
  } as unknown as Page;
}

// The timeout a driven protocol timeout is armed with, in milliseconds: short, so a row waits a moment of real time on Puppeteer's own timer rather than the
// launch's limit.
const DRIVEN_PROTOCOL_TIMEOUT_MS = 10;

/**
 * Drives Puppeteer's own protocol timeout with no Chrome: one command is created on a real callback registry, the registry every connection and session sends
 * through, with a short timeout and no reply ever sent. The value it rejects with is exactly what a command Chrome never answers rejects with at the launch's
 * limit: a ProtocolError whose message names the command and asks for a higher protocolTimeout.
 * @param method - The DevTools Protocol method the command names, which the error's message leads with.
 * @returns The value the command rejected with.
 */
export async function driveProtocolTimeout(method: string): Promise<Error> {

  const registry = new CallbackRegistry(() => 1, () => undefined);

  try {

    await registry.create(method, DRIVEN_PROTOCOL_TIMEOUT_MS, () => { /* No reply is ever sent, so the command runs out of time. */ });
  } catch(error) {

    if(error instanceof Error) {

      return error;
    }

    throw error;
  }

  throw new Error("The command was expected to time out and did not.");
}
