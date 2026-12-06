/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cdp.ts: Chrome DevTools Protocol proxy for PrismCast.
 *
 * PrismCast launches Chrome with --remote-debugging-pipe so it can install its capture extension, which means Chrome's standard --remote-debugging-port
 * CDP surface is not available. This module fills the gap by exposing a CDP-compatible HTTP and WebSocket surface at /cdp that translates external CDP traffic
 * into Puppeteer CDPSession calls. The result: chrome://inspect, puppeteer.connect({ browserURL }), and chrome-remote-interface all attach to the running browser
 * as if Chrome had been launched with a debugging port, without disturbing PrismCast's own pipe-based session.
 *
 * Surfaces exposed (all gated on isCategoryEnabled("cdp") at request time, so they appear and disappear in sync with the cdp toggle in /debug):
 *
 *   GET  /cdp/json/version         Browser metadata + webSocketDebuggerUrl for the browser-level WS.
 *   GET  /cdp/json                 Target list, one entry per attachable target.
 *   GET  /cdp/json/list            Alias of /cdp/json (matches the Chrome convention).
 *   WS   /cdp/devtools/browser/X   Browser-level CDP with flat multiplexing.
 *
 * Multiplexing model. Each WS connection owns one browser-level Puppeteer CDPSession (the attachment's session) and routes every sub-session the client reaches
 * through it by the id the client addresses it by. We synthesize the browser-level Target.setDiscoverTargets, Target.setAutoAttach, Target.attachToTarget and
 * Target.detachFromTarget locally and pass every other command through to the session it names, Target.getTargets and Target.getTargetInfo included. A session
 * the proxy mints is attached with Target.attachToTarget on the browser session and taken from the Connection under the id Chrome answers, so Chrome raises
 * the attach on that session, where PrismCast's own Puppeteer never listens, and never at the root, where Puppeteer would read PrismCast's own attach of the
 * same target as a manual one and leave it paused. The client addresses a minted session by a synthetic id, opaque to it, that the proxy announces in a
 * Target.attachedToTarget ahead of a manual attach's answer, as Chrome does. A child session Chrome attaches under a session the client set to auto-attach, a
 * page's cross-site frame or worker, is routed under its real id before the client hears its attach, and every session-addressed Target.setAutoAttach reaches
 * Chrome with waitForDebuggerOnStart false, so a client's connection holds no frame of any page paused, PrismCast's tuned and streaming pages among them.
 * Events from each session are forwarded to the WS with the id the client addresses it by via an emit-monkey-patch (capturing the dot-named CDP events without
 * coupling to any private Puppeteer API).
 *
 * Lifecycle. WS close detaches every session the proxy minted through the browser session, drops each child with the session it was attached through, and
 * restores the patched emits. The CDP `Target.targetDestroyed` event observed on our browser session detaches every session on that target and removes its
 * entries. Each detach reaches the client once: a minted session's as a synthetic browser-level `Target.detachedFromTarget`, and a child's on its parent's id,
 * Chrome's own when Chrome dropped the child and the proxy's otherwise. Puppeteer's `disconnected` event closes every active WS with code 1001 (going away) so
 * external clients see a clean teardown when the browser crashes or is closed.
 *
 * Known limits. The proxy mints a session on every target the browser-level auto-attach enumerates or discovery reports, whatever its type, so a service
 * worker it attaches to is kept alive while the client stays connected. A Puppeteer client meets each page twice, as the session the proxy mints for it and as
 * the child its tab's session auto-attaches. A session's child attaches are routed but withheld from a client that has not turned discovery on, as every
 * Target.* event is, which a Puppeteer client does at connect. And a browser-level Target.attachToBrowserTarget or Target.autoAttachRelated passes through,
 * its attach neither forwarded nor routed.
 */

import type { Browser, CDPSession, Connection, Protocol } from "puppeteer-core";
import type { Express, Request, Response } from "express";
import type { Server as HttpServer, IncomingMessage } from "node:http";
import { LOG, formatError, getPackageVersion, isCategoryEnabled } from "../../utils/index.ts";
import { WebSocket, WebSocketServer } from "ws";
import type { Nullable } from "../../types/index.ts";
import type { Socket } from "node:net";
import { getBrowserInstance } from "../../browser/chrome/browserAccess.ts";

/* Module-level state. The WebSocketServer is created in `noServer` mode so the HTTP server's upgrade event remains the single dispatch point; we route
 * /cdp/devtools/* upgrades into the WSS and leave any other upgrade requests untouched so future features can claim them.
 *
 * Lifecycle ownership lives one layer down: each CdpProxySession subscribes to its own browser's `disconnected` event in start() and unsubscribes in cleanup().
 * That keeps ownership per-session rather than as a module-level "track the current browser, broadcast over a Set of active sessions" scheme, which would encode
 * a per-instance concern (this WS attached to that browser) as shared state and race when listener registration outran rotation. Discovery endpoints likewise hold no
 * disconnect subscription: the discoverySessions WeakMap is keyed by Browser identity, so rotation invalidates structurally and the old entry GCs with its
 * browser.
 */
let wss: Nullable<WebSocketServer> = null;

/* Browser-hosted origins permitted to open a CDP debugging socket. Chrome serves its own DevTools frontend from devtools://devtools, which is the origin the
 * frontend reached through chrome://inspect presents. Nothing else belongs here: the devtoolsFrontendUrl the discovery endpoint hands out is a path relative to
 * PrismCast's own origin that PrismCast serves no route for, matching Chrome's convention of letting the browser supply its own frontend, so no hosted frontend
 * is ever loaded on this proxy's behalf. Admitting another frontend is a one-line addition here.
 */
const CDP_ALLOWED_ORIGINS: ReadonlySet<string> = new Set(["devtools://devtools"]);

/* CDP wire types. We model what the proxy exchanges over the WebSocket; the Protocol namespace gives us the per-domain types so the synthesized Target.*
 * messages stay byte-compatible with what Chrome itself would emit.
 */

/**
 * A CDP wire request received from a connected client. `id` is the client's correlation token; we echo it back in the response. `sessionId` is present when the
 * client is addressing a sub-session attached via Target.attachToTarget; absent for browser-level commands.
 */
interface CdpRequest {

  readonly id: number;
  readonly method: string;
  readonly params?: unknown;
  readonly sessionId?: string;
}

/**
 * A CDP wire response sent to the client. Either result or error is populated, never both.
 */
interface CdpResponse {

  readonly error?: { readonly code: number; readonly message: string };
  readonly id: number;
  readonly result?: unknown;
  readonly sessionId?: string;
}

/**
 * A CDP wire event sent to the client. No `id`; sessionId is present for events emitted by a sub-session.
 */
interface CdpEvent {

  readonly method: string;
  readonly params?: unknown;
  readonly sessionId?: string;
}

/**
 * Builds the public-facing webSocketDebuggerUrl for a target. Chrome's wire convention puts the host:port of the debugging port at the front and a path
 * identifying the target underneath /devtools. We mirror that shape so external clients recognize the URL as standard CDP.
 * @param req - The current Express request, used to derive host + protocol so the URL reflects how the client actually reached us.
 * @param suffix - The target-specific path under /devtools (e.g., "browser/<id>", "page/<id>").
 * @returns The ws:// URL.
 */
function makeWsUrl(req: Request, suffix: string): string {

  // Express exposes the Host header at req.headers.host. We fall back to the request hostname plus the accepting socket's local port only if the Host header
  // is absent, which should not happen for HTTP/1.1 clients but is defensive.
  const host = req.headers.host ?? (req.hostname + ":" + String(req.socket.localPort ?? ""));

  // The proxy speaks ws (not wss) because PrismCast's HTTP listener is plain HTTP. If a reverse proxy fronts PrismCast with TLS, the operator is responsible for
  // adjusting tooling that needs wss.
  return "ws://" + host + "/cdp/devtools/" + suffix;
}

/* Per-browser CDPSession cache used by the GET /cdp/json endpoints to query Chrome for the live target list. Keyed by Browser identity so rotation auto-invalidates
 * - the entry for the previous browser is unreferenced (along with the browser itself) and the next discovery call against the new browser is a structural cache
 * miss. Each entry is stored as a pending Promise rather than a resolved value so concurrent callers per browser serialize on the same in-flight creation; storing
 * the resolved value would let two simultaneous requests each create their own session (the slower one overwriting the faster one's reference and leaking the
 * orphan).
 */
const discoverySessions = new WeakMap<Browser, Promise<CDPSession>>();

/**
 * Returns a working browser-level CDPSession for discovery, lazily creating one per Browser identity and re-creating it once a previously created session later
 * reports itself detached (e.g., after a transient CDP error surfaces post-creation). A creation attempt that itself rejects evicts itself from the cache, so the
 * next call attempts a fresh session while every caller already awaiting the failed attempt still receives its failure. Concurrent callers against the same
 * browser share the same in-flight Promise; callers against a different browser get their own.
 * @param browser - The active Puppeteer Browser.
 * @returns A CDPSession attached to the browser target.
 */
async function getDiscoverySession(browser: Browser): Promise<CDPSession> {

  const existing = discoverySessions.get(browser);

  if(existing) {

    const cached = await existing;

    if(!cached.detached) {

      return cached;
    }
  }

  const session = browser.target().createCDPSession();

  discoverySessions.set(browser, session);

  /* Evict a failed creation so the next call gets a fresh attempt instead of replaying a cached rejection forever. The delete is unconditional rather than
   * guarded on the slot still holding this promise, and that is sound rather than careless: this function is the map's only writer (the one get above and the
   * one set on the line above), a browser rotation keys an entirely different WeakMap slot, and this handler is armed at creation so it runs ahead of any
   * later awaiter of the same settlement - nothing can interpose a newer entry between this promise's rejection and its eviction. Observing the rejection here
   * does not swallow it: a caller already awaiting this promise still receives the failure.
   */
  void session.then(undefined, (): void => {

    discoverySessions.delete(browser);
  });

  return session;
}

/* Puppeteer's CDPSession.send is strongly typed via ProtocolMapping so the compiler enforces correctness when callers know the method name at authoring time. The
 * proxy forwards arbitrary method strings from external clients, so we cast to a method-erased signature at this single boundary; runtime behavior is identical
 * and the wire protocol enforces the shape on both sides. Confining this send-forwarding cast to one helper avoids scattering it across every passthrough call
 * site.
 */
type ErasedCdpSend = (method: string, params?: unknown) => Promise<unknown>;

/**
 * Sends a CDP command on a given session. Wrapper around CDPSession.send that erases the method generic so we can forward arbitrary methods received over the
 * wire.
 * @param session - The CDP session.
 * @param method - The CDP method name.
 * @param params - The CDP parameters.
 * @returns The CDP result.
 */
async function sendCdp(session: CDPSession, method: string, params?: unknown): Promise<unknown> {

  return (session.send as unknown as ErasedCdpSend)(method, params);
}

/**
 * Detaches a CDP session the proxy is releasing, resolving whether or not the detach succeeds. Every detach the proxy sends goes through here. A session id
 * names a session attached through the given one, which is detached there with Target.detachFromTarget, as Puppeteer's own silent detach does, because
 * CDPSession.detach() sends at the root rather than on the session the target was attached through. With no id, the given session detaches itself, which is
 * how the browser session, attached at the root, is released.
 * @param session - The session to detach, or the one the released session was attached through.
 * @param sessionId - The id of the session attached through `session` to detach, or undefined to detach `session` itself.
 */
async function detachBestEffort(session: CDPSession, sessionId?: string): Promise<void> {

  try {

    await ((sessionId === undefined) ? session.detach() : sendCdp(session, "Target.detachFromTarget", { sessionId }));
  } catch {

    // Detach is best-effort. A session whose target already closed, or one whose connection closed with the browser, will throw; the resulting state (session
    // gone) is what we want anyway.
  }
}

// The error each way a mint routes no session answers a client's Target.attachToTarget with.
const MINT_REFUSAL_MESSAGES = { closed: "browser attachment closed", unrouted: "attached session not found" } as const;

/* What a mint answers: the id the client addresses the new session by, or why the proxy routes none, the session Chrome attached having been released. A
 * mint is closed when its answer arrives after cleanup() took the attachment, and unrouted when its answer names a session the Connection does not hold.
 */
type MintAnswer = { readonly sessionId: string } | { readonly refused: keyof typeof MINT_REFUSAL_MESSAGES };

/* End of wire helpers. */

/* The browser-level CDPSession a proxy connection speaks through and the Connection behind it, held as one value because neither is usable without the other:
 * the session carries every browser-level command and event and attaches every session the proxy mints, and the Connection is where the proxy finds the
 * session Chrome attached under the id Chrome answers or announces. Every Target.* listener registered on the session is held beside them, so cleanup()
 * removes each by reference in the same step that releases the attachment.
 */
interface BrowserAttachment {

  readonly connection: Connection;
  readonly onTargetCreated: (event: Protocol.Target.TargetCreatedEvent) => void;
  readonly onTargetDestroyed: (event: Protocol.Target.TargetDestroyedEvent) => void;
  readonly session: CDPSession;
}

/**
 * Per-WebSocket CDP proxy state. One instance per attached client. Owns the browser-level CDPSession, the routing of every sub-session the proxy minted and
 * every child Chrome attached under one, each child's parent, and the lifecycle subscriptions to the Browser. Cleans up on WS close, target destruction, or
 * browser disconnect. Exported for unit testing - production callers receive instances via the upgrade handler and do not construct them directly.
 */
export class CdpProxySession {

  /* The browser attachment, set once in start() at the point its session and Connection exist and released in cleanup(). A command is dispatched only while it is
   * set, which is what lets every handler take the attachment, or the part it needs, as a non-null parameter, and a sub-session is kept only while it is set. It
   * answers a different question than the `attached` flag below: this is whether there is something to send to, where `attached` is whether setup completed and
   * was announced...a socket closing late has an attachment and no announced attach.
   */
  private attachment: Nullable<BrowserAttachment> = null;

  /* Maps each session id the client addresses to the underlying Puppeteer CDPSession: the synthetic id of a session the proxy minted (opaque to the client; we
   * hand them out via Target.attachToTarget responses and Target.attachedToTarget events) and the real id of a child session Chrome attached under one. Every
   * client message with a sessionId routes through this map, and routing reads nothing else.
   */
  private readonly sessions = new Map<string, CDPSession>();

  /* Reverse-map sessionId -> CDP targetId, so the targetdestroyed lifecycle hook finds every session on a destroyed target and a detach announces the right
   * targetId.
   */
  private readonly sessionToTargetId = new Map<string, string>();

  /* The parent of each child session the proxy routes, by the child's own session id: a session Chrome attached under one the client set to auto-attach,
   * which the client addresses by its real id where a session the proxy minted carries a synthetic one. A sub-session's Target.attachedToTarget writes the
   * entry before the client sees the event, while the attachment exists and the id is not routed already. Its parent's Target.detachedFromTarget for it, a
   * detach of its parent, its target's destruction and cleanup() drop it, each dropping the child's own children first, so no session outlives the session
   * it was attached through.
   */
  private readonly childParents = new Map<string, string>();

  /* Captured original emit functions so we can restore them on detach. Each entry is the EventEmitter prototype-bound original emit for the corresponding
   * CDPSession.
   */
  private readonly originalEmits = new Map<CDPSession, (event: string | symbol, ...args: unknown[]) => boolean>();

  /* Counter for synthetic sessionIds. Incremented per attach. The string form looks like an opaque token; we prepend a deterministic prefix so the synthetic id
   * is recognizable as ours when reading raw wire traffic during debugging.
   */
  private nextSessionSerial = 1;

  /* Whether the client has called Target.setDiscoverTargets({ discover: true }). When true, we emit Target.targetCreated / Target.targetDestroyed events as
   * browser targets come and go.
   */
  private discoverTargets = false;

  /* Whether the client has called Target.setAutoAttach({ autoAttach: true, flatten: true }) at browser level. When true, the proxy mints a session for every
   * existing and future target, and Target.attachedToTarget events are emitted with the synthetic sessionId.
   */
  private autoAttach = false;

  /* Whether start() completed successfully and the "CDP client attached." log fired. cleanup() consults this so the paired "detached" log only emits when an
   * "attached" log preceded it - keeping the audit trail accurate when setup fails before the proxy is ever usable.
   */
  private attached = false;

  /* The bound listener attached to `this.browser`'s "disconnected" event in start(). Held as a field so cleanup() can unsubscribe by reference - using a fresh
   * arrow function at unsubscribe time would silently fail to remove the original listener because EventEmitter compares listener identity. Cleared back to null
   * on unsubscribe so the field's presence is a faithful indicator of "are we still listening."
   */
  private onBrowserDisconnect: Nullable<() => void> = null;

  private readonly ws: WebSocket;
  private readonly browser: Browser;

  constructor(ws: WebSocket, browser: Browser) {

    this.ws = ws;
    this.browser = browser;
  }

  /**
   * Initializes the per-connection CDP plumbing: registers the WebSocket lifecycle handlers, subscribes to the browser's disconnect event, opens a browser-level
   * CDPSession, captures the underlying Connection, and subscribes to CDP target events. Any failure during async setup is caught by the WS close handler
   * (registered first), which fires when `closeWith()` closes the socket and routes cleanup through the same path the happy-path teardown takes. Wiring the
   * lifecycle handlers before any async operation that can fail guarantees the session is torn down (including its disconnect listener) regardless of where
   * setup aborts. The socket is then held paused until setup completes, so no client command is read before the browser session and its target subscriptions
   * exist.
   */
  async start(): Promise<void> {

    /* Wire the WebSocket lifecycle handlers BEFORE any async setup. closeWith() (used by the failure paths below) closes the socket, which fires the close event,
     * which runs cleanup() - the handler-first ordering guarantees cleanup runs from any failure path, including the browser-disconnect subscription registered
     * immediately after this.
     */
    this.ws.on("message", (data) => { void this.handleClientMessage(data); });
    this.ws.on("close", () => { void this.cleanup(); });
    this.ws.on("error", (err: Error) => {

      LOG.warn("CDP proxy WebSocket error: %s.", err.message);

      /* A send-side error leaves ws half-closing without a resume of its own, so the peer's close frame would wait out ws's close timer before the socket ends.
       * Resuming lets it end at once.
       */
      this.ws.resume();
      void this.cleanup();
    });

    /* Hold the socket paused before the first await so no client command is read until the browser session and its target subscriptions exist. A paused ws socket
     * emits no message events and its bytes wait in the TCP stream, so resume releases them in arrival order - nothing is lost and nothing is reordered. The
     * resume lives at the end of setup, after the Target.* subscriptions and the discovery enable, because a client's opening commands include
     * Target.setDiscoverTargets and depend on that wiring being in place. closeWith() resumes on every failure path, because a paused socket never reads the
     * peer's close frame and the close event that runs cleanup() would otherwise wait out ws's close timer.
     */
    this.ws.pause();

    /* Subscribe to the browser's "disconnected" event so this session tears down cleanly when the browser PrismCast launched goes away (crash, rotation, normal
     * shutdown). The handler closes our WS with 1001 ("going away"); the WS close handler above then runs cleanup(), which unsubscribes us. Doing this per-session
     * - rather than a module-level broadcast over a Set - means the lifecycle concern lives on the resource it actually depends on, and a stale subscription from
     * a previous browser can never fire against a session attached to a new one.
     */
    this.onBrowserDisconnect = (): void => { this.closeWith(1001, "browser disconnected"); };
    this.browser.on("disconnected", this.onBrowserDisconnect);

    let session: CDPSession;

    try {

      session = await this.browser.target().createCDPSession();
    } catch(error) {

      LOG.warn("CDP proxy could not open a Chrome session: %s.", formatError(error));
      this.closeWith(1011, "browser session creation failed");

      return;
    }

    const connection = session.connection();

    /* The abstract CDPSession type admits a session that reports no connection, and a session created through the browser target always reports one: puppeteer's
     * CdpCDPSession.connection() returns the connection captured at construction, whatever the session's detach state. So this branch answers the type rather
     * than a state the proxy meets...the session never entered the attachment, which is why the socket closes and nothing is released.
     */
    if(!connection) {

      this.closeWith(1011, "no CDP connection");

      return;
    }

    /* Subscribe to CDP Target.* lifecycle events on the browser session so we can drive internal session cleanup and auto-attach. This is CDP-native: the
     * targetId on these events matches what Chrome reports through Target.getTargets and is the same id clients send back via Target.attachToTarget. Using
     * Puppeteer's higher-level browser.on("targetcreated") instead would force us to map Puppeteer's opaque Target objects to CDP targetIds, which Puppeteer
     * doesn't expose. The listeners are registered before we enable discovery so no event slips past during the round-trip, and they are held in the attachment
     * so cleanup() takes them down by reference before its first await. Each handler takes the attachment from this closure, and a mint the created handler
     * drives reads the field again once Chrome answers, to release a session that resolves after cleanup has begun.
     */
    const attachment: BrowserAttachment = {

      connection,
      onTargetCreated: (event: Protocol.Target.TargetCreatedEvent): void => { void this.handleCdpTargetCreated(attachment, event); },
      onTargetDestroyed: (event: Protocol.Target.TargetDestroyedEvent): void => { void this.handleCdpTargetDestroyed(attachment, event); },
      session
    };

    session.on("Target.targetCreated", attachment.onTargetCreated);
    session.on("Target.targetDestroyed", attachment.onTargetDestroyed);
    this.attachment = attachment;

    // Capture every event the browser session emits and forward it to the client with no sessionId (it's a browser-level event).
    this.attachEventListener(session, null);

    /* Enable target discovery on our browser session so Target.targetCreated / targetDestroyed events fire. This is required for our internal session cleanup
     * regardless of whether the client has called Target.setDiscoverTargets - the wildcard forwarder gates client-facing emission of Target.* events on
     * `this.discoverTargets`, so the internal subscription doesn't leak events to clients that didn't ask for them.
     */
    try {

      await sendCdp(session, "Target.setDiscoverTargets", { discover: true });
    } catch(error) {

      LOG.warn("CDP proxy could not enable target discovery: %s.", formatError(error));
    }

    /* The socket can close during any of setup's awaits - a browser disconnect or a peer close - and the close handler's cleanup has already run against a session
     * that did not exist yet, so the session created since is detached here and the attach is never announced. cleanup() is safe to run again. One guard at the
     * tail covers every await window, which is why it is not repeated after each of them.
     */
    if(this.ws.readyState !== WebSocket.OPEN) {

      await this.cleanup();

      return;
    }

    this.attached = true;

    // Setup is complete, so the buffered client commands flow.
    this.ws.resume();
    LOG.info("CDP client attached.");
  }

  /**
   * Closes the WS with a code/reason and then resumes the socket so the close handshake can finish, which triggers cleanup. Safe to call when the WS is already
   * closed.
   * @param code - WebSocket close code (1000 normal, 1001 going-away, 1011 internal-error).
   * @param reason - Human-readable reason.
   */
  closeWith(code: number, reason: string): void {

    if(this.ws.readyState === WebSocket.OPEN) {

      try {

        this.ws.close(code, reason);
      } catch {

        // The ws library may throw if the socket is in an intermediate state. The 'close' event still fires from the underlying socket and runs cleanup() via the
        // handler registered synchronously at the top of start() - that handler-first ordering guarantees cleanup runs from any failure path.
      }
    }

    /* A socket paused during setup never reads the peer's close frame, so ws's close handshake would wait out its close timer before firing the close event that
     * runs cleanup(). The resume follows the close rather than preceding it: a resume on a still-open socket would flush the buffered commands into a proxy whose
     * session may not exist yet, and each would be answered with an error frame instead of its result. Resuming is a no-op on a socket that was never paused.
     */
    this.ws.resume();
  }

  /**
   * Handles a CDP message received over the WebSocket. Parses the JSON, dispatches to the browser-level or target-level handler, and forwards the response.
   * Malformed JSON is silently dropped (the wire protocol has no error frame for that case at the client's level).
   * @param data - The raw WebSocket message data.
   */
  private async handleClientMessage(data: unknown): Promise<void> {

    /* A command can be answered only while the socket is open and the attachment exists, and the attachment read here is what hands the handlers below a
     * non-null value. One close takes those facts away in turn: the socket leaves OPEN the moment closeWith() calls close(), and cleanup() takes the attachment
     * out of the field before its first await, ahead of every detach. So a command closeWith() releases from the pause buffer meets a socket that is no longer
     * open, and the close reason the client receives is its answer...the frame is dropped rather than refused.
     */
    const attachment = this.attachment;

    if(!attachment || (this.ws.readyState !== WebSocket.OPEN)) {

      return;
    }

    let raw: string;

    if(typeof data === "string") {

      raw = data;
    } else if(Buffer.isBuffer(data)) {

      raw = data.toString("utf8");
    } else if(Array.isArray(data)) {

      raw = Buffer.concat(data).toString("utf8");
    } else {

      return;
    }

    let msg: CdpRequest;

    try {

      msg = JSON.parse(raw) as CdpRequest;
    } catch {

      return;
    }

    if((typeof msg.id !== "number") || (typeof msg.method !== "string")) {

      return;
    }

    if(msg.sessionId !== undefined) {

      await this.handleTargetMessage(msg);
    } else {

      await this.handleBrowserMessage(msg, attachment);
    }
  }

  /**
   * Dispatches a browser-level CDP command. Intercepts the Target domain to synthesize its semantics on top of Puppeteer's Browser API; passes everything else
   * through to the browser session.
   * @param msg - The parsed CDP request.
   * @param attachment - The browser attachment this command is dispatched against.
   */
  private async handleBrowserMessage(msg: CdpRequest, attachment: BrowserAttachment): Promise<void> {

    switch(msg.method) {

      case "Target.setDiscoverTargets": {

        await this.handleSetDiscoverTargets(msg, attachment.session);

        return;
      }

      case "Target.setAutoAttach": {

        await this.handleSetAutoAttach(msg, attachment);

        return;
      }

      case "Target.attachToTarget": {

        await this.handleAttachToTarget(msg, attachment);

        return;
      }

      case "Target.detachFromTarget": {

        await this.handleDetachFromTarget(msg, attachment);

        return;
      }

      case "Target.getTargets":
      case "Target.getTargetInfo": {

        // These are pure reads. We pass them through to the browser session which returns Chrome's authoritative answer.
        await this.passthrough(msg, attachment.session);

        return;
      }

      default: {

        await this.passthrough(msg, attachment.session);

        return;
      }
    }
  }

  /**
   * Dispatches a message addressed to a specific sub-session. Looks up the CDPSession by the id the client addresses it by, a minted session's synthetic id or
   * a child's real one, and forwards. Unknown sessionId yields a CDP error response so the client sees a clean failure rather than silently dropping. A
   * Target.setAutoAttach, a minted session's and a child's alike, reaches Chrome with waitForDebuggerOnStart false and its other parameters as sent, so each
   * child the session auto-attaches starts running rather than waiting on the client's resume: a client that resumes slowly, or never, would otherwise hold a
   * frame of a page PrismCast tunes or streams, while the client still hears each child's attach and drives it.
   * @param msg - The parsed CDP request with a sessionId.
   */
  private async handleTargetMessage(msg: CdpRequest): Promise<void> {

    const sessionId = msg.sessionId;

    if(sessionId === undefined) {

      return;
    }

    const session = this.sessions.get(sessionId);

    if(!session) {

      this.sendResponse({ error: { code: -32602, message: "session not attached: " + sessionId }, id: msg.id, sessionId });

      return;
    }

    if(msg.method === "Target.setAutoAttach") {

      await this.passthrough({ ...msg, params: { ...((msg.params ?? {}) as Record<string, unknown>), waitForDebuggerOnStart: false } }, session);

      return;
    }

    await this.passthrough(msg, session);
  }

  /**
   * Forwards a CDP command to a session and sends the response (or error) back to the client. The sessionId on the response is the one the client provided so
   * the client can correlate.
   * @param msg - The parsed CDP request.
   * @param session - The CDP session to forward to.
   */
  private async passthrough(msg: CdpRequest, session: CDPSession): Promise<void> {

    try {

      const result = await sendCdp(session, msg.method, msg.params);

      this.sendResponse({ id: msg.id, result, sessionId: msg.sessionId });
    } catch(error) {

      this.sendResponse({ error: { code: -32603, message: formatError(error) }, id: msg.id, sessionId: msg.sessionId });
    }
  }

  /**
   * Handles Target.setDiscoverTargets. When enabled, emits Target.targetCreated for every existing target so the client's view of the world matches Chrome's;
   * Target.targetCreated / Target.targetDestroyed events thereafter flow via the browser session's CDP Target.* event subscriptions.
   * @param msg - The parsed CDP request.
   * @param session - The browser-level session the target enumeration runs on.
   */
  private async handleSetDiscoverTargets(msg: CdpRequest, session: CDPSession): Promise<void> {

    const params = (msg.params ?? {}) as { discover?: boolean };

    this.discoverTargets = params.discover === true;
    this.sendResponse({ id: msg.id, result: {} });

    if(!this.discoverTargets) {

      return;
    }

    // Emit Target.targetCreated for every existing target so the client has the full picture as of attach time.
    try {

      const info = await sendCdp(session, "Target.getTargets", {}) as Protocol.Target.GetTargetsResponse;

      for(const targetInfo of info.targetInfos) {

        this.sendEvent({ method: "Target.targetCreated", params: { targetInfo } });
      }
    } catch(error) {

      LOG.warn("CDP proxy could not enumerate targets for discovery: %s.", formatError(error));
    }
  }

  /**
   * Handles Target.setAutoAttach at browser level. When enabled, mints a session for every existing target through attachToTargetInfo, which generates a
   * synthetic sessionId and emits Target.attachedToTarget for each. Subsequent new targets attach via the targetcreated lifecycle hook.
   * @param msg - The parsed CDP request.
   * @param attachment - The browser attachment the target enumeration and each attach run on.
   */
  private async handleSetAutoAttach(msg: CdpRequest, attachment: BrowserAttachment): Promise<void> {

    const params = (msg.params ?? {}) as { autoAttach?: boolean; flatten?: boolean };

    // We only support flatten:true semantics - the modern mode every contemporary client uses. flatten:false is the legacy hierarchical mode where each session
    // has its own WebSocket; we have no way to express that.
    this.autoAttach = (params.autoAttach === true) && (params.flatten !== false);
    this.sendResponse({ id: msg.id, result: {} });

    if(!this.autoAttach) {

      return;
    }

    try {

      const info = await sendCdp(attachment.session, "Target.getTargets", {}) as Protocol.Target.GetTargetsResponse;

      // Sequential attach (not Promise.all) so synthetic sessionIds are assigned and emitted in target order. Parallelism would interleave the
      // Target.attachedToTarget events and complicate any client that asserts on the attachment sequence.
      for(const targetInfo of info.targetInfos) {

        // eslint-disable-next-line no-await-in-loop
        const answer = await this.attachToTargetInfo(attachment, targetInfo);

        // A closed mint means cleanup released the attachment before Chrome answered it, and every later mint would be released at once, so the enumeration
        // ends here. A target whose session went unrouted is passed over.
        if(("refused" in answer) && (answer.refused === "closed")) {

          break;
        }
      }
    } catch(error) {

      LOG.warn("CDP proxy could not enumerate targets for auto-attach: %s.", formatError(error));
    }
  }

  /**
   * Handles Target.attachToTarget at browser level. Looks up the target's info via the browser session, mints a session for it through attachToTargetInfo,
   * which announces the attach in a Target.attachedToTarget, and then answers with the synthetic sessionId, so the announcement precedes the answer as
   * Chrome's own does: a Puppeteer client's createCDPSession() finds its session only when the attach event arrived first. The client uses that sessionId for
   * subsequent messages, and a mint the proxy refuses is answered with an error naming why.
   * @param msg - The parsed CDP request.
   * @param attachment - The browser attachment the target lookup and the attach run on.
   */
  private async handleAttachToTarget(msg: CdpRequest, attachment: BrowserAttachment): Promise<void> {

    const params = (msg.params ?? {}) as { flatten?: boolean; targetId?: string };

    if(typeof params.targetId !== "string") {

      this.sendResponse({ error: { code: -32602, message: "targetId required" }, id: msg.id });

      return;
    }

    try {

      const info = await sendCdp(attachment.session, "Target.getTargetInfo", { targetId: params.targetId }) as Protocol.Target.GetTargetInfoResponse;
      const answer = await this.attachToTargetInfo(attachment, info.targetInfo);

      // A refused mint released the session Chrome attached, so the client is told the attach failed rather than handed an id nothing routes.
      if("refused" in answer) {

        this.sendResponse({ error: { code: -32603, message: MINT_REFUSAL_MESSAGES[answer.refused] }, id: msg.id });

        return;
      }

      this.sendResponse({ id: msg.id, result: { sessionId: answer.sessionId } });
    } catch(error) {

      this.sendResponse({ error: { code: -32603, message: formatError(error) }, id: msg.id });
    }
  }

  /**
   * Mints a session for a target given its TargetInfo: attaches with Target.attachToTarget on the browser session, takes the session the Connection holds under
   * the id Chrome answers, generates a synthetic sessionId, wires event forwarding, and emits Target.attachedToTarget for the client, a manual attach's and an
   * auto-attach's alike. Returns the sessionId so callers (manual attach via Target.attachToTarget) can include it in their response. Chrome raises the attach
   * on the browser session, where PrismCast's own TargetManager never listens, and the Connection's root attach, which marks a target manually attached while
   * its answer is out, is never used, so PrismCast's own auto-attach of the same target is never read as a manual one and left paused.
   * @param attachment - The browser attachment the attach runs on and the session is taken from.
   * @param targetInfo - The CDP TargetInfo identifying the target.
   * @returns The synthetic sessionId for the newly-attached session, or why none is routed once the session Chrome attached has been released.
   */
  private async attachToTargetInfo(attachment: BrowserAttachment, targetInfo: Protocol.Target.TargetInfo): Promise<MintAnswer> {

    const attached = await sendCdp(attachment.session, "Target.attachToTarget", { flatten: true, targetId: targetInfo.targetId }) as
      Protocol.Target.AttachToTargetResponse;

    /* A sub-session is kept only while the attachment exists. cleanup() takes the attachment out of the field before its first await, so an answer that was
     * already in flight resolves into a proxy whose detach loop has passed or is running over a snapshot of the map, and a session put into the map at this
     * point would never be detached. It is released here instead, through the browser session this mint took, before it is mapped, wired or announced.
     */
    if(!this.attachment) {

      await detachBestEffort(attachment.session, attached.sessionId);

      return { refused: "closed" };
    }

    const session = attachment.connection.session(attached.sessionId);

    /* Puppeteer's Connection holds a session from the moment Chrome's Target.attachedToTarget arrives, and Chrome sends that event ahead of its answer at the
     * root, which Puppeteer's own attach relies on. An answer that arrived first on the browser session would leave nothing to route, so the session Chrome
     * attached is released and the mint refused rather than an id handed out that nothing routes.
     */
    if(!session) {

      LOG.warn("CDP proxy could not route the session Chrome attached to target %s, so it released the session.", targetInfo.targetId);
      await detachBestEffort(attachment.session, attached.sessionId);

      return { refused: "unrouted" };
    }

    const sessionId = "cdp-proxy-" + String(this.nextSessionSerial++);

    this.sessions.set(sessionId, session);
    this.sessionToTargetId.set(sessionId, targetInfo.targetId);
    this.attachEventListener(session, sessionId);
    this.sendEvent({

      method: "Target.attachedToTarget",
      params: { sessionId, targetInfo, waitingForDebugger: false }
    });

    return { sessionId };
  }

  /**
   * Handles Target.detachFromTarget at browser level. Detaches the session the sessionId names through detachSessionById, which announces the detach, and
   * answers once it has.
   * @param msg - The parsed CDP request.
   * @param attachment - The browser attachment a minted session detaches through.
   */
  private async handleDetachFromTarget(msg: CdpRequest, attachment: BrowserAttachment): Promise<void> {

    const params = (msg.params ?? {}) as { sessionId?: string };

    if(typeof params.sessionId !== "string") {

      this.sendResponse({ error: { code: -32602, message: "sessionId required" }, id: msg.id });

      return;
    }

    await this.detachSessionById(params.sessionId, attachment);
    this.sendResponse({ id: msg.id, result: {} });
  }

  /**
   * Detaches a routed session by the id the client addresses it by. Its children are dropped first with no detach of their own, then its emit is restored and
   * its entries removed, so no command or event reaches it while its release is out. It is released through detachBestEffort() on the session it was attached
   * through, the browser session for a session the proxy minted and its parent's for a child, and its detach is announced once. An id the proxy does not route
   * is left alone.
   * @param sessionId - The id the client addresses the session by.
   * @param attachment - The browser attachment the caller took, whose session a minted session detaches through.
   */
  private async detachSessionById(sessionId: string, attachment: BrowserAttachment): Promise<void> {

    const session = this.sessions.get(sessionId);

    if(!session) {

      return;
    }

    const targetId = this.sessionToTargetId.get(sessionId);
    const parentId = this.childParents.get(sessionId);
    const through = (parentId === undefined) ? attachment.session : this.sessions.get(parentId);

    this.forgetSession(sessionId);

    if(through) {

      await detachBestEffort(through, session.id());
    }

    this.announceDetach({ parentId, sessionId, targetId });
  }

  /**
   * Forgets a routed session and sends it no detach. Its children are forgotten first, each the same way, so the deepest goes first, and each is announced on
   * its parent's id ahead of the parent's own announcement; then its emit is restored and its entries removed. A child is attached through its parent, so it is
   * dropped with the parent rather than detached on its own, and the caller that releases the session itself sends that one detach.
   * @param sessionId - The id the client addresses the session by.
   */
  private forgetSession(sessionId: string): void {

    for(const [childId] of Array.from(this.childParents).filter(([ , parentId ]) => parentId === sessionId)) {

      const targetId = this.sessionToTargetId.get(childId);

      this.forgetSession(childId);
      this.announceDetach({ parentId: sessionId, sessionId: childId, targetId });
    }

    const session = this.sessions.get(sessionId);

    if(session) {

      this.detachEventListener(session);
    }

    this.sessions.delete(sessionId);
    this.sessionToTargetId.delete(sessionId);
    this.childParents.delete(sessionId);
  }

  /**
   * Announces the proxy's own detach of a session to the client: a session the proxy minted at browser level, as its attach was announced, and a child on its
   * parent's id, where Chrome's own detach event for it would arrive, under the gate every forwarded Target.* event takes.
   * @param detach - What was detached.
   * @param detach.parentId - The id of the session a child was attached through, or undefined for a session the proxy minted.
   * @param detach.sessionId - The id the client addresses the session by.
   * @param detach.targetId - The session's target, or undefined for a session the proxy did not route, which announces nothing.
   */
  private announceDetach({ parentId, sessionId, targetId }: { parentId: string | undefined; sessionId: string; targetId: string | undefined }): void {

    if(targetId === undefined) {

      return;
    }

    if(parentId === undefined) {

      this.sendEvent({ method: "Target.detachedFromTarget", params: { sessionId, targetId } });

      return;
    }

    if(this.discoverTargets) {

      this.sendEvent({ method: "Target.detachedFromTarget", params: { sessionId, targetId }, sessionId: parentId });
    }
  }

  /**
   * Handles the CDP `Target.targetCreated` event emitted by the browser session. When autoAttach is on, mints a session for the new target through
   * attachToTargetInfo, which emits a synthetic Target.attachedToTarget to the client. A session that resolves after cleanup began is released instead and nothing
   * is announced, because the mint reads the attachment field again once Chrome answers. Whether the client also sees the Target.targetCreated event is decided
   * by the wildcard forwarder (which gates Target.* events on this.discoverTargets).
   * @param attachment - The browser attachment the mint runs on.
   * @param event - The CDP event payload.
   */
  private async handleCdpTargetCreated(attachment: BrowserAttachment, event: Protocol.Target.TargetCreatedEvent): Promise<void> {

    if(!this.autoAttach) {

      return;
    }

    try {

      await this.attachToTargetInfo(attachment, event.targetInfo);
    } catch(error) {

      LOG.warn("CDP proxy auto-attach failed: %s.", formatError(error));
    }
  }

  /**
   * Handles the CDP `Target.targetDestroyed` event emitted by the browser session. Detaches every routed session attached to this targetId, a minted session's
   * and a child's alike, a crashed child's included, and announces each detach once. The targetId on the CDP event matches exactly what we stored in
   * sessionToTargetId at attach time, so there is no fuzzy matching - this is the lookup the Puppeteer-level targetdestroyed event could not give us.
   * @param attachment - The browser attachment a minted session detaches through.
   * @param event - The CDP event payload.
   */
  private async handleCdpTargetDestroyed(attachment: BrowserAttachment, event: Protocol.Target.TargetDestroyedEvent): Promise<void> {

    const matching: string[] = [];

    for(const [ sessionId, targetId ] of this.sessionToTargetId) {

      if(targetId === event.targetId) {

        matching.push(sessionId);
      }
    }

    // Sequential detach so the synthesized Target.detachedFromTarget events emit in deterministic order to the client. A session an earlier detach in the loop
    // dropped as its child is unrouted by its turn, and is left alone.
    for(const sessionId of matching) {

      // eslint-disable-next-line no-await-in-loop
      await this.detachSessionById(sessionId, attachment);
    }
  }

  /**
   * Attaches a wildcard event listener to a CDPSession. Each CDP-domain event (matched by the "Domain.event" naming pattern - uppercase first letter, dot,
   * lowercase next letter) is forwarded to the WS client after the session's own listeners have been invoked and routeChildEvent() has applied the event to the
   * routing of child sessions. Only the synchronous part of each listener has run by then: async cleanup, such as the session detach Target.targetDestroyed
   * drives, finishes after the client has seen the event. Target.* events are gated on this.discoverTargets so a client that has not subscribed to the Target
   * domain does not receive its events even though our internal subscription stays on.
   *
   * Implementation note. CDPSession exposes no public "subscribe to every event" hook, so we monkey-patch the EventEmitter.emit method. The patch saves the
   * original so detachEventListener can restore it cleanly. Order of operations inside the patch is: dispatch through original first (specific listeners fire,
   * including the internal Target.* handlers we registered), then route a child's attach or detach, then forward to the client. This ordering settles any
   * synchronous state change before the client receives the event, so a child is routable by the time the client hears it attached; it does not wait on a
   * listener's async work.
   *
   * @param session - The CDP session to monitor.
   * @param sessionId - The id the client addresses the session by, included in the forwarded events (null for browser-level events).
   */
  private attachEventListener(session: CDPSession, sessionId: Nullable<string>): void {

    const original = session.emit.bind(session) as (event: string | symbol, ...args: unknown[]) => boolean;

    this.originalEmits.set(session, original);

    // We alias `this` to a closure-captured reference and use a function expression, matching the shape of the original CDPSession.emit method we are replacing -
    // a plain method whose own `this` is rebound to whatever it is invoked on (here, the session). Referencing `proxy` instead of `this` inside the body keeps
    // that distinction explicit at every call site below.
    // eslint-disable-next-line @typescript-eslint/no-this-alias
    const proxy = this;
    const patched = function(event: string | symbol, ...args: unknown[]): boolean {

      // Dispatch to user-registered listeners first so internal handlers run before the client sees the event.
      const result = original(event, ...args);

      if((typeof event === "string") && (/^[A-Z][a-zA-Z0-9]+\.[a-z]/).test(event)) {

        // Target.* events are gated: clients only see them when they have opted in via Target.setDiscoverTargets. Our internal subscription stays on regardless
        // so we can drive session cleanup, and a child's attach is routed whether or not the client hears it.
        const isTargetEvent = event.startsWith("Target.");
        const shouldForward = proxy.routeChildEvent(event, args[0], sessionId) && (!isTargetEvent || proxy.discoverTargets);

        if(shouldForward) {

          proxy.sendEvent({ method: event, params: args[0], ...(sessionId === null ? {} : { sessionId }) });
        }
      }

      return result;
    };

    (session as unknown as { emit: typeof patched }).emit = patched;
  }

  /**
   * Applies a session's Target.attachedToTarget or Target.detachedFromTarget to the routing of child sessions, and answers whether the client hears the event.
   * Every other event is heard. On the browser session, these events are Chrome's for the sessions the proxy mints, which the proxy announces itself under
   * their synthetic ids, so neither is heard. On a sub-session, a child's attach routes the child under its real id, in sessions and sessionToTargetId with its
   * emit patched and its parent in childParents, while the attachment exists and the id is not routed already, so a repeated attach never patches an emit
   * twice, and the attach is heard whether or not it routes the child. A child's detach forgets the child this session routes, its own children first, and
   * Chrome's event is the child's one announcement, so a detach naming a child this session does not route, one the proxy dropped and announced first among
   * them, is not heard.
   * @param event - The CDP event name.
   * @param params - The event's payload.
   * @param sessionId - The id the client addresses the emitting session by, or null for the browser session.
   * @returns True when the client hears the event, subject to the gate on Target.* events.
   */
  private routeChildEvent(event: string, params: unknown, sessionId: Nullable<string>): boolean {

    switch(event) {

      case "Target.attachedToTarget": {

        if(sessionId === null) {

          return false;
        }

        const { sessionId: childId, targetInfo } = params as Protocol.Target.AttachedToTargetEvent;
        const attachment = this.attachment;

        // Puppeteer's Connection creates the child's session before it hands the parent this event, so the lookup finds it; the null check answers the type.
        const child = (attachment && !this.sessions.has(childId)) ? attachment.connection.session(childId) : null;

        if(child) {

          this.sessions.set(childId, child);
          this.sessionToTargetId.set(childId, targetInfo.targetId);
          this.childParents.set(childId, sessionId);
          this.attachEventListener(child, childId);
        }

        return true;
      }

      case "Target.detachedFromTarget": {

        if(sessionId === null) {

          return false;
        }

        const childId = (params as Protocol.Target.DetachedFromTargetEvent).sessionId;

        if(this.childParents.get(childId) !== sessionId) {

          return false;
        }

        this.forgetSession(childId);

        return true;
      }

      default: {

        return true;
      }
    }
  }

  /**
   * Restores the original emit on a session, undoing attachEventListener. Called on detach / cleanup.
   * @param session - The CDP session whose emit to restore.
   */
  private detachEventListener(session: CDPSession): void {

    const original = this.originalEmits.get(session);

    if(original) {

      (session as unknown as { emit: typeof original }).emit = original;
      this.originalEmits.delete(session);
    }
  }

  /**
   * Sends a CDP wire response back to the client.
   * @param response - The response object.
   */
  private sendResponse(response: CdpResponse): void {

    this.sendRaw(response);
  }

  /**
   * Sends a CDP wire event back to the client.
   * @param event - The event object.
   */
  private sendEvent(event: CdpEvent): void {

    this.sendRaw(event);
  }

  /**
   * Serializes a frame and writes it to the WS, swallowing errors that arise from a closed socket. We do not retry; if the WS is closed, the proxy session is
   * already on its way to cleanup.
   * @param frame - The frame to send.
   */
  private sendRaw(frame: CdpResponse | CdpEvent): void {

    if(this.ws.readyState !== WebSocket.OPEN) {

      return;
    }

    try {

      this.ws.send(JSON.stringify(frame));
    } catch(error) {

      LOG.warn("CDP proxy WebSocket write failed: %s.", formatError(error));
    }
  }

  /**
   * Unsubscribes from the browser-disconnect event, releases the attachment and takes its target listeners down, then detaches every session the proxy minted
   * through the browser session, dropping each child with the session it was attached through, detaches the browser session last and restores patched emits,
   * leaving every routing map empty. Safe to call multiple times: the disconnect-listener and attachment fields are cleared before the first await, so a repeat
   * call releases nothing the first has not already taken, and detach of an already-detached CDPSession is a no-op. Triggered by WS close, WS error, or
   * closeWith(), the browser's disconnect reaching it through closeWith().
   */
  async cleanup(): Promise<void> {

    // Unsubscribe from browser disconnect first so a disconnect arriving mid-cleanup cannot drive a second closeWith() against an already-closing WS. The
    // sequencing is conservative - closeWith is safe to call again on an already-closing socket - but unsubscribing here keeps the lifecycle ledger clean.
    if(this.onBrowserDisconnect) {

      this.browser.off("disconnected", this.onBrowserDisconnect);
      this.onBrowserDisconnect = null;
    }

    /* Release the attachment and take its target listeners down in the same synchronous run as the unsubscribe above, before the first await. A
     * Target.targetCreated arriving during the detaches below then mints nothing, a mint already awaiting Chrome's answer finds the field empty when it resolves
     * and releases that session itself, and a child attach arriving on a session not yet detached routes nothing, so no sub-session can enter the map behind
     * the loop. The detaches read the local copy. The routing maps hold entries only while an attachment exists, so a call that finds none has nothing to detach.
     */
    const attachment = this.attachment;

    this.attachment = null;

    if(attachment) {

      attachment.session.off("Target.targetCreated", attachment.onTargetCreated);
      attachment.session.off("Target.targetDestroyed", attachment.onTargetDestroyed);

      // Sequential detach to keep the final wave of Target.detachedFromTarget events ordered. Each child is dropped with its parent, which is routed ahead of
      // it, so the loop leaves a child's own turn nothing to detach.
      for(const sessionId of Array.from(this.sessions.keys())) {

        // eslint-disable-next-line no-await-in-loop
        await this.detachSessionById(sessionId, attachment);
      }

      this.detachEventListener(attachment.session);
      await detachBestEffort(attachment.session);
    }

    if(this.attached) {

      this.attached = false;
      LOG.info("CDP client detached.");
    }
  }
}

/* End of CdpProxySession. */

/**
 * Configures the /cdp/json/version, /cdp/json, and /cdp/json/list discovery endpoints on the Express app. Each handler checks isCategoryEnabled("cdp") at request
 * time and returns 404 when CDP is disabled, so the surface appears and disappears in sync with the toggle in /debug without requiring a restart.
 * @param app - The Express application.
 */
export function setupCdpEndpoint(app: Express): void {

  app.get("/cdp/json/version", async (req: Request, res: Response): Promise<void> => {

    if(!isCategoryEnabled("cdp")) {

      res.status(404).send("Not Found");

      return;
    }

    const browser = getBrowserInstance();

    if(!browser) {

      res.status(503).send("Browser not running");

      return;
    }

    try {

      const session = await getDiscoverySession(browser);
      const version = await sendCdp(session, "Browser.getVersion", {}) as Protocol.Browser.GetVersionResponse;

      res.json({

        "Browser": version.product,
        "Protocol-Version": version.protocolVersion,
        "User-Agent": version.userAgent,
        "V8-Version": version.jsVersion,
        // Browser.getVersion exposes no WebKit version, so we substitute the product string to keep this response byte-compatible with Chrome's /json/version shape.
        "WebKit-Version": version.product,
        "prismcastVersion": getPackageVersion(),
        "webSocketDebuggerUrl": makeWsUrl(req, "browser/prismcast")
      });
    } catch(error) {

      LOG.warn("CDP /cdp/json/version error: %s.", formatError(error));
      res.status(500).send("Internal error");
    }
  });

  // /cdp/json and /cdp/json/list are aliases - both return the target list.
  const listHandler = async (req: Request, res: Response): Promise<void> => {

    if(!isCategoryEnabled("cdp")) {

      res.status(404).send("Not Found");

      return;
    }

    const browser = getBrowserInstance();

    if(!browser) {

      res.status(503).send("Browser not running");

      return;
    }

    try {

      const session = await getDiscoverySession(browser);
      const targets = await sendCdp(session, "Target.getTargets", {}) as Protocol.Target.GetTargetsResponse;

      // The page/<id> suffix below matches Chrome's own /json convention, but it is decorative here: the upgrade handler only checks the /cdp/devtools/ prefix,
      // so connecting to any of these URLs (or to browser/prismcast) yields the same browser-level CdpProxySession with the full Target domain multiplexed over
      // one WebSocket, not a session scoped to that individual page the way native Chrome's per-target debugging URLs are.
      const list = targets.targetInfos.map((info) => ({

        description: "",
        devtoolsFrontendUrl: "/devtools/inspector.html?ws=" + makeWsUrl(req, "page/" + info.targetId).replace(/^ws:\/\//, ""),
        id: info.targetId,
        title: info.title,
        type: info.type,
        url: info.url,
        webSocketDebuggerUrl: makeWsUrl(req, "page/" + info.targetId)
      }));

      res.json(list);
    } catch(error) {

      LOG.warn("CDP /cdp/json error: %s.", formatError(error));
      res.status(500).send("Internal error");
    }
  };

  app.get("/cdp/json", (req, res) => { void listHandler(req, res); });
  app.get("/cdp/json/list", (req, res) => { void listHandler(req, res); });
}

/**
 * Attaches the WebSocket upgrade handler for /cdp/devtools/* paths to the given HTTP server. Called from startBootServices once listenMainServer() returns the server.
 * Upgrades for paths outside /cdp/devtools/ are ignored (left to any other upgrade handler).
 * @param server - The Node HTTP server.
 */
export function attachCdpUpgradeHandler(server: HttpServer): void {

  if(wss) {

    return;
  }

  wss = new WebSocketServer({ noServer: true });

  server.on("upgrade", (req: IncomingMessage, socket: Socket, head: Buffer): void => {

    // Only the /cdp/devtools/ prefix is checked below; the suffix (browser/<id> or page/<id>, taken from the URLs handed out by the discovery endpoints above)
    // is never parsed further. Every accepted connection gets the same Target-domain-multiplexed CdpProxySession bound to the browser target, so a page/<id>
    // URL is not scoped to that individual page the way native Chrome's per-target debugging port URLs are.
    const url = req.url ?? "";

    if(!url.startsWith("/cdp/devtools/")) {

      // Not ours - leave the socket for any other upgrade handler. PrismCast doesn't currently install another, but this keeps the surface composable.
      return;
    }

    if(!isCategoryEnabled("cdp")) {

      socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
      socket.destroy();

      return;
    }

    /* The Same-Origin Policy does not restrict WebSocket handshakes, so any page on any site can open a socket to this endpoint and the browser will carry it
     * out...the server is the only place the decision can be made. The rule is an allowlist rather than a blanket rejection of every Origin, and it covers both
     * kinds of client this proxy serves. Every non-browser client (puppeteer.connect, curl, chrome-remote-interface) sends no Origin header at all and is
     * admitted by the first arm; the DevTools frontend is browser-hosted, does send one, and is admitted by the second. A hostile page can present neither
     * case, because the browser sets Origin from the page's own origin and script cannot override it, which is why an allowlist of frontend origins gives up
     * nothing in defense. The check sits ahead of the browser lookup so a refused origin gets the same answer whether or not Chrome happens to be running.
     */
    const origin = req.headers.origin;

    if((origin !== undefined) && !CDP_ALLOWED_ORIGINS.has(origin)) {

      LOG.warn("Refused a CDP debugging connection from origin %s.", origin);
      socket.write("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
      socket.destroy();

      return;
    }

    const browser = getBrowserInstance();

    if(!browser) {

      socket.write("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n");
      socket.destroy();

      return;
    }

    if(!wss) {

      socket.destroy();

      return;
    }

    wss.handleUpgrade(req, socket, head, (ws) => {

      // Every WS connection accepted above - regardless of whether it arrived via a browser/<id> or page/<id> suffix - gets its own CdpProxySession bound to
      // the browser target; the Target domain synthesized inside that session handles per-target routing, so no per-page scoping happens at this boundary.
      const proxySession = new CdpProxySession(ws, browser);

      void proxySession.start();
    });
  });

  LOG.info("CDP proxy listening at /cdp.");
}
