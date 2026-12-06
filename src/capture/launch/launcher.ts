/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * launcher.ts: Chrome launched with PrismCast's capture extension installed in it, and the handle the rest of the capture module reaches that extension through.
 *
 * A launch runs in a fixed order. The launch's WebSocket server starts first, on a random token, so the extension has somewhere to connect the moment it
 * runs. Chrome starts next, through the caller's launch port, carrying what the extension needs. Then the extension goes in through installExtension, and is
 * uninstalled and installed again so Chrome runs the worker script PrismCast ships, every step awaited because a step nobody awaits fails where nobody can see
 * it, and an install Chrome answers with any id but this extension's is refused, which is what catches a manifest key Chrome ignored. Last, the browser is
 * registered with its server and its extension, so a module holding the browser finds them through getCaptureExtension.
 *
 * Proving the extension works is not the launcher's job. connected() is the handshake, and its caller awaits it inside whatever owns a failure - a gate that tears
 * Chrome down and types the error, which this module cannot do because the teardown and the error type are the caller's. A launch that fails after Chrome
 * started throws having closed its own server and left Chrome to the caller, whose launch port is what started it.
 *
 * Nothing here waits on a clock. Every wait takes a signal - the caller's, composed with one this module aborts when the browser disconnects - so the policy that
 * bounds a wait stays the caller's, and a browser that has gone ends every wait on it at once.
 */

import type { Browser, EvaluateFunc, LaunchOptions, Target, WebWorker } from "puppeteer-core";
import { CAPTURE_EXTENSION_DIRECTORY, CAPTURE_EXTENSION_ID, CAPTURE_WORKER_URL, composeLaunchOptions } from "./extension.ts";
import type { CaptureWorker, HostAddress } from "../protocol.ts";
import type { CaptureServer } from "./server.ts";
import { TargetType } from "puppeteer-core";
import { randomUUID } from "node:crypto";
import { startCaptureServer } from "./server.ts";
import { waitWithSignal } from "homebridge-plugin-utils";

/* The worker publishes this name on its global scope, and it exists only there. Declaring it at module scope keeps it spellable in the one file whose evaluate
 * callbacks run inside the worker, and nowhere else in the Node program.
 */
declare const connectHost: CaptureWorker["connectHost"];

// The failures this module raises. Each carries the phrase "capture extension", because PrismCast classifies a capture failure as capture infrastructure by that
// phrase, which earns the browser a re-verification rather than blaming the stream.
export const CAPTURE_EXTENSION_ABSENT_MESSAGE = "The capture extension is not loaded in Chrome.";
export const CAPTURE_EXTENSION_GONE_MESSAGE = "Chrome, which runs the capture extension, disconnected.";
export const CAPTURE_WORKER_ABSENT_MESSAGE = "The capture extension's worker did not start.";

/**
 * The launch Chrome starts through. The caller supplies it, so the browser comes from the caller's own puppeteer-core and the caller knows which Chrome it
 * started.
 */
export type LaunchPort = (options: LaunchOptions) => Promise<Browser>;

/**
 * The capture extension in one launched browser.
 */
export interface CaptureExtension {

  // Settles once the extension's recording context is out of reach: the offscreen document's control connection closing, the launch's server closing when the
  // browser disconnects, or a server error closing that server. It never rejects.
  readonly closed: Promise<void>;

  /**
   * The handshake: the extension's worker found, the host's address handed to it, its offscreen document created, and the document's hello received over the
   * control connection with this launch's token. One deadline bounds the whole sequence.
   * @param signal - The caller's deadline. A browser that disconnects ends the wait as well.
   * @throws The signal's reason when it aborts first, or the first failure the sequence meets.
   */
  connected(signal: AbortSignal): Promise<void>;

  /**
   * Evaluates a function in the extension's service worker, which has every chrome.* API the extension was granted. A worker Chrome restarted since the last call
   * is found again, once, and after the handshake one that has gone is reported at once rather than waited for.
   * @param signal - The caller's bound. A browser that disconnects ends the wait as well, and a signal already aborted issues no evaluate at all.
   * @param func - The function, serialized into the worker.
   * @param args - Its arguments.
   * @returns What the function returned.
   * @throws The signal's reason when it aborts first, or the function's own failure.
   */
  evaluate<Params extends unknown[], Func extends EvaluateFunc<Params> = EvaluateFunc<Params>>(signal: AbortSignal, func: Func,
    ...args: Params): Promise<Awaited<ReturnType<Func>>>;

  readonly id: string;

  // The launch's own lifetime, aborted when the browser disconnects. It is the bound a call with no caller policy of its own runs under, a request whose
  // completion its caller waits on by another route, so the request ends when the browser does and never outlives it.
  readonly lifetime: AbortSignal;
}

/**
 * A browser launched with the capture extension: the browser, its extension, and the server the extension's recordings arrive on.
 */
export interface CaptureBrowser {

  readonly browser: Browser;
  readonly extension: CaptureExtension;
  readonly server: CaptureServer;
}

// Every browser launched here, with its extension and server. Keyed on the browser, so an entry lives exactly as long as the browser object that owns it.
const launched = new WeakMap<Browser, CaptureBrowser>();

/**
 * Builds the handle a browser's capture extension is reached through.
 * @param context - The browser, the signal its disconnection aborts, and the launch's server.
 * @param context.browser - The browser the extension runs in.
 * @param context.lifetime - Aborted when the browser disconnects.
 * @param context.server - The launch's server.
 * @returns The handle.
 */
function createCaptureExtension(context: { browser: Browser; lifetime: AbortSignal; server: CaptureServer }): CaptureExtension {

  const { browser, lifetime, server } = context;

  // The worker last found. Chrome can stop a service worker and start it again, and a stopped worker's session is detached, which is how a stale handle is told
  // from a live one.
  let held: WebWorker | null = null;

  // Set once the handshake's hello has arrived, and never cleared: the handle lives only as long as its browser, and a document lost after the hello settles
  // closed, which marks the browser for a relaunch that builds a handle of its own.
  let handshakeResolved = false;

  // The extension's worker, matched by its exact URL so another extension's worker never answers for this one.
  const isCaptureWorker = (candidate: Target): boolean => (candidate.type() === TargetType.SERVICE_WORKER) && (candidate.url() === CAPTURE_WORKER_URL);

  /* Whether the handshake's hello has arrived decides how a lookup proceeds. Until it has, the worker is still starting: a lookup waits for its target under the
   * caller's signal, which in the handshake is the handshake's own deadline, with Puppeteer's own timeout turned off so the signal alone bounds the wait, and a
   * worker found and then detached is waited for again the same way rather than read as absent. Once the hello has arrived, a detached session means Chrome
   * stopped the worker, and a worker stopped that way returns on no event, while Puppeteer's attached session keeps a live one from stopping at all (measured
   * 2026-10-14). So the lookup reads the browser's targets once, finds a worker Chrome started again, and reports one that has gone at once rather than waiting
   * for a target that will not come.
   */
  const findWorker = async (signal: AbortSignal): Promise<WebWorker> => {

    if(held && !held.client.detached) {

      return held;
    }

    signal.throwIfAborted();

    let target: Target;

    if(handshakeResolved) {

      const listed = browser.targets().find(isCaptureWorker);

      if(!listed) {

        throw new Error(CAPTURE_WORKER_ABSENT_MESSAGE);
      }

      target = listed;
    } else {

      try {

        target = await browser.waitForTarget(isCaptureWorker, { signal, timeout: 0 });
      } catch(error) {

        // A wait the signal ended reports the signal's own reason, so a caller can tell its deadline from a worker that never came.
        signal.throwIfAborted();

        throw new Error(CAPTURE_WORKER_ABSENT_MESSAGE, { cause: error });
      }
    }

    const worker = await target.worker();

    if(!worker) {

      throw new Error(CAPTURE_WORKER_ABSENT_MESSAGE);
    }

    held = worker;

    return worker;
  };

  /* One evaluate in the worker, under a signal from start to finish. A signal already aborted issues nothing, checked ahead of the held worker's short-circuit
   * so even a worker in hand is never asked; the worker's lookup waits under it; and the evaluate itself is waited on under it, so a signal that aborts while the
   * worker has not answered ends the wait with the signal's reason rather than leaving the caller on a wedged worker. A worker Chrome stopped while the evaluate
   * was in flight takes its session with it, and that alone fails the evaluate, so a detached session on a browser that is still connected earns one fresh
   * lookup and one more attempt under the same signal. Any other failure is the function's own and travels unchanged.
   */
  const evaluateIn = async <Params extends unknown[], Func extends EvaluateFunc<Params> = EvaluateFunc<Params>>(signal: AbortSignal, func: Func,
    ...args: Params): Promise<Awaited<ReturnType<Func>>> => {

    signal.throwIfAborted();

    const worker = await findWorker(signal);

    try {

      return await waitWithSignal(worker.evaluate(func, ...args), signal);
    } catch(error) {

      if(!worker.client.detached || !browser.connected) {

        throw error;
      }

      return await waitWithSignal((await findWorker(signal)).evaluate(func, ...args), signal);
    }
  };

  return {

    closed: server.control.closed,

    connected: async (signal: AbortSignal): Promise<void> => {

      const deadline = AbortSignal.any([ signal, lifetime ]);
      const host: HostAddress = { port: server.port, token: server.token };

      const handshake = (async (): Promise<void> => {

        await evaluateIn(deadline, (address: HostAddress) => connectHost(address), host);
        await server.control.hello;

        handshakeResolved = true;
      })();

      await waitWithSignal(handshake, deadline);
    },

    evaluate: async <Params extends unknown[], Func extends EvaluateFunc<Params> = EvaluateFunc<Params>>(signal: AbortSignal, func: Func,
      ...args: Params): Promise<Awaited<ReturnType<Func>>> => evaluateIn(AbortSignal.any([ signal, lifetime ]), func, ...args),

    id: CAPTURE_EXTENSION_ID,
    lifetime
  };
}

/**
 * Answers the capture extension, and the server its recordings arrive on, for a browser launchWithCaptureExtension launched.
 * @param browser - The browser.
 * @returns The browser's capture extension and server.
 * @throws When the browser was not launched with the capture extension.
 */
export function getCaptureExtension(browser: Browser): CaptureBrowser {

  const capture = launched.get(browser);

  if(!capture) {

    throw new Error(CAPTURE_EXTENSION_ABSENT_MESSAGE);
  }

  return capture;
}

/**
 * Launches Chrome with the capture extension installed, and registers the browser so getCaptureExtension answers for it.
 * @param launch - The launch Chrome starts through.
 * @param options - The caller's launch options, which the extension's needs are added to.
 * @returns The browser, its capture extension, and the launch's server.
 * @throws When the server cannot listen, the launch rejects, or a step of the install, the uninstall and the second install fails, an install answered with
 *   another id among them. The server is closed on every one of those paths, and a Chrome that had already started is the caller's to tear down.
 */
export async function launchWithCaptureExtension(launch: LaunchPort, options: LaunchOptions): Promise<CaptureBrowser> {

  const server = await startCaptureServer(randomUUID());

  let browser: Browser;

  try {

    browser = await launch(composeLaunchOptions(options));
  } catch(error) {

    await server.close();

    throw error;
  }

  // The browser's lifetime as a signal, aborted when it disconnects, which is also when its server closes: a server outliving its browser would hold a port
  // nothing can connect to.
  const lifetime = new AbortController();

  const onDisconnected = (): void => {

    lifetime.abort(new Error(CAPTURE_EXTENSION_GONE_MESSAGE));
    void server.close();
  };

  browser.once("disconnected", onDisconnected);

  if(!browser.connected) {

    onDisconnected();
  }

  // One install, checked against the id of the extension Chrome answers with: an install answered with any other id is a manifest key Chrome ignored.
  const install = async (): Promise<void> => {

    const { id } = await browser.installExtension(CAPTURE_EXTENSION_DIRECTORY);

    if(id !== CAPTURE_EXTENSION_ID) {

      throw new Error("The capture extension installed as " + id + " rather than as " + CAPTURE_EXTENSION_ID + ".");
    }
  };

  try {

    /* The extension is installed, uninstalled and installed again. Chrome keeps the worker script it cached for a registration across an install of the same
     * id, whatever path or version the install carries, so over a profile that registered an earlier PrismCast's extension an install alone runs that earlier
     * script under this manifest. The uninstall drops the registration with its cache, which is what makes the second install the one that runs. The first
     * install comes ahead of it because the uninstall measured to drop the cache is that of a registration Chrome lists, and Chrome lists none a profile holds
     * until the session installs it (each measured 2026-10-15). Puppeteer drops every worker target it discovered for this id before the uninstall resolves, so
     * nothing the first install started is left for the handle built below.
     */
    await install();
    await browser.uninstallExtension(CAPTURE_EXTENSION_ID);
    await install();
  } catch(error) {

    await server.close();

    throw error;
  }

  const capture: CaptureBrowser = { browser, extension: createCaptureExtension({ browser, lifetime: lifetime.signal, server }), server };

  launched.set(browser, capture);

  return capture;
}
