/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browser.helpers.ts: Puppeteer browser doubles for tests that drive browser-shaped production code without a browser: a target wait, and a browser launched with
 * the capture extension.
 */

import type { Browser, Page, Target, WaitForTargetOptions } from "puppeteer-core";
import type { CaptureBrowser, CaptureExtension, CaptureServer } from "../capture/index.ts";
import { EventEmitter } from "node:events";

/* This is the target wait of a Puppeteer Browser double. Every suite that doubles a browser shapes the rest of its double to its own subject, but a target wait
 * is answered the same way everywhere, so it lives here once: a wait whose predicate matches a listed target answers at once, and any other holds until a target
 * announced on the suite's emitter matches it, the caller's signal aborts it, or its timeout passes. The timeout is read the way Puppeteer reads its own option:
 * 0 arms no timer, a positive value arms one for that long, and no value arms Puppeteer's default. The timer is armed through the setTimeout the wait finds when
 * it holds, so a row that mocks setTimeout spends the bound on the mock clock, and a row that does not leaves a real timer that the wait clears however it ends.
 */

// The timeout Puppeteer's waitForTarget arms when its caller passes none, the default its documentation states for WaitForTargetOptions' timeout. The double arms
// the same default, so a wait handed no timeout of its own is bounded here exactly as Puppeteer would bound it.
export const PUPPETEER_TARGET_WAIT_TIMEOUT_MS = 30000;

// Where a target wait finds its targets, and the hooks a suite reads it through.
interface TargetWaitOptions {

  // The emitter the suite announces targets on, the way Chrome's target events reach Puppeteer's wait.
  emitter: EventEmitter;

  // The event name a target is announced under.
  event: string;

  // Called on every wait as it is entered, before the listing is read, so a suite counts its lookups here or places an event inside a wait's own window.
  onEntered?: () => void;

  // Called when a wait finds no matching target and holds, before the call returns its promise, so a suite reading it right after the call sees the hold.
  onHeld?: () => void;

  // The targets a wait can match at once, read afresh on every wait so a row can change what a later wait finds.
  targets: () => readonly Target[];
}

// The shape of Puppeteer's Browser.waitForTarget, which the double answers.
type TargetWait = (predicate: (target: Target) => boolean, waitOptions?: WaitForTargetOptions) => Promise<Target>;

/**
 * Builds a target wait shaped as Puppeteer's Browser.waitForTarget.
 * @param options - Where the wait finds its targets, and the hooks a suite reads it through.
 * @returns The wait.
 */
export function makeTargetWait(options: TargetWaitOptions): TargetWait {

  const { emitter, event, onEntered, onHeld, targets } = options;

  return async (predicate: (target: Target) => boolean, waitOptions: WaitForTargetOptions = {}): Promise<Target> => {

    onEntered?.();

    const match = targets().find(predicate);

    if(match) {

      return match;
    }

    const { signal, timeout = PUPPETEER_TARGET_WAIT_TIMEOUT_MS } = waitOptions;
    const held = Promise.withResolvers<Target>();
    const onAbort = (): void => { held.reject(signal?.reason as Error); };
    const onTarget = (target: Target): void => {

      if(predicate(target)) {

        held.resolve(target);
      }
    };

    emitter.on(event, onTarget);
    signal?.addEventListener("abort", onAbort, { once: true });

    const timer = (timeout === 0) ? undefined : setTimeout(() => { held.reject(new Error("The target wait timed out after " + String(timeout) + " ms.")); }, timeout);

    onHeld?.();

    try {

      return await held.promise;
    } finally {

      clearTimeout(timer);
      emitter.off(event, onTarget);
      signal?.removeEventListener("abort", onAbort);
    }
  };
}

/* This is a browser launched with the capture extension, the record the capture launcher answers: the browser, its extension and the launch's server. A suite
 * that drives the browser adapter's launch, restart and close hands it out from the launch port it doubles. The browser answers what the launch sequence and the
 * window sync touch, its listeners live on an emitter so a row can fire the disconnect a Chrome crash would, and the extension's handshake and recording context
 * settle from deferreds the row holds. Every member appends to one timeline, so a row reads the order the adapter touched them in, including the read of the
 * extension's closed promise, which is the moment the closed reader is installed.
 */

/**
 * A browser launched with the capture extension, as doubles, and the hooks a row drives them through.
 */
export interface CaptureBrowserDouble extends CaptureBrowser {

  // Flips the browser to disconnected and emits its disconnected event, the way a Chrome crash would.
  readonly disconnect: () => void;

  // Settles the extension's closed promise: resolving it is the offscreen document's control connection closing.
  readonly extensionClosed: PromiseWithResolvers<void>;

  // Settles the extension's handshake: resolving it answers connected(), and rejecting it fails the handshake.
  readonly extensionConnected: PromiseWithResolvers<void>;

  // Every touch of a member, in order, as a short label naming the member.
  readonly timeline: string[];
}

// What a row states about its double.
interface CaptureBrowserDoubleOptions {

  // The version string the browser reports. Defaults to a fixed Chrome version.
  readonly version?: string;
}

/**
 * Builds a browser launched with the capture extension, as doubles.
 * @param options - What the row states about the double.
 * @returns The double.
 */
export function makeCaptureBrowserDouble(options: CaptureBrowserDoubleOptions = {}): CaptureBrowserDouble {

  const { version = "Chrome/150.0.0.0" } = options;
  const emitter = new EventEmitter();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const extensionClosed = Promise.withResolvers<void>();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const extensionConnected = Promise.withResolvers<void>();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const controlClosed = Promise.withResolvers<void>();
  const lifetime = new AbortController();
  const pages: Page[] = [];
  const timeline: string[] = [];
  let connected = true;

  const browser = {

    get connected(): boolean {

      return connected;
    },
    newPage: async (pageOptions?: object): Promise<Page> => {

      timeline.push((pageOptions === undefined) ? "browser.newPage" : "browser.newPage(options)");

      const page = { isClosed: (): boolean => false } as unknown as Page;

      pages.push(page);

      return page;
    },
    off: (event: string, handler: (...args: unknown[]) => void): void => {

      timeline.push("browser.off:" + event);
      emitter.off(event, handler);
    },
    on: (event: string, handler: (...args: unknown[]) => void): void => {

      timeline.push("browser.on:" + event);
      emitter.on(event, handler);
    },
    pages: async (): Promise<Page[]> => {

      timeline.push("browser.pages");

      return [...pages];
    },
    userAgent: async (): Promise<string> => {

      timeline.push("browser.userAgent");

      return "Mozilla/5.0 (test double) " + version;
    },
    version: async (): Promise<string> => {

      timeline.push("browser.version");

      return version;
    }
  } as unknown as Browser;

  // The handshake answers from its deferred, and the caller's signal ends the wait as it ends the real one.
  const extension = {

    get closed(): Promise<void> {

      timeline.push("extension.closed");

      return extensionClosed.promise;
    },
    connected: async (signal: AbortSignal): Promise<void> => {

      timeline.push("extension.connected");
      signal.throwIfAborted();

      const aborted = Promise.withResolvers<never>();
      const onAbort = (): void => { aborted.reject(signal.reason as Error); };

      signal.addEventListener("abort", onAbort, { once: true });

      try {

        await Promise.race([ extensionConnected.promise, aborted.promise ]);
      } finally {

        signal.removeEventListener("abort", onAbort);
      }
    },

    // The worker's evaluate, in the handle's shape: the caller's signal first, nothing issued once the caller's signal or the lifetime has aborted, and otherwise
    // a rejection, because the double has no worker to run a function in.
    evaluate: async (signal: AbortSignal): Promise<never> => {

      timeline.push("extension.evaluate");
      AbortSignal.any([ signal, lifetime.signal ]).throwIfAborted();

      throw new Error("The capture extension double runs no worker evaluate.");
    },
    id: "capture-extension-double",

    // The launch's lifetime, which the browser's disconnect aborts as the launcher's own does.
    lifetime: lifetime.signal
  } as unknown as CaptureExtension;

  const server = {

    address: "127.0.0.1",
    close: async (): Promise<void> => {

      timeline.push("server.close");
    },
    control: { closed: controlClosed.promise, hello: Promise.resolve() },
    port: 0
  } as unknown as CaptureServer;

  const disconnect = (): void => {

    timeline.push("disconnect");
    connected = false;
    lifetime.abort(new Error("The browser disconnected."));
    emitter.emit("disconnected");
  };

  return { browser, disconnect, extension, extensionClosed, extensionConnected, server, timeline };
}
