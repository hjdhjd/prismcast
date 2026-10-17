/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browser.helpers.ts: A Puppeteer target-wait double for tests that drive browser-shaped production code without a browser.
 */
import type { Target, WaitForTargetOptions } from "puppeteer-core";
import type { EventEmitter } from "node:events";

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
