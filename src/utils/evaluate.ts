/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * evaluate.ts: Puppeteer evaluate wrapper with abort and timeout support.
 */
import type { Frame, Page } from "puppeteer-core";
import { TimeLimitError, timeoutSignal } from "./delay.ts";
import { composeSignals, waitWithSignal } from "homebridge-plugin-utils";
import type { Clock } from "homebridge-plugin-utils";
import { formatProseDuration } from "./format.ts";
import { getStreamId } from "./streamContext.ts";

/* This module bounds the CDP calls PrismCast makes into a page. It keeps each stream's AbortController, keyed by the stream's id, and withEvaluateBound is the
 * one bound those calls wait under: evaluateWithAbort's evaluate runs through it, and so does any other per-page call that has to end with its stream, such as the
 * fullscreen chain read's frame-element lookup. withEvaluateBound's doc states what that bound is and why it is built the way it is. isPageGone is the one
 * reading of whether a page such a call goes to is gone, for a caller deciding whether a rejected call ends its work.
 */

// Default timeout for evaluate calls in milliseconds.
const DEFAULT_EVALUATE_TIMEOUT = 15000;

// Map of stream ID strings to their AbortControllers. Uses string IDs (e.g., "cnn-5jecl6") since that's what the stream context provides via AsyncLocalStorage.
const abortControllers = new Map<string, AbortController>();

/**
 * Registers an AbortController for a stream. Called when a stream is created.
 * @param streamIdStr - The stream ID string (e.g., "cnn-5jecl6").
 * @param controller - The AbortController for this stream.
 */
export function registerAbortController(streamIdStr: string, controller: AbortController): void {

  abortControllers.set(streamIdStr, controller);
}

/**
 * Unregisters an AbortController for a stream. Called when a stream is terminated.
 * @param streamIdStr - The stream ID string.
 */
export function unregisterAbortController(streamIdStr: string): void {

  abortControllers.delete(streamIdStr);
}

/**
 * Gets the AbortSignal for a stream, if one exists.
 * @param streamIdStr - The stream ID string.
 * @returns The AbortSignal if found, undefined otherwise.
 */
export function getAbortSignal(streamIdStr: string): AbortSignal | undefined {

  return abortControllers.get(streamIdStr)?.signal;
}

/**
 * Answers the signal of the stream the caller runs under, which aborts when that stream ends. It is the one read for every reader that finds its stream through
 * the stream context: the bound every call into a stream's page waits under, a stream's page wait and any other wait a tune makes, and a tune asking whether its
 * own stream ended. A reader that holds the stream's id, such as the playback monitor, reads getAbortSignal instead.
 * @returns The stream's signal, or undefined outside a stream or for a stream with no registered signal.
 */
export function getStreamSignal(): AbortSignal | undefined {

  const streamIdStr = getStreamId();

  return (streamIdStr === undefined) ? undefined : getAbortSignal(streamIdStr);
}

/**
 * Gets the AbortController for a stream, if one exists.
 * @param streamIdStr - The stream ID string.
 * @returns The AbortController if found, undefined otherwise.
 */
export function getAbortController(streamIdStr: string): AbortController | undefined {

  return abortControllers.get(streamIdStr);
}

/**
 * Custom error class for timeout errors. This allows callers to distinguish timeout errors from other errors, and as a TimeLimitError it reads as one of
 * PrismCast's own time limits wherever a failure is classified.
 */
export class EvaluateTimeoutError extends TimeLimitError {

  constructor(timeoutMs: number) {

    super("Evaluate timed out after " + formatProseDuration(timeoutMs) + ".");

    this.name = "EvaluateTimeoutError";
  }
}

/**
 * Custom error class for abort errors. This allows callers to distinguish abort errors from other errors.
 */
export class EvaluateAbortError extends Error {

  constructor() {

    super("Evaluate aborted due to stream termination.");

    this.name = "EvaluateAbortError";
  }
}

/**
 * What a call can say about its own bound: where the bound's time comes from, and how long it is. One options object rather than a second positional parameter,
 * because only a few call sites name a timeout at all and none of them should have to write an undefined placeholder to reach past it.
 */
export interface EvaluateOptions {

  // The clock the per-call bound arms on. A caller inside a poll its policy drives on an injected clock passes that clock, so the read's own bound comes due on
  // the same timeline as the poll around it. Defaults to the system clock.
  readonly clock?: Clock;

  // How long the read may take before the bound interrupts it, in milliseconds. Defaults to DEFAULT_EVALUATE_TIMEOUT.
  readonly timeoutMs?: number;
}

/**
 * Waits for one CDP call into a page under the bound every such call takes, the stream's abort signal composed with a timeout:
 *
 * 1. Abort signal: when a stream is terminated, its AbortController is triggered, at once rejecting every pending call made for that stream. This keeps a zombie
 *    CDP call from hanging until PROTOCOL_TIMEOUT_MS, the limit Chrome's launch sets on every command, when the browser becomes unresponsive.
 *
 * 2. Timeout: the options' timeoutMs, DEFAULT_EVALUATE_TIMEOUT when they name none, is the safety net for a call that hangs while the browser is unresponsive
 *    and the stream has not been terminated yet.
 *
 * The abort signal is the one this module holds for the stream the AsyncLocalStorage context names. With no stream context (during browser initialization, for
 * example) or no controller registered for it, the timeout is the whole bound. A stream that has already ended starts no call at all.
 *
 * The abort and the timeout are one kind of thing - an abort signal - so they compose into a single signal and the wait is one race rather than a race of races. That
 * composition is also what keeps the long-lived per-stream signal clean: the composed signal is built per call and registers its dependency internally, so no
 * user-visible listener ever accumulates on the stream's own signal no matter how many calls a stream makes. The composed signal's reason names which side
 * fired: the timeout's own error, or - since lifecycle.ts aborts a stream with no argument - the platform's AbortError for a stream termination, which is
 * translated to EvaluateAbortError. The call's own rejection is never the signal's reason, so it passes through verbatim.
 *
 * When the bound interrupts the wait, the underlying CDP call is still pending in Puppeteer - we just stop waiting for it locally, and a caller that has to clean
 * up what such a call hands back late waits through withDisposingBound, which keeps the call's promise for it. Waiting through waitWithSignal observes the call's
 * promise on every path, which marks it handled so a call that rejects after we have moved on raises no unhandled rejection.
 * @param start - Starts the call. It runs only after the stream is known not to have ended, and inside the bound, so a call that throws as it starts still
 *                disarms the timeout.
 * @param options - The clock the bound arms on and how long the bound is.
 * @returns What the call resolved with.
 * @throws EvaluateAbortError if the stream was terminated.
 * @throws EvaluateTimeoutError if the timeout was reached.
 * @throws Any error from the call itself.
 */
export async function withEvaluateBound<T>(start: () => Promise<T>, options: EvaluateOptions = {}): Promise<T> {

  const { clock, timeoutMs } = options;
  const timeout = timeoutMs ?? DEFAULT_EVALUATE_TIMEOUT;

  const streamSignal = getStreamSignal();

  // Check if already aborted before starting, so a stream that is already gone never issues a CDP call at all.
  if(streamSignal?.aborted) {

    throw new EvaluateAbortError();
  }

  // The timeout's reason is held in a local so the translation below can compare against it by reference. When there is no stream signal, composeSignals hands
  // back the timeout signal unwrapped.
  const timeoutReason = new EvaluateTimeoutError(timeout);
  const timeoutHandle = timeoutSignal(timeout, { clock, reason: timeoutReason });
  const signal = composeSignals(streamSignal, timeoutHandle.signal);

  try {

    return await waitWithSignal(start(), signal);
  } catch(error) {

    if((error === signal.reason) && (error !== timeoutReason)) {

      throw new EvaluateAbortError();
    }

    throw error;
  } finally {

    timeoutHandle.cancel();
  }
}

/**
 * Waits for one CDP call under withEvaluateBound's bound, and disposes of what the call hands back after the bound gave up on it: a page, a session, a handle
 * or a script identifier that nothing else holds once its caller has moved on, and that would otherwise outlive the work that asked for it.
 *
 * Whether a result is late is read from the call's own settlement, never from the class of the error the wait rejected with, because a started call can itself
 * reject with a bound's error. A wait that rejected while the call later resolves never handed that value to anyone, since a call that resolves first always
 * wins the wait, so the value goes to disposeLate. A call that rejects with the very error the wait rejected with failed on its own and leaves nothing behind,
 * while one that rejects with anything else rejected after the bound gave up, and disposeLate is handed undefined for it, so a caller whose cleanup does not
 * depend on the value still runs it. A call that settles before its bound gives up disposes nothing, and a stream that has already ended starts no call and
 * disposes nothing. Whatever disposeLate throws or rejects with is swallowed, because the caller has already been answered and nothing waits on the cleanup.
 * @param start - Starts the call, as withEvaluateBound's start does.
 * @param disposeLate - Disposes of what the call settles to once the bound has given up on it, handed undefined when the call rejects.
 * @param options - The clock the bound arms on and how long the bound is.
 * @returns What the call resolved with.
 * @throws EvaluateAbortError if the stream was terminated.
 * @throws EvaluateTimeoutError if the timeout was reached.
 * @throws Any error from the call itself.
 */
export async function withDisposingBound<T>(start: () => Promise<T>, disposeLate: (late: T | undefined) => unknown, options: EvaluateOptions = {}): Promise<T> {

  // The call's own promise once the bound has started it, held so what it settles to after the bound gave up can still be disposed of.
  let call: Promise<T> | undefined;

  try {

    // The start hands the bound the call's own promise, so the wait settles in the turn the call does, as evaluateWithAbort's start does.
    return await withEvaluateBound((): Promise<T> => {

      call = start();

      return call;
    }, options);
  } catch(error) {

    void call?.then(async (late) => disposeLate(late), async (callError: unknown) => (callError === error) ? undefined : disposeLate(undefined))
      .catch(() => undefined);

    throw error;
  }
}

/**
 * Answers whether a page is gone: it reads closed, or its browser reads disconnected. A page whose browser has gone away keeps reading open, because Puppeteer
 * marks a page closed only when Chrome reports its target detached, which a dropped connection never delivers, so the browser's connection is read beside the
 * page's own close.
 * @param page - The page.
 * @returns True when the page reads closed or its browser reads disconnected.
 */
export function isPageGone(page: Page): boolean {

  return page.isClosed() || !page.browser().connected;
}

/**
 * Executes a Puppeteer evaluate call under the bound withEvaluateBound states: the stream's abort signal composed with the evaluate timeout.
 * @param context - The Page or Frame to evaluate in.
 * @param pageFunction - The function to evaluate in the browser context.
 * @param args - Arguments to pass to the function (optional).
 * @param options - The clock the bound arms on and how long the bound is.
 * @returns The result of the evaluate call.
 * @throws EvaluateAbortError if the stream was terminated.
 * @throws EvaluateTimeoutError if the timeout was reached.
 * @throws Any error from the underlying evaluate call.
 */
export async function evaluateWithAbort<T, Args extends unknown[]>(
  context: Frame | Page,
  pageFunction: (...args: Args) => T,
  args?: Args,
  options: EvaluateOptions = {}
): Promise<T> {

  /* The start hands the bound Puppeteer's own promise rather than wrapping it in an async function's, so the wait observes the evaluate itself and settles in
   * the same turn it would without the bound. We use 'as unknown as' to bypass TypeScript's strict function signature checking since Puppeteer's evaluate
   * accepts various function signatures that are difficult to type precisely.
   */
  return withEvaluateBound(() => (args ? context.evaluate(pageFunction as unknown as (...args: unknown[]) => T, ...args) : context.evaluate(pageFunction)),
    options);
}
