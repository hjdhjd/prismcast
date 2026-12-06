/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * retry.ts: PrismCast's retry policy over the library's retry loop. homebridge-plugin-utils owns the attempt loop, the attempt budget, and the between-attempt
 * wait, together with the exponential ladder that wait is measured by and the caller's signal that ends that wait; this file owns what one attempt is - the
 * abort gate, the per-attempt bound, the attempt's end on the caller's signal, the pass-through of a closed session, of a stopped run and of a failure the
 * caller names, the ladder's ceiling and jitter, and the logging - and the closed-form estimate of a run's worst-case duration. The loop and the wait policies
 * run on the library's Clock, so a test drives an entire retry - every per-attempt bound and every backoff - from one TestClock and asserts the schedule rather
 * than waiting it out.
 */

import { composeSignals, exponentialBackoff, retry, systemClock, waitWithSignal } from "homebridge-plugin-utils";
import { formatError, isSessionClosedError } from "../errors/errors.ts";
import type { Clock } from "homebridge-plugin-utils";
import { LOG } from "../logging/logger.ts";
import { timeoutSignal } from "./delay.ts";

// Default maximum jitter added to each backoff sleep in milliseconds. Prevents synchronized retries across concurrent operations. Read by both retryOperation's
// destructuring default and maxRetryDuration, so the worst-case estimate cannot drift from the policy that produces the sleeps.
const DEFAULT_BACKOFF_JITTER = 1000;

// Default cap on each backoff sleep in milliseconds. Bounds the exponential growth so a long retry chain never sleeps unboundedly. Read by both retryOperation's
// destructuring default and maxRetryDuration, so the worst-case estimate cannot drift from the policy that produces the sleeps.
const DEFAULT_MAX_BACKOFF_DELAY = 3000;

// Thrown by the attempt gate when the caller's signal has aborted or shouldAbort reports the abort condition before an attempt starts. It is its own class so
// the retry veto can tell it from an attempt's own failure: the gate's throw is never warned about and never retried, exactly as a closed session is not. On a
// stopped run the library answers the signal's reason in its place.
class RetryAbortedError extends Error {

  public constructor() {

    super("Operation aborted: abort condition met before retry.");
    this.name = "RetryAbortedError";
  }
}

/**
 * Options for retryOperation. Groups all parameters into a single object to avoid positional parameter sprawl and make the function extensible.
 */
export interface RetryOptions<T> {

  // Maximum jitter added to the backoff delay in milliseconds. Prevents synchronized retries across concurrent operations. Default: 1000ms.
  backoffJitter?: number;

  // The clock the backoff sleeps and the per-attempt bound run on. Defaults to the system clock; a test injects the library's virtual clock so the backoff
  // schedule and the bounds run on virtual time and every wait the policy makes is asserted rather than waited out.
  clock?: Clock;

  // Human-readable description for logging purposes.
  description: string;

  // Maximum number of attempts before giving up.
  maxAttempts: number;

  // Maximum backoff delay in milliseconds between retry attempts. Caps the exponential growth to prevent excessively long waits. Default: 3000ms.
  maxBackoffDelay?: number;

  // An async function to attempt. Should throw on failure.
  operation: () => Promise<T>;

  // Optional function called before each attempt. If it returns true, retries are aborted immediately. Useful for checking if the page was closed during the
  // backoff delay.
  shouldAbort?: () => boolean;

  // Optional predicate naming the failures no retry can change beside a closed session, such as a site screen the operation cannot get past. A failure it names
  // leaves at once, unwarned and unretried, exactly as a closed session does.
  shouldPassThrough?: (error: unknown) => boolean;

  // The caller's signal, whose abort ends the run at once with its reason: the library's backoff wait ends on it, an attempt's wait ends on it as its bound
  // does, and the library answers its reason for whatever failure the run then leaves with. The abort gate and the pass-through read it as well, so a stopped
  // run starts no attempt and warns about none, and a caller names it nowhere else.
  signal?: AbortSignal;

  // Timeout in milliseconds for each individual attempt: one number every attempt shares, or a function of the attempt's number, counted from 1, answering that
  // attempt's own bound, for a caller whose attempts share one deadline and so each get the time left of it.
  timeoutMs: number | ((attempt: number) => number);

  // The error an attempt's bound throws when it lapses, the same object on every attempt, so a caller can tell its own bound's lapse from an attempt's failure
  // by reference. Defaults to an error naming the bound's duration.
  timeoutReason?: Error;
}

/**
 * Implements a generic retry mechanism with exponential backoff and jitter. This function attempts an operation multiple times, waiting progressively longer between
 * attempts to avoid overwhelming failing services. The exponential backoff with jitter prevents thundering herd problems where many clients retry simultaneously.
 * The library's retry loop owns the attempt budget and the backoff wait; this policy owns the backoff ladder the loop waits on (seeded at one second, doubling,
 * capped, and jittered) and what one attempt is: the abort gate, the per-attempt bound, the pass-through of a closed session, of a stopped run and of a failure
 * the caller names, and the logging.
 *
 * A caller's signal is the library's own cancel: the library ends its backoff wait on it and answers its reason for any failure once it has aborted, and hands it
 * to every attempt, whose wait ends on it beside the attempt's bound. So a run stopped during an attempt or a backoff leaves at that moment with the signal's
 * reason, rather than when its operation or its wait would have ended on their own. The policy reads the signal too: its abort gate, so a stop that lands as a
 * backoff ends starts no attempt, and its pass-through, so a stopped attempt is never warned about.
 * @param options - Retry configuration including the operation, attempt limits, timeouts, and optional backoff tuning.
 * @returns The result of the operation's first successful attempt.
 * @throws The last error encountered if all attempts fail, at once a failure that passes through, or the caller's signal's reason once it has aborted.
 */
export async function retryOperation<T>(options: RetryOptions<T>): Promise<T> {

  const { backoffJitter = DEFAULT_BACKOFF_JITTER, clock = systemClock, description, maxAttempts, maxBackoffDelay = DEFAULT_MAX_BACKOFF_DELAY, operation,
    shouldAbort, shouldPassThrough, signal, timeoutMs, timeoutReason } = options;

  // The ladder is the library's exponential backoff at the configured ceiling; the jitter added to each wait is PrismCast's, so concurrent retries never synchronize.
  const ladder = exponentialBackoff({ ceilingMs: maxBackoffDelay });

  // The failures no retry can change: a closed session, every failure once the caller's signal has aborted, and any failure the caller names. The attempt's
  // catch and the loop's veto both read this one predicate, so a failure that leaves unwarned is one the loop never retries.
  const passesThrough = (error: unknown): boolean => isSessionClosedError(error) || (signal?.aborted ?? false) || (shouldPassThrough?.(error) ?? false);

  // The attempt number the log lines report, advanced as each attempt starts; the loop that runs the attempts is the library's.
  let attempt = 0;

  // The library hands every attempt the caller's signal, or a signal that never aborts when the caller gave none.
  return retry(async (runSignal: AbortSignal): Promise<T> => {

    attempt++;

    // The abort gate runs before every attempt, so a run stopped or a page closed during the backoff is caught before another attempt is issued. The library's
    // backoff wait ends on the caller's signal, but a stop that lands as that wait ends finds the loop already going on to its next attempt, so the gate reads
    // the signal itself.
    if(signal?.aborted || shouldAbort?.()) {

      throw new RetryAbortedError();
    }

    if(attempt > 1) {

      LOG.debug("retry", "Retrying %s (attempt %s of %s).", description, attempt, maxAttempts);
    }

    // The attempt's wait ends at its bound or at the caller's signal, whichever comes first, so a run stopped mid-attempt leaves at the stop with the signal's
    // reason rather than when its operation gives up. The wait listens on the two joined rather than on the caller's signal itself, and the bound is cancelled as
    // the wait ends, so an attempt leaves no listener on the caller's long-lived signal however it ends, its bound's lapse included. The operation itself runs on,
    // and its caller owns what it holds, as it does past a lapsed bound.
    const bound = timeoutSignal((typeof timeoutMs === "number") ? timeoutMs : timeoutMs(attempt), { clock, reason: timeoutReason });

    try {

      return await waitWithSignal(operation(), composeSignals(runSignal, bound.signal));
    } catch(error) {

      // A failure no retry can change leaves immediately without a warning, since we're not going to retry it. Each kind says so in its own debug line.
      if(passesThrough(error)) {

        if(isSessionClosedError(error)) {

          LOG.debug("retry", "Page was closed, aborting retries for %s.", description);
        } else {

          LOG.debug("retry", "Not retrying %s: %s.", description, formatError(error));
        }

        throw error;
      }

      // Every failed attempt is an actual issue to report, the last one included, so the warning is logged here rather than by the retry veto, which the loop
      // consults only while attempts remain.
      LOG.warn("Attempt %s failed for %s: %s.", attempt, description, formatError(error));

      throw error;
    } finally {

      bound.cancel();
    }
  }, {

    attempts: maxAttempts,
    backoff: (next: number): number => ladder(next) + (Math.random() * backoffJitter),
    clock,

    // A failure that passes through and a met abort condition are the failures the loop never retries; every other failure retries until the attempt budget runs
    // out.
    shouldRetry: (error: unknown): boolean => !passesThrough(error) && !(error instanceof RetryAbortedError),
    signal
  });
}

/**
 * The timing fields maxRetryDuration reads from a retry configuration. A narrow subset of RetryOptions so the estimator depends only on what its closed form
 * needs, never on the operation, clock, or callbacks.
 */
export interface RetryDurationTiming {

  // Maximum jitter added to each backoff sleep in milliseconds. Defaults to the same constant retryOperation uses.
  backoffJitter?: number;

  // Maximum number of attempts before giving up.
  maxAttempts: number;

  // Maximum backoff delay in milliseconds between attempts. Defaults to the same constant retryOperation uses.
  maxBackoffDelay?: number;

  // Timeout in milliseconds for each individual attempt.
  timeoutMs: number;
}

/**
 * Computes the worst-case wall-clock duration of a retryOperation run: every attempt consuming its full per-attempt timeout, plus one backoff sleep per retry
 * after the first, each taken at its ceiling (the backoff cap plus the full jitter). The estimate reads the same default constants the policy reads, so it cannot
 * drift from the policy's arithmetic. The policy seeds each backoff at one second and doubles, capped at maxBackoffDelay, so every gap is at or below
 * maxBackoffDelay + backoffJitter; taking that ceiling for each gap makes the result an upper bound - a leak bound for a caller sizing a window that must outlive
 * the retries, never an under-count.
 *
 * @param timing - The attempt count, per-attempt timeout, and optional backoff tuning.
 * @returns The worst-case duration in milliseconds.
 */
export function maxRetryDuration(timing: RetryDurationTiming): number {

  const { backoffJitter = DEFAULT_BACKOFF_JITTER, maxAttempts, maxBackoffDelay = DEFAULT_MAX_BACKOFF_DELAY, timeoutMs } = timing;

  // One backoff sleep sits between consecutive attempts, so a run of N attempts has N-1 gaps. Clamped at zero so an out-of-contract attempt count below one never
  // produces a negative gap count.
  const gaps = Math.max(0, maxAttempts - 1);

  return (maxAttempts * timeoutMs) + (gaps * (maxBackoffDelay + backoffJitter));
}
