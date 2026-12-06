/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * reloadBudget.ts: The first tune's reload budget.
 */

import type { Nullable } from "../../types/index.ts";

// The time a first tune gives its player after a refused first manifest before reloading: long enough for a player's own retries to show whether it recovers,
// and short enough that a reload and its second wait still fit the establishment's bound.
export const MANIFEST_REFUSAL_GRACE_MS = 3000;

// The allowance a first tune's reload holds for the playback step after its second wait, which runs inside the same establishment bound.
export const POST_RELOAD_ALLOWANCE_MS = 5000;

/**
 * The first tune's reload option, present on a stream's first tune alone. It carries what the video wait's refusal and lapse triggers read: the bound the reload
 * must fit inside, the refusal the tune races, and the signal that ends the reload before it begins.
 */
export interface FirstTuneReload {

  // The establishment's bound in milliseconds from playback initialization's start, which a reload and its second pass must fit inside.
  readonly boundMs: number;

  // The interceptor's refusal promise, resolving with the HTTP status of a refused first manifest, or null when nothing observes the tune's manifests.
  readonly manifestRefusal: Nullable<Promise<number>>;

  // The stream's own signal, aborted when the stream is terminated, which ends the reload before it begins.
  readonly signal: AbortSignal;
}

/**
 * The facts firstTuneReloadFits() weighs: where the tune stands against its bound, and the timeouts a reload's second pass spends.
 */
export interface FirstTuneReloadFit {

  // The establishment's bound in milliseconds from playback initialization's start.
  readonly boundMs: number;

  // The milliseconds playback initialization has spent so far.
  readonly elapsedMs: number;

  // Whether the profile searches iframes for its video, which a second pass repeats.
  readonly iframe: boolean;

  // The iframe search's ceiling on the player's initialization, in milliseconds.
  readonly iframeInitDelayMs: number;

  // The iframe wait's timeout, the running configuration's video timeout, which the iframe search takes once more.
  readonly iframeWaitMs: number;

  // The ceiling the reload itself waits under, in milliseconds: documentReloadCeilingMs(), the answer the reload reads.
  readonly reloadCeilingMs: number;

  // The readiness wait's timeout, in milliseconds, which the second wait takes afresh.
  readonly videoTimeoutMs: number;
}

/**
 * Answers the time a first tune's reload and its second pass spend at most: the reload under its ceiling, the iframe search where the profile has
 * one (its iframe wait under the running configuration's video timeout and its initialization ceiling), the second readiness wait under the readiness wait's
 * own timeout, the profile's where it sets one, and the playback step after it.
 * @param fit - The timeouts the second pass spends.
 * @returns The second pass's worst case, in milliseconds.
 */
export function firstTuneSecondPassMs(fit: Omit<FirstTuneReloadFit, "boundMs" | "elapsedMs">): number {

  const iframeSearchMs = fit.iframe ? (fit.iframeWaitMs + fit.iframeInitDelayMs) : 0;

  return fit.reloadCeilingMs + iframeSearchMs + fit.videoTimeoutMs + POST_RELOAD_ALLOWANCE_MS;
}

/**
 * Decides whether a first tune's reload fits what is left of the establishment's bound. A reload that cannot finish its second pass inside the bound would only
 * overrun it into the bound's own timeout, which the stream's failure classification reads as a capture-infrastructure error rather than the readiness failure
 * the tune already has, so a tune that ran long fails as it would have without the reload. The reload's ceiling bounds the whole reload, a strategy's route
 * included, because a navigator's route runs inside the budget it is handed; the one wait outside it is a pass over a profile selection screen the reloaded
 * route meets, whose polls hold ceilings of their own.
 * @param fit - Where the tune stands against its bound and the timeouts the second pass spends. See FirstTuneReloadFit.
 * @returns True when the elapsed time and the second pass's worst case together fit inside the bound.
 */
export function firstTuneReloadFits({ boundMs, elapsedMs, iframe, iframeInitDelayMs, iframeWaitMs, reloadCeilingMs, videoTimeoutMs }: FirstTuneReloadFit): boolean {

  return (elapsedMs + firstTuneSecondPassMs({ iframe, iframeInitDelayMs, iframeWaitMs, reloadCeilingMs, videoTimeoutMs })) <= boundMs;
}
