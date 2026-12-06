/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * recovery.ts: Recovery types, constants, metrics tracking, circuit breaker, and issue classification for PrismCast.
 */

import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE, largerSize, pixelArea } from "../../types/index.ts";
import type { Frame, Page } from "puppeteer-core";
import type { Nullable, PixelSize, VideoState } from "../../types/index.ts";
import { TimeLimitError, isProtocolTimeoutError, someInErrorChain } from "../../utils/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { StreamHealthStatus } from "../statusEmitter.shared.ts";

/* Recovery metrics are tracked throughout each stream's lifetime. The playback health monitor accumulates these counters during recovery attempts, and the
 * termination handler includes them in the stream-end log for analytics and troubleshooting.
 */

/**
 * Recovery metrics tracked throughout the stream's lifetime. The termination prologue reads them through MonitorHandle.getMetrics() for the stream-end log, and
 * they remain valid after the monitor is disposed. Every instant they hold is a monotonic reading of the monitor's clock, so the durations read from them keep
 * their length across a step of the time of day.
 */
export interface RecoveryMetrics {

  /* The instant the current failure began, or null while playback progresses. A tick that reads no progress stamps it, a progressing tick clears it, and a trigger
   * holding an earlier instant moves it back through recordFailureStart. A recovery times from this instant, however long the monitor took to answer, and from its own
   * attempt when none stands.
   */
  currentFailureStartTime: Nullable<number>;

  // The instant the failure the pending recovery answers began, or null if not recovering. The recovery line and the stream end line's average read it, so each
  // says how long playback was out.
  currentRecoveryStartTime: Nullable<number>;

  // The recovery method currently in progress, for logging success. Null if not recovering.
  currentRecoveryMethod: Nullable<string>;

  /* The instant playback first progressed after the pending recovery, held while it keeps progressing and null otherwise. A recovery the monitor confirms only
   * once its grace has passed is timed to this instant rather than to the confirmation, so its duration says how long playback was out. Every writer of the
   * pending recovery's start time and method clears it with them, so a stamp never outlives the recovery it belongs to.
   */
  currentRecoveryProgressTime: Nullable<number>;

  // Page navigation recovery statistics.
  pageNavigationAttempts: number;
  pageNavigationSuccesses: number;

  // Play/unmute recovery statistics.
  playUnmuteAttempts: number;
  playUnmuteSuccesses: number;

  // Source reload recovery statistics.
  sourceReloadAttempts: number;
  sourceReloadSuccesses: number;

  // Tab replacement recovery statistics.
  tabReplacementAttempts: number;
  tabReplacementSuccesses: number;

  // Total recovery time in milliseconds, for calculating average.
  totalRecoveryTimeMs: number;

  // The resolution recovery ladder's own counts, held apart from the stall counters above and read by the stream's end line alone.
  readonly resolution: ResolutionRecoveryMetrics;
}

/**
 * The resolution recovery ladder's own bookkeeping: the steps it issued, the restores that followed them and the degraded runs it accepted. These counts are read
 * by the stream's end line alone and by none of the stall ladder's readers, because the ladder answers a picture that collapsed on a stream that is still
 * progressing, and a count of its steps charged to the stall metrics would escalate that ladder past rungs it never tried and move the circuit breaker toward
 * terminating a stream whose playback is fine. The ladder's tab replacement runs through the monitor's one replacement path, which records its own attempt in the
 * stall counters as every replacement does, so the end line counts a replacement the ladder issues in its stall sentence as well as in its resolution sentence.
 */
export interface ResolutionRecoveryMetrics {

  // Page reloads the ladder's first step issued.
  pageReloads: number;

  // Tab replacements the ladder's second step issued.
  tabReplacements: number;

  // Degraded runs whose picture climbed back after the ladder's page reload, counted as the monitor's restore line names the step.
  restoredByPageReload: number;

  // Degraded runs whose picture climbed back after the ladder's tab replacement, counted as the monitor's restore line names the step.
  restoredByTabReplacement: number;

  // Degraded runs the ladder accepted at reduced quality once its steps were spent.
  accepted: number;
}

/**
 * Handle returned by monitorPlaybackHealth. The playback monitor is a self-contained resource node: it owns a polling interval and exposes its accumulated recovery
 * metrics for reading, separately from stopping. The metrics counters are live throughout the monitor's lifetime and remain valid after disposal (the interval is
 * cleared but the counter object is retained), so the termination prologue reads getMetrics() while the stream is still live, then dispose() stops the interval -
 * the same read-then-dispose shape as the capture session's segmenter stats and the native proxy's getStats(). Implements both dispose() (project convention) and
 * TC39 Symbol.dispose so the monitor composes uniformly with the other capture-mode resources.
 */
export interface MonitorHandle extends Disposable {

  // Whether a delivery window that clears the stream's stuck-round tally is open: a replacement's capture, or the stream's own capture resuming after a stuck
  // round, has delivered and its window has not yet held, which it does only once the capture has kept delivering its picture with its sound arriving. The
  // stream's owner reads it to tell a source that is bringing video back from one that is not.
  readonly deliveryWindowOpen: () => boolean;

  // Stops the health-monitor interval. Safe to call more than once: a second call disposes a clock handle that is already disposed, which does nothing, and the
  // monitor's internal guard short-circuits any in-flight async tick. Aliased to [Symbol.dispose].
  readonly dispose: () => void;

  // Returns the live recovery metrics accumulated over the monitor's lifetime. Safe to read at any time, including after disposal. Read in the termination prologue
  // for the stream-end summary log.
  readonly getMetrics: () => RecoveryMetrics;

  /* Arms the hold while the stream's owner holds a ready tab of the channel's next source beside the stream, which the monitor answers once through onStall when
   * the source stops with a delivery window open: an open window whose latest segment stands past the monitor's freeze bound, counted in the stream's own segment
   * durations and never later than the staleness timeout, reads as the source's freeze, and a capture whose sound has gone the monitor's sound limit without a
   * frame while its picture keeps arriving reads as its sound's stall. Meanwhile the staleness check and the audio stall check start no replacement. Disposing
   * the returned hold disarms it, and so does the monitor's own disposal.
   */
  readonly holdReadyTab: (onStall: () => void) => Disposable;

  // TC39 explicit resource management hook. Aliases dispose() so the monitor can be consumed with "using" or composed alongside the other self-disposing nodes.
  readonly [Symbol.dispose]: () => void;
}

// Recovery method names. These are the single source of truth for recovery methods: they serve as the log labels in start, success, and failure messages, as the
// computed keys into the ATTEMPT_FIELDS and SUCCESS_FIELDS metrics-counter maps below, and as the return values of getRecoveryMethod. Changing a value here changes
// every one of those roles in lockstep, so an edit changes the log text and carries its counter key along with it. The values must stay distinct from one another,
// because two equal values would collapse into a single key in each map and merge two counters.
export const RECOVERY_METHODS = {

  pageNavigation: "page navigation",
  playUnmute: "play/unmute",
  sourceReload: "source reload",
  tabReplacement: "tab replacement"
} as const;

// Type for recovery method values.
type RecoveryMethodValue = typeof RECOVERY_METHODS[keyof typeof RECOVERY_METHODS];

/* These mappings connect recovery method names to their corresponding counter fields in RecoveryMetrics. Using a mapping pattern instead of if/else chains reduces
 * code duplication, makes adding new recovery methods trivial (add one entry to each map), ensures consistency between attempt and success counting, and provides
 * type safety via the RecoveryMetrics interface.
 */

// Maps recovery method names to their attempt counter field names.
const ATTEMPT_FIELDS: Record<RecoveryMethodValue, keyof RecoveryMetrics> = {

  [RECOVERY_METHODS.pageNavigation]: "pageNavigationAttempts",
  [RECOVERY_METHODS.playUnmute]: "playUnmuteAttempts",
  [RECOVERY_METHODS.sourceReload]: "sourceReloadAttempts",
  [RECOVERY_METHODS.tabReplacement]: "tabReplacementAttempts"
};

// Maps recovery method names to their success counter field names.
const SUCCESS_FIELDS: Record<RecoveryMethodValue, keyof RecoveryMetrics> = {

  [RECOVERY_METHODS.pageNavigation]: "pageNavigationSuccesses",
  [RECOVERY_METHODS.playUnmute]: "playUnmuteSuccesses",
  [RECOVERY_METHODS.sourceReload]: "sourceReloadSuccesses",
  [RECOVERY_METHODS.tabReplacement]: "tabReplacementSuccesses"
};

// Maps the resolution ladder's steps, keyed by the recovery method names the monitor's restore line names them by, to the counter fields of the restores that
// followed each step, in the order the ladder takes its steps.
const RESOLUTION_RESTORE_FIELDS: Record<string, keyof ResolutionRecoveryMetrics> = {

  [RECOVERY_METHODS.pageNavigation]: "restoredByPageReload",
  [RECOVERY_METHODS.tabReplacement]: "restoredByTabReplacement"
};

/**
 * Creates a new RecoveryMetrics object with all counters initialized to zero.
 * @returns A fresh RecoveryMetrics object.
 */
export function createRecoveryMetrics(): RecoveryMetrics {

  return {

    currentFailureStartTime: null,
    currentRecoveryMethod: null,
    currentRecoveryProgressTime: null,
    currentRecoveryStartTime: null,
    pageNavigationAttempts: 0,
    pageNavigationSuccesses: 0,
    playUnmuteAttempts: 0,
    playUnmuteSuccesses: 0,
    resolution: {

      accepted: 0,
      pageReloads: 0,
      restoredByPageReload: 0,
      restoredByTabReplacement: 0,
      tabReplacements: 0
    },
    sourceReloadAttempts: 0,
    sourceReloadSuccesses: 0,
    tabReplacementAttempts: 0,
    tabReplacementSuccesses: 0,
    totalRecoveryTimeMs: 0
  };
}

/**
 * Gets the total number of recovery attempts across all methods. Iterates over ATTEMPT_FIELDS to sum all attempt counters, ensuring new recovery methods are
 * automatically included without code changes.
 * @param metrics - The recovery metrics object.
 * @returns Total recovery attempts.
 */
export function getTotalRecoveryAttempts(metrics: RecoveryMetrics): number {

  let total = 0;

  for(const fieldName of Object.values(ATTEMPT_FIELDS)) {

    total += metrics[fieldName] as number;
  }

  return total;
}

/**
 * Gets the total number of successful recoveries across all methods. Iterates over SUCCESS_FIELDS to sum all success counters, ensuring new recovery methods
 * are automatically included without code changes.
 * @param metrics - The recovery metrics object.
 * @returns Total successful recoveries.
 */
function getTotalRecoverySuccesses(metrics: RecoveryMetrics): number {

  let total = 0;

  for(const fieldName of Object.values(SUCCESS_FIELDS)) {

    total += metrics[fieldName] as number;
  }

  return total;
}

/**
 * Gets the number of steps the resolution ladder issued, its page reloads and its tab replacements together.
 * @param resolution - The resolution ladder's counts.
 * @returns Total resolution steps issued.
 */
function getResolutionSteps(resolution: ResolutionRecoveryMetrics): number {

  return resolution.pageReloads + resolution.tabReplacements;
}

/**
 * Formats how long a recovery took in tenths of a second, the one form the "Recovered in" line and the stream end line's average share.
 * @param durationMs - The recovery's duration in milliseconds, the figure recordRecoverySuccess answers, or an average of those figures.
 * @returns Formatted duration string like "2.1s".
 */
export function formatRecoveryDuration(durationMs: number): string {

  return (durationMs / 1000).toFixed(1) + "s";
}

/**
 * Maps issue category to user-friendly description for logging.
 * @param category - The issue category from getIssueCategory().
 * @returns User-friendly description.
 */
export function getIssueDescription(category: "paused" | "buffering" | "other"): string {

  switch(category) {

    case "paused": {

      return "paused";
    }

    case "buffering": {

      return "buffering";
    }

    default: {

      return "stalled";
    }
  }
}

/**
 * Maps recovery level to method name.
 * @param level - The recovery level (1, 2, or 3).
 * @returns The recovery method name.
 */
export function getRecoveryMethod(level: number): string {

  switch(level) {

    case 1: {

      return RECOVERY_METHODS.playUnmute;
    }

    case 2: {

      return RECOVERY_METHODS.sourceReload;
    }

    default: {

      return RECOVERY_METHODS.pageNavigation;
    }
  }
}

/**
 * Records a recovery attempt in the metrics. Uses the ATTEMPT_FIELDS mapping to find the correct counter field, eliminating the need for if/else chains. This
 * makes adding new recovery methods trivial - just add an entry to ATTEMPT_FIELDS.
 *
 * Note: Tab replacement calls this once per logical attempt even though it may internally retry the onTabReplacement callback. The retry is an implementation
 * detail of executeTabReplacement, not a separate recovery attempt from the monitor's perspective. The circuit breaker likewise records one failure per logical
 * attempt, not per callback invocation.
 * @param metrics - The metrics object to update.
 * @param method - The recovery method being attempted.
 * @param now - The monitor clock's monotonic reading as the attempt starts, which is the recovery's start when no recovery is pending and no failure stands.
 */
export function recordRecoveryAttempt(metrics: RecoveryMetrics, method: string, now: number): void {

  // Cast to the specific field type to handle potential unknown methods at runtime. The mapping ensures valid methods resolve to counter field names.
  const field = ATTEMPT_FIELDS[method as RecoveryMethodValue] as keyof RecoveryMetrics | undefined;

  if(field !== undefined) {

    (metrics[field] as number)++;
  }

  // One episode has one start. A pending recovery keeps its start through an escalation, a blip inside a grace and another trigger's replacement, because playback
  // has been out since then whichever attempt finally brings it back.
  metrics.currentRecoveryStartTime ??= metrics.currentFailureStartTime ?? now;
  metrics.currentRecoveryMethod = method;
  metrics.currentRecoveryProgressTime = null;
}

/**
 * Records a successful recovery in the metrics, measures it once and clears the pending recovery state. Uses the SUCCESS_FIELDS mapping to find the correct
 * counter field, eliminating the need for if/else chains. This makes adding new recovery methods trivial - just add an entry to SUCCESS_FIELDS. The measurement
 * is the success instant less the pending recovery's start, a difference of the caller's monotonic readings, and it is the one figure the recovery's "Recovered
 * in" line, the stream's status and the stream end line's average each read, so no two of them can disagree.
 * @param metrics - The metrics object to update.
 * @param method - The recovery method that succeeded.
 * @param now - The monitor clock's monotonic reading at the recovery's success.
 * @returns How long the recovery took in milliseconds, or null when no recovery start stood, which measures nothing and adds nothing to the total. A null says
 *          no measurement was taken, where a zero would read as a figure nobody measured.
 */
export function recordRecoverySuccess(metrics: RecoveryMetrics, method: string, now: number): Nullable<number> {

  // Cast to the specific field type to handle potential unknown methods at runtime. The mapping ensures valid methods resolve to counter field names.
  const field = SUCCESS_FIELDS[method as RecoveryMethodValue] as keyof RecoveryMetrics | undefined;

  if(field !== undefined) {

    (metrics[field] as number)++;
  }

  const durationMs = (metrics.currentRecoveryStartTime === null) ? null : (now - metrics.currentRecoveryStartTime);

  metrics.totalRecoveryTimeMs += durationMs ?? 0;

  clearPendingRecovery(metrics);

  return durationMs;
}

/**
 * Clears the pending recovery and its first-progress stamp without counting a success, for a recovery that ended without one, so a later healthy tick has
 * nothing left to confirm.
 * @param metrics - The metrics object to update.
 */
export function clearPendingRecovery(metrics: RecoveryMetrics): void {

  metrics.currentRecoveryStartTime = null;
  metrics.currentRecoveryMethod = null;
  metrics.currentRecoveryProgressTime = null;
}

/**
 * Moves the current failure's start back to an instant a trigger holds, so the earlier instant stands. An absent instant moves nothing.
 * @param metrics - The metrics object to update.
 * @param instant - The monotonic reading the trigger holds, on the monitor's clock, or null when it holds none.
 */
export function recordFailureStart(metrics: RecoveryMetrics, instant: Nullable<number>): void {

  if(instant === null) {

    return;
  }

  metrics.currentFailureStartTime = Math.min(metrics.currentFailureStartTime ?? instant, instant);
}

/**
 * Records one tick's reading against the current failure's start and the pending recovery's first-progress stamp. A progressing tick clears the failure's start,
 * and any other tick stamps its instant when none stands, whether or not a recovery is pending. A progressing tick stamps the first-progress instant when none is
 * held, and any other tick clears it, so that stamp always marks the start of the run of progressing ticks the confirmation will judge, and it is written only
 * while a recovery is pending.
 * @param metrics - The metrics object to update.
 * @param progressing - Whether the tick read playback as progressing: advancing, and neither paused, ended nor errored.
 * @param now - The tick's monotonic reading on the monitor's clock.
 */
export function recordRecoveryProgress(metrics: RecoveryMetrics, progressing: boolean, now: number): void {

  if(progressing) {

    metrics.currentFailureStartTime = null;
  } else {

    metrics.currentFailureStartTime ??= now;
  }

  if(metrics.currentRecoveryMethod === null) {

    return;
  }

  metrics.currentRecoveryProgressTime = progressing ? (metrics.currentRecoveryProgressTime ?? now) : null;
}

/**
 * Formats the resolution ladder's sentence of the summary, in the stall sentence's shape: the restores in total, broken down by the step each followed, then the
 * degraded runs the ladder accepted at reduced quality.
 * @param resolution - The resolution ladder's counts.
 * @returns The resolution sentence, or null when the ladder issued no step.
 */
function formatResolutionRecoveries(resolution: ResolutionRecoveryMetrics): Nullable<string> {

  const steps = getResolutionSteps(resolution);

  if(steps === 0) {

    return null;
  }

  const parts: string[] = [];

  let restores = 0;

  for(const [ stepName, fieldName ] of Object.entries(RESOLUTION_RESTORE_FIELDS)) {

    const count = resolution[fieldName];

    restores += count;

    if(count > 0) {

      parts.push(String(count) + "x " + stepName);
    }
  }

  const acceptedTail = (resolution.accepted > 0) ? ", " + String(resolution.accepted) + " accepted at reduced quality" : "";

  // Format: "Resolution recoveries: 2 (1x page navigation, 1x tab replacement), 1 accepted at reduced quality."
  if(parts.length > 0) {

    return "Resolution recoveries: " + String(restores) + " (" + parts.join(", ") + ")" + acceptedTail + ".";
  }

  // Edge case, in the stall sentence's form: steps issued and no restore counted after any of them.
  return "Resolution recoveries: " + String(steps) + " attempted, 0 succeeded" + acceptedTail + ".";
}

/**
 * Formats the stall ladder's sentence of the summary. Uses the SUCCESS_FIELDS mapping to iterate over all recovery methods, eliminating hardcoded checks for each
 * method type. This ensures new recovery methods are automatically included in the summary.
 * @param metrics - The recovery metrics object.
 * @returns The stall sentence, or null when the stall ladder attempted no recovery.
 */
function formatStallRecoveries(metrics: RecoveryMetrics): Nullable<string> {

  const totalAttempts = getTotalRecoveryAttempts(metrics);

  if(totalAttempts === 0) {

    return null;
  }

  const totalSuccesses = getTotalRecoverySuccesses(metrics);

  // Build the breakdown of recovery methods used by iterating over all methods in SUCCESS_FIELDS. This automatically includes any new recovery methods added to
  // the mapping without requiring code changes here.
  const parts: string[] = [];

  for(const [ methodName, fieldName ] of Object.entries(SUCCESS_FIELDS)) {

    const count = metrics[fieldName] as number;

    if(count > 0) {

      parts.push(String(count) + "x " + methodName);
    }
  }

  // Calculate average recovery time.
  const avgTimeMs = totalSuccesses > 0 ? metrics.totalRecoveryTimeMs / totalSuccesses : 0;
  const avgTimeStr = formatRecoveryDuration(avgTimeMs);

  // Format: "Recoveries: 8 (5x source reload, 3x page navigation), avg 4.2s."
  if(parts.length > 0) {

    return "Recoveries: " + String(totalSuccesses) + " (" + parts.join(", ") + "), avg " + avgTimeStr + ".";
  }

  // Edge case: attempts but no successes (stream terminated before recovery completed).
  return "Recoveries: " + String(totalAttempts) + " attempted, 0 succeeded.";
}

/**
 * Formats the recovery metrics summary for the termination log as one sentence per recovery ladder that acted: the stall ladder's when it attempted a recovery,
 * then the resolution ladder's when it issued a step, so a stream whose only recoveries were the resolution ladder's carries its sentence too.
 * @param metrics - The recovery metrics object.
 * @returns The summary sentences joined by a space, or null when no ladder acted.
 */
export function formatRecoveryMetricsSummary(metrics: RecoveryMetrics): Nullable<string> {

  const sentences = [ formatStallRecoveries(metrics), formatResolutionRecoveries(metrics.resolution) ].filter((sentence) => sentence !== null);

  return (sentences.length > 0) ? sentences.join(" ") : null;
}

/**
 * State for failure accrual within a sliding time window. This is the single failure-counting primitive in PrismCast: the per-stream circuit breaker below and the
 * browser relaunch governor (browser/chrome/launchGovernor.ts) both judge "have there been too many failures recently?" through it, differing only in the policy they
 * pass and what they do when the window trips. The state is a plain record the caller owns and persists across calls; the policy is supplied per call so one primitive
 * serves consumers with different tolerances without hard-coding any single config value.
 */
export interface FailureWindowState {

  // The caller's clock reading at the first failure in the current window, or null when no failure has been recorded since the last reset. Anchors the window.
  firstFailureTime: Nullable<number>;

  // Number of failures recorded within the current window.
  totalFailureCount: number;
}

/**
 * Policy for a failure window: how long the window lasts, how many failures within it constitute a trip, and what a failure at or past its end does.
 */
export interface FailureWindowOptions {

  // What a failure at or past the window's end does: "restart" begins a fresh window from it, forgiving the failures before it as isolated transients, and "trip"
  // trips the window, so failures that keep recurring are given up on however slowly they recur. Defaults to "restart".
  readonly onLapse?: "restart" | "trip";

  // Number of failures within windowMs that constitutes a trip.
  readonly threshold: number;

  // Sliding window duration in milliseconds.
  readonly windowMs: number;
}

/**
 * Result of recording one failure against a window.
 */
export interface FailureWindowResult {

  // Total failures now recorded in the current window.
  readonly totalCount: number;

  // Whether the window tripped - the threshold was reached within the window, or the window lapsed under the trip policy. What a consumer does on a trip is its
  // own concern: the stream breaker terminates the stream; the browser supervisor opens its breaker.
  readonly tripped: boolean;

  // Whether this failure fell within the window anchored by the first failure. False means the window had lapsed, and the options' lapse policy decided what
  // this failure did to it.
  readonly withinWindow: boolean;
}

/**
 * Records a failure against a sliding window and reports whether the window has tripped. Deterministic over (state, now, options): given the same inputs it always
 * mutates the supplied state the same way and returns the same decision plus diagnostics, reading no clock and no module-level state of its own. A failure
 * at or past the window's end does what the lapse policy says: under "restart" the window restarts from it (count resets to 1), so accrual reflects only the
 * recent window, and under "trip" the window trips on it and keeps its count and anchor, so the trip reads every failure since the window opened. This is the
 * single source of truth for failure accrual; consumers differ only in the options they pass and what a trip means to them.
 * @param state - The failure-window state to update.
 * @param now - A reading in milliseconds of the clock the caller measures its window on, the same clock for every failure of one window.
 * @param options - The window duration, the trip threshold and the lapse policy.
 * @returns The trip decision and diagnostics.
 */
export function recordFailure(state: FailureWindowState, now: number, { onLapse = "restart", threshold, windowMs }: FailureWindowOptions): FailureWindowResult {

  state.totalFailureCount++;
  state.firstFailureTime ??= now;

  const withinWindow = (now - state.firstFailureTime) < windowMs;

  if(withinWindow) {

    return { totalCount: state.totalFailureCount, tripped: (state.totalFailureCount >= threshold), withinWindow };
  }

  // The window has lapsed. Under the restart policy it begins again from this failure so accrual reflects only the recent window.
  if(onLapse === "restart") {

    state.totalFailureCount = 1;
    state.firstFailureTime = now;
  }

  return { totalCount: state.totalFailureCount, tripped: (onLapse === "trip"), withinWindow };
}

/**
 * Resets a failure window to its empty state. Called when sustained health is achieved (the stream recovered; the browser is durably ready).
 * @param state - The failure-window state to reset.
 */
export function resetFailureWindow(state: FailureWindowState): void {

  state.firstFailureTime = null;
  state.totalFailureCount = 0;
}

/**
 * The per-stream circuit breaker's state is a failure window. The alias keeps the breaker's vocabulary at its call sites while there is exactly one underlying state
 * type and one accrual implementation.
 */
export type CircuitBreakerState = FailureWindowState;

/**
 * Result from checking circuit breaker state.
 */
export interface CircuitBreakerResult {

  // Whether the circuit breaker should trip (terminate the stream).
  shouldTrip: boolean;

  // Total count of failures recorded.
  totalCount: number;

  // Whether we're within the time window from the first failure.
  withinWindow: boolean;
}

/**
 * Records a failure and checks whether the per-stream circuit breaker should trip. This is the single entry point for circuit breaker decisions across every
 * recovery path - any code that wants to count a stream failure goes through this function. It is the stream-scoped policy binding of recordFailure: the window and
 * threshold come from CONFIG.recovery, and a trip means "terminate the stream." A failure at or past the window's end trips the breaker rather than restarting
 * its count: sustained healthy playback is what clears the window (resetCircuitBreaker), so a source whose failures recur too slowly to reach the threshold
 * inside one window has gone that whole window without recovering, and a restart would let it run recoveries forever.
 * @param state - The circuit breaker state to update.
 * @param now - The monitor clock's monotonic reading at the failure, so a step of the time of day neither lapses the window early nor holds it open.
 * @returns Result indicating whether the circuit breaker should trip and diagnostic info.
 */
export function checkCircuitBreaker(state: CircuitBreakerState, now: number): CircuitBreakerResult {

  const result = recordFailure(state, now, { onLapse: "trip", threshold: CONFIG.recovery.circuitBreakerThreshold, windowMs: CONFIG.recovery.circuitBreakerWindow });

  return { shouldTrip: result.tripped, totalCount: result.totalCount, withinWindow: result.withinWindow };
}

/**
 * Resets the circuit breaker state. Called when sustained healthy playback is achieved.
 * @param state - The circuit breaker state to reset.
 */
export function resetCircuitBreaker(state: CircuitBreakerState): void {

  resetFailureWindow(state);
}

/**
 * Result from tab replacement recovery. When a browser tab becomes unresponsive (consecutive evaluate timeouts), the recovery handler closes the old tab, creates a
 * new one with fresh capture, and returns the new page and context. The monitor then updates its internal references to continue monitoring the new tab.
 */
export interface TabReplacementResult {

  // The video context (page or frame containing the video element).
  context: Frame | Page;

  // The new browser page.
  page: Page;
}

/**
 * Formats the issue type for diagnostic logging. Returns a human-readable string describing what triggered the recovery. Multiple issues can occur simultaneously
 * (e.g., "paused, stalled"), so we collect all applicable issues into a comma-separated list.
 * @param state - The video state object containing paused, ended, hasError, etc.
 * @param isStalled - Whether the video is stalled (not progressing).
 * @param isBuffering - Whether the video is actively buffering.
 * @returns A description of the issue.
 */
export function formatIssueType(state: VideoState, isStalled: boolean, isBuffering: boolean): string {

  const issues: string[] = [];

  if(state.paused) {

    issues.push("paused");
  }

  if(state.ended) {

    issues.push("ended");
  }

  if(state.error) {

    issues.push("error");
  }

  // Distinguish between buffering (temporary, network-related) and stalled (stopped for unknown reason). Both result in no progression, but buffering indicates the
  // player is actively trying to get more data.
  if(isStalled && isBuffering) {

    issues.push("buffering");
  }

  if(isStalled && !isBuffering) {

    issues.push("stalled");
  }

  return issues.length > 0 ? issues.join(", ") : "unknown";
}

/**
 * Determines the issue category for recovery path selection. This is separate from formatIssueType (which is for logging) because recovery decisions need a single
 * category, not a list of all issues. The categories are:
 * - "paused": Video is paused but not buffering. L1 (play/unmute) may help.
 * - "buffering": Video is buffering or stalled with low readyState. Skip L1, go to L2 (source reload).
 * - "other": Error, ended, or unknown state. Skip L1, go to L2 (source reload).
 * @param state - The video state object.
 * @param isStalled - Whether the video is stalled (not progressing).
 * @param isBuffering - Whether the video is actively buffering.
 * @returns The issue category for recovery path selection.
 */
export function getIssueCategory(state: VideoState, isStalled: boolean, isBuffering: boolean): "paused" | "buffering" | "other" {

  // Error and ended states take priority - these need aggressive recovery.
  if(state.error || state.ended) {

    return "other";
  }

  // Buffering (readyState < 3 with active network) needs source reload, not play/unmute.
  if(isBuffering) {

    return "buffering";
  }

  // Stalled with low readyState is effectively buffering.
  if(isStalled && (state.readyState < 3)) {

    return "buffering";
  }

  // Paused state (without buffering) may respond to play/unmute.
  if(state.paused) {

    return "paused";
  }

  // Stalled without low readyState - unknown cause, treat as buffering.
  if(isStalled) {

    return "buffering";
  }

  return "other";
}

/* Capture-infrastructure error signatures in text. These indicate a fault in Chrome's capture pipeline itself - the tabCapture extension and the capture boundary
 * around it - rather than a site- or stream-specific problem. They are the texts no type carries: what Chrome writes when it refuses or collides on a capture
 * start, and the capture boundary's own messages, which name the capture extension whether the extension or the host side raised them. A capture Chrome refuses
 * on its refusal retry as well and a browser with no loaded extension are faults of the capture system rather than of the site being tuned.
 *
 * The refusal Chrome answers a capture start with is read from the shared constant both this classifier and the capture module import, rather than re-typed here,
 * so a wording change in the extension's answer cannot leave the two spellings disagreeing.
 */
const CAPTURE_INFRASTRUCTURE_PATTERNS = [ "Cannot capture", CAPTURE_SOURCE_UNAVAILABLE_MESSAGE, "capture extension" ] as const;

/**
 * Classifies whether an error originates in Chrome's capture infrastructure (the extension, the capture lock, or stream initialization) rather than in a specific
 * site or stream. This is the single source of truth for that judgment, and every reader sits on the establishment's failure paths: the acquisition
 * chokepoint uses it to decide whether a failure is evidence the browser may no longer be capture-ready, and the stream-setup path uses it to decide the
 * client-facing 503 back-off. The judgment is shared; the side effect fires in exactly one of them.
 *
 * The rule reads each kind of failure the way it can be told apart. PrismCast's own time limits are read by their type, a TimeLimitError: the capture lock's
 * turn wait and its deadline, the playback-initialization bound, the navigate step's lapse, an evaluate bound and every bound given no reason of its own. A
 * protocol command Chrome never answered within the launch's protocol timeout is read by its class name and its message marker, as isProtocolTimeoutError
 * reads it. Each is read through the cause chain, so a failure a caller wrapped to state it, such as a channel selection that failed on an evaluate's lapse,
 * reads as what it carries. Text is read only for what no type carries, the signatures in CAPTURE_INFRASTRUCTURE_PATTERNS, in the failure's own message. A page
 * wait's give-up alone is none of these, because a page that stopped making progress is the site's failure rather than the capture system's. A give-up reads
 * as a capture fault only when the navigate step's lapse states it, because that lapse is a time limit of PrismCast's own, which is how a page that never loads
 * keeps its 503.
 * @param error - The error or message to classify.
 * @returns True when the error carries a time limit of PrismCast's own or a protocol timeout, or its message carries a capture-infrastructure signature.
 */
export function isCaptureInfrastructureError(error: unknown): boolean {

  if(someInErrorChain(error, (link) => (link instanceof TimeLimitError) || isProtocolTimeoutError(link))) {

    return true;
  }

  const message = (error instanceof Error) ? error.message : String(error);

  return CAPTURE_INFRASTRUCTURE_PATTERNS.some((pattern) => message.includes(pattern));
}

// Recovery Decisions.

/**
 * Derives the reported health status for a capture stream from its recovery and playback state. This is the single source of truth for the health precedence
 * ladder the monitor emits over SSE: an error state - a page-reload-level escalation (>= 3), or a tab still stuck after a failed tab replacement round, each equally
 * severe - reports "error"; an active escalation (levels 1-2) reports "recovering"; buffering within the grace window reports "buffering"; consecutive stalls that
 * have not yet crossed the recovery trigger report "stalled"; otherwise "healthy". Deterministic and side-effect free over its inputs, so the precedence lives in
 * exactly one place and is directly testable.
 * @param inputs - The recovery escalation level, error flag, buffering flag, consecutive stall count and stuck-round tally read from the monitor's state.
 * @returns The stream health status to report.
 */
export function deriveStreamHealth(inputs: {
  escalationLevel: number;
  hasError: boolean;
  isBuffering: boolean;
  stallCount: number;
  stuckRounds: number;
}): StreamHealthStatus {

  // An error state, a page-reload-level escalation (>= 3) and a tab that a failed replacement round left stuck are equally severe - each reports as an error. A
  // stuck tab's page can keep answering with a healthy-looking video while its capture delivers nothing, so the tally is read on its own.
  if(inputs.hasError || (inputs.escalationLevel >= 3) || (inputs.stuckRounds > 0)) {

    return "error";
  }

  // Escalation levels 1-2 mean recovery is actively in progress.
  if(inputs.escalationLevel > 0) {

    return "recovering";
  }

  // Buffering within the grace period.
  if(inputs.isBuffering) {

    return "buffering";
  }

  // Consecutive stalls that have not yet crossed the recovery trigger.
  if(inputs.stallCount > 0) {

    return "stalled";
  }

  return "healthy";
}

/**
 * Decides whether the monitor should trigger a recovery action this tick. This is the single source of truth for the recovery-trigger condition: recovery never
 * fires inside the post-recovery grace window; otherwise it fires on an error, an ended stream, a persistent pause (paused past the stall-count hysteresis while
 * outside the buffering grace window), a persistent stall (not progressing past the same hysteresis while outside the buffering grace window), or a stalled
 * capture pipeline. The buffering grace window filters transient rebuffer pauses so they do not escalate. Deterministic and side-effect free over its inputs.
 * @param inputs - The grace-window flags, playback state flags, pause/stall counts, the stall-count threshold, and the production-stalled flag from the monitor.
 * @returns True when a recovery action is warranted.
 */
export function shouldTriggerRecovery(inputs: {
  hasEnded: boolean;
  hasError: boolean;
  isPaused: boolean;
  isProgressing: boolean;
  pauseCount: number;
  productionStalled: boolean;
  stallCount: number;
  stallCountThreshold: number;
  withinBufferingGrace: boolean;
  withinRecoveryGrace: boolean;
}): boolean {

  // Recovery never fires inside the post-recovery grace window - a freshly recovered stream is given time to stabilize before another attempt.
  if(inputs.withinRecoveryGrace) {

    return false;
  }

  // A persistent pause: paused past the stall-count hysteresis while outside the buffering grace window that filters transient rebuffer pauses.
  const persistentPause = inputs.isPaused && !inputs.withinBufferingGrace && (inputs.pauseCount > inputs.stallCountThreshold);

  // A persistent stall: not progressing past the same hysteresis while outside the buffering grace window.
  const persistentStall = !inputs.isProgressing && !inputs.withinBufferingGrace && (inputs.stallCount > inputs.stallCountThreshold);

  return inputs.hasError || inputs.hasEnded || persistentPause || persistentStall || inputs.productionStalled;
}

/**
 * Computes the recovery escalation level to enter for a fresh recovery episode. This is the single source of truth for the issue-aware escalation ladder: a
 * paused stream from a clean slate tries L1 (play/unmute) first, since it resolves paused playback roughly half the time; a first attempt for a buffering or
 * other issue - or a pause that L1 did not fix - escalates to L2 (source reload); and once a source reload has already been attempted, it escalates to L3 (page
 * navigation). The recovery executor's fallbacks from L3 to L2, after two consecutive failed page navigations or at the page navigation rate limit, are its own
 * concern rather than this ladder's, because the rate limit's check records the navigation it allows.
 * @param inputs - The current escalation level, the classified issue category, and whether a source reload has already been attempted this episode.
 * @returns The escalation level (1, 2, or 3) to enter.
 */
export function computeNextRecoveryLevel(inputs: {
  currentEscalationLevel: number;
  issueCategory: "buffering" | "other" | "paused";
  sourceReloadAttempted: boolean;
}): number {

  // A paused stream from a clean slate tries L1 (play/unmute) first - it resolves paused playback roughly half the time.
  if((inputs.issueCategory === "paused") && (inputs.currentEscalationLevel === 0)) {

    return 1;
  }

  // First attempt for a buffering or other issue, or L1 did not fix the pause: escalate to L2 (source reload).
  if(!inputs.sourceReloadAttempted) {

    return 2;
  }

  // Source reload already attempted: escalate to L3 (page navigation).
  return 3;
}

/**
 * The health classification and recovery escalation warranted by a native stream's segment-delivery metrics.
 */
export interface NativeSegmentHealthDecision {

  // The recovery escalation warranted this tick: none, an L2 page reload for fresh tokens, or an L3 capture fallback.
  readonly action: "l2" | "l3" | "none";

  // The health status to report for the native stream.
  readonly health: StreamHealthStatus;

  // The cause this tick names, or null when the stream is healthy.
  readonly issueType: Nullable<string>;
}

/**
 * A native stream's recorded issue: the cause the classifier last named and the moment that cause began. The pair travels together because the time is only
 * meaningful as the start of the labelled cause - a label replaced without its time would report a stall that has run since the fetch errors started.
 */
export interface NativeIssueRecord {

  // When the recorded cause began, or null when no cause is recorded.
  readonly issueTime: Nullable<number>;

  // The recorded cause, or null when none is recorded.
  readonly issueType: Nullable<string>;
}

/**
 * Classifies a native (proxied HLS) stream's health from its segment-delivery metrics and decides the recovery escalation, if any. This is the single source of
 * truth for the native staleness ladder: active fetch errors report "recovering" without escalating from here (the proxy retries internally); otherwise, once at
 * least one segment has been produced, staleness beyond 2x the target duration reports "stalled", with escalation to an L2 page reload at 4x on the first attempt
 * and, once that reload has not resolved the stall, an L3 capture fallback. Below the staleness threshold the stream is healthy. Pure and total; the
 * caller owns the segment-advance bookkeeping, issue-timestamp recording, logging, and firing of the returned action.
 * @param inputs - Consecutive fetch errors, the relay's monotonic reading at its last segment or null before its first, prior recovery attempts, staleness in
 *   milliseconds, and the target duration in milliseconds.
 * @returns The health status, the warranted escalation action, and the issue label to record.
 */
export function classifyNativeSegmentHealth(inputs: {
  consecutiveErrors: number;
  lastSegmentTime: Nullable<number>;
  recoveryAttempts: number;
  stalenessMs: number;
  targetDurationMs: number;
}): NativeSegmentHealthDecision {

  // Active fetch errors take precedence: the proxy is retrying internally, so report recovering without escalating from here.
  if(inputs.consecutiveErrors > 0) {

    return { action: "none", health: "recovering", issueType: "fetch errors" };
  }

  // Staleness is only meaningful once at least one segment has been produced.
  const isStale = (inputs.stalenessMs > (inputs.targetDurationMs * 2)) && (inputs.lastSegmentTime !== null);

  if(!isStale) {

    return { action: "none", health: "healthy", issueType: null };
  }

  // Stalled past the escalation threshold (4x target duration). The first attempt is an L2 page reload for fresh tokens; once that reload has been attempted and the
  // stall persists, the next stalled tick escalates to an L3 capture fallback. Escalation is driven by whether the reload resolved the stall (recoveryAttempts), not
  // by a further staleness tier - a stream still stalled one tick after its reload is exactly the "the reload did not work" signal.
  const pastEscalationThreshold = inputs.stalenessMs > (inputs.targetDurationMs * 4);

  if(pastEscalationThreshold && (inputs.recoveryAttempts === 0)) {

    return { action: "l2", health: "stalled", issueType: "segment stall" };
  }

  if(pastEscalationThreshold && (inputs.recoveryAttempts > 0)) {

    return { action: "l3", health: "stalled", issueType: "segment stall" };
  }

  return { action: "none", health: "stalled", issueType: "segment stall" };
}

/**
 * Advances a native stream's issue record for one classification tick. Placed beside classifyNativeSegmentHealth because it completes that classifier's contract:
 * the classifier names the cause each tick, and this decides what the record carries as a result.
 *
 * A null decision leaves the record alone, so a stream that recovers keeps whatever the caller's own recovery bookkeeping cleared or kept. A cause equal to the
 * recorded one leaves the record alone too, and that rule is why the record cannot simply be overwritten: the start time has to survive across every tick the cause
 * persists, so the display reports how long the stream has been in trouble rather than how long ago the last tick ran. A different cause replaces both fields, so a
 * stream that degrades from fetch errors into a segment stall reports the stall and the moment the stall began. The stamp is a time of day, which the page shows,
 * and it is read only when the cause changes, so a tick whose cause holds reads no clock at all.
 * @param current - The record as it stands.
 * @param issueType - The cause this tick named, or null when the stream is healthy.
 * @param readTimeOfDay - Reads the time of day in epoch milliseconds, called only when the cause changes, for the new record's stamp.
 * @returns The record for the next tick, which is the same object when nothing changed.
 */
export function nextNativeIssueRecord(current: NativeIssueRecord, issueType: Nullable<string>, readTimeOfDay: () => number): NativeIssueRecord {

  if((issueType === null) || (issueType === current.issueType)) {

    return current;
  }

  return { issueTime: readTimeOfDay(), issueType };
}

/**
 * The largest-area intrinsic reading a stream has delivered, and whether the resolution recovery ladder has already run to acceptance at that size. The two facts
 * live on one record so an acceptance can never outlive the peak it was granted at: a larger reading replaces the record whole, accepted included.
 */
export interface ResolutionPeak {

  // Whether the ladder has already run to acceptance at this size, which is what keeps it from running again inside the same degraded episode.
  readonly accepted: boolean;

  // The height in pixels of the peak reading.
  readonly height: number;

  // The width in pixels of the peak reading.
  readonly width: number;
}

/**
 * Folds a fresh intrinsic reading into the peak record, returning the record the stream should carry from here. This is the single source of truth for what "the
 * best this stream has delivered" means: the first reading establishes the peak, a larger-area reading replaces it whole - clearing any acceptance, because the
 * source has just proved it can do better than the level the ladder settled for - and anything smaller leaves the record alone. Area rather than per-dimension,
 * because a rendition ladder changes both dimensions together and a wider-but-shorter reading must not read as growth.
 * @param inputs - The current peak record, or null before the first reading, and the reading to fold in.
 * @returns The peak record to carry forward.
 */
export function updateResolutionPeak(inputs: { peak: Nullable<ResolutionPeak>; reading: PixelSize }): ResolutionPeak {

  if(!inputs.peak || largerSize(inputs.reading, inputs.peak)) {

    return { accepted: false, height: inputs.reading.height, width: inputs.reading.width };
  }

  return inputs.peak;
}

/**
 * The reading's share of the peak by pixel area, where 1 means the picture is back at its best and 0.25 means a quarter of it. Every caller that reports or
 * judges a degradation reads the ratio from here rather than recomputing it, so the number in a log line and the number a threshold is tested against agree.
 * @param inputs - The peak record and the reading to measure against it.
 * @returns The reading's area over the peak's area.
 */
export function resolutionAreaRatio(inputs: { peak: ResolutionPeak; reading: PixelSize }): number {

  return pixelArea(inputs.reading) / pixelArea(inputs.peak);
}

/**
 * Whether a reading counts as degraded against the stream's own peak. Judging by area rather than by either dimension is what makes the test catch the case it
 * exists for: a 416x234 rendition against a 1280x720 peak is 11 percent of the picture but 33 percent of either dimension, so a per-dimension test at the same
 * threshold would call the field's stuck renditions healthy.
 * @param inputs - The peak record, the reading to judge, and the area fraction below which a reading is degraded.
 * @returns True when the reading's area is below the threshold share of the peak's.
 */
export function isResolutionDegraded(inputs: { peak: ResolutionPeak; reading: PixelSize; threshold: number }): boolean {

  return resolutionAreaRatio(inputs) < inputs.threshold;
}

/**
 * The verb for a reading that has climbed back above the degradation threshold: "restored" once it is back at the peak's area, "improved" while it is short of
 * the best the stream has shown. This is what lets one message tell the whole story of an episode ending.
 * @param inputs - The peak record and the reading that ended the episode.
 * @returns The verb describing the outcome.
 */
export function describeResolutionOutcome(inputs: { peak: ResolutionPeak; reading: PixelSize }): "improved" | "restored" {

  return (pixelArea(inputs.reading) >= pixelArea(inputs.peak)) ? "restored" : "improved";
}

/* How long a stream's first-minute observation runs, in milliseconds of monitor clock from its first gated reading. A minute gives a service's adaptive player
 * time to climb past its opening renditions to the size the channel actually delivers, and it is short enough that a channel learns on its first ordinary tune.
 */
export const DELIVERED_SIZE_WINDOW_MS = 60000;

/**
 * What an observation reports to its stream's owner: the size the first healthy minute delivered, learned once the window closes, or a larger size a later
 * reading raised it to.
 */
export interface DeliveredSizeEvent {

  // Whether the window's close learned the size or a later reading raised it.
  readonly kind: "learned" | "raised";

  // The size learned, or the size raised to.
  readonly size: PixelSize;
}

/**
 * Where a stream's first-minute observation stands, one variant per phase so a phase carries exactly the facts it has: pending until the first gated reading,
 * open from that reading with the largest size read since, learned once the window closed undisturbed with the size it learned, and disqualified for good once
 * a recovery began inside the window.
 */
export type DeliveredSizeObservation = { readonly phase: "pending" } | { readonly openedAt: number; readonly phase: "open"; readonly size: PixelSize } |
  { readonly phase: "learned"; readonly size: PixelSize } | { readonly phase: "disqualified" };

/**
 * Folds one tick into a stream's first-minute observation, answering the observation to carry forward and the event to report, if any. This is the single
 * source of truth for what a stream teaches the health store about its channel. The first gated reading opens the window at its instant with itself as the
 * size, and each later reading keeps the larger of the two by pixel area, so the size learned is the best the minute delivered rather than the opening rung. The
 * first reading at or after the window's close turns the observation learned and reports that size. Disruption is read before anything else on an open
 * observation and disqualifies it for good, the closing tick included, because a recovery disturbs the player and the readings around it describe the recovery
 * rather than what the channel delivers. Once learned, a larger reading raises the size and reports it, and a smaller one changes nothing, so a source
 * that steps up after its first minute is remembered at its best. A tick with no gated reading changes nothing but the disqualification. Pure over its inputs.
 * @param options - The tick's inputs.
 * @param options.disrupted - Whether a recovery of any kind began at or after the open observation's opening instant. Read only for an open observation.
 * @param options.now - The tick's monotonic reading on the monitor's clock, which the observation's opening and the disruption stamp share.
 * @param options.observation - The observation as it stands.
 * @param options.reading - The tick's intrinsic size when the reading is gated, or null when this tick has no reading the observation may use.
 * @returns The observation to carry forward, the same object when nothing changed, and the event to report, or null.
 */
export function observeDeliveredSize({ disrupted, now, observation, reading }: {
  disrupted: boolean;
  now: number;
  observation: DeliveredSizeObservation;
  reading: Nullable<PixelSize>;
}): { event: Nullable<DeliveredSizeEvent>; observation: DeliveredSizeObservation } {

  switch(observation.phase) {

    case "pending": {

      return { event: null, observation: reading ? { openedAt: now, phase: "open", size: reading } : observation };
    }

    case "open": {

      if(disrupted) {

        return { event: null, observation: { phase: "disqualified" } };
      }

      if(!reading) {

        return { event: null, observation };
      }

      const size = largerSize(reading, observation.size) ? reading : observation.size;

      if(now >= (observation.openedAt + DELIVERED_SIZE_WINDOW_MS)) {

        return { event: { kind: "learned", size }, observation: { phase: "learned", size } };
      }

      return { event: null, observation: (size === observation.size) ? observation : { ...observation, size } };
    }

    case "learned": {

      if(!reading || !largerSize(reading, observation.size)) {

        return { event: null, observation };
      }

      return { event: { kind: "raised", size: reading }, observation: { phase: "learned", size: reading } };
    }

    case "disqualified": {

      return { event: null, observation };
    }
  }
}
