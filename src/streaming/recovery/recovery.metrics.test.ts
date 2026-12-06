/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * recovery.metrics.test.ts: Unit tests for recovery metrics tracking - createRecoveryMetrics, getTotalRecoveryAttempts, recordRecoveryAttempt,
 * recordRecoverySuccess, the current failure's start (recordFailureStart, recordRecoveryProgress), the pending recovery's first-progress stamp
 * (recordRecoveryProgress, clearPendingRecovery), formatRecoveryDuration, and formatRecoveryMetricsSummary with the resolution ladder's sentence beside the stall
 * ladder's and its null answer when no ladder acted. Issue classification helpers live in recovery.test.ts; circuit-breaker primitives live in
 * recovery.circuitBreaker.test.ts.
 */

import { RECOVERY_METHODS, clearPendingRecovery, createRecoveryMetrics, formatRecoveryDuration, formatRecoveryMetricsSummary, getTotalRecoveryAttempts,
  recordFailureStart, recordRecoveryAttempt, recordRecoveryProgress, recordRecoverySuccess } from "./recovery.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

// The reference instant every row in this file counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

describe("createRecoveryMetrics", () => {

  test("returns a fresh object with every counter at zero and recovery state cleared", () => {

    const metrics = createRecoveryMetrics();

    assert.equal(metrics.currentFailureStartTime, null, "no failure stands");
    assert.equal(metrics.currentRecoveryStartTime, null, "no recovery in progress");
    assert.equal(metrics.currentRecoveryMethod, null, "no method recorded");
    assert.equal(metrics.currentRecoveryProgressTime, null, "no first-progress stamp");
    assert.equal(metrics.pageNavigationAttempts, 0);
    assert.equal(metrics.pageNavigationSuccesses, 0);
    assert.equal(metrics.playUnmuteAttempts, 0);
    assert.equal(metrics.playUnmuteSuccesses, 0);
    assert.equal(metrics.sourceReloadAttempts, 0);
    assert.equal(metrics.sourceReloadSuccesses, 0);
    assert.equal(metrics.tabReplacementAttempts, 0);
    assert.equal(metrics.tabReplacementSuccesses, 0);
    assert.equal(metrics.totalRecoveryTimeMs, 0);
    assert.deepEqual(metrics.resolution, { accepted: 0, pageReloads: 0, restoredByPageReload: 0, restoredByTabReplacement: 0, tabReplacements: 0 },
      "every resolution ladder counter at zero");
  });

  test("returns a distinct object each call (no shared reference)", () => {

    const a = createRecoveryMetrics();
    const b = createRecoveryMetrics();

    a.pageNavigationAttempts = 5;
    a.resolution.pageReloads = 2;

    assert.equal(b.pageNavigationAttempts, 0, "mutating one instance must not affect another");
    assert.equal(b.resolution.pageReloads, 0, "and the resolution counts are each instance's own");
  });
});

describe("getTotalRecoveryAttempts", () => {

  test("sums every method's attempt counter", () => {

    const metrics = createRecoveryMetrics();

    metrics.pageNavigationAttempts = 2;
    metrics.playUnmuteAttempts = 3;
    metrics.sourceReloadAttempts = 4;
    metrics.tabReplacementAttempts = 1;

    assert.equal(getTotalRecoveryAttempts(metrics), 10, "sum across all four methods");
  });

  test("returns 0 for fresh metrics", () => {

    assert.equal(getTotalRecoveryAttempts(createRecoveryMetrics()), 0);
  });

  test("ignores success counters (only attempts feed into total)", () => {

    const metrics = createRecoveryMetrics();

    metrics.playUnmuteAttempts = 1;
    metrics.playUnmuteSuccesses = 99;

    assert.equal(getTotalRecoveryAttempts(metrics), 1, "successes must not pollute the attempt total");
  });
});
describe("recordRecoveryAttempt", () => {

  test("increments the attempt counter for the named method", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS);

    assert.equal(metrics.playUnmuteAttempts, 1, "play/unmute counter incremented");
    assert.equal(metrics.pageNavigationAttempts, 0, "other counters untouched");
    assert.equal(metrics.sourceReloadAttempts, 0);
    assert.equal(metrics.tabReplacementAttempts, 0);
  });

  test("records the recovery start time and method on the metrics object", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.sourceReload, BASE_TIME_MS);

    assert.equal(metrics.currentRecoveryStartTime, BASE_TIME_MS, "start time captured from the supplied instant");
    assert.equal(metrics.currentRecoveryMethod, RECOVERY_METHODS.sourceReload, "current method tracked");
  });

  test("does NOT increment any counter when given an unknown method name", () => {

    // Negative test: the function silently no-ops the counter increment if the method isn't in ATTEMPT_FIELDS. The current/start fields still update because
    // the implementation captures them unconditionally - that's the contract; locking it.
    const metrics = createRecoveryMetrics();

    recordRecoveryAttempt(metrics, "totally-bogus-method", BASE_TIME_MS);

    assert.equal(getTotalRecoveryAttempts(metrics), 0, "no counter should have moved for unknown method");
    assert.equal(metrics.currentRecoveryMethod, "totally-bogus-method", "current method still tracked verbatim");
  });

  test("counts each call distinctly across repeated invocations", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.tabReplacement, BASE_TIME_MS);
    recordRecoveryAttempt(metrics, RECOVERY_METHODS.tabReplacement, BASE_TIME_MS);
    recordRecoveryAttempt(metrics, RECOVERY_METHODS.tabReplacement, BASE_TIME_MS);

    assert.equal(metrics.tabReplacementAttempts, 3, "three sequential attempts increment the counter three times");
  });
});

describe("the current failure's start", () => {

  test("is stamped by the first tick that reads no progress, held by the next, and cleared by a progressing tick", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryProgress(metrics, false, BASE_TIME_MS);
    recordRecoveryProgress(metrics, false, BASE_TIME_MS + 2000);

    assert.equal(metrics.currentFailureStartTime, BASE_TIME_MS, "the first tick's instant is held, with no recovery pending");

    recordRecoveryProgress(metrics, true, BASE_TIME_MS + 4000);

    assert.equal(metrics.currentFailureStartTime, null, "a progressing tick clears it");
  });

  test("moves back to an earlier instant a trigger holds, and to no later one", () => {

    const metrics = createRecoveryMetrics();

    recordFailureStart(metrics, null);

    assert.equal(metrics.currentFailureStartTime, null, "no instant moves nothing");

    recordFailureStart(metrics, BASE_TIME_MS);

    assert.equal(metrics.currentFailureStartTime, BASE_TIME_MS, "an instant stands when none did");

    recordFailureStart(metrics, BASE_TIME_MS + 2000);

    assert.equal(metrics.currentFailureStartTime, BASE_TIME_MS, "a later instant leaves the earlier one standing");

    recordFailureStart(metrics, BASE_TIME_MS - 2000);

    assert.equal(metrics.currentFailureStartTime, BASE_TIME_MS - 2000, "and an earlier one moves it back");

    recordFailureStart(metrics, null);

    assert.equal(metrics.currentFailureStartTime, BASE_TIME_MS - 2000, "and no instant leaves a standing one alone");
  });

  test("starts a recovery, which takes the attempt's own instant only when no failure stands", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS);

    assert.equal(metrics.currentRecoveryStartTime, BASE_TIME_MS, "no failure stands, so the attempt's own instant starts it");

    recordRecoverySuccess(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS + 1000);
    recordRecoveryProgress(metrics, false, BASE_TIME_MS + 2000);
    recordRecoveryAttempt(metrics, RECOVERY_METHODS.sourceReload, BASE_TIME_MS + 6000);

    assert.equal(metrics.currentRecoveryStartTime, BASE_TIME_MS + 2000, "a standing failure starts it instead");
  });

  test("leaves a pending recovery's start alone through a second attempt, and the next recovery takes a fresh one", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryProgress(metrics, false, BASE_TIME_MS);
    recordRecoveryAttempt(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS + 4000);
    recordRecoveryProgress(metrics, true, BASE_TIME_MS + 6000);
    recordRecoveryProgress(metrics, false, BASE_TIME_MS + 8000);
    recordRecoveryAttempt(metrics, RECOVERY_METHODS.sourceReload, BASE_TIME_MS + 12000);

    assert.equal(metrics.currentRecoveryStartTime, BASE_TIME_MS, "the failure that opened the episode still starts it, past a blip and a later stamp");
    assert.equal(metrics.currentFailureStartTime, BASE_TIME_MS + 8000, "precondition: the stamp itself moved with the blip");

    recordRecoverySuccess(metrics, RECOVERY_METHODS.sourceReload, BASE_TIME_MS + 14000);

    assert.equal(metrics.totalRecoveryTimeMs, 14000, "the success counts the episode whole");

    recordRecoveryProgress(metrics, true, BASE_TIME_MS + 16000);
    recordRecoveryAttempt(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS + 20000);

    assert.equal(metrics.currentRecoveryStartTime, BASE_TIME_MS + 20000, "and the episode that follows opens on its own start");
  });
});

describe("the pending recovery's first-progress stamp", () => {

  test("is stamped by the first progressing tick, held by the next, and cleared by a tick that does not progress", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.sourceReload, BASE_TIME_MS);
    recordRecoveryProgress(metrics, true, BASE_TIME_MS + 2000);
    recordRecoveryProgress(metrics, true, BASE_TIME_MS + 4000);

    assert.equal(metrics.currentRecoveryProgressTime, BASE_TIME_MS + 2000, "the first progressing tick's instant is held while playback keeps progressing");

    recordRecoveryProgress(metrics, false, BASE_TIME_MS + 6000);

    assert.equal(metrics.currentRecoveryProgressTime, null, "a tick that does not progress clears it");

    recordRecoveryProgress(metrics, true, BASE_TIME_MS + 8000);

    assert.equal(metrics.currentRecoveryProgressTime, BASE_TIME_MS + 8000, "and the next progressing tick starts a fresh run");
  });

  test("is not written while no recovery is pending", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryProgress(metrics, true, BASE_TIME_MS);

    assert.equal(metrics.currentRecoveryProgressTime, null, "nothing is pending, so nothing is stamped");
  });

  test("is cleared by every writer of the pending pair", () => {

    const metrics = createRecoveryMetrics();
    const stamped = (): void => {

      recordRecoveryProgress(metrics, true, BASE_TIME_MS + 1000);
      assert.equal(metrics.currentRecoveryProgressTime, BASE_TIME_MS + 1000, "precondition: the stamp is held");
    };

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS);
    stamped();
    recordRecoveryAttempt(metrics, RECOVERY_METHODS.sourceReload, BASE_TIME_MS + 2000);

    assert.equal(metrics.currentRecoveryProgressTime, null, "a new attempt clears the stamp of the recovery it supersedes");

    stamped();
    recordRecoverySuccess(metrics, RECOVERY_METHODS.sourceReload, BASE_TIME_MS + 1000);

    assert.equal(metrics.currentRecoveryProgressTime, null, "a success clears it");

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.tabReplacement, BASE_TIME_MS + 3000);
    stamped();
    clearPendingRecovery(metrics);

    assert.deepEqual([ metrics.currentRecoveryStartTime, metrics.currentRecoveryMethod, metrics.currentRecoveryProgressTime ], [ null, null, null ],
      "and a recovery that ended without success clears the pending recovery and its stamp together");
    assert.equal(metrics.tabReplacementSuccesses, 0, "counting no success");
  });
});

describe("recordRecoverySuccess", () => {

  test("increments the success counter and clears in-progress recovery state", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS);
    recordRecoverySuccess(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS + 2500);

    assert.equal(metrics.playUnmuteSuccesses, 1, "success counter incremented");
    assert.equal(metrics.currentRecoveryStartTime, null, "in-progress start cleared");
    assert.equal(metrics.currentRecoveryMethod, null, "in-progress method cleared");
  });

  test("accumulates the elapsed recovery duration into totalRecoveryTimeMs", () => {

    const metrics = createRecoveryMetrics();

    let now = BASE_TIME_MS;

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.sourceReload, now);
    now += 1000;
    recordRecoverySuccess(metrics, RECOVERY_METHODS.sourceReload, now);

    now += 50000;
    recordRecoveryAttempt(metrics, RECOVERY_METHODS.sourceReload, now);
    now += 2500;
    recordRecoverySuccess(metrics, RECOVERY_METHODS.sourceReload, now);

    assert.equal(metrics.totalRecoveryTimeMs, 3500, "two successful recoveries sum 1000ms + 2500ms");
  });

  test("does NOT accumulate duration when called without a preceding attempt (no start time recorded)", () => {

    // Negative test: if a caller invokes success without first calling attempt, the start time is null. The function must guard against that and not contribute
    // a bogus duration (the supplied instant minus null would coerce to a huge number).
    const metrics = createRecoveryMetrics();

    recordRecoverySuccess(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS);

    assert.equal(metrics.totalRecoveryTimeMs, 0, "no duration accumulated when start time was never set");
    assert.equal(metrics.playUnmuteSuccesses, 1, "but the success counter still increments");
  });

  test("ignores unknown method names for counter increment but still clears in-progress state", () => {

    const metrics = createRecoveryMetrics();

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.tabReplacement, BASE_TIME_MS);
    recordRecoverySuccess(metrics, "totally-bogus-method", BASE_TIME_MS + 500);

    assert.equal(metrics.tabReplacementSuccesses, 0, "unknown method does not increment any success counter");
    assert.equal(metrics.currentRecoveryMethod, null, "in-progress state still cleared");
    assert.equal(metrics.totalRecoveryTimeMs, 500, "duration still accumulated since start time was set");
  });

  test("answers the figure it measures, the one the total grows by, and null for a success no start stood behind", () => {

    // The figure is what the recovery line and the stream's status read, so the answer and the total's growth are one measurement.
    const metrics = createRecoveryMetrics();

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.sourceReload, BASE_TIME_MS);

    assert.equal(recordRecoverySuccess(metrics, RECOVERY_METHODS.sourceReload, BASE_TIME_MS + 2500), 2500, "a success answers how long its recovery took");
    assert.equal(metrics.totalRecoveryTimeMs, 2500, "and the total grows by that same figure");
    assert.equal(recordRecoverySuccess(metrics, RECOVERY_METHODS.playUnmute, BASE_TIME_MS + 9000), null, "a success with no start measures nothing");
    assert.equal(metrics.totalRecoveryTimeMs, 2500, "and the total stays");
  });
});

describe("formatRecoveryDuration", () => {

  test("formats a duration in milliseconds as seconds with one decimal", () => {

    // 10500ms -> "10.5s".
    assert.equal(formatRecoveryDuration(10500), "10.5s");
  });

  test("rounds to the nearest tenth at the boundary", () => {

    // 1499ms -> "1.5s" via toFixed(1).
    assert.equal(formatRecoveryDuration(1499), "1.5s");
  });

  test("returns 0.0s for a duration of zero", () => {

    // Boundary: zero elapsed.
    assert.equal(formatRecoveryDuration(0), "0.0s");
  });

  test("handles a negative duration without throwing", () => {

    // Boundary: clock skew or out-of-order calls. The function does not guard against negative input; we lock the resulting "-N.Ns" rather than crashing.
    assert.equal(formatRecoveryDuration(-1000), "-1.0s");
  });
});

describe("formatRecoveryMetricsSummary", () => {

  test("answers null when no attempts were recorded, so the end line carries no recovery sentence", () => {

    assert.equal(formatRecoveryMetricsSummary(createRecoveryMetrics()), null);
  });

  test("formats successes with a per-method breakdown and average duration", () => {

    const metrics = createRecoveryMetrics();

    metrics.sourceReloadAttempts = 5;
    metrics.sourceReloadSuccesses = 5;
    metrics.pageNavigationAttempts = 3;
    metrics.pageNavigationSuccesses = 3;
    metrics.totalRecoveryTimeMs = 33600;

    const summary = formatRecoveryMetricsSummary(metrics) ?? "";

    assert.match(summary, /Recoveries: 8/, "total successes count");
    assert.match(summary, /5x source reload/, "source-reload breakdown");
    assert.match(summary, /3x page navigation/, "page-navigation breakdown");
    assert.match(summary, /avg 4\.2s/, "average across 8 successes -> 33600ms / 8 = 4200ms");
  });

  test("reports the attempted-but-failed case when there are attempts but zero successes", () => {

    const metrics = createRecoveryMetrics();

    metrics.playUnmuteAttempts = 4;

    assert.equal(formatRecoveryMetricsSummary(metrics), "Recoveries: 4 attempted, 0 succeeded.");
  });

  test("zero average is reported as the attempted-failed case when no successes occurred", () => {

    // Boundary: this exercises the "totalSuccesses === 0" branch alongside the "attempted but never succeeded" message path. The current code reaches the
    // attempted-failed branch because `parts` is empty, so we lock that surfacing.
    const metrics = createRecoveryMetrics();

    metrics.tabReplacementAttempts = 1;

    assert.equal(formatRecoveryMetricsSummary(metrics), "Recoveries: 1 attempted, 0 succeeded.");
  });
});

describe("formatRecoveryMetricsSummary: the resolution ladder's sentence beside the stall ladder's", () => {

  test("answers null on fresh metrics, which no ladder acted on", () => {

    assert.equal(formatRecoveryMetricsSummary(createRecoveryMetrics()), null, "no ladder acted");
  });

  test("carries the stall sentence alone when only the stall ladder acted", () => {

    const metrics = createRecoveryMetrics();

    metrics.playUnmuteAttempts = 2;
    metrics.playUnmuteSuccesses = 2;
    metrics.totalRecoveryTimeMs = 2000;

    assert.equal(formatRecoveryMetricsSummary(metrics), "Recoveries: 2 (2x play/unmute), avg 1.0s.", "the stall sentence as it reads with no resolution step");
  });

  test("carries the resolution sentence alone when only the resolution ladder acted, its restore named by the step it followed", () => {

    const metrics = createRecoveryMetrics();

    metrics.resolution.pageReloads = 1;
    metrics.resolution.restoredByPageReload = 1;

    assert.equal(getTotalRecoveryAttempts(metrics), 0, "precondition: the stall ladder attempted nothing");
    assert.equal(formatRecoveryMetricsSummary(metrics), "Resolution recoveries: 1 (1x page navigation).");
  });

  test("names the restores by the step each followed, then the runs accepted at reduced quality", () => {

    const metrics = createRecoveryMetrics();

    metrics.resolution.pageReloads = 1;
    metrics.resolution.tabReplacements = 1;
    metrics.resolution.restoredByTabReplacement = 1;
    metrics.resolution.accepted = 1;

    assert.equal(formatRecoveryMetricsSummary(metrics), "Resolution recoveries: 1 (1x tab replacement), 1 accepted at reduced quality.");
  });

  test("reports steps that no restore followed as attempted, with the acceptance tail when the ladder accepted", () => {

    const metrics = createRecoveryMetrics();

    metrics.resolution.pageReloads = 1;

    assert.equal(formatRecoveryMetricsSummary(metrics), "Resolution recoveries: 1 attempted, 0 succeeded.");

    metrics.resolution.accepted = 1;

    assert.equal(formatRecoveryMetricsSummary(metrics), "Resolution recoveries: 1 attempted, 0 succeeded, 1 accepted at reduced quality.",
      "a reload the ladder followed with an acceptance, the case of a browser that cannot replace the tab");
  });

  test("joins the stall sentence and the resolution sentence when each ladder acted", () => {

    // The ladder's tab replacement runs through the monitor's one replacement path, which records the attempt and its success in the stall counters as well, so
    // the same replacement is named in each sentence.
    const metrics = createRecoveryMetrics();

    metrics.tabReplacementAttempts = 1;
    metrics.tabReplacementSuccesses = 1;
    metrics.totalRecoveryTimeMs = 3000;
    metrics.resolution.pageReloads = 1;
    metrics.resolution.tabReplacements = 1;
    metrics.resolution.restoredByTabReplacement = 1;

    assert.equal(formatRecoveryMetricsSummary(metrics), "Recoveries: 1 (1x tab replacement), avg 3.0s. Resolution recoveries: 1 (1x tab replacement).");
  });
});
