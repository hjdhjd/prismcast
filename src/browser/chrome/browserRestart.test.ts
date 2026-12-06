/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserRestart.test.ts: Unit tests for browser/chrome/browserRestart.ts, the scheduled restart's decisions and its periodic check:
 *
 *   - startBrowserRestartChecking / stopBrowserRestartChecking (the check's one interval, armed on the injected clock and drained by its stop)
 *   - isBrowserIdleForRestart (the pure cause-specific idleness decision each restart guard reads)
 *   - decideBrowserRestart (the pure decision the restart check's tick reads from its instant and the moments its owner keeps)
 */

import { BROWSER_RESTART_QUIET_PERIOD as QUIET_PERIOD_MS, decideBrowserRestart, isBrowserIdleForRestart, startBrowserRestartChecking,
  stopBrowserRestartChecking } from "./browserRestart.ts";
import { afterEach, describe, test } from "node:test";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";

describe("the restart check arms on the injected clock", () => {

  /* The restart check's owner holds a module-level registry binding, so a row that ended without stopping it would leave the next start a no-op. Stopping it
   * here is a no-op when nothing is running and keeps each row independent of the one before it.
   */
  afterEach(() => {

    stopBrowserRestartChecking();
  });

  test("the restart check arms one interval, ignores a second start, and is drained by its stop", () => {

    // BROWSER_RESTART_CHECK_INTERVAL is module-private, so the row states its value (30 seconds) rather than reaching for the constant.
    const checkIntervalMs = 30000;
    const clock = new TestClock();

    startBrowserRestartChecking(clock);

    assert.equal(clock.pending, 1, "the eligibility check's interval is armed on the injected clock");
    assert.deepEqual(clock.requested, [checkIntervalMs], "the interval is the 30-second check cadence");

    startBrowserRestartChecking(clock);

    assert.equal(clock.pending, 1, "a second start armed nothing further");
    assert.equal(clock.requested.length, 1, "and asked the clock for nothing further");

    stopBrowserRestartChecking();

    assert.equal(clock.pending, 0, "the stop drained the check off the clock");
  });
});

describe("isBrowserIdleForRestart", () => {

  /* Each cause asks a different question of the same registry, and the whole point of extracting the decision is that the difference is readable rather than
   * spelled out at each guard. Maintenance is housekeeping, so it defers to any entry at all - replacing the browser under a tune in progress would fail that
   * tune for nothing better than a fresher instance. Impairment is a repair the tunes are waiting on, so it asks only what a teardown would destroy: a stream
   * that holds its page, or a page an operation still holds in flight. A single decision shared by the causes fails the deciding row below, where a pending entry
   * is present and nothing is established.
   */
  test("maintenance defers to any registered entry, established or not", () => {

    assert.equal(isBrowserIdleForRestart("maintenance", { establishedStreams: false, inFlightPages: 0, streamCount: 0 }), true,
      "an empty registry is the only state a maintenance restart runs in");
    assert.equal(isBrowserIdleForRestart("maintenance", { establishedStreams: false, inFlightPages: 0, streamCount: 1 }), false,
      "a pending entry defers scheduled maintenance");
    assert.equal(isBrowserIdleForRestart("maintenance", { establishedStreams: true, inFlightPages: 0, streamCount: 1 }), false,
      "and so does an established one");
  });

  test("impairment waits for nothing established and no page held in flight", () => {

    assert.equal(isBrowserIdleForRestart("impairment", { establishedStreams: false, inFlightPages: 0, streamCount: 0 }), true,
      "an idle browser is replaced at once");
    assert.equal(isBrowserIdleForRestart("impairment", { establishedStreams: true, inFlightPages: 0, streamCount: 1 }), false,
      "a stream established on this browser would be destroyed by the teardown");
    assert.equal(isBrowserIdleForRestart("impairment", { establishedStreams: false, inFlightPages: 1, streamCount: 0 }), false,
      "and so would a page another operation still holds");
    assert.equal(isBrowserIdleForRestart("impairment", { establishedStreams: true, inFlightPages: 2, streamCount: 3 }), false,
      "both together defer it too");
  });

  test("the deciding row: a pending entry alone defers maintenance but not the repair", () => {

    // The tune waiting on the relaunch is itself a pending entry with its page already released, so a repair that read the raw count could never run for it.
    const waitingTune = { establishedStreams: false, inFlightPages: 0, streamCount: 1 };

    assert.equal(isBrowserIdleForRestart("impairment", waitingTune), true, "the repair the waiting tune needs is not blocked by the waiting tune");
    assert.equal(isBrowserIdleForRestart("maintenance", waitingTune), false, "while housekeeping still defers to it");
  });

  test("approval waits as maintenance does, for an empty registry and no page held in flight", () => {

    assert.equal(isBrowserIdleForRestart("approval", { establishedStreams: false, inFlightPages: 0, streamCount: 0 }), true,
      "an empty registry with no page in flight is the only state an approval restart runs in");
    assert.equal(isBrowserIdleForRestart("approval", { establishedStreams: false, inFlightPages: 0, streamCount: 1 }), false,
      "the deciding row's pending entry defers it, where the repair's rule would not");
    assert.equal(isBrowserIdleForRestart("approval", { establishedStreams: false, inFlightPages: 1, streamCount: 0 }), false,
      "and so does a background page held in flight");
  });

  test("maintenance waits for a background page held in flight to close", () => {

    // A guide read or a login check holds its page in flight with no stream registered, and closing Chrome under it would end the person's read or check.
    assert.equal(isBrowserIdleForRestart("maintenance", { establishedStreams: false, inFlightPages: 1, streamCount: 0 }), false,
      "a page in flight defers scheduled maintenance");
  });
});

describe("decideBrowserRestart", () => {

  /* Each row reads the decision at the tick at which the rule and its mutant part, and at the tick before. The ticks fall every CHECK_INTERVAL_MS from an instant of the
   * row's own, the interval module-private and so stated here, and the quiet period is the module's own, imported as QUIET_PERIOD_MS.
   */
  const CHECK_INTERVAL_MS = 30000;
  const START_MS = 1800000000;

  test("a restart falling due during a long quiet runs a quiet period after the tick that read it due, and waits at the tick before", () => {

    const dueSince = START_MS + (40 * CHECK_INTERVAL_MS);
    const moments = { dueSince, heldOffAt: null, quietSince: START_MS };

    assert.equal(decideBrowserRestart({ ...moments, at: dueSince }), "quiet", "the tick that read it due reads the long quiet and runs nothing");
    assert.equal(decideBrowserRestart({ ...moments, at: dueSince + QUIET_PERIOD_MS - CHECK_INTERVAL_MS }), "quiet", "the tick before the period has stood waits");
    assert.equal(decideBrowserRestart({ ...moments, at: dueSince + QUIET_PERIOD_MS }), "restart", "the tick a quiet period after it runs the restart");
  });

  test("a due restart under a stream waits, and its wait starts again from the next empty tick's reading", () => {

    const dueSince = START_MS;
    const quietSince = START_MS + (4 * CHECK_INTERVAL_MS);

    assert.equal(decideBrowserRestart({ at: START_MS + QUIET_PERIOD_MS, dueSince, heldOffAt: null, quietSince: null }), "wait",
      "a tick reading a stream holds no quiet reading and waits, however long the restart has been due");
    assert.equal(decideBrowserRestart({ at: quietSince + QUIET_PERIOD_MS - CHECK_INTERVAL_MS, dueSince, heldOffAt: null, quietSince }), "wait",
      "the tick before the fresh reading has stood the period waits");
    assert.equal(decideBrowserRestart({ at: quietSince + QUIET_PERIOD_MS, dueSince, heldOffAt: null, quietSince }), "restart",
      "and the tick a quiet period after it runs the restart");
  });

  test("with nothing due, the browser reads quiet once the reading has stood the period, and waits a tick short of it", () => {

    assert.equal(decideBrowserRestart({ at: START_MS + QUIET_PERIOD_MS - CHECK_INTERVAL_MS, dueSince: null, heldOffAt: null, quietSince: START_MS }), "wait",
      "a tick short of the period waits");
    assert.equal(decideBrowserRestart({ at: START_MS + QUIET_PERIOD_MS, dueSince: null, heldOffAt: null, quietSince: START_MS }), "quiet",
      "the tick at the period reads the browser quiet");
    assert.equal(decideBrowserRestart({ at: START_MS + QUIET_PERIOD_MS, dueSince: null, heldOffAt: START_MS + QUIET_PERIOD_MS, quietSince: START_MS }), "quiet",
      "and a hold-off moves no quiet with nothing due");
  });

  test("a hold-off starts a due restart's wait again from the moment it was stamped", () => {

    const heldOffAt = START_MS + (20 * CHECK_INTERVAL_MS);
    const moments = { dueSince: START_MS, heldOffAt, quietSince: START_MS };

    assert.equal(decideBrowserRestart({ ...moments, at: heldOffAt + QUIET_PERIOD_MS - CHECK_INTERVAL_MS }), "quiet", "the tick before the period has stood waits");
    assert.equal(decideBrowserRestart({ ...moments, at: heldOffAt + QUIET_PERIOD_MS }), "restart", "and the tick a quiet period after it runs the restart");
  });
});
