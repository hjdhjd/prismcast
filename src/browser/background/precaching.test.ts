/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * precaching.test.ts: Unit tests for the precaching scheduler's launch request in precaching.ts. startPrecaching reads nothing about which services are in
 * use - the cycle reads that when it fires - so the rows here cover what a launch arms: one cycle at the settle delay and one periodic tick, each replaced by
 * the next launch's.
 *
 * requestPrecache's merge logic - the isGracefulShutdown() drop and the merge into a pending cycle - and the cycle's own gates, the precacheInProgress guard's
 * hand-off among them, are covered in the sibling precaching.revalidation.test.ts, along with the full runPrecacheCycle/precacheService flow driven through the
 * PrecachingDeps injection point. The unit tests here lock what a launch arms, so that a refactor of the request cannot silently regress it.
 *
 * The rows that fire the scheduler's timers inside a stream's context read the context each fire runs in rather than what the cycle walks. A launch is usually
 * requested by a stream's tune, so the scheduler's timers can be armed inside that tune's context, and each of these rows fires one of them - the cycle, the
 * deferred re-attempt, and the periodic tick - inside a stream's context and reads the stream ID the fired timer's first dependency call sees.
 */

import type { Browser, Page } from "puppeteer-core";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getServiceOrder, setServiceOrder } from "../../config/services/services.ts";
import { getStreamId, runWithStreamContext } from "../../utils/index.ts";
import { startPrecaching, stopPrecaching } from "./precaching.ts";
import type { PrecachingDeps } from "./precachingDeps.ts";
import type { ProviderModule } from "../../types/index.ts";
import assert from "node:assert/strict";
import { defaultPrecachingDeps } from "./precachingDeps.ts";
import { makeFakePage } from "../../testing.helpers.ts";
import { makeSignIn } from "../../providers/registry.helpers.ts";

describe("startPrecaching", () => {

  // The delay the scheduler waits before the cycle runs, mirroring PRECACHE_DELAY in precacheSchedule.ts so the ledger below reads as a number the
  // row states rather than one it imports.
  const PRECACHE_DELAY_MS = 5000;

  // The interval of the periodic tick each launch restarts, mirroring the module-private PRECACHE_INTERVAL in precaching.ts the same way.
  const PRECACHE_INTERVAL_MS = 21600000;

  // The delay before the deferred re-attempt fires, mirroring the module-private PRECACHE_RETRY_DELAY in precaching.ts the same way.
  const PRECACHE_RETRY_DELAY_MS = 300000;

  let originalEnabled: string[];

  beforeEach(() => {

    // The cycle reads the running service list when it fires, so each row starts from no list and states the one it needs.
    originalEnabled = getServiceOrder();
    setServiceOrder([]);
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);

    // Drain whatever a row left scheduled, so a pending cycle or tick cannot outlive the test that armed it. A no-op when nothing is pending.
    stopPrecaching();
  });

  test("arms one cycle at the settle delay and one periodic tick, whatever the enabled set holds", () => {

    /* The launch reads nothing about which services are in use - the cycle reads that when it fires - so with no list and no login state on record the launch
     * still arms its cycle and its tick. The clock's ledger proves the arms without firing them: firing the cycle is precaching.revalidation.test.ts's job, which
     * drives it on a TestClock through injected PrecachingDeps, so this row stops at the arms.
     */
    const clock = new TestClock();

    startPrecaching({ ...defaultPrecachingDeps, clock });

    assert.equal(clock.pending, 2, "the cycle and the tick are armed on the injected clock");
    assert.deepEqual(clock.requested, [ PRECACHE_DELAY_MS, PRECACHE_INTERVAL_MS ], "the cycle waits the settle delay and the tick the interval");

    stopPrecaching();

    assert.equal(clock.pending, 0, "the stop drained both off the clock");
  });

  test("a repeated launch leaves one cycle and one tick pending, so the tick runs from the latest launch alone", () => {

    // A relaunch inside the settle delay re-arms the cycle and the tick, and each write disposes the timer it replaces, so a process relaunched any number of
    // times holds one tick rather than one per launch.
    const clock = new TestClock();
    const deps = { ...defaultPrecachingDeps, clock };

    startPrecaching(deps);
    clock.advance(PRECACHE_DELAY_MS / 2);
    startPrecaching(deps);

    assert.deepEqual(clock.requested, [ PRECACHE_DELAY_MS, PRECACHE_INTERVAL_MS, PRECACHE_DELAY_MS, PRECACHE_INTERVAL_MS ], "each launch armed a cycle and a tick");
    assert.equal(clock.pending, 2, "and the second launch's replaced the first's rather than standing beside them");
  });

  /**
   * Builds a shutdown check that answers no shutdown and records the stream ID each call reads. The check is the first dependency a precache request, a fired
   * cycle and a fired re-attempt each reach, so the record reads, call by call, the context each of them ran in.
   * @param observed - The record each call appends its stream ID to.
   * @returns The shutdown check to inject.
   */
  function recordingShutdownCheck(observed: (string | undefined)[]): () => boolean {

    return (): boolean => {

      observed.push(getStreamId());

      return false;
    };
  }

  test("fires the cycle outside the stream context it was armed in", async () => {

    /* The row arms the cycle inside a tune's stream context and advances the clock there too. The test clock runs a timer's callback inside the advance, so the
     * fire inherits the tune's context unless the scheduler's callback leaves it. The launch's and the request's shutdown checks read the tune's ID, which proves
     * the context was live when the cycle was armed; the browser check then reports no browser, which ends the fired cycle before any walk.
     */
    const clock = new TestClock();
    const observed: (string | undefined)[] = [];

    await runWithStreamContext({ streamId: "tune-cycle" }, async () => {

      startPrecaching({ ...defaultPrecachingDeps, clock, isBrowserConnected: (): boolean => false, isGracefulShutdown: recordingShutdownCheck(observed) });
      clock.advance(PRECACHE_DELAY_MS);
    });

    assert.deepEqual(observed, [ "tune-cycle", "tune-cycle", undefined ], "the launch and its request read the tune's context, and the fired cycle read none");
  });

  test("fires the periodic tick outside the stream context it was armed in", async () => {

    /* The tick is armed beside the cycle, inside the same tune's context, and the row fires it there too. Its fire makes the launch's request again, so its first
     * dependency calls are the launch's and the request's shutdown checks, and each reads no stream context. The cycle that fires first ends at its browser
     * check, and the row reads only what the tick's fire saw.
     */
    const clock = new TestClock();
    const observed: (string | undefined)[] = [];
    let tickObserved: (string | undefined)[] = [];

    await runWithStreamContext({ streamId: "tune-tick" }, async () => {

      startPrecaching({ ...defaultPrecachingDeps, clock, isBrowserConnected: (): boolean => false, isGracefulShutdown: recordingShutdownCheck(observed) });
      clock.advance(PRECACHE_DELAY_MS);

      const beforeTick = observed.length;

      clock.advance(PRECACHE_INTERVAL_MS - PRECACHE_DELAY_MS);
      tickObserved = observed.slice(beforeTick);
    });

    assert.deepEqual(tickObserved, [ undefined, undefined ], "the fired tick's launch and request read no stream context");
  });

  test("fires the deferred re-attempt outside any stream context, whatever context the clock fires it in", async () => {

    /* The same shape one timer further on. The cycle walks one service whose guide page never finishes loading, which leaves the service unsettled and arms the
     * re-attempt. The browser is then taken away, so the fired re-attempt stops at its browser check once its first dependency call, the shutdown check, has
     * recorded the context it ran in. The cycle itself runs outside any stream context, so the re-attempt is armed with none; the test clock fires each callback
     * in the context of the advance that fires it, and every advance here runs inside the tune's context, so the fire inherits it unless its own callback leaves it.
     */
    const clock = new TestClock();
    const observed: (string | undefined)[] = [];
    let browserConnected = true;
    let retryObserved: (string | undefined)[] = [];

    const { page } = makeFakePage({

      clock,
      onEvaluateOnNewDocument: (registration): void => { registration.resolve({ identifier: "script" }); },
      onGoto: (call): void => { call.reject(Object.assign(new Error("Navigation timeout of 10000 ms exceeded"), { name: "TimeoutError" })); }
    });

    const stub = {

      guideUrl: "https://www.context-retry.test/guide",
      handlesOwnNavigation: false,
      label: "Context Retry",
      slug: "context-retry",
      strategy: {}
    };
    const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;

    const deps: PrecachingDeps = {

      ...defaultPrecachingDeps,
      clock,
      createDiscoveryPage: async (): Promise<Page> => page,
      emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      getProviderBySlug: (): ProviderModule => provider,
      getProviderForSignIn: (): ProviderModule => provider,
      getProviderSlugs: (): string[] => ["context-retry"],
      isBrowserConnected: (): boolean => browserConnected,
      isGracefulShutdown: recordingShutdownCheck(observed),
      registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      startOverlayHandling: async (): Promise<void> => { /* The overlay poll is not under test here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
      unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ }
    };

    setServiceOrder(["context-retry"]);

    await runWithStreamContext({ streamId: "tune-retry" }, async () => {

      startPrecaching(deps);
      clock.advance(PRECACHE_DELAY_MS);

      await settle();

      const beforeRetry = observed.length;

      browserConnected = false;
      clock.advance(PRECACHE_RETRY_DELAY_MS);
      retryObserved = observed.slice(beforeRetry);
    });

    assert.ok(clock.requested.includes(PRECACHE_RETRY_DELAY_MS), "the unsettled service armed the re-attempt");
    assert.deepEqual(retryObserved, [undefined], "the fired re-attempt read no stream context");
  });
});

/* Deferred to end-to-end testing (require Puppeteer/Chrome integration):
 *
 * precaching.revalidation.test.ts covers runPrecacheCycle's deps threading through to precacheService, full multi-service cycles and the completion sentence their
 * counters compose, the enabled-set skip, precacheService's navigation, mute injection, cleanup ordering, and the window sync on discovery-page cleanup, and the
 * precacheInProgress guard's positive case, all through the PrecachingDeps injection point without a real browser. What remains deferred is the real Puppeteer
 * mechanics of page.evaluateOnNewDocument and page.goto against an actual page, which the injection point stubs out.
 */
