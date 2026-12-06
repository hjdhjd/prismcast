/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * retry.test.ts: Unit tests for retryOperation as PrismCast's policy over the library's retry loop, and for the pure maxRetryDuration estimator. Every policy
 * row drives one TestClock and asserts its requested ledger, which carries the per-attempt bound (registered by timeoutSignal as each attempt starts)
 * interleaved with the backoff sleeps in registration order - so a policy that reached for the system clock, skipped a wait, or handed the ladder the wrong
 * attempt number fails its row loudly rather than passing it slowly. The estimator is tested against the same default constants the policy reads, so the
 * worst-case closed form stays tied to the schedule it estimates.
 */

import { TestClock, advanceThroughSchedule, drainClock, settle } from "homebridge-plugin-utils/testing";
import { describe, mock, test } from "node:test";
import { maxRetryDuration, retryOperation } from "./retry.ts";
import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import { initDebugFilter } from "../logging/debugFilter.ts";
import { subscribeToLogs } from "../logging/logEmitter.ts";

describe("retryOperation over the library's retry loop", () => {

  test("returns the operation's value on first-attempt success and registers only the bound", async () => {

    const clock = new TestClock();
    let attempts = 0;

    const result = await retryOperation({

      clock,
      description: "happy-path",
      maxAttempts: 3,
      operation: async () => {

        attempts++;

        return "ok";
      },
      timeoutMs: 1000
    });

    assert.equal(result, "ok", "successful op returns its value");
    assert.equal(attempts, 1, "operation invoked exactly once");
    assert.deepEqual(clock.requested, [1000], "the bound is the only wait registered");
    await settle();
    assert.equal(clock.pending, 0, "the bound was cancelled at settlement");
  });

  test("returns the value after N failures by exercising the backoff between attempts", async () => {

    const clock = new TestClock();
    let attempts = 0;

    const running = retryOperation({

      backoffJitter: 0,
      clock,
      description: "succeeds-on-third",
      maxAttempts: 5,
      maxBackoffDelay: 100,
      operation: async () => {

        attempts++;

        if(attempts < 3) {

          throw new Error("transient failure " + String(attempts));
        }

        return "succeeded";
      },
      timeoutMs: 1000
    });

    await settle();
    assert.equal(clock.pending, 1, "the first backoff is parked on the clock");
    await advanceThroughSchedule(clock, [ 100, 100 ]);

    assert.equal(await running, "succeeded", "third attempt succeeded");
    assert.equal(attempts, 3, "operation invoked three times");
    assert.deepEqual(clock.requested, [ 1000, 100, 1000, 100, 1000 ], "the bounds interleave with the two backoffs");
    assert.equal(clock.pending, 0, "nothing stays registered after success");
  });

  test("the backoff binds on the virtual deadline: one millisecond short holds, the last millisecond releases the next attempt", async () => {

    const clock = new TestClock();
    let attempts = 0;

    const running = retryOperation({

      backoffJitter: 0,
      clock,
      description: "binds",
      maxAttempts: 2,
      maxBackoffDelay: 100,
      operation: async () => {

        attempts++;

        if(attempts === 1) {

          throw new Error("first");
        }

        return "second";
      },
      timeoutMs: 1000
    });

    await settle();
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), 100, "the backoff deadline is the capped seed");
    clock.advance(99);
    await settle();
    assert.equal(attempts, 1, "one millisecond short of the backoff, the second attempt has not started");
    clock.advance(1);
    await settle();
    assert.equal(attempts, 2, "the final millisecond releases the second attempt");
    assert.equal(await running, "second");
  });

  test("throws the last error after exhausting maxAttempts when operation never succeeds", async () => {

    const clock = new TestClock();
    let attempts = 0;

    const running = retryOperation({

      backoffJitter: 0,
      clock,
      description: "always-fails",
      maxAttempts: 3,
      maxBackoffDelay: 100,
      operation: async () => {

        attempts++;

        throw new Error("attempt " + String(attempts) + " failed");
      },
      timeoutMs: 1000
    });

    // The expectation is attached before the clock is driven, so the rejection that lands mid-drive is observed rather than unhandled.
    const rejection = assert.rejects(running, /attempt 3 failed/, "throws the most recent error after exhaustion");

    await advanceThroughSchedule(clock, [ 100, 100 ]);
    await rejection;

    assert.equal(attempts, 3, "operation tried exactly maxAttempts times");
    assert.deepEqual(clock.requested, [ 1000, 100, 1000, 100, 1000 ], "no backoff after the final failed attempt");
  });

  test("bounds each attempt at what a timeoutMs function answers for that attempt's number", async () => {

    // A caller whose attempts share one deadline hands each attempt the time left of it, so every attempt's bound is its own.
    const clock = new TestClock();
    const asked: number[] = [];

    const running = retryOperation({

      backoffJitter: 0,
      clock,
      description: "shrinking-bound",
      maxAttempts: 3,
      maxBackoffDelay: 100,
      operation: async () => Promise.withResolvers<never>().promise,
      timeoutMs: (attempt: number): number => {

        asked.push(attempt);

        return 3000 - (attempt * 1000);
      }
    });

    const rejection = assert.rejects(running, /Operation timed out after 0ms/, "the last attempt's own bound is the one that lapses");

    await advanceThroughSchedule(clock, [ 2000, 100, 1000, 100, 0 ]);
    await rejection;

    assert.deepEqual(asked, [ 1, 2, 3 ], "the function is asked once per attempt, with that attempt's number");
    assert.deepEqual(clock.requested, [ 2000, 100, 1000, 100, 0 ], "and each attempt is bounded at its own answer");
  });

  test("an attempt's bound that lapses throws the caller's timeoutReason, the same object on every attempt", async (t) => {

    const warnings: string[] = [];
    const unsubscribe = subscribeToLogs((entry) => {

      if(entry.level === "warn") {

        warnings.push(entry.message);
      }
    });

    t.after(unsubscribe);

    const clock = new TestClock();
    const reason = new Error("The test operation ran out of time.");

    const running = retryOperation({

      backoffJitter: 0,
      clock,
      description: "reasoned-bound",
      maxAttempts: 2,
      maxBackoffDelay: 100,
      operation: async () => Promise.withResolvers<never>().promise,
      timeoutMs: 1000,
      timeoutReason: reason
    });

    const rejection = assert.rejects(running, (error) => error === reason, "the last attempt's lapse is the caller's own error");

    await advanceThroughSchedule(clock, [ 1000, 100, 1000 ]);
    await rejection;

    assert.equal(warnings.filter((message) => message.includes(reason.message)).length, 2, "and each attempt's lapse warned with it");
  });

  test("schedules exponential backoff capped by maxBackoffDelay and growing below it", async () => {

    const cap = new TestClock();

    const capped = retryOperation({

      backoffJitter: 0,
      clock: cap,
      description: "capped",
      maxAttempts: 3,
      maxBackoffDelay: 100,
      operation: async () => {

        throw new Error("fail");
      },
      timeoutMs: 500
    });

    const cappedRejection = assert.rejects(capped, /fail/);

    await drainClock(cap);
    await cappedRejection;
    assert.deepEqual(cap.requested, [ 500, 100, 500, 100, 500 ], "both backoffs clamp to the cap because the seed already exceeds it");

    const grow = new TestClock();

    const growing = retryOperation({

      backoffJitter: 0,
      clock: grow,
      description: "growing",
      maxAttempts: 3,
      maxBackoffDelay: 5000,
      operation: async () => {

        throw new Error("fail");
      },
      timeoutMs: 500
    });

    const growingRejection = assert.rejects(growing, /fail/);

    await drainClock(grow);
    await growingRejection;
    assert.deepEqual(grow.requested, [ 500, 1000, 500, 2000, 500 ], "the backoff seeds at one second and doubles when below the cap");
  });

  test("throws immediately on a session-closed error without consuming a retry budget", async () => {

    const clock = new TestClock();
    let attempts = 0;

    await assert.rejects(

      () => retryOperation({

        clock,
        description: "session-closed",
        maxAttempts: 5,
        operation: async () => {

          attempts++;

          throw new Error("Target closed");
        },
        timeoutMs: 1000
      }),
      /Target closed/,
      "session-closed errors propagate immediately"
    );

    assert.equal(attempts, 1, "no retries attempted after session closed");
    assert.deepEqual(clock.requested, [1000], "no backoff is registered after a closed session");
  });

  test("a failure shouldPassThrough names leaves after one attempt, unwarned, with its own debug line", async (t) => {

    const lines: { level: string; message: string }[] = [];
    const unsubscribe = subscribeToLogs((entry) => { lines.push({ level: entry.level, message: entry.message }); });

    initDebugFilter("retry");
    t.after(() => {

      unsubscribe();
      initDebugFilter("");
    });

    const clock = new TestClock();
    let attempts = 0;

    await assert.rejects(() => retryOperation({

      clock,
      description: "named-failure",
      maxAttempts: 5,
      operation: async () => {

        attempts++;

        throw new Error("The screen stayed open.");
      },
      shouldPassThrough: (error: unknown): boolean => (error instanceof Error) && (error.message === "The screen stayed open."),
      timeoutMs: 1000
    }), /The screen stayed open/, "the named failure propagates as it stands");

    assert.equal(attempts, 1, "no retries attempted after a named failure");
    assert.deepEqual(clock.requested, [1000], "no backoff is registered, as after a closed session");
    assert.deepEqual(lines.filter((line) => line.level === "warn"), [], "no attempt warning is logged");
    assert.deepEqual(lines.filter((line) => line.level === "debug").map((line) => line.message), ["Not retrying named-failure: The screen stayed open."],
      "the failure's own debug line, not the closed session's");
  });

  test("a failure shouldPassThrough does not name still retries", async () => {

    const clock = new TestClock();
    let attempts = 0;

    const running = retryOperation({

      backoffJitter: 0,
      clock,
      description: "unnamed-failure",
      maxAttempts: 2,
      maxBackoffDelay: 100,
      operation: async () => {

        attempts++;

        if(attempts === 1) {

          throw new Error("A transient failure.");
        }

        return "second";
      },
      shouldPassThrough: (): boolean => false,
      timeoutMs: 1000
    });

    await advanceThroughSchedule(clock, [100]);

    assert.equal(await running, "second", "the second attempt's value");
    assert.equal(attempts, 2, "the unnamed failure was retried");
  });

  test("aborts before the first attempt when shouldAbort returns true upfront", async () => {

    const clock = new TestClock();
    const operation = mock.fn(async (): Promise<string> => "should-not-run");

    await assert.rejects(

      () => retryOperation({

        clock,
        description: "pre-abort",
        maxAttempts: 3,
        operation,
        shouldAbort: () => true,
        timeoutMs: 1000
      }),
      /Operation aborted/,
      "abort throws the documented sentinel"
    );

    assert.equal(operation.mock.callCount(), 0, "operation never invoked when abort is true at the gate");
    assert.deepEqual(clock.requested, [], "neither a bound nor a backoff is registered when the gate throws");
  });

  test("aborts mid-retry when shouldAbort flips during the first attempt, after exactly one backoff", async () => {

    const clock = new TestClock();
    let attempts = 0;
    let aborted = false;

    const running = retryOperation({

      backoffJitter: 0,
      clock,
      description: "mid-abort",
      maxAttempts: 5,
      maxBackoffDelay: 100,
      operation: async () => {

        attempts++;

        // Flip the abort flag after the first failure - the gate sees it before the second attempt starts.
        if(attempts === 1) {

          aborted = true;
        }

        throw new Error("attempt " + String(attempts));
      },
      shouldAbort: () => aborted,
      timeoutMs: 1000
    });

    const rejection = assert.rejects(running, /Operation aborted/, "abort short-circuits the retry loop");

    await drainClock(clock);
    await rejection;

    assert.equal(attempts, 1, "second attempt was skipped because abort fired");
    assert.deepEqual(clock.requested, [ 1000, 100 ], "one backoff ran before the gate fired, and nothing after it");
  });

  test("a signal aborted during an attempt ends the run at that moment with its reason, unwarned, the attempt's bound cancelled and no attempt after it",
    async (t) => {

      /* The operation never settles, so only the signal or the attempt's bound can end the attempt, and the clock never reaches the bound. The caller hands its
       * signal and nothing else, so the policy's own pass-through is what leaves the stopped attempt unwarned, with its debug line.
       */
      const lines: { level: string; message: string }[] = [];
      const unsubscribe = subscribeToLogs((entry) => { lines.push({ level: entry.level, message: entry.message }); });

      initDebugFilter("retry");
      t.after(() => {

        unsubscribe();
        initDebugFilter("");
      });

      const clock = new TestClock();
      const controller = new AbortController();
      let attempts = 0;
      let outcome: unknown = "pending";

      void retryOperation({

        backoffJitter: 0,
        clock,
        description: "stopped-mid-attempt",
        maxAttempts: 3,
        maxBackoffDelay: 100,
        operation: async () => {

          attempts++;

          return new Promise<string>(() => { /* never settles */ });
        },
        signal: controller.signal,
        timeoutMs: 1000
      }).catch((error: unknown) => { outcome = error; });

      await settle();
      controller.abort(new Error("The run was stopped."));
      await settle();

      assert.equal(outcome, controller.signal.reason, "the run left at the abort, the clock unmoved, with the signal's reason");
      assert.equal(attempts, 1, "after the one attempt");
      assert.deepEqual(clock.requested, [1000], "with no backoff after it");
      assert.equal(clock.pending, 0, "and the attempt's bound was cancelled");
      assert.deepEqual(lines.filter((line) => line.level === "warn"), [], "the stopped attempt warned nothing");
      assert.deepEqual(lines.filter((line) => line.level === "debug").map((line) => line.message), ["Not retrying stopped-mid-attempt: The run was stopped."],
        "and passed through with its debug line");
    });

  test("a signal aborted during the backoff ends the wait at that moment with its reason, and no attempt follows", async () => {

    const clock = new TestClock();
    const controller = new AbortController();
    let attempts = 0;
    let outcome: unknown = "pending";

    void retryOperation({

      backoffJitter: 0,
      clock,
      description: "stopped-mid-backoff",
      maxAttempts: 3,
      maxBackoffDelay: 100,
      operation: async () => {

        attempts++;

        throw new Error("attempt " + String(attempts));
      },
      signal: controller.signal,
      timeoutMs: 1000
    }).catch((error: unknown) => { outcome = error; });

    await settle();
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), 100, "precondition: the first backoff is parked on the clock");
    clock.advance(50);
    controller.abort();
    await settle();

    assert.equal(outcome, controller.signal.reason, "the run left halfway through the backoff with the signal's reason");
    assert.equal(attempts, 1, "after the one attempt");
    assert.deepEqual(clock.requested, [ 1000, 100 ], "with the attempt's bound and the backoff the only waits registered");
    assert.equal(clock.pending, 0, "and the backoff's wait was ended rather than left on the clock");
  });

  test("a signal aborted as the backoff ends starts no further attempt, the abort gate reading the caller's signal", async () => {

    // The backoff's wait has already ended when the signal aborts, so the library's loop goes on to its next attempt, and only the abort gate, which reads the
    // caller's signal before each attempt, stands between the stop and a second call of the operation. The caller hands its signal and nothing else.
    const clock = new TestClock();
    const controller = new AbortController();
    let attempts = 0;
    let outcome: unknown = "pending";

    void retryOperation({

      backoffJitter: 0,
      clock,
      description: "stopped-as-backoff-ends",
      maxAttempts: 3,
      maxBackoffDelay: 100,
      operation: async () => {

        attempts++;

        throw new Error("attempt " + String(attempts));
      },
      signal: controller.signal,
      timeoutMs: 1000
    }).catch((error: unknown) => { outcome = error; });

    await settle();
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), 100, "precondition: the first backoff is parked on the clock");
    clock.advance(100);
    controller.abort();
    await settle();

    assert.equal(outcome, controller.signal.reason, "the run left with the signal's reason");
    assert.equal(attempts, 1, "before the operation was called again");
    assert.deepEqual(clock.requested, [ 1000, 100 ], "and no bound was armed for a second attempt");
  });

  test("an attempt whose bound lapses leaves no listener on the caller's signal while its operation runs on, and a stop still ends the next attempt",
    async () => {

      /* The operation never settles, so the first attempt ends at its bound with its operation still running. The attempt's wait listens on its bound and the
       * caller's signal joined, never on the caller's signal itself, and ends as the bound lapses, so nothing of the lapsed attempt stays on the caller's
       * long-lived signal, while the next attempt's wait still ends the moment the caller stops.
       */
      const clock = new TestClock();
      const controller = new AbortController();
      let attempts = 0;
      let outcome: unknown = "pending";

      void retryOperation({

        backoffJitter: 0,
        clock,
        description: "lapsed-then-stopped",
        maxAttempts: 3,
        maxBackoffDelay: 100,
        operation: async () => {

          attempts++;

          return new Promise<string>(() => { /* never settles */ });
        },
        signal: controller.signal,
        timeoutMs: 1000
      }).catch((error: unknown) => { outcome = error; });

      await settle();
      clock.advance(1000);
      await settle();
      clock.advance(100);
      await settle();

      assert.equal(attempts, 2, "precondition: the first attempt lapsed and the second is running");
      assert.equal(getEventListeners(controller.signal, "abort").length, 0, "the lapsed attempt's wait left no listener on the caller's signal");

      controller.abort();
      await settle();

      assert.equal(outcome, controller.signal.reason, "the stop ended the running attempt with the signal's reason");
      assert.deepEqual(clock.requested, [ 1000, 100, 1000 ], "after the lapsed attempt's bound, the backoff and the running attempt's bound");
      assert.equal(clock.pending, 0, "and the running attempt's bound was cancelled");
    });

  test("the per-attempt bound lapses on the clock when the operation hangs, and the loop moves to the next attempt", async () => {

    const clock = new TestClock();
    let attempts = 0;

    const running = retryOperation({

      backoffJitter: 0,
      clock,
      description: "hangs",
      maxAttempts: 2,
      maxBackoffDelay: 100,
      operation: async () => {

        attempts++;

        // The operation never resolves; the bound on the clock is what ends each attempt.
        return new Promise<string>(() => { /* never resolves */ });
      },
      timeoutMs: 1000
    });

    const rejection = assert.rejects(running, /timed out after 1 second/, "the bound's default reason is the error the loop ultimately throws");

    await settle();
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), 1000, "the first bound is armed at timeoutMs");

    const steps = await drainClock(clock);

    await rejection;
    assert.equal(attempts, 2, "both attempts started even though both timed out");
    assert.equal(steps, 3, "the drain stepped the first bound, the backoff, and the second bound");
    assert.deepEqual(clock.requested, [ 1000, 100, 1000 ], "backoff between the two timed-out attempts");
  });

  test("respects a maxAttempts of 1 (no retries, single shot)", async () => {

    const clock = new TestClock();
    let attempts = 0;

    await assert.rejects(

      () => retryOperation({

        clock,
        description: "single-shot",
        maxAttempts: 1,
        operation: async () => {

          attempts++;

          throw new Error("nope");
        },
        timeoutMs: 1000
      }),
      /nope/,
      "single attempt, single throw"
    );

    assert.equal(attempts, 1, "exactly one attempt");
    assert.deepEqual(clock.requested, [1000], "no backoff with maxAttempts=1");
  });

  test("a maxAttempts below one rejects with the loop's own error naming the attempt budget, without invoking the operation", async () => {

    // The attempt budget is validated by the library's loop, so an out-of-contract count is rejected with a descriptive error before any attempt runs. The
    // configuration floor is one attempt, so production never reaches this path.
    const clock = new TestClock();
    let attempts = 0;

    await assert.rejects(

      () => retryOperation({

        clock,
        description: "zero-attempts",
        maxAttempts: 0,
        operation: async () => {

          attempts++;

          return "should-not-run";
        },
        timeoutMs: 1000
      }),
      (error: unknown): boolean => {

        assert.ok(error instanceof Error);
        assert.ok(error.message.includes("attempts"));

        return true;
      },
      "the rejection is an Error naming the attempt budget"
    );

    assert.equal(attempts, 0, "operation never invoked with maxAttempts=0");
    assert.deepEqual(clock.requested, [], "nothing is registered when the budget is rejected");
  });

  test("default-arg wires through to the system clock when no clock is supplied", async () => {

    // With no clock injected the backoff runs on the platform timer, so a failed first attempt is followed by a real wait. A one-millisecond ceiling keeps the row
    // fast while still proving the default reaches a clock that elapses time rather than one that parks the wait.
    let attempts = 0;

    const result = await retryOperation({

      backoffJitter: 0,
      description: "default-clock",
      maxAttempts: 2,
      maxBackoffDelay: 1,
      operation: async () => {

        attempts++;

        if(attempts === 1) {

          throw new Error("first");
        }

        return "wired";
      },
      timeoutMs: 1000
    });

    assert.equal(result, "wired", "the retry landed after a real backoff on the platform timer");
    assert.equal(attempts, 2, "the second attempt ran, so the default clock's delay elapsed");
  });
});

describe("maxRetryDuration", () => {

  test("sums every attempt's timeout plus one ceilinged backoff gap per retry using the shared defaults", () => {

    // The closed form is maxAttempts * timeoutMs + (maxAttempts - 1) * (maxBackoffDelay + backoffJitter). With retry.ts's defaults - a 3000ms backoff cap and a
    // 1000ms jitter ceiling, the same constants the policy's destructuring reads - three attempts of 10000ms with two gaps of 4000ms gives 38000ms.
    assert.equal(maxRetryDuration({ maxAttempts: 3, timeoutMs: 10000 }), (3 * 10000) + (2 * (3000 + 1000)));
    assert.equal(maxRetryDuration({ maxAttempts: 3, timeoutMs: 10000 }), 38000);
  });

  test("honors explicit backoff overrides in place of the defaults", () => {

    // Four attempts of 5000ms with three gaps, each capped at 2000ms plus 500ms of jitter, gives 20000 + 7500 = 27500ms.
    assert.equal(maxRetryDuration({ backoffJitter: 500, maxAttempts: 4, maxBackoffDelay: 2000, timeoutMs: 5000 }), (4 * 5000) + (3 * (2000 + 500)));
  });

  test("adds no backoff for a single attempt", () => {

    // With one attempt there are zero gaps, so the estimate is just the one per-attempt timeout.
    assert.equal(maxRetryDuration({ maxAttempts: 1, timeoutMs: 8000 }), 8000);
  });

  test("clamps the gap count at zero for an out-of-contract attempt count below one", () => {

    // An attempt count below one affords no attempts and therefore no gaps, so the closed form clamps the gap count rather than producing a negative term.
    assert.equal(maxRetryDuration({ maxAttempts: 0, timeoutMs: 8000 }), 0);
  });
});
