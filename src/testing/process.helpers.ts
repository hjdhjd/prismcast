/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * process.helpers.ts: Process-level test helpers. assertNoUnhandledRejections and expectAt bridge between the test body and the surrounding Node process
 * surface - assertNoUnhandledRejections captures unhandled rejections via the process's emitter, and expectAt yields to the microtask queue while waiting for a
 * predicate to become true - and makeChildProcessDouble stands in for a child process a teardown signals and waits on.
 */

import type { ChildProcess } from "node:child_process";
import { EventEmitter } from "node:events";
import type { Nullable } from "../types/index.ts";

/**
 * Registers a per-test handler that fails the test if any unhandled promise rejection occurs during the test body. Use this for tests of code that fires
 * fire-and-forget promises ("void this.refresh()") - without a guard, a rejection in one of those promises would surface as a Node-level warning rather than a
 * test failure. The returned cleanup function must be invoked from t.after() or afterEach() to remove the handler.
 *
 * The emitter parameter exists for testability - tests pass a fresh EventEmitter so synthetic events do not conflict with the test runner's own
 * unhandledRejection guard. Production callers omit it and the helper attaches to process.
 *
 * @param emitter - The emitter to listen on. Defaults to process. Tests pass a controlled emitter to avoid runner conflicts.
 * @returns A cleanup function that detaches the handler and throws an AggregateError if any rejection was captured.
 */
export function assertNoUnhandledRejections(emitter: Pick<EventEmitter, "off" | "on"> = process): () => void {

  const captured: { promise: Promise<unknown>; reason: unknown }[] = [];

  const handler = (reason: unknown, promise: Promise<unknown>): void => {

    captured.push({ promise, reason });
  };

  emitter.on("unhandledRejection", handler);

  return (): void => {

    emitter.off("unhandledRejection", handler);

    if(captured.length > 0) {

      // Surface every captured rejection via AggregateError.errors so every stack is inspectable, not just the first. The summary message keeps the "(N total)"
      // count so the top-level failure line stays scannable for operators; per-rejection reasons live on errors[] in capture order.
      const reasons = captured.map((c) => c.reason);
      const summary = "Unhandled rejection during test (" + String(captured.length) + " total): " + String(reasons[0]);

      throw new AggregateError(reasons, summary);
    }
  };
}

/**
 * Polls a synchronous predicate, yielding to the microtask queue between attempts, until it returns a non-undefined value or the iteration budget is exhausted.
 * Use this when a test needs to wait for a value that becomes available across promise chains (e.g., async event listeners that update shared state) without
 * introducing real-time delays. The default budget is 100 iterations, which is more than enough for any code path that resolves within a finite microtask
 * chain. Tests that need to wait on real timers should use mock.timers.tick() (after enabling timer mocking via mock.timers.enable()), not this helper.
 * @param predicate - Function returning the awaited value, or undefined when not yet available.
 * @param options - Optional iteration budget override.
 * @returns The first non-undefined value the predicate returns.
 * @throws If the predicate never returns a value within the iteration budget.
 */
export async function expectAt<T>(predicate: () => T | undefined, options: { iterations?: number } = {}): Promise<T> {

  const max = options.iterations ?? 100;

  for(let i = 0; i < max; i++) {

    const value = predicate();

    if(value !== undefined) {

      return value;
    }

    // We yield to the microtask queue so chained promises can resolve before we re-check. Sequential awaits in a polling loop are intentional - parallelization
    // would race the predicate against itself - so the no-await-in-loop rule does not apply here.
    // eslint-disable-next-line no-await-in-loop
    await Promise.resolve();
  }

  throw new Error("expectAt: predicate did not yield a value within " + String(max) + " microtask iterations");
}

/**
 * A child process double: the handle a teardown reads, every signal it was sent, and the trigger that ends it.
 */
export interface ChildProcessDouble {

  // Ends the process with an exit code or the signal that ended it, as the OS reports a reaped child: its codes are set and its exit listeners fire, once.
  readonly exit: (code: Nullable<number>, signal: Nullable<NodeJS.Signals>) => void;

  // The handle as a teardown reads it: its pid, its exit and signal codes, which read null while it runs, its exit listener registration and its kill.
  readonly process: ChildProcess;

  // Every signal the handle's kill was sent, in the order it was sent.
  readonly signals: NodeJS.Signals[];
}

/**
 * What a child process double does with the signals it is sent.
 */
export interface ChildProcessDoubleOptions {

  // The signals the process exits on, ending at once with that signal. A signal it is not listed for is recorded and ignored, as a wedged process ignores it.
  readonly exitsOn?: readonly NodeJS.Signals[];

  // The process id the handle reports.
  readonly pid?: number;
}

/**
 * Builds a child process double for a teardown that signals a process and waits for its exit event. The double answers the members such a teardown reads off
 * Puppeteer's ChildProcess handle, records each signal its kill is sent, and exits on the signals it is told to, or when the row triggers its exit. An exit
 * fires its listeners once and sets the codes a running process reads null for, so a second exit, or a signal after the first, changes nothing.
 * @param options - The signals the process exits on, none by default, and its pid.
 * @returns The double: its handle, the signals it was sent and its exit trigger.
 */
export function makeChildProcessDouble({ exitsOn = [], pid = 4242 }: ChildProcessDoubleOptions = {}): ChildProcessDouble {

  const emitter = new EventEmitter();
  const signals: NodeJS.Signals[] = [];
  const state: { exitCode: Nullable<number>; exited: boolean; signalCode: Nullable<NodeJS.Signals> } = { exitCode: null, exited: false, signalCode: null };

  const exit = (code: Nullable<number>, signal: Nullable<NodeJS.Signals>): void => {

    if(state.exited) {

      return;
    }

    state.exited = true;
    state.exitCode = code;
    state.signalCode = signal;
    emitter.emit("exit", code, signal);
  };

  const handle = {

    get exitCode(): Nullable<number> {

      return state.exitCode;
    },
    kill: (signal: NodeJS.Signals = "SIGTERM"): boolean => {

      signals.push(signal);

      if(exitsOn.includes(signal)) {

        exit(null, signal);
      }

      return true;
    },
    once: (event: string, listener: (...args: unknown[]) => void): unknown => {

      emitter.once(event, listener);

      return handle;
    },
    pid,
    get signalCode(): Nullable<NodeJS.Signals> {

      return state.signalCode;
    }
  };

  return { exit, process: handle as unknown as ChildProcess, signals };
}
