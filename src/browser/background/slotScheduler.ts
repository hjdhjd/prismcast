/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * slotScheduler.ts: The slots of a module that keeps one background run per subject on a timer, with their timers and the stop controller every run carries.
 */

import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import { runOutsideStreamContext } from "../../utils/index.ts";

/* A module that keeps one background run per subject on a timer holds a slot per subject, under a key of its choosing: armed with the timer of the subject's
 * next run, running, or in any other state the module's runs need. The slot scheduler holds those slots, the timers they carry and the stop controller every run
 * carries, so the rules every such module follows are written once:
 *
 * - write is the slots' one writer. It disposes the timer the stored slot holds when the next slot does not hold that same timer, compared by identity, and then
 *   stores the next slot or drops the key, so no path can replace an armed slot and leave its timer armed, and a slot rewritten around its own timer keeps that
 *   timer armed. Disposing a timer that already fired does nothing, so a fire moves its own slot through the writer as well.
 * - arm schedules the fire on the clock its caller hands it and only then writes the armed slot around the new timer. The fire runs outside any stream context,
 *   whatever context the arm was made in: an arm is often made inside a stream's tune, and the run is the process's work rather than that stream's.
 * - signal answers the stop controller's signal, which each run captures once, before it writes its running slot, and carries through its page, its waits, its
 *   catch and its settle, so a run the stop ended reads as aborted however late it settles.
 * - stop aborts that controller with no reason, so every catch meets the platform's own abort, puts a fresh controller in its place and drops every slot through
 *   the writer, a slot holding no timer among them, so the stop leaves the scheduler as a new process finds it.
 *
 * The scheduler takes no clock, because each arm runs on the clock of the dependencies its caller was handed, and a suite hands each row a fresh clock that way.
 * It declares no slot type and reads a slot's timer only through the function its composer hands it, because each composer's slot carries what that module's
 * runs need beside the timer. Each composer makes its own scheduler once, at its module scope, so its slots, its timers and its stop stand apart from every other
 * module's, and a stop the exit sequence runs touches its own module alone. The scheduler never logs and holds no observer: what a run logs, and whom its module
 * tells of a stop, are the composer's.
 */

/**
 * What an arm schedules: the slot it stores around its new timer, the clock and the delay the timer runs on, and the run the timer fires.
 */
export interface SlotArmOptions<S> {

  // The slot to store around the arm's new timer.
  readonly armed: (timer: Disposable) => S;

  // The clock the timer runs on: always the clock of the dependencies the arm's caller was handed.
  readonly clock: Clock;

  // How far out the run fires, in milliseconds.
  readonly delayMs: number;

  // The composer's run. It never rejects, since a timer has nobody to hand a rejection to, so the scheduler hands its promise to void.
  readonly fire: () => Promise<void>;
}

/**
 * The slots of one composing module, each held under its key, with the stop controller every run of the module carries.
 */
export interface SlotScheduler<S> {

  // Schedules a run under a key and then stores the armed slot the options build around its timer, through the writer, so a timer the key's slot held is disposed.
  readonly arm: (key: string, options: SlotArmOptions<S>) => void;

  // The slot stored under a key, or undefined when the key holds none.
  readonly get: (key: string) => S | undefined;

  // Whether a key holds a slot.
  readonly has: (key: string) => boolean;

  // Drops a key's slot only while the stored slot is the one handed in, compared by identity, so a run's end leaves a slot written since its start in place.
  readonly release: (key: string, slot: S) => void;

  // The stop controller's signal, which a run captures once and carries to its end.
  readonly signal: () => AbortSignal;

  // Aborts the stop controller with no reason, puts a fresh one in its place and drops every slot through the writer. Safe to call more than once.
  readonly stop: () => void;

  // Every stored slot, in the order its key was first stored.
  readonly values: () => IterableIterator<S>;

  // Stores the next slot under a key, or drops the key's slot for null, disposing the timer the stored slot holds unless the next slot holds that same timer.
  readonly write: (key: string, next: Nullable<S>) => void;
}

/**
 * Creates the slot scheduler of one composing module, over the module's own slot type.
 * @param timerOf - The composer's reading of the timer a slot holds, or undefined for a slot that holds none.
 * @returns The scheduler, whose slots and stop controller are its own.
 */
export function createSlotScheduler<S extends object>(timerOf: (slot: S) => Disposable | undefined): SlotScheduler<S> {

  const slots = new Map<string, S>();

  let stopController = new AbortController();

  // The timer a stored or a next slot holds, and none for a key with no slot or a write that drops it.
  const timerIn = (slot: Nullable<S> | undefined): Disposable | undefined => slot ? timerOf(slot) : undefined;

  const write = (key: string, next: Nullable<S>): void => {

    const current = timerIn(slots.get(key));

    if(current && (current !== timerIn(next))) {

      current[Symbol.dispose]();
    }

    if(next) {

      slots.set(key, next);
    } else {

      slots.delete(key);
    }
  };

  const arm = (key: string, { armed, clock, delayMs, fire }: SlotArmOptions<S>): void => {

    // The callback leaves the stream context rather than the schedule call, so the fire runs as no stream's work whatever context runs the callback, a test
    // clock's advance included.
    const timer = clock.schedule(() => runOutsideStreamContext(() => {

      void fire();
    }), delayMs);

    write(key, armed(timer));
  };

  const release = (key: string, slot: S): void => {

    if(slots.get(key) === slot) {

      write(key, null);
    }
  };

  const stop = (): void => {

    stopController.abort();
    stopController = new AbortController();

    for(const key of Array.from(slots.keys())) {

      write(key, null);
    }
  };

  return { arm, get: (key: string): S | undefined => slots.get(key), has: (key: string): boolean => slots.has(key), release,
    signal: (): AbortSignal => stopController.signal, stop, values: (): IterableIterator<S> => slots.values(), write };
}
