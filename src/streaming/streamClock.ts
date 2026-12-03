/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streamClock.ts: The clock stream delivery reads, and the registry its timers arm on.
 */
import { TimerRegistry, systemClock } from "homebridge-plugin-utils";
import type { Clock } from "homebridge-plugin-utils";

/* Stream delivery reads one clock: the request handlers' access stamps and each HLS client's last-seen, the idle sweep and the capacity reclaim that read them, the
 * placeholder's seed, reveal and switch to live, and the preroll scheduler's settle gate. The handlers that write those readings run per request and hold no deps
 * object a tune's clock could arrive through, so the clock is module state with one setter and one accessor, the form the process's other module clocks take.
 * Every elapsed reading among them is the clock's monotonic reading, so a step of the time of day moves no idle reclaim, no reveal and no settle.
 *
 * Production never calls the setter, so delivery runs on the system clock. A suite puts delivery on its own clock through useStreamsOnClock() in
 * streamClock.helpers.ts, which answers the restore, and the integration harness's boot puts it back on the system clock as a restart does. The module
 * value-imports the library alone, so every streaming module may read it without a load-time edge to a peer.
 */

// The clock stream delivery reads.
let streamClock: Clock = systemClock;

// The registry delivery's timers arm on, the placeholder's deferred seed and the preroll scheduler's settle recheck among them, built over the stream clock and
// rebuilt with it.
let streamTimers = new TimerRegistry({ clock: streamClock });

/**
 * Returns the clock stream delivery reads.
 * @returns The stream clock, the system clock unless a suite has set another.
 */
export function getStreamClock(): Clock {

  return streamClock;
}

/**
 * Returns the registry stream delivery's timers arm on, built over the stream clock.
 * @returns The stream clock's timer registry.
 */
export function getStreamTimers(): TimerRegistry {

  return streamTimers;
}

/**
 * Puts stream delivery on a clock: every reading delivery takes reads it, and its timers arm on a registry built over it. The outgoing registry is disposed, so a
 * timer armed on the outgoing clock never fires once the readers read another. Production never calls this, so delivery runs on the system clock.
 * @param clock - The clock delivery reads and arms its timers on.
 */
export function useStreamClock(clock: Clock): void {

  streamTimers.dispose();
  streamClock = clock;
  streamTimers = new TimerRegistry({ clock });
}
