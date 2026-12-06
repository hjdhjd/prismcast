/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * timing.ts: Timing measurement utilities for PrismCast. Reads the clock through the library's Clock port so tests can inject a deterministic time source, and
 * measures elapsed time on the port's monotonic reading, which a system clock change never moves. A caller with a module clock passes it, so its measurements run
 * on the clock the rest of its module does, and the default serves a caller with none by wiring through to systemClock. The process uptime reads systemClock
 * alone, counting from a monotonic reading taken when this module loads.
 */

import type { Clock } from "homebridge-plugin-utils";
import { systemClock } from "homebridge-plugin-utils";

// Milliseconds in a second, the unit the process uptime answers in.
const MILLISECONDS_PER_SECOND = 1000;

/* The monotonic reading when this module loaded, which the process uptime counts from. The port's monotonic origin is the platform's rather than the process's, so
 * an uptime is a difference from a reading taken at start, and this module evaluates inside the entry's static import graph, before the entry's own body runs, so
 * the count leaves out only the start-up ahead of it.
 */
const processStartReading = systemClock.monotonic();

/**
 * Creates a lightweight elapsed-time closure. Captures the clock's monotonic reading at creation and rounds the elapsed delta on each call, so a system clock
 * change during a measurement moves nothing it reports. A caller with a module clock passes it, and the systemClock default serves a caller with none; tests
 * inject a virtual clock and advance it for deterministic time control.
 * @param clock - The clock to read time from. Defaults to systemClock, whose monotonic() reads the host's monotonic clock in milliseconds.
 * @returns A closure that returns elapsed milliseconds as a rounded integer.
 */
export function startTimer(clock: Clock = systemClock): () => number {

  const start = clock.monotonic();

  return (): number => Math.round(clock.monotonic() - start);
}

/**
 * Answers how long the process has run, in seconds, as the monotonic time since this module loaded. It reads systemClock rather than an injected clock, because
 * the start reading is systemClock's and a difference between readings on different clocks measures nothing.
 * @returns The process uptime in seconds.
 */
export function getProcessUptime(): number {

  return (systemClock.monotonic() - processStartReading) / MILLISECONDS_PER_SECOND;
}
