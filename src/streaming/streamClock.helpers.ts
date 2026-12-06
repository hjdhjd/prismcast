/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streamClock.helpers.ts: The establishment that puts stream delivery on a test clock.
 */

import type { Clock } from "homebridge-plugin-utils";
import { systemClock } from "homebridge-plugin-utils";
import { useStreamClock } from "./streamClock.ts";

/**
 * Puts stream delivery on the supplied clock through the production setter, useStreamClock(), and answers the restore that puts it back on the system clock. A row
 * that registers its entries and drives its requests with delivery on its own clock steps the access stamps, the idle sweep, the placeholder and the settle gate
 * with that clock's advance alone, and nothing the row arms outlives the restore, which retires the timers the row's clock held. Each row restores in a finally or
 * an after, so no later row inherits its clock.
 * @param clock - The clock delivery reads and arms its timers on until the restore.
 * @returns The restore, which puts delivery back on the system clock.
 */
export function useStreamsOnClock(clock: Clock): () => void {

  useStreamClock(clock);

  return (): void => {

    useStreamClock(systemClock);
  };
}
