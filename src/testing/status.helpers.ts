/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * status.helpers.ts: A collector of the stream health statuses one stream emits, for suites that read what a monitor reports.
 */

import { emitStreamAdded, emitStreamRemoved, subscribeToStatus } from "../streaming/statusEmitter.ts";
import type { StreamStatus } from "../streaming/statusEmitter.shared.ts";

/**
 * The health statuses one stream emitted, in order, held until the collector is disposed.
 */
export interface StreamStatusCollector extends Disposable {

  // Every streamHealthChanged status emitted for the stream since the collector began, in the order they were emitted.
  readonly statuses: readonly StreamStatus[];
}

/**
 * Announces a stream to the status emitter and collects every streamHealthChanged status emitted for it, until the collector is disposed, which stops the
 * collection and unannounces the stream. The announcement comes first because the emitter drops updates for a stream it has never seen, and a row holds the
 * collector with a using declaration, so the unannouncement runs however the row ends and no later row meets the stream still registered with the emitter.
 * @param numericStreamId - The stream whose statuses are collected.
 * @param announced - The status the stream is announced with. Defaults to one carrying the id alone, which is all the emitter reads to register a stream.
 * @returns The collector, whose statuses grow as the stream emits them.
 */
export function collectStreamStatuses(numericStreamId: number,
  announced: StreamStatus = { id: numericStreamId } as unknown as StreamStatus): StreamStatusCollector {

  const statuses: StreamStatus[] = [];

  emitStreamAdded(announced);

  const unsubscribe = subscribeToStatus((event, data) => {

    if((event === "streamHealthChanged") && ((data as StreamStatus).id === numericStreamId)) {

      statuses.push(data as StreamStatus);
    }
  });

  return {

    statuses,
    [Symbol.dispose]: (): void => {

      unsubscribe();
      emitStreamRemoved(numericStreamId);
    }
  };
}
