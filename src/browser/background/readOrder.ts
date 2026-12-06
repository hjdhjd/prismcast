/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * readOrder.ts: The read counter every read takes its order from, and each provider's last confirmed read.
 */

/* The order each read's outcome took, from one counter: a failure takes the next order when it arms the deferred re-attempt, a request or a login check takes
 * the next one when it is queued, a sign-in row's check when it is requested, and a confirmed read takes the next one when the recorder accepts it. A
 * re-attempt compares a service's failure order with the order of the service's last confirmed read, so a failure a later read settled is skipped and one still
 * owed is read, and a requested run compares a pick's or a check's order the same way, whichever path - a cycle, a re-attempt, a requested read, a login check
 * or an on-demand discovery - made each read.
 */
let readOrder = 0;

/**
 * Advances the read counter and returns the order it gives, the one write the counter takes.
 * @returns The order the advance gives.
 */
export function advanceReadOrder(): number {

  return ++readOrder;
}

// The order of each provider's last confirmed read, by its sign-in record's id, which only the recorder writes. A provider with none is absent.
export const lastSuccessOrder = new Map<string, number>();
