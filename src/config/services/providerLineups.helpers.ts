/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * providerLineups.helpers.ts: Test-only settle for the persisted provider lineup store. Co-located with providerLineups.ts, whose eviction writes behind a tune
 * failure without awaiting the write. Consumed by each suite that removes a data directory a lineup write may still target. Excluded from the build emit by the
 * *.helpers.ts pattern in tsconfig.build.json.
 */

import { persistProviderLineup } from "./providerLineups.ts";

/**
 * Waits for the lineup store's serialized write queue to drain. The file store runs one mutation at a time, and persistProviderLineup awaits its own, so awaiting
 * a write issued after a fire-and-forget one is a positive signal that the earlier write has finished - which is what keeps a test's temp directory from being
 * removed out from under an eviction's in-flight write.
 * @returns A promise that resolves once every write issued before this call has settled.
 */
export async function settleProviderLineupWrites(): Promise<void> {

  await persistProviderLineup("queue-drain-marker", [{ channelSelector: "Marker", name: "Marker" }]);
}
