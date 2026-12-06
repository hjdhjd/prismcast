/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.test.ts: Integration coverage for the source health and sign-in state. Health is recorded via fire-and-forget calls (markSourcePlayed /
 * markSourceFailed / markSignInVerified) that update an in-memory map and trigger a debounced flush to disk. The state hydrates from disk at startup via
 * loadHealthState (called by initializePersistence). This suite verifies the round-trip: mark, wait for flush, simulate restart, verify state hydrates.
 *
 * The 1481f0b fix (stale SSE updates after tab reload) is the structural concern: hydration must reflect the actual disk state, not stale module-state from
 * a prior process. Each integration test runs in its own context so state cannot leak across tests; within a test, we exercise the mark -> flush -> reload
 * cycle.
 */

import { createIntegrationContext, initializePersistence, waitForHealthFlush } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { getSignInState, markSignInVerified } from "../../../src/config/services/health/signInHealth.ts";
import { markSourceFailed, markSourcePlayed, readChannelTune } from "../../../src/config/services/health/sourceHealth.ts";
import type { MarkedTune } from "../../../src/config/services/health/sourceHealth.ts";
import assert from "node:assert/strict";
import { getHealthSnapshot } from "../../../src/config/services/health/health.ts";
import { loadHealthState } from "../../../src/config/services/health/healthFile.ts";

// The source the rows tune, as a tune of it names it, on a channel website, whose play verifies no sign-in.
const ABC: MarkedTune = { channel: { url: "https://abc.com/live" }, domain: "abc.com", source: "abc" };

/**
 * Reads the channel's tune over the one source the rows tune.
 * @returns The channel's tune, or null when none stands.
 */
function abcTune(): ReturnType<typeof readChannelTune> {

  return readChannelTune([{ channel: ABC.channel, domain: ABC.domain, sourceKey: ABC.source }]);
}

describe("channel health state", () => {

  test("markSourcePlayed records the timestamp and status, retrievable via readChannelTune", async () => {

    /* The basic happy path: mark, retrieve, assert the recorded status matches. We capture timestamps with a window so test execution time variance does not
     * cause false failures.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const before = Date.now();

    markSourcePlayed("abc", ABC, null);

    const after = Date.now();

    const health = abcTune();

    assert.ok(health, "health record should exist after mark");
    assert.equal(health.status, "success", "status reflects the mark");
    assert.ok(health.timestamp >= before, "timestamp is after the mark started");
    assert.ok(health.timestamp <= after, "timestamp is before the mark finished");
  });

  test("markSourceFailed overrides a prior success on the same source and domain", async () => {

    /* When a tune fails after previously succeeding, the channel's health flips: the newest result is the tune's.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    markSourcePlayed("abc", ABC, null);
    markSourceFailed("abc", ABC, "failed");

    const health = abcTune();

    assert.equal(health?.status, "failed", "later failure overrides prior success");
  });

  test("markSignInVerified records a verified entry visible via getSignInState", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    markSignInVerified({ id: "hulu", kind: "signIn" });

    assert.equal(getSignInState({ id: "hulu", kind: "signIn" })?.status, "verified", "the sign-in's entry should be recorded as verified");
  });

  test("getHealthSnapshot returns the full in-memory state shape", async () => {

    /* The snapshot is what SSE handlers serialize when a client connects. Its shape must include sources, sign-ins and sites, and its maps hold each source we
     * played under its key and the sign-in we marked under its id.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    markSourcePlayed("abc", ABC, null);
    markSourcePlayed("nbc", { channel: { url: "https://nbc.com/live" }, domain: "nbc.com", source: "nbc" }, null);
    markSignInVerified({ id: "hulu", kind: "signIn" });

    const snapshot = getHealthSnapshot();

    assert.ok("sources" in snapshot, "snapshot has sources field");
    assert.ok("signIns" in snapshot, "snapshot has signIns field");
    assert.ok("sites" in snapshot, "snapshot has sites field");

    // The marks above are reflected: each source we played under its key, and the sign-in we marked under its id.
    assert.ok(Object.hasOwn(snapshot.sources, "abc"), "the snapshot holds the played source abc under its key");
    assert.ok(Object.hasOwn(snapshot.sources, "nbc"), "the snapshot holds the played source nbc under its key");
    assert.ok(Object.hasOwn(snapshot.signIns, "hulu"), "the snapshot holds the marked sign-in under its id");
  });

  test("health state persists across a load cycle (save -> simulated restart -> load)", async () => {

    /* The full round-trip: mark, wait for the debounced flush, then re-call loadHealthState (simulating a restart that reads from disk). The marked state
     * should be present after reload.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    markSourcePlayed("abc", ABC, null);
    markSignInVerified({ domain: "abc.com", kind: "site" });

    await waitForHealthFlush();

    // Simulated restart: reload from disk. loadHealthState reads the persisted file and rehydrates the in-memory maps.
    await loadHealthState(null);

    const health = abcTune();

    assert.ok(health, "the source's result should hydrate from disk");
    assert.equal(health.status, "success", "status preserved across reload");

    assert.equal(getSignInState({ domain: "abc.com", kind: "site" })?.status, "verified", "the site's sign-in state should hydrate from disk");
  });
});
