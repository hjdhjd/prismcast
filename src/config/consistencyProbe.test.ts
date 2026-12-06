/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * consistencyProbe.test.ts: Unit tests for the cross-store consistency probe. Coverage focuses on the public runConsistencyProbeAtStartup entrypoint and its
 * checks (variant canonical references, domain profile references). The probe runs against the actual loaded module-level state; tests verify it does not throw under the
 * unit-test default state (empty user data) and tolerates being called repeatedly, and one row loads channels from a temporary data directory to show a variant
 * whose canonical only the channel store holds raises no issue.
 */

import { describe, test } from "node:test";
import { initializeUserChannels, mutateChannels } from "./channels/store/loadedChannels.ts";
import { mkdtemp, rm } from "node:fs/promises";
import type { Channel } from "../types/index.ts";
import { LOG } from "../utils/index.ts";
import assert from "node:assert/strict";
import { getStoredUserChannels } from "./channels/userChannels.ts";
import { initializeDataDir } from "./paths.ts";
import os from "node:os";
import path from "node:path";
import { runConsistencyProbeAtStartup } from "./consistencyProbe.ts";

describe("runConsistencyProbeAtStartup", () => {

  test("runs to completion without throwing on the default state", async () => {

    /* The probe runs each registered check function against the loaded user data. Under the unit-test default (no user channels, no user profiles) every check
     * returns no issues and the function completes silently. The contract here: probe never throws even when issues are present; the most we can fail on is an
     * unhandled rejection from the implementation.
     */
    await assert.doesNotReject(() => runConsistencyProbeAtStartup());
  });

  test("changes nothing across repeated invocations", async () => {

    // Boundary: calling the probe a second time must not double-count or fail. Under the unit-test default, every check returns no issues, so the probe
    // short-circuits at the empty-issues guard before any logging...and since the probe only reports, a repeated call has nothing it could change either.
    await runConsistencyProbeAtStartup();
    await assert.doesNotReject(() => runConsistencyProbeAtStartup());
  });

  test("raises no issue for a variant whose canonical the channel store holds and the predefined catalog does not", async (t) => {

    // This row loads channels into the module-level state the rows above read as the default, so it runs last.
    const dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-consistency-probe-test-"));

    try {

      initializeDataDir(dir);
      await initializeUserChannels();

      // The canonical is a channel the user added, so only the store holds it, and the variant names it as its canonical.
      await mutateChannels((data) => {

        data.channels["probe-user-canonical"] = { name: "Probe Canonical", url: "https://example.com/canonical.m3u8" };
        data.channels["probe-user-variant"] = { canonicalKey: "probe-user-canonical", name: "Probe Variant", url: "https://example.com/variant.m3u8" };
      });

      assert.equal((getStoredUserChannels()["probe-user-variant"] as Channel | undefined)?.canonicalKey, "probe-user-canonical",
        "precondition: the store holds the variant with its canonical");

      const warn = t.mock.method(LOG, "warn", () => undefined);
      const error = t.mock.method(LOG, "error", () => undefined);

      await runConsistencyProbeAtStartup();

      assert.equal(warn.mock.callCount(), 0, "the probe warns about nothing");
      assert.equal(error.mock.callCount(), 0, "and logs no error");
    } finally {

      await rm(dir, { force: true, recursive: true });
    }
  });
});
