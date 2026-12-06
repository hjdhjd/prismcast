/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * reloadBudget.test.ts: Unit tests for firstTuneReloadFits in reloadBudget.ts, which decides whether a first tune's reload fits what is left of the
 * establishment's bound. The rows read a second pass that ends at the bound against one a millisecond past it, with and without the iframe search a profile
 * adds, and the iframe wait counted at its own timeout, apart from the readiness wait's.
 */

import { POST_RELOAD_ALLOWANCE_MS, firstTuneReloadFits } from "./reloadBudget.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

describe("firstTuneReloadFits", () => {

  // The second pass on a profile with no iframe search: the reload under its ceiling, the second wait under the video timeout, and the playback allowance.
  const fit = { iframe: false, iframeInitDelayMs: 1500, iframeWaitMs: 11000, reloadCeilingMs: 10000, videoTimeoutMs: 11000 };

  test("fits a second pass that ends exactly at the bound and refuses one a millisecond past it", () => {

    const secondPass = 10000 + 11000 + POST_RELOAD_ALLOWANCE_MS;

    assert.equal(firstTuneReloadFits({ ...fit, boundMs: 45000, elapsedMs: 45000 - secondPass }), true, "a second pass ending at the bound fits");
    assert.equal(firstTuneReloadFits({ ...fit, boundMs: 45000, elapsedMs: 45001 - secondPass }), false, "one ending a millisecond past it does not");
  });

  test("counts the iframe search, a second video timeout and the init delay, where the profile has one", () => {

    const secondPass = 10000 + 11000 + 1500 + 11000 + POST_RELOAD_ALLOWANCE_MS;

    assert.equal(firstTuneReloadFits({ ...fit, boundMs: 45000, elapsedMs: 45000 - secondPass, iframe: true }), true, "the iframe search fits at the bound");
    assert.equal(firstTuneReloadFits({ ...fit, boundMs: 45000, elapsedMs: 45001 - secondPass, iframe: true }), false, "and not a millisecond past it");
  });

  test("counts the iframe wait at its own timeout, apart from the readiness wait's", () => {

    const secondPass = 10000 + 12000 + 1500 + 11000 + POST_RELOAD_ALLOWANCE_MS;
    const iframeFit = { ...fit, iframe: true, iframeWaitMs: 12000 };

    assert.equal(firstTuneReloadFits({ ...iframeFit, boundMs: 45000, elapsedMs: 45000 - secondPass }), true, "the longer iframe wait fits at the bound");
    assert.equal(firstTuneReloadFits({ ...iframeFit, boundMs: 45000, elapsedMs: 45001 - secondPass }), false, "and not a millisecond past it");
  });
});
