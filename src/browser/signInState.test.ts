/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signInState.test.ts: Unit tests for sign-in state reading: the one writer every source's verdict goes through, read on the real health store as
 * health.test.ts drives it, each row reading the entry the verdict leaves and the health events it emits.
 */
import { afterEach, beforeEach, describe, test } from "node:test";
import { getDomainAuthState, markDomainAuth, markDomainAuthRequired, subscribeToHealth } from "../config/health.ts";
import type { HealthEvent } from "../config/health.ts";
import { SERVICE_ASKS } from "../types/index.ts";
import type { SignInReading } from "../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { recordSignInVerdict } from "./signInState.ts";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";

// The reference instant the store's clock counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

// The state key a row records its verdict under.
const KEY = "signin-writer.test";

/**
 * Records a reading under the row's key and answers the health events the write emitted.
 * @param reading - The reading to record.
 * @returns Every health event the write emitted, in order.
 */
function recordAndCapture(reading: SignInReading): HealthEvent[] {

  const captured: HealthEvent[] = [];
  const unsubscribe = subscribeToHealth((event) => {

    captured.push(event);
  });

  try {

    recordSignInVerdict(KEY, reading);
  } finally {

    unsubscribe();
  }

  return captured;
}

describe("recordSignInVerdict", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp and the flush debounce on this row's own virtual timeline.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("a confirmed verdict marks the entry verified and emits one success event", () => {

    assert.deepEqual(recordAndCapture({ verdict: "confirmed" }), [{ channelKey: "", domain: KEY, status: "success", timestamp: BASE_TIME_MS }],
      "one domain-scoped success event");
    assert.deepEqual(getDomainAuthState(KEY), { status: "verified", timestamp: BASE_TIME_MS }, "the entry reads verified");
  });

  test("a logged-out verdict with no ask marks the entry needing login with no ask key and emits one needs-login event", () => {

    assert.deepEqual(recordAndCapture({ verdict: "loggedOut" }), [{ channelKey: "", domain: KEY, status: "needsLogin", timestamp: BASE_TIME_MS }],
      "one domain-scoped needs-login event");
    assert.deepEqual(getDomainAuthState(KEY), { status: "needsLogin", timestamp: BASE_TIME_MS }, "the entry reads needing login with no ask key");
  });

  test("a logged-out verdict carrying each ask SERVICE_ASKS holds marks the entry needing login with that ask and emits one needs-login event", () => {

    for(const ask of SERVICE_ASKS) {

      assert.deepEqual(recordAndCapture({ ask, verdict: "loggedOut" }), [{ channelKey: "", domain: KEY, status: "needsLogin", timestamp: BASE_TIME_MS }],
        ask + " emits one needs-login event");
      assert.deepEqual(getDomainAuthState(KEY), { ask, status: "needsLogin", timestamp: BASE_TIME_MS }, "the entry carries " + ask);
    }
  });

  test("a logged-out verdict replaces a verified entry, and a confirmed one replaces a flag carrying an ask", () => {

    markDomainAuth(KEY);

    assert.equal(recordAndCapture({ ask: "zipCode", verdict: "loggedOut" }).length, 1, "one event for the logged-out verdict");
    assert.deepEqual(getDomainAuthState(KEY), { ask: "zipCode", status: "needsLogin", timestamp: BASE_TIME_MS }, "the flag replaces the verified entry");

    clock.advance(1000);

    assert.equal(recordAndCapture({ verdict: "confirmed" }).length, 1, "one event for the confirmed verdict");
    assert.deepEqual(getDomainAuthState(KEY), { status: "verified", timestamp: BASE_TIME_MS + 1000 }, "the verified entry replaces the flag and its ask");
  });

  test("an unconfirmed verdict writes nothing and emits nothing, whatever the entry holds", () => {

    assert.deepEqual(recordAndCapture({ verdict: "unconfirmed" }), [], "no event over an unknown entry");
    assert.equal(getDomainAuthState(KEY), null, "an unknown entry stays unknown");

    markDomainAuthRequired(KEY, "oneTimeCode");

    assert.deepEqual(recordAndCapture({ verdict: "unconfirmed" }), [], "no event over a flag");
    assert.deepEqual(getDomainAuthState(KEY), { ask: "oneTimeCode", status: "needsLogin", timestamp: BASE_TIME_MS }, "a flag stands with its ask");

    markDomainAuth(KEY);

    assert.deepEqual(recordAndCapture({ verdict: "unconfirmed" }), [], "no event over a verified entry");
    assert.deepEqual(getDomainAuthState(KEY), { status: "verified", timestamp: BASE_TIME_MS }, "a verified entry stands");
  });
});
