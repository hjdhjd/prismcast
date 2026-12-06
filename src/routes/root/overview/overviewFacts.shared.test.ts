/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overviewFacts.shared.test.ts: Unit tests for the rule Get started's steps tick by, readGetStartedSteps, which the server keeps Get started done by and the
 * page ticks each step by.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readGetStartedSteps } from "./overviewFacts.shared.ts";

describe("readGetStartedSteps", () => {

  test("on a fresh install, with no service chosen and setup not completed, no step reads done", () => {

    // A fresh install has chosen nothing, so no chosen service needs a login, and the login step still reads undone, since nothing is logged in to.
    assert.deepEqual(readGetStartedSteps({ services: [], setupCompleted: false, sitesNeedingLogin: [], tunes: { made: false, played: false },
      unlistedServicesNeedingLogin: [] }), { login: false, player: false, services: false, watch: false }, "every step reads undone");
  });

  test("a site the login alert names holds the login step back while every chosen service is logged in", () => {

    // Every step but the login holds, so a login step ticked here would keep Get started done for good while the alert still asks for the site's login.
    const facts = { services: [{ name: "Hulu", needsLogin: false, tag: "hulu" }], setupCompleted: true, tunes: { made: true, played: true },
      unlistedServicesNeedingLogin: [] };

    assert.equal(readGetStartedSteps({ ...facts, sitesNeedingLogin: [] }).login, true, "precondition: with no site named, the logged-in service ticks the step");
    assert.deepEqual(readGetStartedSteps({ ...facts, sitesNeedingLogin: ["NBC"] }), { login: false, player: true, services: true, watch: true },
      "the site holds the login step back, and it alone");
  });

  test("a service the login alert names while no service list is saved holds the login step back once setup is completed", () => {

    // Setup completed with no list saved holds the services step and chooses no service, so a login step ticked here would keep Get started done for good while
    // Needs attention asks for the service's login.
    const facts = { services: [], setupCompleted: true, sitesNeedingLogin: [], tunes: { made: true, played: true } };

    assert.equal(readGetStartedSteps({ ...facts, unlistedServicesNeedingLogin: [] }).login, true, "precondition: with no service named, the step holds");
    assert.deepEqual(readGetStartedSteps({ ...facts, unlistedServicesNeedingLogin: ["Hulu"] }), { login: false, player: true, services: true, watch: true },
      "the service holds the login step back, and it alone");
  });
});
