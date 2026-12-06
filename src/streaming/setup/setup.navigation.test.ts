/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.navigation.test.ts: Setup-tier tests for the failure line a tune logs when its navigate step gives up: it states each cause behind its failure, the
 * route and the wait the route gave up on, or the load's own give-up.
 */

import { HULU_LIVE_LINK, ROUTED_PAGE, SURFACE, makeDeps, makeTuneDouble, tick, track, tunePage, untilNavigations, untilSettled,
  useLadder } from "./pageCapture.helpers.ts";
import { describe, test } from "node:test";
import { LOG } from "../../utils/index.ts";
import { PAGE_WAIT_LIMIT_MS } from "../../types/index.ts";
import type { PendingPageCall } from "../../testing.helpers.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { format } from "node:util";
import { makePageRequest } from "../../testing.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { registerStreamController } from "../registry.helpers.ts";
import { setupStream } from "./setup.ts";

describe("setupStream - the failure line of a tune whose navigate step gave up", () => {

  test("logs a Hulu tune whose Live link never shows with each cause behind its failure, on the default ladder", async (t) => {

    /* The default ladder, four attempts at a 10 second timeout, a 3 second backoff ceiling and a second of jitter: a 52 second deadline. The timing is scripted,
     * the hub answering at once and the jitter drawn at its floor, so each attempt spends its Live link's 10 second window, the backoffs between them are 1, 2
     * and 3 seconds, and the fourth attempt's route gives up 46 seconds in, inside the deadline. The step's failure states the route's lapse with the link
     * wait's give-up after a colon, naming no deadline, and the setup's failure line prints it whole.
     */
    useLadder(t, { attempts: 4, jitter: 1000, maxBackoff: 3000, navigationTimeout: 10000 });
    t.mock.method(Math, "random", () => 0);

    const clock = new TestClock();
    const url = "https://www.hulu.com/live";
    const errors = t.mock.method(LOG, "error", () => { /* Read below. */ });

    t.mock.method(LOG, "warn", () => { /* Each failed attempt's warning is not what this row measures. */ });

    const linkNeverShows = (call: PendingPageCall<unknown>): void => {

      if(String(call.args[0]) !== HULU_LIVE_LINK) {

        call.resolve({});
      }
    };

    using stream = registerStreamController("navigation-failure-line");

    const fake = makeTuneDouble({ ...ROUTED_PAGE, clock, onWaitForSelector: linkNeverShows });
    const outcome = track(setupStream({ bitrateMode: "variable", codecString: "avc1.64002A", numericStreamId: 9431,
      probeIdentity: { key: "navigation-failure-line", stamp: "navigation-failure-line" }, settings: makeStreamSettings(),
      signal: stream.controller.signal, startMonotonic: 0, startTime: 0, streamId: "navigation-failure-line", surface: SURFACE, url },
    (): void => { /* No circuit break on this path. */ }, makeDeps(tunePage(fake), clock)));

    // Each attempt reaches its hub load, spends its link window, and waits out the backoff that follows it, which the last attempt has none of.
    const runAttempt = async (attempt: number, backoffMs: number): Promise<void> => {

      await untilNavigations(fake, attempt);
      await tick(clock, 10000);
      await tick(clock, backoffMs);
    };

    for(const [ index, backoffMs ] of [ 1000, 2000, 3000, 0 ].entries()) {

      // eslint-disable-next-line no-await-in-loop -- Each attempt runs on the clock after the one before it.
      await runAttempt(index + 1, backoffMs);
    }

    await untilSettled(outcome);

    assert.deepEqual(fake.navigations.map((call) => call.at), [ 0, 11000, 23000, 36000 ], "every attempt loaded the hub, each after its backoff");
    const line = "Stream setup failed for " + url + ": Hulu's Live TV hub did not route to the live guide: The wait for Hulu's Live link reached its 10 second " +
      "limit; the page showed no activity.";

    assert.deepEqual(errors.mock.calls.map((call) => format(...call.arguments)), [line],
      "and the failure line states the route's lapse and the link wait's give-up, which names the one limit that ended it");
  });

  test("logs a plain tune whose page keeps loading with the load's give-up alone, on the default ladder", async (t) => {

    /* The default ladder's 52 second deadline is past the cap every load's ceiling is held under, so the load's page wait gives up at that cap with time left
     * on the deadline, and the step ends there. The page's last activity is the navigation request to the address the load requested, which the load's
     * description already names, so the failure line names the limit that ended the wait and the tune's address in that description alone. The tune's domain
     * maps to a plain-load profile, so the setup resolves no redirect ahead of the load.
     */
    useLadder(t, { attempts: 4, jitter: 1000, maxBackoff: 3000, navigationTimeout: 10000 });
    t.mock.method(Math, "random", () => 0.5);

    const clock = new TestClock();
    const url = "https://www.aetv.com/live";
    const errors = t.mock.method(LOG, "error", () => { /* Read below. */ });

    t.mock.method(LOG, "warn", () => { /* The setup's warnings are not what this row measures. */ });

    using stream = registerStreamController("navigation-load-line");

    const fake = makeTuneDouble({ clock });
    const outcome = track(setupStream({ bitrateMode: "variable", codecString: "avc1.64002A", numericStreamId: 9432,
      probeIdentity: { key: "navigation-load-line", stamp: "navigation-load-line" }, settings: makeStreamSettings(),
      signal: stream.controller.signal, startMonotonic: 0, startTime: 0, streamId: "navigation-load-line", surface: SURFACE, url },
    (): void => { /* No circuit break on this path. */ }, makeDeps(tunePage(fake), clock)));

    await untilNavigations(fake, 1);
    fake.emit("request", makePageRequest({ frame: fake.page.mainFrame(), navigation: true, url }));
    await tick(clock, PAGE_WAIT_LIMIT_MS);
    await untilSettled(outcome);

    const line = "Stream setup failed for " + url + ": The wait for the page at " + url + " to load reached its 50 second limit; the page's last activity " +
      "was 50 seconds earlier.";

    assert.deepEqual(errors.mock.calls.map((call) => format(...call.arguments)), [line],
      "the failure line states the load's give-up alone, the address named in the load's description and not again for its last activity");
    assert.equal(fake.navigations.length, 1, "on the one navigation");
  });
});
