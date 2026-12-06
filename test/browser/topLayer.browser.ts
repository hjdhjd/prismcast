/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * topLayer.browser.ts: The DOM tier's top layer stand-in held to Chrome: each scenario of the table in test/helpers/topLayer.helpers.ts, played in the
 * installed Chrome on a page of its own, records the outcome the table states, which the DOM tier holds its stand-in to in turn. A scenario where the stand-in
 * differs on purpose is held here to Chrome's own outcome, its difference stated beside it.
 */

import { SCENARIO_MARKUP, TOP_LAYER_SCENARIOS, runTopLayerScenario } from "../helpers/topLayer.helpers.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { useChrome } from "./browser.helpers.ts";

// The page each scenario plays on, which its runner fills: a document in standards mode holding nothing of the app's, since a scenario needs only the platform.
const SCENARIO_PAGE = "<!DOCTYPE html><html><head></head><body></body></html>";

const chrome = useChrome();

describe("the top layer stand-in's scenarios in Chrome", () => {

  for(const scenario of TOP_LAYER_SCENARIOS) {

    test(scenario.name, async () => {

      // Each scenario plays in a browser context of its own, so no state of one page reaches the next.
      await using context = await chrome().browser.createBrowserContext();

      const page = await context.newPage();

      await page.setContent(SCENARIO_PAGE);

      const outcome = await page.evaluate(runTopLayerScenario, { markup: scenario.markup ?? SCENARIO_MARKUP, steps: scenario.steps });

      assert.deepEqual(outcome, scenario.outcome, "Chrome records the outcome the table states");
    });
  }
});
