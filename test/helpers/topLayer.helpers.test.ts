/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * topLayer.helpers.test.ts: The DOM tier's top layer stand-in held to the scenario table in topLayer.helpers.ts, which the browser tier holds Chrome to: each
 * scenario, played on a window createDomTestContext builds, records the table's outcome, or the stand-in's own where the table names a difference. The
 * record's rows hold what no browser row can: the stand-in's record of each announcement with the order of its top layer, and its patches acting for no
 * window but the tier's own.
 */

import { Element, Window } from "happy-dom";
import { SCENARIO_MARKUP, TOP_LAYER_SCENARIOS, runTopLayerScenario } from "./topLayer.helpers.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "./catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { createDomTestContext } = await import("./dom.helpers.ts");
const { readTopLayer } = await import("../../src/testing.helpers.ts");

// The address each scenario's window loads: the login mode's status route, which answers whether or not a browser runs and whose answer is no page, so the
// window holds no sheet of the app's and the scenario's markup meets only the stand-in's own rule, as Chrome's page meets only the browser's.
const SCENARIO_ADDRESS = "/auth/status";

describe("the top layer stand-in's scenarios in the DOM tier", () => {

  for(const scenario of TOP_LAYER_SCENARIOS) {

    test(scenario.name, async () => {

      await using ctx = await createDomTestContext({ path: SCENARIO_ADDRESS });

      // The runner is evaluated in the window's own realm, as a page's code runs there, and its record crosses back as JSON.
      const run = ctx.window.eval("(" + runTopLayerScenario.toString() + ")") as typeof runTopLayerScenario;
      const outcome = JSON.parse(JSON.stringify(await run({ markup: scenario.markup ?? SCENARIO_MARKUP, steps: scenario.steps }))) as string[];

      if(scenario.difference) {

        assert.deepEqual(outcome, scenario.difference.standIn, "the stand-in records its own outcome, since " + scenario.difference.reason);

        return;
      }

      assert.deepEqual(outcome, scenario.outcome, "the stand-in records the outcome Chrome does");
    });
  }
});

describe("the top layer stand-in's record", () => {

  test("each ariaNotify call is recorded with its words, its priority and its target, and the top layer reads in the order its elements entered it", async () => {

    await using ctx = await createDomTestContext({ path: SCENARIO_ADDRESS });

    ctx.evaluate("document.body.innerHTML = '<div id=\"first\" popover=\"manual\"></div><div id=\"second\" popover=\"manual\"></div><p id=\"words\"></p>'; " +
      "document.getElementById('second').showPopover(); document.getElementById('first').showPopover(); " +
      "document.ariaNotify('Saved.'); document.getElementById('words').ariaNotify('Failed.', { priority: 'high' });");

    const { announcements, elements } = readTopLayer(ctx.document);

    assert.deepEqual(announcements.map(({ message, priority, target }) => ({ message, priority, target: (target instanceof Element) ? target.getAttribute("id") :
      "document" })), [ { message: "Saved.", priority: "normal", target: "document" }, { message: "Failed.", priority: "high", target: "words" } ],
    "each call is recorded in order, a call naming no priority at normal");
    assert.deepEqual(elements.map((element) => element.getAttribute("id")), [ "second", "first" ], "the top layer holds the popovers in the order each showed");
  });

  test("a window the DOM tier did not build keeps happy-dom's own answers", async () => {

    // The patches sit on prototypes every window of the process shares, so this row builds its window after the tier has patched them.
    await using ctx = await createDomTestContext({ path: SCENARIO_ADDRESS });

    const window = new Window();

    try {

      window.document.body.innerHTML = "<div id=\"menu\" popover data-harness-popover-open></div><dialog id=\"box\"></dialog>";

      const menu = window.document.getElementById("menu");
      const box = window.document.getElementById("box");

      assert.ok(menu && box, "precondition: the window holds the markup");
      assert.equal(Reflect.get(menu, "showPopover"), undefined, "an element there has no showPopover");
      assert.equal(Reflect.get(window.document, "ariaNotify"), undefined, "its document has no ariaNotify");
      assert.equal(menu.matches(":popover-open"), false, "and no selector reads the stand-in's mark there");

      Reflect.apply(Reflect.get(box, "showModal") as () => void, box, []);

      assert.equal(box.matches(":modal"), false, "a dialog shown there is no modal dialog to its selectors");
      assert.throws(() => readTopLayer(window.document), /holds no top layer stand-in/, "and the window holds no stand-in to read");
      assert.equal(readTopLayer(ctx.document).elements.length, 0, "while the tier's own window holds one");
    } finally {

      await window.happyDOM.close();
    }
  });
});
