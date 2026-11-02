/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pointerClick.test.ts: Unit tests for the pointer-click module. The in-page functions it serializes across the page.evaluate boundary - the coordinate resolver
 * (locateSelectorCoordinate), the hit test (isSelectorAtPoint) and the synthetic click (clickSelectorInPage) - run directly in the test process against a
 * synthetic happy-dom document, and the point click (clickAtPoint) and the selector click (clickSelectorByCoordinate) run against page doubles on an injected
 * TestClock, so each click's settle and dispatch are read in order with no real time passing. The clicks consent handling takes through the module are asserted end
 * to end in consent.test.ts.
 *
 * Geometry note: happy-dom implements no layout, so getBoundingClientRect returns zero-size rects and elementFromPoint answers null for every point; a row that
 * needs geometry stubs it on its own elements and its own document.
 */
import { TestClock, drainClock, settle } from "homebridge-plugin-utils/testing";
import { clickAtPoint, clickSelectorByCoordinate, clickSelectorInPage, isSelectorAtPoint, locateSelectorCoordinate } from "./pointerClick.ts";
import { describe, test } from "node:test";
import { requireElement, stubRect, withDocument } from "../testing.helpers.ts";
import type { Page } from "puppeteer-core";
import assert from "node:assert/strict";

describe("clickAtPoint - point click", () => {

  test("settles 200 ms on the clock it is handed before its one pointer click at the point", async () => {

    const clock = new TestClock();
    const clicks: { x: number; y: number }[] = [];

    const page = {

      mouse: {

        click: async (x: number, y: number): Promise<void> => {

          clicks.push({ x, y });
        }
      }
    } as unknown as Page;

    const clicking = clickAtPoint(page, { x: 30, y: 40 }, { clock });

    await settle();

    assert.deepEqual(clicks, [], "nothing is dispatched while the settle runs");
    assert.equal(clock.pending, 1, "the settle is parked on the clock the call was handed");

    await drainClock(clock);
    await clicking;

    assert.deepEqual(clock.requested, [ 200, 15000 ], "the settle, then the bound the dispatch waits under");
    assert.equal(clock.pending, 0, "nothing stayed registered on the clock after the click");
    assert.deepEqual(clicks, [{ x: 30, y: 40 }], "one pointer click at the point, once the settle ended");
  });
});

describe("locateSelectorCoordinate - coordinate resolver", () => {

  test("scrolls the element into view instantly and resolves the coordinates it comes to rest at", () => {

    // On a page whose CSS asks for smooth scrolling, a scroll that follows the page would leave the element moving when its rect is read, so the resolver asks
    // for an instant scroll. The spy records the request and moves the rect the way the scroll would, so the answer must be the rect read after it.
    withDocument("<button id=\"reject\">Reject</button>", () => {

      const button = requireElement("#reject");
      const setRect = stubRect(button, { height: 40, width: 80, x: 300, y: 900 });
      const scrolls: unknown[] = [];

      button.scrollIntoView = (options?: boolean | ScrollIntoViewOptions): void => {

        scrolls.push(options);

        setRect({ height: 40, width: 80, x: 300, y: 380 });
      };

      assert.deepEqual(locateSelectorCoordinate("#reject"), { x: 340, y: 400 }, "the coordinates are the element's center after the scroll");
      assert.deepEqual(scrolls, [{ behavior: "instant", block: "center" }], "the element was scrolled into view once, instantly");
    });
  });

  test("returns null when the selector matches nothing", () => {

    withDocument("<div class=\"guide\"><button>NBC</button></div>", () => {

      assert.equal(locateSelectorCoordinate("#missing"), null, "an absent element cannot be coordinate-clicked");
    });
  });

  test("returns null for a present-but-unlaid-out element with zero layout size", () => {

    // A display:none or otherwise unlaid-out control is present in the DOM but has no geometry to click. happy-dom's default zero-size rect exercises the guard.
    withDocument("<button id=\"hidden\">Reject</button>", () => {

      assert.equal(locateSelectorCoordinate("#hidden"), null, "a zero-size element is skipped so the caller keeps polling");
    });
  });
});

describe("clickSelectorByCoordinate - selector click", () => {

  test("answers false for a covered target when the in-page fallback is off, before any in-page click", async () => {

    // The target resolves to a point and settles, but another element paints there. With the in-page fallback off, the click answers false at once: no pointer
    // click lands on whatever covers the point, and no in-page click runs, which a control that drops a synthetic click would not register anyway.
    const clock = new TestClock();
    const clicks: { x: number; y: number }[] = [];
    const evaluated: unknown[] = [];

    const page = {

      evaluate: async (fn: unknown): Promise<unknown> => {

        evaluated.push(fn);

        return (fn === locateSelectorCoordinate) ? { x: 30, y: 40 } : false;
      },
      mouse: {

        click: async (x: number, y: number): Promise<void> => {

          clicks.push({ x, y });
        }
      }
    } as unknown as Page;

    const clicking = clickSelectorByCoordinate(page, "#accept", { clock, inPageFallback: false });

    await drainClock(clock);

    assert.equal(await clicking, false, "a covered target is not clicked");
    assert.deepEqual(evaluated, [ locateSelectorCoordinate, isSelectorAtPoint ], "the click resolved the target and hit-tested it, and ran no in-page click");
    assert.deepEqual(clicks, [], "no pointer click is dispatched at a covered point");
  });
});

describe("isSelectorAtPoint - hit test", () => {

  /* One fixture serves every row: a cookie banner holding a reject button that holds an icon span, beside a stand-in for the capture video that establishment
   * lifts above the rest of the page. happy-dom implements elementFromPoint as a stub answering null for every point, so a row that needs a hit assigns the answer
   * on the fixture's document exactly as stubRect assigns a rect on an element.
   */
  const fixture = "<div id=\"banner\"><button id=\"reject\"><span id=\"icon\">Reject</span></button></div><div id=\"video\"></div>";

  test("answers true when the control itself paints at the point", () => {

    withDocument(fixture, () => {

      const button = requireElement("#reject");

      document.elementFromPoint = (): Element => button;

      assert.equal(isSelectorAtPoint({ selector: "#reject", x: 60, y: 25 }), true, "the control paints at its own coordinates, so the pointer chain can land");
    });
  });

  test("answers true when one of the control's own descendants paints there", () => {

    withDocument(fixture, () => {

      const icon = requireElement("#icon");

      document.elementFromPoint = (): Element => icon;

      assert.equal(isSelectorAtPoint({ selector: "#reject", x: 60, y: 25 }), true, "a descendant takes the click the control would have taken, so the hit counts");
    });
  });

  test("answers false when another element paints there", () => {

    withDocument(fixture, () => {

      const video = requireElement("#video");

      document.elementFromPoint = (): Element => video;

      assert.equal(isSelectorAtPoint({ selector: "#reject", x: 60, y: 25 }), false, "an element lifted over the control makes a coordinate click miss it");
    });
  });

  test("answers false when nothing paints there", () => {

    withDocument(fixture, () => {

      document.elementFromPoint = (): Element | null => null;

      assert.equal(isSelectorAtPoint({ selector: "#reject", x: 60, y: 25 }), false, "a point that hits nothing answers false, so the caller never clicks blind");
    });
  });

  test("answers false when the selector matches nothing", () => {

    withDocument(fixture, () => {

      assert.equal(isSelectorAtPoint({ selector: "#missing", x: 60, y: 25 }), false, "an absent element cannot be what the document paints at the point");
    });
  });
});

describe("clickSelectorInPage - synthetic dismisser", () => {

  test("clicks a matched element and reports \"clicked\"", () => {

    withDocument("<button id=\"modal-close\">Close</button>", () => {

      const button = requireElement("#modal-close");

      let clicks = 0;

      button.addEventListener("click", () => {

        clicks++;
      });

      assert.equal(clickSelectorInPage("#modal-close"), "clicked", "a matched element is clicked");
      assert.equal(clicks, 1, "the synthetic click dispatches a real click event");
    });
  });

  test("reports \"absent\" when a valid selector matches nothing", () => {

    withDocument("<div class=\"guide\"></div>", () => {

      assert.equal(clickSelectorInPage("#nope"), "absent", "a valid selector matching nothing keeps the action armed");
    });
  });

  test("reports \"invalid-selector\" when the selector is malformed", () => {

    // A malformed selector makes querySelector throw a SyntaxError; the in-page guard converts it to "invalid-selector" so the caller disables just this action rather
    // than the whole poll stopping.
    withDocument("<div></div>", () => {

      assert.equal(clickSelectorInPage(":::malformed"), "invalid-selector", "a malformed selector is reported, not thrown");
    });
  });
});
