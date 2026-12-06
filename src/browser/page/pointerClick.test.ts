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
import { clickAtPoint, clickSelectorByCoordinate, clickSelectorInPage, clickSelectorSynthetic, isPiercingSelectorAtPoint, isSelectorAtPoint,
  locatePiercingSelectorCoordinate, locateSelectorCoordinate } from "./pointerClick.ts";
import { describe, test } from "node:test";
import { requireElement, stubRect, withDocument } from "../../testing.helpers.ts";
import type { Page } from "puppeteer-core";
import assert from "node:assert/strict";

/**
 * Builds a page double for a point click, recording each pointer click it dispatches.
 * @returns The pointer clicks, in order, and the page.
 */
function makePointPage(): { clicks: { x: number; y: number }[]; page: Page } {

  const clicks: { x: number; y: number }[] = [];

  const page = {

    mouse: {

      click: async (x: number, y: number): Promise<void> => {

        clicks.push({ x, y });
      }
    }
  } as unknown as Page;

  return { clicks, page };
}

/**
 * Builds a page double for a selector click: the target resolves to one point through each resolver, each hit test answers whether the target paints
 * there, running a row's hook as it answers, and an in-page click answers "clicked". Each page function the click hands the page and each pointer click it
 * dispatches is recorded.
 * @param options - What the hit test answers, and the hook it runs first.
 * @returns The pointer clicks and the page functions evaluated, in order, and the page.
 */
function makeSelectorPage(options: { onHitTest?: () => void; onTop: boolean }): { clicks: { x: number; y: number }[]; evaluated: unknown[]; page: Page } {

  const clicks: { x: number; y: number }[] = [];
  const evaluated: unknown[] = [];

  const page = {

    evaluate: async (fn: unknown): Promise<unknown> => {

      evaluated.push(fn);

      if((fn === locateSelectorCoordinate) || (fn === locatePiercingSelectorCoordinate)) {

        return { x: 30, y: 40 };
      }

      if((fn === isSelectorAtPoint) || (fn === isPiercingSelectorAtPoint)) {

        options.onHitTest?.();

        return options.onTop;
      }

      return "clicked";
    },
    mouse: {

      click: async (x: number, y: number): Promise<void> => {

        clicks.push({ x, y });
      }
    }
  } as unknown as Page;

  return { clicks, evaluated, page };
}

/**
 * Answers how a click stands once the queue has come to rest, by racing its settlement against a turn of the queue, so a row reads a click that ignored its
 * signal, still waiting on a settle the row's clock never ends, as a failed assertion rather than as a hang.
 * @param clicking - The click in flight.
 * @returns Whether the click resolved, rejected, or is still pending.
 */
async function settlementOf(clicking: Promise<unknown>): Promise<"pending" | "rejected" | "resolved"> {

  return Promise.race([ clicking.then((): "resolved" => "resolved", (): "rejected" => "rejected"), settle().then((): "pending" => "pending") ]);
}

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

  test("clicks as it does with no signal when its signal never ends", async () => {

    const clock = new TestClock();
    const point = makePointPage();

    const clicking = clickAtPoint(point.page, { x: 30, y: 40 }, { clock, signal: new AbortController().signal });

    await drainClock(clock);
    await clicking;

    assert.deepEqual(clock.requested, [ 200, 15000 ], "the settle, then the bound the dispatch waits under, as with no signal");
    assert.deepEqual(point.clicks, [{ x: 30, y: 40 }], "and the one pointer click at the point");
  });

  test("sends nothing and rejects when its signal ends during the settle", async () => {

    // A wait that answers while its own click is still settling hands that click its signal, so the click is dropped there: no dispatch, and so no bound armed
    // for one.
    const clock = new TestClock();
    const point = makePointPage();
    const controller = new AbortController();

    const clicking = clickAtPoint(point.page, { x: 30, y: 40 }, { clock, signal: controller.signal });

    await settle();
    controller.abort();

    assert.equal(await settlementOf(clicking), "rejected", "the click settles once its signal ends");
    await assert.rejects(clicking, { name: "AbortError" }, "the click rejects");
    assert.deepEqual(clock.requested, [200], "its ledger ends at the settle");
    assert.equal(clock.pending, 0, "the settle left nothing registered on the clock");
    assert.deepEqual(point.clicks, [], "and no pointer click was dispatched");
  });

  test("sends nothing when its signal ends as the settle ends, before the dispatch", async () => {

    // The settle's end and the signal's can land in one turn, the settle's continuation still to run, so the signal is read again before the dispatch.
    const clock = new TestClock();
    const point = makePointPage();
    const controller = new AbortController();

    const clicking = clickAtPoint(point.page, { x: 30, y: 40 }, { clock, signal: controller.signal });

    await settle();
    clock.advance(200);
    controller.abort();

    await assert.rejects(clicking, { name: "AbortError" }, "the click rejects");
    assert.deepEqual(clock.requested, [200], "its ledger ends at the settle");
    assert.deepEqual(point.clicks, [], "and no pointer click was dispatched");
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

  test("sends nothing and rejects when its signal ends during the settle, with no hit test, in-page click or dispatch", async () => {

    const clock = new TestClock();
    const selectorPage = makeSelectorPage({ onTop: true });
    const controller = new AbortController();

    const clicking = clickSelectorByCoordinate(selectorPage.page, "#accept", { clock, signal: controller.signal });

    await settle();
    controller.abort();

    assert.equal(await settlementOf(clicking), "rejected", "the click settles once its signal ends");
    await assert.rejects(clicking, { name: "AbortError" }, "the click rejects");
    assert.deepEqual(clock.requested, [ 15000, 200 ], "its ledger ends at the settle, after the resolver's bound");
    assert.deepEqual(selectorPage.evaluated, [locateSelectorCoordinate], "the target was resolved, and no hit test or in-page click ran");
    assert.deepEqual(selectorPage.clicks, [], "and no pointer click was dispatched");
  });

  test("sends no click after a hit test its signal ended during, whichever click would have followed", async () => {

    // The signal is read again before each page call after the settle, so a signal that ends during the hit test stops the dispatch an uncovered target would
    // take and the in-page click a covered one would.
    for(const onTop of [ true, false ]) {

      const clock = new TestClock();
      const controller = new AbortController();
      const selectorPage = makeSelectorPage({ onHitTest: (): void => { controller.abort(); }, onTop });

      // The rejection is awaited from the start, because the click rejects while the clock drains.
      const rejected = assert.rejects(clickSelectorByCoordinate(selectorPage.page, "#accept", { clock, signal: controller.signal }), { name: "AbortError" },
        "the click rejects");

      // eslint-disable-next-line no-await-in-loop -- Each case drains its own clock before its click is read.
      await drainClock(clock);

      // eslint-disable-next-line no-await-in-loop -- Each case's click settles before the next case starts.
      await rejected;
      assert.deepEqual(selectorPage.evaluated, [ locateSelectorCoordinate, isSelectorAtPoint ], "the hit test was the last page call, the target " +
        (onTop ? "uncovered" : "covered"));
      assert.deepEqual(selectorPage.clicks, [], "and no pointer click was dispatched");
    }
  });

  test("a click whose gate refuses after the settle sends no hit test, in-page click or dispatch and answers false", async () => {

    const clock = new TestClock();
    const selectorPage = makeSelectorPage({ onTop: true });
    const clicking = clickSelectorByCoordinate(selectorPage.page, "#accept", { clock, mayClick: (): boolean => false });

    await drainClock(clock);

    assert.equal(await clicking, false, "the click answers false");
    assert.deepEqual(clock.requested, [ 15000, 200 ], "its ledger ends at the settle, after the resolver's bound");
    assert.deepEqual(selectorPage.evaluated, [locateSelectorCoordinate], "the target was resolved, and no hit test or in-page click ran");
    assert.deepEqual(selectorPage.clicks, [], "and no pointer click was dispatched");
  });

  test("a gate that allows before the settle and refuses after it stops the click", async () => {

    // The gate turns while the click settles, as a person's login opened in that moment turns a login's give-way, so only a read after the settle sees it.
    const clock = new TestClock();
    const selectorPage = makeSelectorPage({ onTop: true });

    let allowed = true;

    const clicking = clickSelectorByCoordinate(selectorPage.page, "#accept", { clock, mayClick: (): boolean => allowed });

    await settle();

    assert.deepEqual(selectorPage.evaluated, [locateSelectorCoordinate], "precondition: the click settles once its target is resolved");

    allowed = false;

    await drainClock(clock);

    assert.equal(await clicking, false, "the click answers false");
    assert.deepEqual(selectorPage.evaluated, [locateSelectorCoordinate], "no hit test or in-page click ran");
    assert.deepEqual(selectorPage.clicks, [], "and no pointer click was dispatched");
  });

  test("a gate refusing after the hit test sends no click, whichever click would have followed", async () => {

    // The gate is read again before each page call after the settle, so a gate that turns during the hit test stops the dispatch an uncovered target would
    // take and the in-page click a covered one would.
    for(const onTop of [ true, false ]) {

      const clock = new TestClock();

      let allowed = true;

      const selectorPage = makeSelectorPage({ onHitTest: (): void => { allowed = false; }, onTop });
      const clicking = clickSelectorByCoordinate(selectorPage.page, "#accept", { clock, mayClick: (): boolean => allowed });

      // eslint-disable-next-line no-await-in-loop -- Each case drains its own clock before its click is read.
      await drainClock(clock);

      // eslint-disable-next-line no-await-in-loop -- Each case's click settles before the next case starts.
      assert.equal(await clicking, false, "the click answers false, the target " + (onTop ? "uncovered" : "covered"));
      assert.deepEqual(selectorPage.evaluated, [ locateSelectorCoordinate, isSelectorAtPoint ], "the hit test was the last page call, the target " +
        (onTop ? "uncovered" : "covered"));
      assert.deepEqual(selectorPage.clicks, [], "and no pointer click was dispatched");
    }
  });

  test("a piercing click resolves and hit-tests through the piercing twins and dispatches its pointer click at the point", async () => {

    const clock = new TestClock();
    const selectorPage = makeSelectorPage({ onTop: true });
    const clicking = clickSelectorByCoordinate(selectorPage.page, "#submit", { clock, inPageFallback: false, piercing: true });

    await drainClock(clock);

    assert.equal(await clicking, true, "the target was clicked");
    assert.deepEqual(selectorPage.evaluated, [ locatePiercingSelectorCoordinate, isPiercingSelectorAtPoint ], "the twins resolved and hit-tested the target");
    assert.deepEqual(selectorPage.clicks, [{ x: 30, y: 40 }], "one pointer click went out at the resolved point");
  });

  test("a piercing click on a covered target with the in-page fallback off sends nothing", async () => {

    const clock = new TestClock();
    const selectorPage = makeSelectorPage({ onTop: false });
    const clicking = clickSelectorByCoordinate(selectorPage.page, "#submit", { clock, inPageFallback: false, piercing: true });

    await drainClock(clock);

    assert.equal(await clicking, false, "a covered target is not clicked");
    assert.deepEqual(selectorPage.evaluated, [ locatePiercingSelectorCoordinate, isPiercingSelectorAtPoint ], "no in-page click ran after the hit test");
    assert.deepEqual(selectorPage.clicks, [], "no pointer click is dispatched at a covered point");
  });
});

describe("the piercing twins - shadow roots", () => {

  /* One fixture serves every row: a submit control inside nested shadow roots, holding an icon in a shadow root of its own, beside a light-DOM decoy matching the same
   * class where a row places one. happy-dom implements no layout and answers null from
   * the document's elementFromPoint and has none on a shadow root, so a row assigns each root's hit as stubRect assigns a rect.
   */
  interface ShadowFixture {

    readonly button: Element;
    readonly buttonRoot: ShadowRoot;
    readonly icon: Element;
    readonly inner: Element;
    readonly innerRoot: ShadowRoot;
    readonly outer: Element;
    readonly outerRoot: ShadowRoot;
  }

  const buildFixture = (): ShadowFixture => {

    const outer = document.createElement("div");
    const outerRoot = outer.attachShadow({ mode: "open" });

    outerRoot.innerHTML = "<div id=\"inner\"></div>";

    const inner = outerRoot.querySelector("#inner");

    assert.ok(inner, "the inner host is in the outer shadow root");

    const innerRoot = inner.attachShadow({ mode: "open" });

    innerRoot.innerHTML = "<form><button class=\"go\" type=\"submit\">Sign in</button></form>";

    const button = innerRoot.querySelector("button");

    assert.ok(button, "the button is in the inner shadow root");

    const buttonRoot = button.attachShadow({ mode: "open" });

    buttonRoot.innerHTML = "<span id=\"icon\">Go</span>";

    const icon = buttonRoot.querySelector("#icon");

    assert.ok(icon, "the icon is in the button's own shadow root");

    document.body.append(outer);

    return { button, buttonRoot, icon, inner, innerRoot, outer, outerRoot };
  };

  // Assigns what each root answers for any point, as stubRect assigns a rect.
  const stubHit = (root: Document | ShadowRoot, hit: Element | null): void => {

    Object.defineProperty(root, "elementFromPoint", { configurable: true, value: (): Element | null => hit });
  };

  test("the resolver finds a control inside nested shadow roots, scrolls it into view and answers its center", () => {

    withDocument("<p>Guide</p>", () => {

      const { button } = buildFixture();
      let scrolled = false;

      stubRect(button, { height: 40, width: 100, x: 200, y: 300 });
      Object.defineProperty(button, "scrollIntoView", { configurable: true, value: (): void => { scrolled = true; } });

      assert.deepEqual(locatePiercingSelectorCoordinate("button.go"), { x: 250, y: 320 }, "the center of the control inside the shadow roots");
      assert.equal(scrolled, true, "the control was scrolled into view");
      assert.equal(locateSelectorCoordinate("button.go"), null, "the light-DOM resolver cannot reach it, which is why the twin exists");
    });
  });

  test("the resolver takes a light-DOM match ahead of a shadow one, and answers null when no root holds the selector", () => {

    withDocument("<p>Guide</p><button id=\"decoy\" class=\"go\">Decoy</button>", () => {

      buildFixture();

      const decoy = requireElement("#decoy");

      stubRect(decoy, { height: 10, width: 10, x: 0, y: 0 });
      Object.defineProperty(decoy, "scrollIntoView", { configurable: true, value: (): void => { /* No layout to move. */ } });

      assert.deepEqual(locatePiercingSelectorCoordinate("button.go"), { x: 5, y: 5 }, "the document's own match comes first");
      assert.equal(locatePiercingSelectorCoordinate("#missing"), null, "a selector no root holds resolves to nothing");
    });
  });

  test("the hit test descends through each shadow root's hit and passes the control and what its own shadow tree paints", () => {

    withDocument("<p>Guide</p>", () => {

      const { button, buttonRoot, icon, inner, innerRoot, outer, outerRoot } = buildFixture();

      stubHit(document, outer);
      stubHit(outerRoot, inner);
      stubHit(innerRoot, button);
      stubHit(buttonRoot, button);

      assert.equal(isPiercingSelectorAtPoint({ selector: "button.go", x: 1, y: 1 }), true, "the control paints at the point");
      assert.equal(isSelectorAtPoint({ selector: "button.go", x: 1, y: 1 }), false, "the light-DOM hit test cannot see it");

      stubHit(buttonRoot, icon);

      assert.equal(isPiercingSelectorAtPoint({ selector: "button.go", x: 1, y: 1 }), true, "the icon in the control's own shadow tree counts as the control");
    });
  });

  test("the hit test answers false when another element paints there, when nothing does, and when no root holds the selector", () => {

    withDocument("<p>Guide</p><button id=\"decoy\" class=\"other\">Decoy</button>", () => {

      const { inner, innerRoot, outer, outerRoot } = buildFixture();
      const decoy = requireElement("#decoy");

      stubHit(document, outer);
      stubHit(outerRoot, inner);
      stubHit(innerRoot, inner);

      assert.equal(isPiercingSelectorAtPoint({ selector: "button.go", x: 1, y: 1 }), false, "the descent ends at a host whose root answers itself");

      stubHit(document, decoy);

      assert.equal(isPiercingSelectorAtPoint({ selector: "button.go", x: 1, y: 1 }), false, "another element paints at the point");

      stubHit(document, null);

      assert.equal(isPiercingSelectorAtPoint({ selector: "button.go", x: 1, y: 1 }), false, "nothing paints at the point");
      assert.equal(isPiercingSelectorAtPoint({ selector: "#missing", x: 1, y: 1 }), false, "a selector no root holds is never on top");
    });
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

describe("clickSelectorSynthetic - synthetic click by selector", () => {

  test("sends nothing and rejects when its signal has ended", async () => {

    const selectorPage = makeSelectorPage({ onTop: true });
    const controller = new AbortController();

    controller.abort();

    await assert.rejects(clickSelectorSynthetic(selectorPage.page, "#close", { clock: new TestClock(), signal: controller.signal }), { name: "AbortError" },
      "the click rejects");
    assert.deepEqual(selectorPage.evaluated, [], "and no in-page click ran");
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
