/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * consent.heuristics.test.ts: DOM-fixture unit tests for the in-page functions consent.ts serializes across the page.evaluate boundary - the embed-gate scanner
 * (scanForEmbedGate) and the shown-marker check (isAnySelectorRendered) - and for the CMP registry's Didomi markers, which the pointer-click module's coordinate
 * resolver (locateSelectorCoordinate) resolves. The Node-side orchestration (the poll, the phase masking, the unified auto-dismiss logging) is covered by
 * consent.test.ts and the pointer-click module's in-page functions by pointerClick.test.ts; this file asserts the pure in-page decision logic the scanner and the
 * check embody, running each directly in the test process against a synthetic happy-dom document exactly as the collector tests in blockedPage.test.ts do.
 *
 * Home: co-located unit tier, mirroring blockedPage.test.ts's treatment of collectSignInContainers - the established precedent for exercising consent.ts's sibling
 * in-page functions against a synthetic DOM. This is deliberately NOT the test/integration/dom-runtime/ tier, whose harness (createDomTestContext) boots the app and
 * executes the emitted client-side <script> blocks served to browsers; these are src/browser/ page-evaluate functions, not emitted UI scripts, so the co-located unit
 * home is the smallest, most faithful fit for their behavior class.
 *
 * Geometry note: happy-dom implements no layout, so getBoundingClientRect returns zero-size rects, and the scanner's zero-size guard would otherwise skip every
 * candidate while the shown-marker check would read every element as not shown. The fixtures stub rects per element - on the scanner's candidate controls, and on
 * the elements a shown-marker row lays out - so the DECISION logic - the accept/exclude/gate phrasing, the readyState short-circuit, the probe/act split, the
 * ancestor depth bound, and the shown-marker check's box and visibility tests - is what the assertions check; real viewport geometry remains live-smoke territory
 * for a browser tier. happy-dom's checkVisibility also departs from Chrome's where a row could meet it: it reads visibility: hidden on every ancestor, where Chrome
 * reads only the element's own computed visibility, so a visibility: visible child under a hidden container reads as not shown here and as shown live; and it
 * passes a display: contents element whose children show, where Chrome answers false for an element with no box.
 */

import { ACCEPT_AFFORDANCE_SOURCE, CMP_REGISTRY, EMBED_GATE_SOURCE, EMBED_GATE_TAG, EMBED_GATE_TARGET, EXCLUDE_SOURCE, isAnySelectorRendered,
  scanForEmbedGate } from "./consent.ts";
import { describe, test } from "node:test";
import { requireElement, stubRect, withDocument } from "../../testing.helpers.ts";
import assert from "node:assert/strict";
import { locateSelectorCoordinate } from "./pointerClick.ts";

/**
 * Builds the argument object scanForEmbedGate expects, sourced from the real exported regex constants and tag attribute so every test exercises the exact
 * production heuristic rather than a duplicated copy of the patterns.
 * @param act - True for the acting path (tag the matched control), false for the read-only presence probe.
 * @returns The scanner arguments carrying the production regex sources and tag attribute.
 */
function gateArgs(act: boolean): { accept: string; act: boolean; exclude: string; gate: string; tag: string } {

  return { accept: ACCEPT_AFFORDANCE_SOURCE, act, exclude: EXCLUDE_SOURCE, gate: EMBED_GATE_SOURCE, tag: EMBED_GATE_TAG };
}

describe("scanForEmbedGate - embed-gate heuristic", () => {

  test("locates a genuine 2-click embed gate under embed-gate phrasing and carries the accept control's label", () => {

    // A france24-style embed gate: a container whose copy carries the 2-click-embed phrasing wrapping an accept control. A preceding non-consent link exercises the
    // scan skipping a candidate whose label does not match the accept affordance before it reaches the real accept control.
    const fixture = "<nav><a href=\"/\">Home</a></nav><div class=\"o-em-consent\"><p>To watch this video, please enable third-party content.</p>" +
      "<button type=\"button\">Accept</button></div>";

    withDocument(fixture, () => {

      stubRect(requireElement("button"), { height: 20, width: 60, x: 30, y: 40 });

      const result = scanForEmbedGate(gateArgs(false));

      assert.ok(result, "the gate is located");
      assert.match(result.label, /Accept/, "the accept control's label is carried back");
    });
  });

  test("a present-but-unready video does not short-circuit the scan", () => {

    // The early-out fires only when a video is buffered to readyState >= 3. A video that exists but is still loading (readyState 0) must not suppress gate detection,
    // so a gate on the same page is still located.
    const fixture = "<video></video><div><p>Please enable third-party content.</p><button>Accept</button></div>";

    withDocument(fixture, () => {

      stubRect(requireElement("button"), { height: 20, width: 60, x: 10, y: 10 });
      Object.defineProperty(requireElement("video"), "readyState", { configurable: true, value: 0 });

      assert.ok(scanForEmbedGate(gateArgs(false)), "an unready video leaves the gate detectable");
    });
  });

  test("a video buffered to readyState >= 3 short-circuits to null even when a gate is present", () => {

    // The scan must not act on a page that is already playing. A fully-buffered video (readyState HAVE_ENOUGH_DATA) short-circuits before any candidate is considered,
    // so a gate that would otherwise match is deliberately ignored.
    const fixture = "<video></video><div><p>Please enable third-party content.</p><button>Accept</button></div>";

    withDocument(fixture, () => {

      // Stub the accept control's rect non-zero so the ONLY reason the scan returns null is the ready-video short-circuit, not a zero-size skip.
      stubRect(requireElement("button"), { height: 20, width: 60, x: 10, y: 10 });
      Object.defineProperty(requireElement("video"), "readyState", { configurable: true, value: 4 });

      assert.equal(scanForEmbedGate(gateArgs(true)), null, "a ready video suppresses the gate accept");
    });
  });

  test("a sign-in wall with an accept-like control is refused: no embed-gate phrasing means no gate", () => {

    // A provider sign-in wall carries an accept-like control ("Allow") but no 2-click-embed phrasing anywhere in its container. The ancestor walk finds no gate
    // phrasing, so the candidate is refused. Dropping the container-phrasing requirement would misclassify this wall's "Allow" button as a gate accept.
    const fixture = "<div class=\"signin\"><h1>Sign in to your account</h1><input type=\"password\"><button>Allow</button></div>";

    withDocument(fixture, () => {

      stubRect(requireElement("button"), { height: 20, width: 60, x: 10, y: 10 });

      assert.equal(scanForEmbedGate(gateArgs(true)), null, "an accept-like control without embed-gate phrasing is not a gate");
    });
  });

  test("a wall that mentions tracking but carries sign-in phrasing is refused: the exclusion outranks the gate phrasing (container arm)", () => {

    // The ambiguous wall: its copy both mentions tracking (matching the embed-gate phrasing) AND carries sign-in phrasing. Auto-accepting tracking is the
    // privacy-sensitive action, so the exclusion must win - even with the gate phrasing present, the sign-in phrasing in the container refuses the accept. The
    // control's own label ("Accept") is clean, so the refusal here is attributable specifically to the container operand of the exclusion.
    const fixture = "<div class=\"wall\"><p>Please sign in to enable tracking and continue.</p><button>Accept</button></div>";

    withDocument(fixture, () => {

      stubRect(requireElement("button"), { height: 20, width: 60, x: 10, y: 10 });

      assert.equal(scanForEmbedGate(gateArgs(true)), null, "the container's sign-in phrasing outranks its gate phrasing");
    });
  });

  test("the exclusion also refuses on the accept control's own label (label arm)", () => {

    // The exclusion is applied to both the label and the container text. Here the container carries clean gate phrasing, but the control's own label reads as a
    // sign-in affordance ("I understand, sign in"). The label operand of the exclusion must refuse it, distinct from the container operand exercised above.
    const fixture = "<div><p>Please enable third-party content.</p><button>I understand, sign in</button></div>";

    withDocument(fixture, () => {

      stubRect(requireElement("button"), { height: 20, width: 60, x: 10, y: 10 });

      assert.equal(scanForEmbedGate(gateArgs(true)), null, "a sign-in-flavored label is excluded even under clean gate phrasing");
    });
  });

  test("an age gate is refused even when it carries gate phrasing and an accept-like control", () => {

    // An age gate reads like a consent overlay - it withholds content behind a click and can even mention enabling content - but it must never be auto-accepted. The
    // exclusion's age arm ("must be 18", "years old") refuses it.
    const fixture = "<div class=\"age\"><p>You must be 18 years old to view this. Enable third-party content to continue.</p><button>I understand</button></div>";

    withDocument(fixture, () => {

      stubRect(requireElement("button"), { height: 20, width: 60, x: 10, y: 10 });

      assert.equal(scanForEmbedGate(gateArgs(true)), null, "an age gate is never auto-accepted");
    });
  });

  test("the probe leaves the page untouched, and the acting path tags the matched control alone without scrolling", () => {

    // The act flag splits detection from action. The read-only probe (act false) reports the label and leaves the page as it found it: no scroll, no tag, and a
    // tag an earlier scan left on another element still standing. The acting path (act true) tags the matched control for the pointer click, which resolves the
    // first tagged element in document order, so it clears the earlier tag first; it scrolls nothing, because the pointer click's own resolver scrolls.
    const fixture = "<span id=\"stale\" " + EMBED_GATE_TAG + "></span><div><p>Please enable third-party content.</p><button>Accept</button></div>";

    withDocument(fixture, () => {

      const button = requireElement("button");
      const stale = requireElement("#stale");
      const scrolls: unknown[] = [];

      stubRect(button, { height: 20, width: 100, x: 500, y: 600 });

      button.scrollIntoView = (options?: boolean | ScrollIntoViewOptions): void => {

        scrolls.push(options);
      };

      // Read-only probe: label only, and the page as it was.
      const probe = scanForEmbedGate(gateArgs(false));

      assert.deepEqual(probe, { label: "Accept" }, "the probe returns label only");
      assert.equal(button.hasAttribute(EMBED_GATE_TAG), false, "the probe never tags the control");
      assert.equal(stale.hasAttribute(EMBED_GATE_TAG), true, "the probe leaves an earlier tag where it stands");

      // Acting path: the matched control is the one tagged element, so the pointer click's selector resolves it, and neither the probe nor the acting path scrolled.
      const acted = scanForEmbedGate(gateArgs(true));

      assert.deepEqual(acted, { label: "Accept" }, "the acting path returns the label alone");
      assert.equal(button.hasAttribute(EMBED_GATE_TAG), true, "the acting path tags the matched control");
      assert.equal(stale.hasAttribute(EMBED_GATE_TAG), false, "the earlier tag is cleared");
      assert.ok(Object.is(document.querySelector(EMBED_GATE_TARGET), button), "the pointer click's selector resolves the matched control");
      assert.deepEqual(scrolls, [], "neither path scrolls the control");
    });
  });

  test("a zero-size candidate is skipped even when it matches every phrasing rule", () => {

    // A control that matches the accept affordance under valid gate phrasing but has zero layout size (display:none, an unlaid-out node) cannot be coordinate-clicked,
    // so the scan skips it. This fixture deliberately keeps happy-dom's default zero-size rect, so a null result is attributable solely to the zero-size guard.
    const fixture = "<div><p>Please enable third-party content.</p><button>Accept</button></div>";

    withDocument(fixture, () => {

      assert.equal(scanForEmbedGate(gateArgs(true)), null, "a zero-size accept control is not a clickable gate");
    });
  });

  test("the ancestor walk is depth-bounded: gate phrasing beyond the bound does not match, at the bound it does", () => {

    // The container search walks a bounded number of ancestors - deep enough to find a real embed wrapper, shallow enough never to escalate to a page-level container.
    // Phrasing on an ancestor beyond the walked window must not qualify the candidate; phrasing on the last ancestor within the window must. The two fixtures differ
    // only in the depth at which the phrasing sits, isolating the bound itself. Both stub a non-zero rect so the beyond-bound null is attributable to the bound, not a
    // zero-size skip.

    // Beyond the bound: the phrasing sits on the seventh ancestor (outside the walked window), so no ancestor the walk examines carries it.
    const beyond = "<div id=\"d6\"><p>Please enable third-party content.</p><div id=\"d5\"><div id=\"d4\"><div id=\"d3\"><div id=\"d2\"><div id=\"d1\">" +
      "<div id=\"d0\"><button>Accept</button></div></div></div></div></div></div></div>";

    withDocument(beyond, () => {

      stubRect(requireElement("button"), { height: 20, width: 60, x: 10, y: 10 });

      assert.equal(scanForEmbedGate(gateArgs(false)), null, "phrasing beyond the ancestor bound does not qualify the candidate");
    });

    // Within the bound: the phrasing sits on the last ancestor the walk reaches, so it qualifies the candidate.
    const within = "<div id=\"d6\"><div id=\"d5\"><p>Please enable third-party content.</p><div id=\"d4\"><div id=\"d3\"><div id=\"d2\"><div id=\"d1\">" +
      "<div id=\"d0\"><button>Accept</button></div></div></div></div></div></div></div>";

    withDocument(within, () => {

      stubRect(requireElement("button"), { height: 20, width: 60, x: 10, y: 10 });

      assert.ok(scanForEmbedGate(gateArgs(false)), "phrasing on the last ancestor within the bound qualifies the candidate");
    });
  });
});

describe("isAnySelectorRendered - shown-marker check", () => {

  // The box a row lays an element out with: any non-empty size reads as taking space.
  const LAID_OUT = { height: 40, width: 120, x: 10, y: 10 };

  test("a matched element with no box reads as not shown", () => {

    // happy-dom's checkVisibility passes this unstyled element, so the box test alone refuses it: the empty container a page keeps once its banner is gone takes
    // no space and is no banner.
    withDocument("<div class=\"marker\"></div>", () => {

      assert.equal(isAnySelectorRendered([".marker"]), false, "a matched element with no box is not shown");
    });
  });

  test("a matched element with no box reads as shown when an element inside it has one", () => {

    // The same box-less match holding a laid-out element nested below its child: a banner inside a container that takes no space shows at any depth, so the
    // container's match counts through it.
    withDocument("<div class=\"marker\"><div class=\"notice\"><button>Disagree</button></div></div>", () => {

      stubRect(requireElement("button"), LAID_OUT);

      assert.equal(isAnySelectorRendered([".marker"]), true, "a box-less match holding a shown element is shown");
    });
  });

  test("a matched element as wide as the page but with no height reads as not shown", () => {

    // The shape an empty block container takes in the page flow: it spans the page but has no height, so it takes no space and is no banner.
    withDocument("<div class=\"marker\"></div>", () => {

      stubRect(requireElement(".marker"), { height: 0, width: 1280, x: 0, y: 0 });

      assert.equal(isAnySelectorRendered([".marker"]), false, "a full-width match with no height is not shown");
    });
  });

  test("a matched element as tall as a banner but with no width reads as not shown", () => {

    // The other side of the box test: a match that collapses to no width takes no space whatever its height, so it is no banner.
    withDocument("<div class=\"marker\"></div>", () => {

      stubRect(requireElement(".marker"), { height: 40, width: 0, x: 0, y: 0 });

      assert.equal(isAnySelectorRendered([".marker"]), false, "a match with height and no width is not shown");
    });
  });

  test("a matched element with a box reads as shown", () => {

    withDocument("<div class=\"marker\"></div>", () => {

      stubRect(requireElement(".marker"), LAID_OUT);

      assert.equal(isAnySelectorRendered([".marker"]), true, "a laid-out, unstyled match is shown");
    });
  });

  test("a matched element with a box under a display: none ancestor reads as not shown", () => {

    // The box test passes, so the refusal is checkVisibility's: an ancestor's display: none hides the match whatever box it reports.
    withDocument("<div style=\"display: none\"><div class=\"marker\"></div></div>", () => {

      stubRect(requireElement(".marker"), LAID_OUT);

      assert.equal(isAnySelectorRendered([".marker"]), false, "a laid-out match under a display: none ancestor is not shown");
    });
  });

  test("an invalid selector beside a shown match still reads as shown", () => {

    // The page rejects the first selector as invalid, which counts as no match for that selector alone; one query for every selector, or one without the
    // per-selector catch, would throw here instead.
    withDocument("<div class=\"marker\"></div>", () => {

      stubRect(requireElement(".marker"), LAID_OUT);

      assert.equal(isAnySelectorRendered([ "[[invalid", ".marker" ]), true, "the invalid selector voids only itself");
    });
  });
});

describe("locateSelectorCoordinate - coordinate resolver", () => {

  test("a Didomi banner is detected and its reject control resolves to viewport-center coordinates", () => {

    // Case (a): build the banner fixture around the CMP registry's own detect and reject selectors so the test asserts the same markers the poll uses. The detect
    // selector must match the banner container (the markers consentOverlayPresent's shown read checks), and locateSelectorCoordinate must resolve the reject
    // button's viewport-center coordinates for the real coordinate click the poll dispatches.
    const didomi = CMP_REGISTRY.find((vendor) => vendor.vendor === "Didomi");

    assert.ok(didomi, "the CMP registry seeds the Didomi vendor");

    const fixture = "<div id=\"didomi-host\"><div class=\"didomi-popup-notice\"><button id=\"didomi-notice-disagree-button\">Disagree</button></div></div>";

    withDocument(fixture, () => {

      assert.ok(document.querySelector(didomi.detect), "the banner is detected by the vendor's detect selector");

      stubRect(requireElement(didomi.reject), { height: 30, width: 120, x: 200, y: 400 });

      assert.deepEqual(locateSelectorCoordinate(didomi.reject), { x: 260, y: 415 }, "the reject control resolves to its viewport-center coordinates");
    });
  });
});
