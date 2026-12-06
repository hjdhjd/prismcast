/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fullscreen.test.ts: Unit tests for the evaluate-backed helpers in fullscreen.ts: applyVideoStyles and verifyFullscreen, whose in-page callbacks the DOM rows
 * also run against a synthetic document, and the frame chain: triggerFullscreen's lowering and its button click on a page double, and the walk the styling, the
 * lowering and the fill check take up a frame chain built by makeFrameChain. The ladder that runs them through a page has a suite of its own beside this one.
 * The applyVideoStyles and verifyFullscreen rows run against a stub context whose evaluate() returns a configurable value or throws, so those helpers' argument-passing
 * and result-handling contracts are locked without spinning up Chrome.
 */

import type { Element, Window } from "happy-dom";
import { PLAYER_FIXTURE, captureCallback, elementOf, makeContextStub } from "./element.helpers.ts";
import { TestClock, drainClock } from "homebridge-plugin-utils/testing";
import { applyVideoStyles, triggerFullscreen, verifyFullscreen } from "./fullscreen.ts";
import { assertTopLayerShowing, installTopLayerShim, makeFrameChain, seedVideoSelector, withDocument } from "../../../testing.helpers.ts";
import { describe, test } from "node:test";
import type { Nullable } from "../../../types/index.ts";
import type { Page } from "puppeteer-core";
import assert from "node:assert/strict";
import { makeProfile } from "../../../config/profiles/profiles.helpers.ts";

// The fixture elements beside the video: the header, the ancestors from the outermost in, and the sibling overlay.
const ELEMENTS_BESIDE_THE_VIDEO = [ "h", "m", "c", "p", "s" ];

/* The box properties the styling neutralizes beyond the margin and transform pair the rows below read by name: the maxes a stylesheet clamps the box with on
 * either axis, and the independent transform properties that move the box exactly as a transform does. The rows read them through getPropertyValue and
 * getPropertyPriority because the CSSOM view happy-dom builds carries no camelCase accessor for rotate, scale, or translate.
 */
const NEUTRALIZED_BOX_PROPERTIES = [ "max-height", "max-width", "rotate", "scale", "translate" ];

/* Reads a fixture element's inline style declaration by id.
 * @param window - The window backing the fixture document.
 * @param id - The fixture element's id.
 * @returns The element's inline style declaration.
 */
function styleOf(window: Window, id: string): CSSStyleDeclaration {

  return (elementOf(window, id) as unknown as HTMLElement).style;
}

/* Reads the authored style attribute of every fixture element beside the video, so a row can compare them across a styling pass.
 * @param window - The window backing the fixture document.
 * @returns Each element's style attribute, in the order ELEMENTS_BESIDE_THE_VIDEO lists them.
 */
function stylesBesideTheVideo(window: Window): (string | null)[] {

  return ELEMENTS_BESIDE_THE_VIDEO.map((id) => elementOf(window, id).getAttribute("style"));
}

/* The two in-page callbacks the DOM rows execute: the styling pass, which takes the selector type and the priority flag, and the verification, which takes the
 * selector type and answers whether the video fills the viewport.
 */
type StyleCallback = (type: string, useImportant: boolean) => void;
type VerifyCallback = (type: string) => boolean;

/* Runs the verification callback against a video whose box is the given rect, in a 1920x1080 viewport. The viewport is set explicitly because happy-dom's bare
 * window is 1024x768, at which a box shifted half a screen would still measure as filling and the rows would assert nothing. The video is a stand-in rather than a
 * fixture element: the callback calls getBoundingClientRect and nothing else, so scripting that one method is what lets a row state a box no synthetic layout
 * engine would produce.
 * @param callback - The captured verification callback.
 * @param rect - The video's viewport-relative box.
 * @returns What the verification answered for that box.
 */
function verifyWithRect(callback: VerifyCallback, rect: { height: number; left: number; top: number; width: number }): boolean {

  return withDocument("", (window) => {

    window.innerHeight = 1080;
    window.innerWidth = 1920;

    seedVideoSelector(window, { getBoundingClientRect: (): typeof rect => rect });

    return callback("selectFirstVideo");
  });
}

describe("applyVideoStyles", () => {

  test("forwards both the selector type and the important flag to evaluate (default important=false)", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await applyVideoStyles(context, "selectFirstVideo");

    assert.deepEqual(stub.calls[0]?.args, [ "selectFirstVideo", false ], "default important is false");
  });

  test("forwards important=true when the caller requests important priority", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await applyVideoStyles(context, "selectReadyVideo", true);

    assert.deepEqual(stub.calls[0]?.args, [ "selectReadyVideo", true ], "important flag forwarded");
  });

  test("clears every property that moves or clamps the video's own box", async () => {

    /* The field failures this catches: a player centers its video with its own translate, which slides the anchored full-viewport box off-center and leaves the
     * capture compositing a corner of the frame, and a stylesheet max holds the box to a fraction of the viewport without ever contesting the width and height
     * the styling sets. Positioning alone answers neither, so the styling neutralizes the video's geometry and motion outright.
     */
    const callback = await captureCallback<StyleCallback>((context) => applyVideoStyles(context, "selectFirstVideo", false));

    withDocument(PLAYER_FIXTURE, (window) => {

      seedVideoSelector(window, elementOf(window, "v"));

      callback("selectFirstVideo", false);

      assert.equal(styleOf(window, "v").transform, "none", "a site's centering translate cannot survive the styling pass");
      assert.equal(styleOf(window, "v").transition, "none", "and no transition is left to animate the clear into the verification window");
      assert.equal(styleOf(window, "v").margin, "0px", "a negative margin cannot shift the anchored box either");

      for(const property of NEUTRALIZED_BOX_PROPERTIES) {

        assert.equal(styleOf(window, "v").getPropertyValue(property), "none", property + " is cleared on the video");
      }
    });
  });

  test("clears the border and padding the browser's popover style frames a raised video with", async () => {

    // The browser styles every popover with a solid border and a padding that sit outside the box the styling sizes to the viewport, so a raised video left with
    // them overhangs the viewport on every edge and frames the picture in the capture.
    const callback = await captureCallback<StyleCallback>((context) => applyVideoStyles(context, "selectFirstVideo", false));

    withDocument(PLAYER_FIXTURE, (window) => {

      seedVideoSelector(window, elementOf(window, "v"));

      callback("selectFirstVideo", false);

      assert.equal(styleOf(window, "v").getPropertyValue("border-style"), "none", "the popover's border is cleared");
      assert.equal(styleOf(window, "v").getPropertyValue("padding"), "0px", "and so is its padding");
    });
  });

  test("applies the video's properties with important priority when the caller requests it", async () => {

    // The flag governs every property the styling writes, because a site that fights style changes re-applies its own after a basic pass, and a cleared property
    // left at basic priority is what a site's own stylesheet rule would otherwise outrank.
    const callback = await captureCallback<StyleCallback>((context) => applyVideoStyles(context, "selectFirstVideo", true));

    withDocument(PLAYER_FIXTURE, (window) => {

      seedVideoSelector(window, elementOf(window, "v"));

      callback("selectFirstVideo", true);

      assert.equal(styleOf(window, "v").getPropertyPriority("position"), "important", "the positioning carries the priority");
      assert.equal(styleOf(window, "v").getPropertyPriority("transform"), "important", "and so does the cleared transform");
      assert.equal(styleOf(window, "v").getPropertyPriority("border-style"), "important", "and the cleared border");

      for(const property of NEUTRALIZED_BOX_PROPERTIES) {

        assert.equal(styleOf(window, "v").getPropertyPriority(property), "important", property + " is cleared at the same priority");
      }
    });
  });

  test("applies the video's properties without priority when the caller does not request it", async () => {

    // The other half of the flag's contract. Hardcoding the priority would override site styling on every ordinary establishment pass, which is the escalation
    // the fullscreen sequence and the monitor's reinforcement reserve for a site that fights the ordinary pass.
    const callback = await captureCallback<StyleCallback>((context) => applyVideoStyles(context, "selectFirstVideo", false));

    withDocument(PLAYER_FIXTURE, (window) => {

      seedVideoSelector(window, elementOf(window, "v"));

      callback("selectFirstVideo", false);

      assert.equal(styleOf(window, "v").getPropertyPriority("position"), "", "the positioning carries no priority");
      assert.equal(styleOf(window, "v").getPropertyPriority("transform"), "", "and the cleared transform carries none either");

      for(const property of NEUTRALIZED_BOX_PROPERTIES) {

        assert.equal(styleOf(window, "v").getPropertyPriority(property), "", property + " carries none either");
      }
    });
  });

  test("raises a video that does not show into the top layer once, and again after the page takes it out", async () => {

    /* The defect this asserts: a fixed video is laid out against the viewport only while no ancestor establishes a containing block, and the fixture's container
     * carries a transform that does. The top layer lays the video out against the viewport and paints it above every stacking context, whatever its ancestors
     * are. A page that re-renders or re-inserts its video takes it out of the top layer while the element keeps its attribute, and the next pass, which the
     * monitor's reinforcement makes once the fill check fails, raises it again.
     */
    const callback = await captureCallback<StyleCallback>((context) => applyVideoStyles(context, "selectFirstVideo", false));

    withDocument(PLAYER_FIXTURE, (window) => {

      const video = elementOf(window, "v");

      seedVideoSelector(window, video);

      const topLayer = installTopLayerShim([video]);

      callback("selectFirstVideo", false);
      callback("selectFirstVideo", false);

      const shows = topLayer.calls.filter((call) => call.method === "showPopover");

      assert.equal(video.getAttribute("popover"), "manual", "the video is raised as a manual popover, which no click or Escape on the page dismisses");
      assertTopLayerShowing(topLayer, [video], "and shows in the top layer");
      assert.equal(shows.length, 1, "a pass over a video that already shows shows nothing again");
      assert.equal(shows[0]?.hadPopoverAttribute, true, "the attribute is set before the show, which the browser requires");

      topLayer.showing.length = 0;

      callback("selectFirstVideo", false);

      assertTopLayerShowing(topLayer, [video], "a video taken out of the top layer is raised again by the next pass");
    });
  });

  test("a refused show leaves the styling applied and no popover attribute", async () => {

    /* The attribute is set before the show, so a show the browser refuses would otherwise leave a hidden element carrying it, which renders as nothing at all -
     * worse than a video the styling alone sizes. The verification that follows the pass judges what the styling achieved.
     */
    const callback = await captureCallback<StyleCallback>((context) => applyVideoStyles(context, "selectFirstVideo", false));

    withDocument(PLAYER_FIXTURE, (window) => {

      const video = elementOf(window, "v");

      seedVideoSelector(window, video);

      const topLayer = installTopLayerShim([video]);

      topLayer.throwOnShow = true;

      assert.doesNotThrow(() => callback("selectFirstVideo", false), "the refusal is caught in the page");
      assert.equal(video.hasAttribute("popover"), false, "and the attribute goes with it");
      assertTopLayerShowing(topLayer, [], "nothing shows");
      assert.equal(styleOf(window, "v").position, "fixed", "and the styling stays applied");
      assert.equal(styleOf(window, "v").transform, "none", "every property of it");
    });
  });

  test("writes nothing on any ancestor or sibling of the video, at basic or important priority", async () => {

    // The top layer is what frees the video from its ancestors, so no pass reaches past the video itself: the page's own layout around the player stays exactly
    // as the site authored it, transforms, positions, and stacking included.
    const basic = await captureCallback<StyleCallback>((context) => applyVideoStyles(context, "selectFirstVideo", false));
    const important = await captureCallback<StyleCallback>((context) => applyVideoStyles(context, "selectFirstVideo", true));

    withDocument(PLAYER_FIXTURE, (window) => {

      const video = elementOf(window, "v");

      seedVideoSelector(window, video);
      installTopLayerShim([video]);

      const authored = stylesBesideTheVideo(window);

      basic("selectFirstVideo", false);
      important("selectFirstVideo", true);

      assert.deepEqual(stylesBesideTheVideo(window), authored, "every element beside the video keeps its authored style");
      assert.equal(window.document.body.getAttribute("style"), null, "and the body is untouched");
    });
  });

  test("styles nothing when the selector finds no video", async () => {

    // The early return covers the window between navigation and the player mounting its video. Without it the callback would dereference null and throw inside the
    // page, turning a routine timing gap into an evaluate failure the monitor has to classify.
    const callback = await captureCallback<StyleCallback>((context) => applyVideoStyles(context, "selectFirstVideo", false));

    withDocument(PLAYER_FIXTURE, (window) => {

      seedVideoSelector(window, null);

      const authored = stylesBesideTheVideo(window);

      assert.doesNotThrow(() => callback("selectFirstVideo", false), "the callback returns cleanly with no video");
      assert.deepEqual(stylesBesideTheVideo(window), authored, "every element keeps its authored style");
      assert.equal(elementOf(window, "v").hasAttribute("popover"), false, "and nothing is raised");
    });
  });
});

describe("verifyFullscreen", () => {

  test("returns the boolean result reported by evaluate", async () => {

    const { context: trueContext } = makeContextStub(() => true);

    assert.equal(await verifyFullscreen(trueContext, "selectFirstVideo"), true, "true surfaces");

    const { context: falseContext } = makeContextStub(() => false);

    assert.equal(await verifyFullscreen(falseContext, "selectFirstVideo"), false, "false surfaces");
  });

  test("returns null when evaluate throws (the inconclusive-check contract)", async () => {

    // Boundary: the helper returns null rather than rethrowing or returning false when evaluate fails. This lets monitor code distinguish between "fullscreen
    // verified false" and "could not verify" to avoid a false-positive layout-changed signal.
    const { context } = makeContextStub(() => {

      throw new Error("synthetic verify failure");
    });

    assert.equal(await verifyFullscreen(context, "selectReadyVideo"), null, "evaluate failure -> null");
  });

  test("forwards the selector type to evaluate", async () => {

    const { context, stub } = makeContextStub(() => true);

    await verifyFullscreen(context, "selectReadyVideo");

    assert.deepEqual(stub.calls[0]?.args, ["selectReadyVideo"], "selector type forwarded");
  });

  test("passes a video whose box fills the viewport", async () => {

    // The ordinary success: styling applied, box anchored at the origin at the viewport's size. Every row below is measured against this one.
    const callback = await captureCallback<VerifyCallback>((context) => verifyFullscreen(context, "selectFirstVideo"));

    assert.equal(verifyWithRect(callback, { height: 1080, left: 0, top: 0, width: 1920 }), true, "a video filling the viewport verifies");
  });

  test("fails a full-sized video that a transform has shifted off-center", async () => {

    /* The field failure: a player centers its video with translate(-50%, -50%), so a full-viewport box sits at (-960, -540) and only its bottom-right quarter
     * lands on screen. The box still measures 1920x1080, which is why the raw dimensions cannot tell this case from the passing one above - what the capture
     * composites is the quarter, and that is what the verification has to answer for.
     */
    const callback = await captureCallback<VerifyCallback>((context) => verifyFullscreen(context, "selectFirstVideo"));

    assert.equal(verifyWithRect(callback, { height: 1080, left: -960, top: -540, width: 1920 }), false, "a shifted full-sized video does not verify");
  });

  test("fails a box that pillars itself inside the viewport", async () => {

    /* A 1440-wide box centered in a 1920 viewport covers the full height and three quarters of the width. The styling gives the video the whole viewport and
     * lets object-fit pillar the picture inside that box, so a pillared box is the styling defeated rather than a 4:3 feed rendered correctly - the content's
     * own shape never reaches this measurement, which reads the element's box and nothing else.
     */
    const callback = await captureCallback<VerifyCallback>((context) => verifyFullscreen(context, "selectFirstVideo"));

    assert.equal(verifyWithRect(callback, { height: 1080, left: 240, top: 0, width: 1440 }), false, "a pillared box does not verify");
  });

  test("fails a box that letterboxes itself inside the viewport", async () => {

    /* The height axis of the same contract, and the row that states it most directly: a 700-tall band spanning the full width covers 0.648 of the height. A box
     * that letterboxes itself has been clamped by the page, while letterboxed content inside a full box is object-fit's output and never reaches this rule.
     */
    const callback = await captureCallback<VerifyCallback>((context) => verifyFullscreen(context, "selectFirstVideo"));

    assert.equal(verifyWithRect(callback, { height: 700, left: 0, top: 190, width: 1920 }), false, "a banded box does not verify");
  });

  test("fails a box the page has halved along the width", async () => {

    /* Taken from the field: a live player halved the styled video's width, leaving a full-height box covering half the viewport. Nothing else notices - the
     * video plays, the health signals read clean, and the recording carries half a frame - so this measurement is the only place the defeat can surface.
     */
    const callback = await captureCallback<VerifyCallback>((context) => verifyFullscreen(context, "selectFirstVideo"));

    assert.equal(verifyWithRect(callback, { height: 1080, left: 0, top: 0, width: 960 }), false, "a half-width box does not verify");
  });

  test("fails a video that is merely small", async () => {

    // The mini-player reversion the monitor's reinforcement was written for: the video plays on, centered and a quarter of the size, and no other health signal
    // notices. Coverage is what fails it rather than position, so the threshold alone decides this row.
    const callback = await captureCallback<VerifyCallback>((context) => verifyFullscreen(context, "selectFirstVideo"));

    assert.equal(verifyWithRect(callback, { height: 270, left: 720, top: 405, width: 480 }), false, "a quarter-sized video does not verify");
  });

  test("fails a video parked entirely off-screen", async () => {

    // A box pushed one full viewport down and to the right contributes nothing at all. Both extents clamp to zero rather than going negative, so the ratios read
    // 0 and the check fails on a video the raw dimensions would have called fullscreen.
    const callback = await captureCallback<VerifyCallback>((context) => verifyFullscreen(context, "selectFirstVideo"));

    assert.equal(verifyWithRect(callback, { height: 1080, left: 1920, top: 1080, width: 1920 }), false, "an off-screen video does not verify");
  });

  test("fails a video pushed half off along one axis", async () => {

    /* Half the width off screen leaves a full-sized box covering half the viewport horizontally. The measurement is the same one the half-width row above makes
     * of a clamped box: what the capture composites is half a frame either way, and where the missing half went is not something the picture records.
     */
    const callback = await captureCallback<VerifyCallback>((context) => verifyFullscreen(context, "selectFirstVideo"));

    assert.equal(verifyWithRect(callback, { height: 1080, left: 960, top: 0, width: 1920 }), false, "a box half off screen does not verify");
  });
});

/* A video in a frame fills only its frame's viewport, so the styling, the lowering before a fullscreen button's click and the fill check each go on up the chain
 * to the main frame, taking each step on the iframe element that holds the frame below in its parent's document. Each row drives a video in a frame in a frame
 * in the page through the chain double, whose page functions run for real against the video and the iframe elements holding it, and reads what each element shows.
 */
describe("the frame chain", () => {

  // Reads the inline style declaration of a chain element.
  const styleOf = (element: Nullable<Element> | undefined): CSSStyleDeclaration => (element as unknown as HTMLElement).style;

  test("styles and raises each iframe element on the way up at the styling's own priority, releasing every handle its lookups answered", async () => {

    const chain = makeFrameChain();
    const [ videoLevel, holderLevel, mainLevel ] = chain.levels;

    await applyVideoStyles(videoLevel.frame, "selectFirstVideo", true);

    const iframes = [ videoLevel.element, holderLevel.element ].filter((element): element is Element => element !== null);

    for(const [ name, element ] of [ [ "the video", chain.video ], [ "the iframe holding it", iframes[0] ], [ "the iframe above that", iframes[1] ] ] as const) {

      assert.equal(styleOf(element).position, "fixed", name + " is positioned against its own viewport");
      assert.equal(styleOf(element).getPropertyPriority("transform"), "important", name + " carries the styling's priority");
    }

    assertTopLayerShowing(chain.topLayer, [ chain.video, ...iframes ], "and each is raised in its document");
    assert.ok(Object.is(holderLevel.evaluates[0]?.args[2], videoLevel.element), "the frame holding the video styled the iframe element that holds it");
    assert.ok(Object.is(mainLevel.evaluates[0]?.args[2], holderLevel.element), "and the main frame the iframe element above that");
    assert.deepEqual(chain.levels.map(({ disposals, lookups }) => [ lookups, disposals ]), [ [ 1, 1 ], [ 1, 1 ], [ 0, 0 ] ],
      "one lookup per frame below the main frame, each handle released once");
  });

  test("styles and raises each iframe element on the way up when the frame's own selection finds no video", async () => {

    /* A frame attached after the selection helper went in can miss it, and its document then finds no video, so styling each iframe element from its parent is the
     * only fill the chain has left. The video's frame answers here from a document whose selection finds nothing.
     */
    const chain = makeFrameChain();
    const [ videoLevel, holderLevel ] = chain.levels;

    (videoLevel.frame as unknown as { evaluate: (fn: (...args: unknown[]) => unknown, ...args: unknown[]) => Promise<unknown> }).evaluate =
      async (fn: (...args: unknown[]) => unknown, ...args: unknown[]): Promise<unknown> => withDocument("", (frameWindow: Window): unknown => {

        seedVideoSelector(frameWindow, null);

        return fn(...args);
      });

    await applyVideoStyles(videoLevel.frame, "selectFirstVideo");

    const iframes = [ videoLevel.element, holderLevel.element ].filter((element): element is Element => element !== null);

    assert.equal(styleOf(chain.video).position, "", "precondition: the frame's own selection found no video to style");
    assert.ok((iframes.length === 2) && iframes.every((element) => styleOf(element).position === "fixed"), "each iframe element on the way up is styled still");
    assertTopLayerShowing(chain.topLayer, iframes, "and raised in its parent's document");
  });

  test("lowers the video and each iframe element the styling raised before the fullscreen button's click", async () => {

    const chain = makeFrameChain();
    const clock = new TestClock();
    const [ videoLevel, holderLevel ] = chain.levels;
    const shownAtClick: number[] = [];
    const page = {

      $: async (): Promise<{ dispose: () => Promise<void> }> => ({ dispose: async (): Promise<void> => undefined }),
      click: async (): Promise<void> => { shownAtClick.push(chain.topLayer.showing.length); }
    } as unknown as Page;

    await applyVideoStyles(videoLevel.frame, "selectFirstVideo");

    assert.equal(chain.topLayer.showing.length, 3, "precondition: the styling raised the video and each iframe element");

    const run = triggerFullscreen(page, videoLevel.frame, makeProfile({ fullscreenSelector: ".fs" }), "selectFirstVideo", clock);

    await drainClock(clock);
    await run;

    assert.deepEqual(shownAtClick, [0], "the click met nothing raised over the page");
    assert.ok([ chain.video, videoLevel.element, holderLevel.element ].every((element) => !element?.hasAttribute("popover")), "and nothing left carrying the attribute");
    assert.deepEqual(chain.levels.map(({ disposals, lookups }) => disposals === lookups), [ true, true, true ], "each lowering's handle released");
  });

  test("reads the fill true only when the video and each iframe element on the way up fill their own viewports", async () => {

    const chain = makeFrameChain();
    const [ videoLevel, holderLevel, mainLevel ] = chain.levels;

    assert.equal(await verifyFullscreen(videoLevel.frame, "selectFirstVideo"), true, "a chain filling at every level verifies");

    videoLevel.moveElement({ height: holderLevel.viewport.height, width: holderLevel.viewport.width / 2, x: 0, y: 0 });

    assert.equal(await verifyFullscreen(videoLevel.frame, "selectFirstVideo"), false, "the iframe holding the video short of its parent's viewport does not");

    videoLevel.moveElement({ height: holderLevel.viewport.height, width: holderLevel.viewport.width, x: 0, y: 0 });
    holderLevel.moveElement({ height: mainLevel.viewport.height / 2, width: mainLevel.viewport.width, x: 0, y: 0 });

    assert.equal(await verifyFullscreen(videoLevel.frame, "selectFirstVideo"), false, "nor does the iframe above it short of the page's");

    const lookups = chain.levels.map((level) => level.lookups);

    chain.moveVideo({ height: videoLevel.viewport.height, width: videoLevel.viewport.width / 2, x: 0, y: 0 });

    assert.equal(await verifyFullscreen(videoLevel.frame, "selectFirstVideo"), false, "and a video short of its own frame's viewport does not");
    assert.deepEqual(chain.levels.map((level) => level.lookups), lookups, "with no ancestor read at all");
    assert.deepEqual(chain.levels.map(({ disposals, lookups: count }) => disposals === count), [ true, true, true ], "each check's handles released");
  });

  test("ends the walk quietly at a frame that reads detached or whose element cannot be found, the fill check reading inconclusive", async () => {

    const detached = makeFrameChain();

    detached.levels[1].detached = true;

    await applyVideoStyles(detached.levels[0].frame, "selectFirstVideo");

    assert.equal(styleOf(detached.levels[0].element).position, "fixed", "the iframe holding the video is styled from its attached frame's parent");
    assert.equal(styleOf(detached.levels[1].element).position, "", "while the walk stops at the detached frame, styling nothing above it");
    assert.equal(detached.levels[1].lookups, 0, "and looking nothing up there");
    assert.equal(await verifyFullscreen(detached.levels[0].frame, "selectFirstVideo"), null, "the fill check reads the chain inconclusive");

    const missing = makeFrameChain();

    missing.levels[0].missing = true;

    await applyVideoStyles(missing.levels[0].frame, "selectFirstVideo");

    assert.equal(styleOf(missing.video).position, "fixed", "a frame whose element cannot be found still has its video styled");
    assert.ok([ missing.levels[0].element, missing.levels[1].element ].every((element) => styleOf(element).position === ""), "and nothing above it");
    assert.equal(await verifyFullscreen(missing.levels[0].frame, "selectFirstVideo"), null, "the fill check reads that chain inconclusive too");
  });
});
