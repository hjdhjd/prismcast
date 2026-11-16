/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.test.ts: Unit tests for the testable helpers in video.ts. The paths that run a whole tune or the fullscreen ladder through a page have suites of their own
 * beside this one. The unit tests here cover buildVideoSelectorType (a pure profile->string mapper), the evaluate-backed helpers that route through
 * evaluateWithAbort with no other browser interaction (getVideoState, enforceVideoVolume, validateVideoElement, checkVideoPresence, reloadVideoSource,
 * startVideoPlayback, applyVideoStyles, lockVolumeProperties, verifyFullscreen), triggerFullscreen's lowering and its button click on a page double, the walk the
 * styling, the lowering and the fill check take up a frame chain built by makeFrameChain, and the injection helpers that register their in-page scripts via
 * page.evaluateOnNewDocument (injectVideoSelector, whose registered selection the rows also run against a synthetic document, and suppressPageAudio, which also
 * runs an immediate page.evaluate to mute existing videos).
 * Each helper is exercised against a stub context whose evaluate() returns a configurable value or throws, so the helper's argument-passing and result-handling
 * contracts are locked without spinning up Chrome.
 */
import type { Element, Window } from "happy-dom";
import type { Frame, Page } from "puppeteer-core";
import { TestClock, drainClock } from "homebridge-plugin-utils/testing";
import { applyVideoStyles, buildVideoSelectorType, checkVideoPresence, enforceVideoVolume, getVideoState, injectVideoSelector, lockVolumeProperties,
  reloadVideoSource, startVideoPlayback, suppressPageAudio, triggerFullscreen, validateVideoElement, verifyFullscreen } from "./video.ts";
import { assertTopLayerShowing, installTopLayerShim, makeFrameChain, registeredScript, seedVideoSelector, selectedVideoId,
  withDocument } from "../testing.helpers.ts";
import { describe, test } from "node:test";
import type { Nullable } from "../types/index.ts";
import type { VideoPresenceResult } from "./video.ts";
import assert from "node:assert/strict";
import { makeProfile } from "../config/profiles.helpers.ts";

/* makeProfile builds a ResolvedSiteProfile literal with all required fields populated to safe defaults. Tests override only the fields they care about - typically
 * selectReadyVideo to flip the selector type. The object is intentionally minimal because video.ts only reads selectReadyVideo and a few other flags from
 * ResolvedSiteProfile during the tested paths.
 */

/* ContextStub captures the evaluate calls a helper performs so tests can assert on the arguments. The evaluateImpl callback is the test-controlled response - it
 * either returns a value (resolved by Promise.resolve) or throws.
 */
interface ContextStub {

  calls: { args: unknown[]; fn: unknown }[];
  evaluate: (fn: unknown, ...args: unknown[]) => Promise<unknown>;
}

/* makeContextStub returns a Frame/Page-shaped stub where evaluate() proxies to the supplied factory. Tests pass a factory that returns the stubbed value or throws
 * to exercise specific helper branches. The cast through unknown bypasses the broad Frame|Page surface - the helpers only call .evaluate, so nothing else needs to
 * exist.
 */
function makeContextStub(impl: (fn: unknown, ...args: unknown[]) => unknown): { context: Frame | Page; stub: ContextStub } {

  const calls: { args: unknown[]; fn: unknown }[] = [];

  const stub: ContextStub = {

    calls,
    evaluate: async (fn: unknown, ...args: unknown[]): Promise<unknown> => {

      calls.push({ args, fn });

      // The impl may throw synchronously or asynchronously - we await to surface either path as a rejection.
      return await impl(fn, ...args);
    }
  };

  return { context: stub as unknown as Frame | Page, stub };
}

/* The player fixture the applyVideoStyles DOM rows run against. The video sits under the ancestors that trap or cover a fixed video on real players - a
 * transformed, positioned container that becomes its containing block, and a plain parent - beside a sibling overlay, with a site header outside its chain.
 * Every element but the video carries an authored inline style, so a row can read that the styling wrote nothing on any of them.
 */
const PLAYER_FIXTURE = "<header id=\"h\" style=\"position:relative;z-index:99998\"></header>" +
  "<main id=\"m\" style=\"position:static\"><div id=\"c\" style=\"position:relative;transform:translateX(10px);z-index:100\">" +
  "<div id=\"p\" style=\"position:static\"><video id=\"v\"></video><div id=\"s\" style=\"position:absolute;z-index:2\"></div></div></div></main>";

// The fixture elements beside the video: the header, the ancestors from the outermost in, and the sibling overlay.
const ELEMENTS_BESIDE_THE_VIDEO = [ "h", "m", "c", "p", "s" ];

/* The box properties the styling neutralizes beyond the margin and transform pair the rows below read by name: the maxes a stylesheet clamps the box with on
 * either axis, and the independent transform properties that move the box exactly as a transform does. The rows read them through getPropertyValue and
 * getPropertyPriority because the CSSOM view happy-dom builds carries no camelCase accessor for rotate, scale, or translate.
 */
const NEUTRALIZED_BOX_PROPERTIES = [ "max-height", "max-width", "rotate", "scale", "translate" ];

/* Reads a fixture element by id. A missing id is a broken fixture rather than a failed expectation, so it throws with the id named instead of surfacing further
 * down as a property read on null.
 * @param window - The window backing the fixture document.
 * @param id - The fixture element's id.
 * @returns The element.
 */
function elementOf(window: Window, id: string): Element {

  const element = window.document.getElementById(id);

  if(!element) {

    throw new Error("The fixture has no element with id " + id + ".");
  }

  return element;
}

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

/* Runs an evaluate-backed helper against a stub context, then returns the in-page callback it handed to evaluate. The DOM rows below invoke that callback directly
 * against a synthetic document, which is what lets them exercise page-side behavior without a browser. One extractor serves every such helper: the row makes the
 * call it wants and names the callback's signature as the type argument.
 * @param invoke - Calls the helper under test with the stub context, carrying whatever arguments the row cares about.
 * @returns The callback the helper handed to evaluate.
 */
async function captureCallback<T>(invoke: (context: Frame | Page) => Promise<unknown>): Promise<T> {

  const { context, stub } = makeContextStub(() => undefined);

  await invoke(context);

  return stub.calls[0]?.fn as T;
}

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

/* makePageStub returns a Page-shaped stub whose evaluateOnNewDocument records its callback. Tests assert on the call count to lock the
 * injection contract without trying to execute the in-page function (which references browser-only globals).
 */
interface PageStub {

  evaluate: (fn: unknown, ...args: unknown[]) => Promise<unknown>;
  evaluateCalls: number;
  evaluateOnNewDocumentCalls: number;
}

function makePageStub(options: { evaluateImpl?: (fn: unknown, ...args: unknown[]) => unknown } = {}): { page: Page; stub: PageStub } {

  const stub: PageStub = {

    evaluate: async (fn: unknown, ...args: unknown[]): Promise<unknown> => {

      stub.evaluateCalls++;

      if(options.evaluateImpl) {

        return await options.evaluateImpl(fn, ...args);
      }

      return undefined;
    },
    evaluateCalls: 0,
    evaluateOnNewDocumentCalls: 0
  };

  const page = {

    evaluate: stub.evaluate,
    evaluateOnNewDocument: async (): Promise<{ identifier: string; type: string }> => {

      stub.evaluateOnNewDocumentCalls++;

      // Puppeteer's evaluateOnNewDocument resolves to a NewDocumentScriptEvaluation object - we return a plausible-shaped object so callers that ignore the result
      // are unaffected.
      return { identifier: "stub", type: "stub" };
    }
  } as unknown as Page;

  return { page, stub };
}

describe("buildVideoSelectorType", () => {

  test("returns 'selectReadyVideo' when the profile has selectReadyVideo true", () => {

    assert.equal(buildVideoSelectorType(makeProfile({ selectReadyVideo: true })), "selectReadyVideo", "true flag -> selectReadyVideo");
  });

  test("returns 'selectFirstVideo' when the profile has selectReadyVideo false", () => {

    assert.equal(buildVideoSelectorType(makeProfile({ selectReadyVideo: false })), "selectFirstVideo", "false flag -> selectFirstVideo");
  });

  test("returns 'selectFirstVideo' on a default profile (the documented baseline)", () => {

    // Boundary: the default profile defaults selectReadyVideo to false, which corresponds to the standard single-video case.
    assert.equal(buildVideoSelectorType(makeProfile()), "selectFirstVideo", "default profile -> selectFirstVideo");
  });
});

describe("getVideoState", () => {

  test("returns the value the in-page function resolved to (passes through unchanged)", async () => {

    const stateValue = {

      currentTime: 12.5,
      ended: false,
      error: false,
      muted: false,
      networkState: 2,
      paused: false,
      readyState: 4,
      videoHeight: 720,
      videoWidth: 1280,
      volume: 1
    };

    const { context, stub } = makeContextStub(() => stateValue);

    const result = await getVideoState(context, "selectFirstVideo");

    assert.deepEqual(result, stateValue, "evaluate result surfaces verbatim");
    assert.equal(stub.calls.length, 1, "evaluate called exactly once");
    assert.deepEqual(stub.calls[0]?.args, ["selectFirstVideo"], "selector type passed through to in-page function");
  });

  test("returns null when the in-page function reports no video element", async () => {

    // Boundary: when the page has no video, the in-page function returns null. The wrapper passes that through.
    const { context } = makeContextStub(() => null);

    assert.equal(await getVideoState(context, "selectReadyVideo"), null, "null surfaces");
  });

  test("forwards the selectReadyVideo selector type as the only argument", async () => {

    const { context, stub } = makeContextStub(() => null);

    await getVideoState(context, "selectReadyVideo");

    assert.deepEqual(stub.calls[0]?.args, ["selectReadyVideo"], "selectReadyVideo argument forwarded verbatim");
  });
});

describe("enforceVideoVolume", () => {

  test("invokes evaluate with the selector type and resolves without a value (void return)", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await enforceVideoVolume(context, "selectFirstVideo");

    assert.equal(stub.calls.length, 1, "evaluate called exactly once");
    assert.deepEqual(stub.calls[0]?.args, ["selectFirstVideo"], "selector type forwarded");
  });

  test("propagates errors thrown by evaluate (no internal swallow)", async () => {

    // enforceVideoVolume does not wrap evaluate in a try/catch - errors bubble. This locks the contract that callers handle errors at the boundary.
    const { context } = makeContextStub(() => {

      throw new Error("synthetic evaluate failure");
    });

    await assert.rejects(() => enforceVideoVolume(context, "selectReadyVideo"), /synthetic evaluate failure/, "error propagates");
  });
});

describe("validateVideoElement", () => {

  test("returns the validation result the in-page function resolved with (found case)", async () => {

    const { context } = makeContextStub(() => ({ found: true, readyState: 4 }));

    assert.deepEqual(await validateVideoElement(context, "selectFirstVideo"), { found: true, readyState: 4 }, "found result surfaces");
  });

  test("returns { found: false } when no video element exists", async () => {

    const { context } = makeContextStub(() => ({ found: false }));

    assert.deepEqual(await validateVideoElement(context, "selectFirstVideo"), { found: false }, "not-found result surfaces");
  });

  test("forwards the selector type to the in-page function", async () => {

    const { context, stub } = makeContextStub(() => ({ found: true, readyState: 3 }));

    await validateVideoElement(context, "selectReadyVideo");

    assert.deepEqual(stub.calls[0]?.args, ["selectReadyVideo"], "selector type forwarded");
  });
});

describe("checkVideoPresence", () => {

  test("returns the in-page function's full presence result for the no-video case", async () => {

    // Boundary: when the page has no video elements at all, the helper reports a zero-count result. We lock the field shape.
    const { context } = makeContextStub(() => ({ anyVideoExists: false, readyVideoFound: false, videoCount: 0 }));

    const result = await checkVideoPresence(context, "selectFirstVideo");

    assert.deepEqual(result, { anyVideoExists: false, readyVideoFound: false, videoCount: 0 }, "zero-count shape surfaces");
  });

  test("returns the in-page function's full presence result for the ready-video case", async () => {

    const { context } = makeContextStub(() => ({ anyVideoExists: true, maxReadyState: 4, readyVideoFound: true, videoCount: 2 }));

    const result = await checkVideoPresence(context, "selectReadyVideo");

    assert.deepEqual(result, { anyVideoExists: true, maxReadyState: 4, readyVideoFound: true, videoCount: 2 }, "ready-video shape surfaces");
  });

  test("forwards the selector type, which the in-page function hands the profile's selection", async () => {

    const { context, stub } = makeContextStub(() => ({ anyVideoExists: false, readyVideoFound: false, videoCount: 0 }));

    await checkVideoPresence(context, "selectReadyVideo");

    assert.deepEqual(stub.calls[0]?.args, ["selectReadyVideo"], "selectReadyVideo forwarded");
  });
});

describe("reloadVideoSource", () => {

  test("invokes evaluate with the selector type once", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await reloadVideoSource(context, "selectFirstVideo");

    assert.equal(stub.calls.length, 1, "evaluate called once");
    assert.deepEqual(stub.calls[0]?.args, ["selectFirstVideo"], "selector type forwarded");
  });

  test("propagates evaluate failures (no internal swallow)", async () => {

    const { context } = makeContextStub(() => {

      throw new Error("synthetic reload failure");
    });

    await assert.rejects(() => reloadVideoSource(context, "selectFirstVideo"), /synthetic reload failure/, "error propagates");
  });
});

describe("startVideoPlayback", () => {

  test("invokes evaluate with the selector type once", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await startVideoPlayback(context, "selectReadyVideo");

    assert.equal(stub.calls.length, 1, "evaluate called once");
    assert.deepEqual(stub.calls[0]?.args, ["selectReadyVideo"], "selector type forwarded");
  });
});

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

describe("lockVolumeProperties", () => {

  test("invokes evaluate once with the selector type on the happy path", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await lockVolumeProperties(context, "selectFirstVideo");

    assert.equal(stub.calls.length, 1, "evaluate called once");
    assert.deepEqual(stub.calls[0]?.args, ["selectFirstVideo"], "selector type forwarded");
  });

  test("holds the video unmuted at full volume from its install on, whatever the page writes after", async () => {

    /* A player can mute the video between PrismCast's unmute and the lock, so the install writes the locked state onto the element itself, every later write
     * lands on that state, and a read answers the element's real state rather than a fixed one, which is what lets the playback monitor see a mute at all.
     */
    const callback = await captureCallback<(type: string) => void>((context) => lockVolumeProperties(context, "selectFirstVideo"));

    withDocument(PLAYER_FIXTURE, (window) => {

      const element = elementOf(window, "v");
      const video = element as unknown as HTMLVideoElement;
      const real = (name: "muted" | "volume"): unknown => Object.getOwnPropertyDescriptor(window.HTMLMediaElement.prototype, name)?.get?.call(video);

      seedVideoSelector(window, element);
      video.muted = true;
      video.volume = 0.5;

      callback("selectFirstVideo");

      assert.deepEqual([ real("muted"), real("volume") ], [ false, 1 ], "the install unmutes the element itself at full volume");

      video.muted = true;
      video.volume = 0.2;

      assert.deepEqual([ real("muted"), real("volume") ], [ false, 1 ], "a later mute or volume change lands on the locked state");
      assert.deepEqual([ video.muted, video.volume ], [ false, 1 ], "and a read answers the element's real state");
    });
  });

  test("absorbs evaluate errors silently (the warn-and-continue contract)", async () => {

    // Negative test: lockVolumeProperties is non-critical to stream function. Errors are logged at warn level but the helper resolves normally so the caller can
    // continue. We assert no rejection escapes.
    const { context } = makeContextStub(() => {

      throw new Error("synthetic lock failure");
    });

    await assert.doesNotReject(() => lockVolumeProperties(context, "selectFirstVideo"), "errors must not escape");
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

describe("injectVideoSelector", () => {

  test("registers exactly one evaluateOnNewDocument call (the persistent injection)", async () => {

    const { page, stub } = makePageStub();

    await injectVideoSelector(page);

    assert.equal(stub.evaluateOnNewDocumentCalls, 1, "evaluateOnNewDocument called exactly once");
    assert.equal(stub.evaluateCalls, 0, "no immediate evaluate call - injection runs on the next navigation");
  });

  test("a second call results in a second registration (repeat calls are not collapsed at this layer)", async () => {

    // Boundary: the helper does not gate on a registered flag - duplicate calls register duplicate handlers, so the injected script runs twice on each new document.
    // Each run merely reassigns the same window.__prismcastSelectVideo global, which is safe to call more than once, so the net effect is a no-op; we lock the
    // surface contract here.
    const { page, stub } = makePageStub();

    await injectVideoSelector(page);
    await injectVideoSelector(page);

    assert.equal(stub.evaluateOnNewDocumentCalls, 2, "second call adds a second registration");
  });
});

// What a row reads and sets on its page of fixture videos.
interface FixtureVideos {

  // The presence check's own page function, run against the fixture with the type it is handed.
  readonly presence: (type: string) => VideoPresenceResult;

  // The id of the video the injected selection answers for the type, selectReadyVideo unless the row names another, or null when it answers none. Rows read ids
  // rather than elements, because an assertion that fails on a synthetic element never settles its report.
  readonly selected: (type?: string) => Nullable<string>;

  // Sets one video's readyState or whether it has ended, which the synthetic document leaves to the row because it runs no media pipeline.
  readonly set: (id: string, state: { ended?: boolean; readyState?: number }) => void;

  // The window backing the fixture.
  readonly window: Window;
}

/**
 * Runs a row against a page of fixture videos in the order the ids name them, with the registered selection installed as a new document's is. Every video
 * carries a src, as a real player's does, because the selection reads a video with no source as one its player emptied, and each starts at readyState 0, not
 * ended. Each keeps the address it loaded as its currentSrc whatever later becomes of its src attribute, as Chrome does (measured 2026-11-01), where the synthetic
 * document would derive it from the src.
 * @param scripts - The registered selection and the presence check's page function.
 * @param scripts.presence - The presence check's page function.
 * @param scripts.selection - The registered selection.
 * @param ids - The videos' ids, in document order.
 * @param run - The row's steps.
 */
function withVideos(scripts: { presence: (type: string) => VideoPresenceResult; selection: () => void }, ids: readonly string[],
  run: (videos: FixtureVideos) => void): void {

  withDocument(ids.map((id) => "<video id=\"" + id + "\" src=\"https://cdn.test/" + id + ".m3u8\"></video>").join(""), (window) => {

    const states = new Map<string, { ended: boolean; readyState: number }>(ids.map((id) => [ id, { ended: false, readyState: 0 } ]));

    for(const video of Array.from(window.document.querySelectorAll("video"))) {

      const loaded = video.getAttribute("src") ?? "";

      Object.defineProperty(video, "currentSrc", { configurable: true, get: (): string => loaded });
      Object.defineProperty(video, "ended", { configurable: true, get: (): boolean => states.get(video.id)?.ended ?? false });
      Object.defineProperty(video, "readyState", { configurable: true, get: (): number => states.get(video.id)?.readyState ?? 0 });
    }

    scripts.selection();

    run({

      presence: scripts.presence,
      selected: (type = "selectReadyVideo"): Nullable<string> => selectedVideoId(window, type),
      set: (id, state): void => { states.set(id, { ended: false, readyState: 0, ...states.get(id), ...state }); },
      window
    });
  });
}

/* The selection injectVideoSelector registers, run against a synthetic document. On a profile that selects a ready video it keeps the video it chose until that
 * video ends, leaves the page, or reads below ready with no source while another video reads ready, answering it while it reads ready and none while it reads below;
 * on any other profile it answers the first video and keeps nothing.
 */
describe("the injected video selection", () => {

  // The scripts every row runs, captured once: the registered selection and the presence check's page function.
  const scripts = async (): Promise<{ presence: (type: string) => VideoPresenceResult; selection: () => void }> => ({

    presence: await captureCallback<(type: string) => VideoPresenceResult>(async (context) => checkVideoPresence(context, "selectReadyVideo")),
    selection: await registeredScript(injectVideoSelector)
  });

  test("keeps its choice when an earlier video readies", async () => {

    withVideos(await scripts(), [ "b", "a" ], ({ selected, set }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the one video reading ready is chosen");

      set("b", { readyState: 4 });

      assert.equal(selected(), "a", "an earlier video that readies after the choice does not take it");
    });
  });

  test("answers none while its choice reads below ready, even beside a ready video, and the same video once it readies again", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the video reading ready is chosen");

      set("a", { readyState: 2 });
      set("b", { readyState: 4 });

      assert.equal(selected(), null, "a choice below ready is answered as none, with another video ready beside it");

      set("a", { readyState: 3 });

      assert.equal(selected(), "a", "and the same video is answered once it reads ready again");
    });
  });

  test("gives way once its choice ends, to the next video reading ready", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the first video reading ready is chosen");

      set("a", { ended: true });
      set("b", { readyState: 4 });

      assert.equal(selected(), "b", "an ended choice gives way to the video that reads ready");
    });
  });

  test("gives way once its choice leaves the page", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set, window }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the first video reading ready is chosen");

      window.document.getElementById("a")?.remove();
      set("b", { readyState: 4 });

      assert.equal(selected(), "b", "a removed choice gives way to a fresh pick");
    });
  });

  test("passes over an ended video when it makes a fresh pick", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set }) => {

      set("a", { ended: true, readyState: 4 });
      set("b", { readyState: 4 });

      assert.equal(selected(), "b", "the first video reading ready that has not ended is chosen");
    });
  });

  test("answers none while no video reads ready, then the first to ready", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set }) => {

      assert.equal(selected(), null, "no video reading ready is no video selected");

      set("b", { readyState: 3 });

      assert.equal(selected(), "b", "the first video to read ready is chosen");
    });
  });

  test("keeps nothing on a profile that selects the first video", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, window }) => {

      assert.equal(selected("selectFirstVideo"), "a", "the first video in the document is answered, ready or not");

      window.document.getElementById("a")?.remove();

      assert.equal(selected("selectFirstVideo"), "b", "and the first that stands once it leaves, with nothing remembered");
    });
  });

  test("answers an ended choice that no other video can replace, without remembering it", async () => {

    withVideos(await scripts(), [ "b", "a" ], ({ selected, set }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the one video reading ready is chosen");

      set("a", { ended: true });

      assert.equal(selected(), "a", "an ended choice with no other video ready is still answered, so its end can be read");

      set("a", { ended: false });
      set("b", { readyState: 4 });

      assert.equal(selected(), "b", "and nothing was remembered, so the next pick is the first video reading ready");
    });
  });

  test("gives way when its choice loses its source to a video reading ready, remembering that one, and keeps a choice that still has a source", async () => {

    const captured = await scripts();

    // A page removes its player's src or empties it, and the video keeps the address it loaded as its currentSrc all the same.
    const empties = [ (video: Nullable<Element>): void => { video?.removeAttribute("src"); }, (video: Nullable<Element>): void => { video?.setAttribute("src", ""); } ];

    for(const empty of empties) {

      withVideos(captured, [ "a", "b" ], ({ selected, set, window }) => {

        set("a", { readyState: 4 });

        assert.equal(selected(), "a", "precondition: the first video reading ready is chosen");

        empty(window.document.getElementById("a"));
        set("a", { readyState: 0 });
        set("b", { readyState: 4 });

        assert.equal(selected(), "b", "a choice whose src was removed or emptied gives way to the video reading ready");

        window.document.getElementById("a")?.setAttribute("src", "https://cdn.test/a.m3u8");
        set("a", { readyState: 4 });

        assert.equal(selected(), "b", "which is remembered, so the earlier video readying again does not take it back");
      });
    }

    withVideos(captured, [ "e", "f" ], ({ selected, set, window }) => {

      const childSourced = window.document.getElementById("e");

      childSourced?.removeAttribute("src");
      childSourced?.insertAdjacentHTML("beforeend", "<source src=\"https://cdn.test/e.m3u8\">");
      set("e", { readyState: 4 });

      assert.equal(selected(), "e", "precondition: the video playing from a source child is chosen");

      set("e", { readyState: 2 });
      set("f", { readyState: 4 });

      assert.equal(selected(), null, "a choice with a source child and no src of its own is kept below ready, beside a ready video");
    });

    withVideos(captured, [ "i", "j" ], ({ selected, set, window }) => {

      const emptied = window.document.getElementById("i");

      emptied?.setAttribute("src", "");
      emptied?.insertAdjacentHTML("beforeend", "<source src=\"https://cdn.test/i.m3u8\">");
      set("i", { readyState: 4 });

      assert.equal(selected(), "i", "precondition: the video with an empty src beside a source child is chosen while it reads ready");

      set("i", { readyState: 2 });
      set("j", { readyState: 4 });

      assert.equal(selected(), "j", "an empty src is what the video plays from over its source child, so the choice below ready gives way to the video reading ready");
    });

    withVideos(captured, [ "g", "h" ], ({ selected, set, window }) => {

      const wrapped = window.document.getElementById("g");

      wrapped?.removeAttribute("src");
      wrapped?.insertAdjacentHTML("beforeend", "<div><source src=\"https://cdn.test/g.m3u8\"></div>");
      set("g", { readyState: 4 });

      assert.equal(selected(), "g", "precondition: the video with a source only inside a wrapper is chosen");

      set("g", { readyState: 2 });
      set("h", { readyState: 4 });

      assert.equal(selected(), "h", "a source inside a wrapper is no source child, so the choice below ready gives way to the video reading ready");
    });

    withVideos(captured, [ "c", "d" ], ({ selected, set, window }) => {

      const objectSourced = window.document.getElementById("c");

      objectSourced?.removeAttribute("src");
      Object.defineProperty(objectSourced, "srcObject", { configurable: true, get: (): object => ({}) });
      set("c", { readyState: 4 });

      assert.equal(selected(), "c", "precondition: the video playing from a source object is chosen");

      set("c", { readyState: 2 });
      set("d", { readyState: 4 });

      assert.equal(selected(), null, "a choice with a source object and no source URL is kept below ready, beside a ready video");
    });
  });

  test("keeps a choice whose src is removed while it still reads ready beside a ready video, and gives way once it reads below ready", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set, window }) => {

      set("a", { readyState: 3 });

      assert.equal(selected(), "a", "precondition: the first video reading ready is chosen");

      // A page removes its player's src with no load, so the video reads ready on.
      window.document.getElementById("a")?.removeAttribute("src");
      set("b", { readyState: 4 });

      assert.equal(selected(), "a", "a choice still reading ready with no source is kept beside a video reading ready");

      set("a", { readyState: 2 });

      assert.equal(selected(), "b", "and gives way to the video reading ready once it reads below ready");
    });
  });

  test("keeps a choice that lost its source while nothing else reads ready, and answers it once it readies beside another ready video", async () => {

    withVideos(await scripts(), [ "b", "a" ], ({ selected, set, window }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the one video reading ready is chosen");

      window.document.getElementById("a")?.removeAttribute("src");
      set("a", { readyState: 0 });

      assert.equal(selected(), null, "a choice with no source and nothing else ready is kept, and answers none");

      window.document.getElementById("a")?.setAttribute("src", "https://cdn.test/a.m3u8");
      set("a", { readyState: 3 });
      set("b", { readyState: 4 });

      assert.equal(selected(), "a", "and it is answered once its source returns and it reads ready, the earlier video ready beside it");
    });
  });

  test("reports presence through the selection, so a choice below ready is no video found beside another ready video", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ presence, selected, set, window }) => {

      const installed = (window as unknown as { __prismcastSelectVideo?: unknown }).__prismcastSelectVideo;

      delete (window as unknown as { __prismcastSelectVideo?: unknown }).__prismcastSelectVideo;
      set("a", { readyState: 4 });

      assert.equal(presence("selectReadyVideo").readyVideoFound, false, "a document without the selection reports no video found");

      (window as unknown as { __prismcastSelectVideo?: unknown }).__prismcastSelectVideo = installed;

      assert.equal(selected(), "a", "precondition: the video reading ready is chosen");

      set("a", { readyState: 2 });
      set("b", { readyState: 4 });

      assert.deepEqual(presence("selectReadyVideo"), { anyVideoExists: true, maxReadyState: 4, readyVideoFound: false, videoCount: 2 },
        "presence finds no video while the choice reads below ready, the other video ready beside it");

      set("a", { readyState: 3 });

      assert.equal(presence("selectReadyVideo").readyVideoFound, true, "and finds one once the choice reads ready again");
    });
  });
});

describe("suppressPageAudio", () => {

  test("registers an evaluateOnNewDocument hook and runs an immediate evaluate to mute current videos", async () => {

    const { page, stub } = makePageStub();

    await suppressPageAudio(page);

    assert.equal(stub.evaluateOnNewDocumentCalls, 1, "prototype override registered for future plays");
    assert.equal(stub.evaluateCalls, 1, "immediate evaluate runs to mute already-playing videos");
  });

  test("absorbs evaluate errors silently (best-effort current-video mute)", async () => {

    // Negative test: the immediate evaluate is wrapped in try/catch. An error here must not abort the suppression - the prototype override has already been
    // registered and will catch future play() calls. We verify by passing an evaluateImpl that throws.
    const { page, stub } = makePageStub({

      evaluateImpl: (): never => {

        throw new Error("synthetic mute failure");
      }
    });

    await assert.doesNotReject(() => suppressPageAudio(page), "errors must not escape");
    assert.equal(stub.evaluateOnNewDocumentCalls, 1, "registration still completed");
  });

  test("absorbs an evaluateOnNewDocument failure (best-effort prototype override)", async () => {

    // Negative test for the other half of the best-effort contract: the prototype-override registration is guarded too, so an injection failure - a page
    // mid-navigation or tearing down as the stream switches to native delivery - must not abort suppression or the switch that called it. makePageStub
    // hardcodes a resolving evaluateOnNewDocument, so we replace it on this instance to drive the rejecting branch.
    const { page, stub } = makePageStub();

    (page as unknown as { evaluateOnNewDocument: () => Promise<never> }).evaluateOnNewDocument = async (): Promise<never> => {

      throw new Error("synthetic injection failure");
    };

    await assert.doesNotReject(() => suppressPageAudio(page), "injection errors must not escape");
    assert.equal(stub.evaluateCalls, 1, "the immediate mute still runs after a failed registration");
  });
});
