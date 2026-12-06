/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fullscreen.ts: The video's fullscreen styling, its raise into the top layer and its verification.
 */

import type { ElementHandle, Frame, Page } from "puppeteer-core";
import { EvaluateAbortError, EvaluateTimeoutError, LOG, evaluateWithAbort, formatError, withDisposingBound, withEvaluateBound } from "../../../utils/index.ts";
import type { Nullable, ResolvedSiteProfile, VideoSelectorType } from "../../../types/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { EvaluateOptions } from "../../../utils/index.ts";

/* Fullscreen styling: To maximize capture quality, we apply CSS styles that make the video fill the entire viewport and raise it into the top layer, and for
 * a video in a frame, style and raise each iframe element on the way up the same way in its parent's document, since a frame's viewport is its iframe
 * element's box. PrismCast never asks the browser for native fullscreen: Chrome grants it only to a window with the keyboard focus, and the shared window
 * rests minimized.
 */

/**
 * Visits each ancestor of the frame a video sits in, from the frame's parent up to the main frame, handing each one the element that holds the frame below it on
 * the way up, so a step taken in the video's own document can be taken on every iframe element between that document and the top page. Each element is looked
 * up through withDisposingBound on the caller's bound, so a lookup the bound gave up on has what it hands back disposed as it arrives, and each handle is
 * released once its visit has run, whatever the visit answers. A frame that reads detached ends the walk before its parent is read, because a detached frame's
 * parentFrame() reads as the top, and so does a frame whose element cannot be found. A page is the top document and has no ancestors to visit.
 * @param context - The frame or page containing the video element.
 * @param visit - Runs in one ancestor's document against the element that holds the frame below it, answering whether the walk goes on.
 * @param options - The clock every lookup and evaluate of the walk is bounded on, and how long that bound is.
 * @returns True when every visit answered true up to the main frame, false at the first visit that answered false, and null when a frame read detached or its
 *          element could not be found, which leaves the rest of the chain unvisited.
 * @throws What any lookup or visit rejects with, the bound's own lapse among it.
 */
async function walkFrameChain(context: Frame | Page, visit: (parent: Frame, element: ElementHandle<HTMLIFrameElement>) => Promise<boolean>,
  options: EvaluateOptions = {}): Promise<Nullable<boolean>> {

  if(!("parentFrame" in context)) {

    return true;
  }

  for(let frame: Frame = context; ;) {

    if(frame.detached) {

      return null;
    }

    const parent = frame.parentFrame();

    if(!parent) {

      return true;
    }

    // Sequential by design: each ancestor holds the frame below it, so the walk reads them one level at a time from the video's frame up.
    // eslint-disable-next-line no-await-in-loop
    const element = await withDisposingBound(() => frame.frameElement(), async (late) => late?.dispose(), options);

    if(!element) {

      return null;
    }

    try {

      // eslint-disable-next-line no-await-in-loop
      if(!(await visit(parent, element))) {

        return false;
      }
    } finally {

      void element.dispose();
    }

    frame = parent;
  }
}

/* The styling and the raise as one in-page routine, run on the video in its own document and on each iframe element that holds it in that element's parent
 * document, so every level of a frame chain takes the same property list at the same priority. It styles the element it is handed, or the video the page-side
 * selection answers when it is handed none, and returns quietly when the selection finds no video. applyVideoStyles states what each property and the raise do.
 */
const styleAndRaise = (type: string, useImportant: boolean, element?: unknown): void => {

  const target = (element as HTMLElement | undefined) ?? window.__prismcastSelectVideo?.(type) ?? null;

  if(!target) {

    return;
  }

  // Apply fullscreen-like styling via CSS. When important is true, we use setProperty with "important" priority to override site JavaScript that re-applies its own
  // styles after our basic assignment.
  const priority = useImportant ? "important" : "";

  target.style.setProperty("background", "black", priority);
  target.style.setProperty("border", "none", priority);
  target.style.setProperty("cursor", "none", priority);
  target.style.setProperty("height", "100%", priority);
  target.style.setProperty("left", "0", priority);
  target.style.setProperty("margin", "0", priority);
  target.style.setProperty("max-height", "none", priority);
  target.style.setProperty("max-width", "none", priority);
  target.style.setProperty("object-fit", "contain", priority);
  target.style.setProperty("padding", "0", priority);
  target.style.setProperty("position", "fixed", priority);
  target.style.setProperty("rotate", "none", priority);
  target.style.setProperty("scale", "none", priority);
  target.style.setProperty("top", "0", priority);
  target.style.setProperty("transform", "none", priority);
  target.style.setProperty("transition", "none", priority);
  target.style.setProperty("translate", "none", priority);
  target.style.setProperty("width", "100%", priority);

  try {

    // A showing element already sits above its page.
    if(target.matches(":popover-open")) {

      return;
    }

    target.setAttribute("popover", "manual");
    target.showPopover();
  } catch {

    // A show the browser refuses leaves the element styled but outside the top layer, and the attribute goes with it so a hidden popover never renders as
    // nothing. The verification that follows judges whether the styling alone fills the viewport.
    target.removeAttribute("popover");
  }
};

/**
 * Applies fullscreen styling to the video element using CSS and raises it into the browser's top layer to maximize the capture area. The styling asks nothing of
 * the site's player, so it works the same on every site.
 *
 * The styling:
 * - position: fixed - Removes the video from document flow and positions relative to viewport
 * - top: 0; left: 0; width: 100%; height: 100% - Fills the entire viewport
 * - margin: 0 - A negative margin shifts an anchored box, so the offsets above are the whole position
 * - max-height: none; max-width: none - A stylesheet max bounds the box without ever contesting the sizes above, because a max is a different property and the
 *   cascade never puts them against each other: an author's max wins over an inline size at any priority, so an inline none is what keeps the box ours
 * - transform: none - A transform moves the box after it is positioned: a player that centers its video with its own translate slides the full-viewport element
 *   off-center, and the capture then composites whichever corner of the viewport the video still covers
 * - rotate: none; scale: none; translate: none - The independent transform properties move, turn, and resize the box exactly as a transform does, and clearing
 *   transform says nothing about them, so each one is cleared on its own
 * - transition: none - A transition on transform would animate the clear rather than snapping it, leaving a verification sampled moments later reading a box
 *   still in motion
 * - border: none; padding: 0 - The browser's own popover style frames a raised element with a border and padding, which would carry the box past the viewport's
 *   edges
 * - objectFit: contain - Maintains aspect ratio while fitting within the viewport
 * - background: black - Fills any letterbox/pillarbox areas with black
 * - cursor: none - Hides the mouse cursor for cleaner capture
 *
 * The raise: the video is shown as a manual popover, which places it in the top layer. An element there is laid out against the viewport and painted above every
 * stacking context on the page, so no ancestor's transform, containment, or stacking can trap or cover it. The video carries the popover attribute only while it
 * shows, because the browser renders a hidden element that still carries it as display: none. A manual popover answers no light dismiss and no close request, so
 * a click or an Escape on the page leaves it raised.
 *
 * The frame chain: a fixed box and the top layer are each scoped to their own document, so a video in a frame fills only that frame's viewport, which is the
 * iframe element's box on its parent's page. The same routine therefore runs on each iframe element on the way up, in its parent's document at the same
 * priority, so each level fills its parent's viewport from that parent's top layer and the chain carries the picture to the top page. The styling writes nothing
 * on any element but the video and those iframe elements. The walk runs whenever the context is a frame, whatever the video's own document answered, and a frame
 * that reads detached, or whose element cannot be found, ends it quietly.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param important - When true, applies styles with !important priority to override site JavaScript that actively fights style changes.
 * @param options - The clock every evaluate and lookup of the styling is bounded on, and how long that bound is, for a caller whose own steps run under a bound of
 *   their own.
 */
export async function applyVideoStyles(context: Frame | Page, selectorType: VideoSelectorType, important = false, options: EvaluateOptions = {}): Promise<void> {

  await evaluateWithAbort(context, styleAndRaise, [ selectorType, important ], options);

  await walkFrameChain(context, async (parent, element): Promise<boolean> => {

    await evaluateWithAbort(parent, styleAndRaise, [ selectorType, important, element ], options);

    return true;
  }, options);
}

/* How long the ladder lets a fullscreen button's click settle before it raises and measures the video. A click returns before the layout change it starts, such
 * as a player leaving its mini-player layout, so the raise and the verification that follow would otherwise meet a layout the click is still changing. The settle
 * follows only a click that landed, so a profile with no button, and a page that shows none, pays nothing.
 */
const FULLSCREEN_BUTTON_SETTLE_MS = 300;

// The lowering as one in-page routine: the popover attribute removed from the element it is handed, or from the selected video when it is handed none, which
// hides a showing popover and leaves no hidden one behind.
const lowerFromTopLayer = (type: string, element?: unknown): void => {

  ((element as HTMLElement | undefined) ?? window.__prismcastSelectVideo?.(type))?.removeAttribute("popover");
};

/**
 * Clicks the profile's fullscreen button, the site's own control for leaving a mini-player or windowed layout. The styling raises the video into the top layer,
 * where it would take a click meant for the site's control, so the video is lowered out of the top layer before the click, with each iframe element the styling
 * raised on the way up from a frame, and the styling that follows raises them again. Removing the popover attribute hides a showing popover and leaves no hidden
 * one behind, where hidePopover() would leave the attribute on a video the browser then renders as display: none. The presence test guards against a toggle
 * button that has changed state or disappeared, and a click that landed is followed by FULLSCREEN_BUTTON_SETTLE_MS on the ladder's clock. A profile with no
 * button runs nothing here and pays no round trip.
 * @param page - The Puppeteer page object, whose main frame the button is looked up and clicked in.
 * @param context - The frame or page containing the video element.
 * @param profile - The site profile, whose fullscreenSelector names the button.
 * @param selectorType - The video selector type for finding the element.
 * @param clock - The clock the settle after a click runs on.
 */
export async function triggerFullscreen(page: Page, context: Frame | Page, profile: ResolvedSiteProfile, selectorType: VideoSelectorType,
  clock: Clock): Promise<void> {

  const fullscreenSelector = profile.fullscreenSelector;

  if(!fullscreenSelector) {

    return;
  }

  await evaluateWithAbort(context, lowerFromTopLayer, [selectorType]);

  await walkFrameChain(context, async (parent, element): Promise<boolean> => {

    await evaluateWithAbort(parent, lowerFromTopLayer, [ selectorType, element ]);

    return true;
  });

  let clicked = false;

  try {

    // The lookup is only a presence test, so the handle it answers is released at once, and one that lands after the bound gave up is released as it arrives.
    const button = await withDisposingBound(() => page.$(fullscreenSelector), async (late) => late?.dispose());

    if(button) {

      void button.dispose();

      await withEvaluateBound(() => page.click(fullscreenSelector));

      clicked = true;
    }
  } catch(error) {

    if((error instanceof EvaluateAbortError) || (error instanceof EvaluateTimeoutError)) {

      throw error;
    }

    LOG.warn("The fullscreen button %s could not be clicked: %s.", fullscreenSelector, formatError(error));
  }

  if(clicked) {

    await clock.delay(FULLSCREEN_BUTTON_SETTLE_MS);
  }
}

/* The fill measurement as one in-page routine, run on the video in its own document and on each iframe element that holds it in that element's parent document,
 * so every level of a frame chain is judged by the same rule at the same threshold. It measures the element it is handed, or the video the page-side selection
 * answers when it is handed none, against its own document's viewport, and answers false when the selection finds no video. verifyFullscreen states why the
 * measurement and the threshold are what they are.
 */
const measureFill = (type: string, element?: unknown): boolean => {

  const target = (element as Element | undefined) ?? window.__prismcastSelectVideo?.(type) ?? null;

  if(!target) {

    return false;
  }

  const rect = target.getBoundingClientRect();
  const viewportWidth = window.innerWidth;
  const viewportHeight = window.innerHeight;

  /* How much of the box lands inside the viewport along one axis: the overlap between the box's span and the viewport's, clamped at zero for a box that misses
   * the viewport entirely. One helper serves each axis so the clip is expressed once, and it reads only the origin and the size every rectangle carries.
   */
  const visibleExtent = (start: number, size: number, limit: number): number => Math.max(0, Math.min(start + size, limit) - Math.max(start, 0));

  // Calculate how much of the viewport the element fills in each dimension.
  const widthRatio = visibleExtent(rect.left, rect.width, viewportWidth) / viewportWidth;
  const heightRatio = visibleExtent(rect.top, rect.height, viewportHeight) / viewportHeight;

  // The share of each axis the box has to cover. What it leaves is room for the measurement to be slightly off, never room for a box of a different shape.
  const FILL_THRESHOLD = 0.85;

  const fillsWidth = widthRatio >= FILL_THRESHOLD;
  const fillsHeight = heightRatio >= FILL_THRESHOLD;

  return fillsWidth && fillsHeight;
};

/**
 * Verifies that the video element is filling the viewport, indicating that fullscreen styling was successfully applied. The measurement is the part of the video's
 * bounding rectangle that lands inside the viewport, which is what the capture composites. The raw box dimensions are the wrong instrument: a full-sized element
 * that a site's own transform has moved off-center still reports its full width and height while showing only the slice that remains on screen.
 *
 * The styling hands the video the viewport as its box and lets object-fit render the content's own aspect inside it, so a letterboxed picture is something the
 * box shows rather than a smaller box. Both axes are therefore asked the same question: a box that covers one of them and falls short on the other has been
 * clamped or moved by the page, which is the defeat this exists to catch. The threshold sits below a full viewport as measurement slack rather than shape
 * slack - a scrollbar or a strip of browser chrome the viewport metric counts, and CSS rounding at the box's edges.
 *
 * A video in a frame measures against that frame's viewport, which is the iframe element's box on its parent's page, so the check goes on up the chain: each
 * iframe element on the way to the top page is measured against its own parent's viewport by the same routine, and the video fills the capture only when every
 * level fills. A video short of its own viewport answers false with no ancestor read, and the walk stops at the first ancestor that falls short.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param options - The clock every evaluate and lookup of the check is bounded on, and how long that bound is, for a caller whose own steps run under a bound of
 *   their own.
 * @returns True if the video and every iframe element holding it fill their viewports, false if any falls short, or null if the check could not be performed (a
 *          context destroyed, a frame detached, or an iframe element that cannot be found).
 */
export async function verifyFullscreen(context: Frame | Page, selectorType: VideoSelectorType, options: EvaluateOptions = {}): Promise<Nullable<boolean>> {

  try {

    if(!(await evaluateWithAbort(context, measureFill, [selectorType], options))) {

      return false;
    }

    return await walkFrameChain(context, async (parent, element): Promise<boolean> => evaluateWithAbort(parent, measureFill, [ selectorType, element ], options),
      options);
  } catch(_error) {

    // If we can't evaluate (page closed, frame detached), return null to signal that the check was inconclusive rather than reporting a false layout change.
    return null;
  }
}

/**
 * Ensures the video fills the capture, with verification and retry logic: it hides the profile's overlays and then runs the styling ladder. A ladder that fails
 * on anything but the stream's end or an evaluate's timeout fails no tune: it warns once and the tune goes on, its video left to the monitor's styling pass.
 * The stream's end propagates, so a step that follows never reaches the page of a stream that has stopped. A timeout propagates too, so a hung page fails the
 * step fast: the tune fails rather than going on against a page that has stopped answering, and an in-page recovery reads as failed rather than as done.
 * @param page - The Puppeteer page object, whose main frame the overlay stylesheet and the fullscreen button reach.
 * @param context - The frame or page containing the video element.
 * @param profile - The site profile, carrying the overlays to hide and the fullscreen button.
 * @param selectorType - The video selector type for finding the element.
 * @param clock - The clock every settle and retry pause in the ladder runs on.
 */
export async function ensureFullscreen(page: Page, context: Frame | Page, profile: ResolvedSiteProfile, selectorType: VideoSelectorType,
  clock: Clock): Promise<void> {

  // Inject a persistent stylesheet to hide site-specific overlay elements (e.g., player control bars, toolbars) that would otherwise appear in the captured stream.
  // The style tag persists for the page lifetime. Duplicate injections from recovery calls are harmless because the reapplied rules produce the same computed
  // style, though each call does add another <style> tag to the DOM.
  if(profile.hideSelector) {

    const css = profile.hideSelector + " { display: none !important; }";

    try {

      // The tag stays in the page, so the handle naming it is released at once, and one that lands after the bound gave up is released as it arrives.
      const tag = await withDisposingBound(() => page.addStyleTag({ content: css }), async (late) => late?.dispose());

      void tag.dispose();
    } catch(error) {

      if((error instanceof EvaluateAbortError) || (error instanceof EvaluateTimeoutError)) {

        throw error;
      }

      // A page that refuses the stylesheet still runs the styling ladder below, with the overlays it would have hidden left in place.
    }
  }

  try {

    await runFullscreenSequence(page, context, profile, selectorType, clock);
  } catch(error) {

    if((error instanceof EvaluateAbortError) || (error instanceof EvaluateTimeoutError)) {

      throw error;
    }

    LOG.warn("The video could not be styled to fill the capture: %s.", formatError(error));
  }
}

/**
 * Runs the fullscreen styling ladder with verification and retry logic:
 *
 * 1. Initial attempt: Click the profile's fullscreen button when it has one, then apply the CSS styling that raises the video into the top layer
 * 2. Verify: Check that the video fills the viewport
 * 3. Simple retry: If verification fails, pause and run the attempt again
 * 4. Escalate: If simple retries fail, re-apply the styling at important priority
 *
 * The retry approach handles timing issues (page still initializing). The button's click runs before the styling because it changes the player's layout, which
 * the raise and the verification have to meet settled. The escalation writes nothing beyond the styling's own elements, the video and the iframe elements that
 * hold it: the top layer already keeps every other element from trapping or covering them, so what is left to answer is a site that overrides the ordinary
 * styling pass, which important priority outranks.
 * @param page - The Puppeteer page object, whose main frame the fullscreen button is clicked in.
 * @param context - The frame or page containing the video element.
 * @param profile - The site profile, whose fullscreenSelector names the button.
 * @param selectorType - The video selector type for finding the element.
 * @param clock - The clock every settle and retry pause in the ladder runs on.
 */
async function runFullscreenSequence(page: Page, context: Frame | Page, profile: ResolvedSiteProfile, selectorType: VideoSelectorType,
  clock: Clock): Promise<void> {

  // Configuration for retry behavior. These values are tuned for typical page load timing.
  const maxSimpleRetries = 3;
  const retryDelay = 500;
  const verifyDelay = 200;

  /* The pause before each verification gives the browser time to apply the styling, which a video already filling the viewport has had, so a read taken at once
   * that finds the video filling the viewport stands in for the read after the pause. Every other reading pays the pause and reads again as the verification
   * below does, so each retry, escalation and warning comes from the read taken after the pause. A site that undoes the styling just after a read that found it
   * holding is left to the monitor's styling pass. Answers whether the read taken at once found the styling holding.
   */
  const pauseUnlessHeld = async (): Promise<boolean> => {

    if(await verifyFullscreen(context, selectorType) === true) {

      return true;
    }

    await clock.delay(verifyDelay);

    return false;
  };

  for(let attempt = 1; attempt <= maxSimpleRetries; attempt++) {

    // Click the site's own fullscreen button when the profile names one.
    // eslint-disable-next-line no-await-in-loop
    await triggerFullscreen(page, context, profile, selectorType, clock);

    // Apply CSS styles to make the video fill the viewport and raise it into the top layer, after the click so the raise meets the layout the click settled.
    // eslint-disable-next-line no-await-in-loop
    await applyVideoStyles(context, selectorType);

    // Wait a moment for the styling to take effect, unless it already holds.
    // eslint-disable-next-line no-await-in-loop
    const heldAtAttempt = await pauseUnlessHeld();

    // Verify that the styling succeeded by checking video dimensions.
    // eslint-disable-next-line no-await-in-loop
    const isFullscreen = heldAtAttempt || await verifyFullscreen(context, selectorType);

    if(isFullscreen) {

      if(attempt > 1) {

        LOG.debug("browser:video", "Fullscreen succeeded on attempt %s.", attempt);
      }

      return;
    }

    // Fullscreen verification failed. If we have retries remaining, wait and try again.
    if(attempt < maxSimpleRetries) {

      LOG.debug("browser:video", "Fullscreen verification failed (attempt %s/%s). Retrying after %sms.", attempt, maxSimpleRetries, retryDelay);

      // eslint-disable-next-line no-await-in-loop
      await clock.delay(retryDelay);
    }
  }

  // All simple retries exhausted. Escalate by re-applying the styling at important priority.
  LOG.debug("browser:video", "Fullscreen could not be verified after %s attempts. Re-applying the fullscreen styling at important priority.", maxSimpleRetries);

  await applyVideoStyles(context, selectorType, true);

  // Final verification after the escalation, paused for as an attempt's is.
  const heldAtEscalation = await pauseUnlessHeld();
  const finalCheck = heldAtEscalation || await verifyFullscreen(context, selectorType);

  if(!finalCheck) {

    LOG.warn("Fullscreen could not be verified, even after forcing the fullscreen styling. The video may not fill the captured picture.");

    return;
  }

  LOG.debug("browser:video", "Fullscreen succeeded after the styling was re-applied at important priority.");
}
