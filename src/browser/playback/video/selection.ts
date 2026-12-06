/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * selection.ts: The in-page video selection and the video context resolution.
 */

import { EvaluateAbortError, LOG, evaluateWithAbort, withEvaluateBound } from "../../../utils/index.ts";
import type { Frame, Page } from "puppeteer-core";
import type { ResolvedSiteProfile, VideoSelectorType } from "../../../types/index.ts";
import { untilRead, untilSelector, waitOnTunePage } from "../../tuning/shared.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import { systemClock } from "homebridge-plugin-utils";

/* Video context resolution: Video elements may be in the main page or nested inside iframes. Some streaming sites (like those using Brightcove or JW Player
 * embedded via iframe) require searching through frames to find the video. We detect this based on the site profile's needsIframeHandling flag.
 *
 * Video selection: Pages may have multiple video elements (ads, previews, main content). The selectReadyVideo strategy finds the video with readyState >= 3,
 * which typically identifies the actively playing main content. The selectFirstVideo strategy simply takes the first video in DOM order.
 *
 * The video selector system uses a string type identifier ("selectReadyVideo" or "selectFirstVideo") that's passed to page.evaluate() and interpreted in the
 * browser context. This avoids using eval() while still allowing dynamic video selection behavior.
 */

/**
 * Builds a selector type identifier for the video element based on the site profile. This returns a string that browser context code interprets to select the
 * appropriate video element. Using a string identifier instead of passing functions avoids serialization issues with page.evaluate() and is more secure than
 * eval()-based approaches.
 * @param profile - The site profile indicating video selection strategy.
 * @returns A selector type identifier: "selectReadyVideo" for sites with multiple videos, "selectFirstVideo" for standard sites.
 */
export function buildVideoSelectorType(profile: ResolvedSiteProfile): VideoSelectorType {

  // Sites with multiple video elements (ads, previews, main content) choose a video that reads ready to play and keep to it, so every step of a stream acts on
  // the main content it chose rather than on whichever video readies next. Standard sites with a single video element can just take the first one.
  return profile.selectReadyVideo ? "selectReadyVideo" : "selectFirstVideo";
}

/**
 * Injects the shared video selector helper into the browser context. Called in createPageWithCapture() (pageCapture.ts) after page creation and before navigation. The
 * injection persists across all navigations via evaluateOnNewDocument, so the helper is there for an evaluate call in the main frame and in the frames Puppeteer
 * knows at attach, and a cross-site frame attached later can miss it (measured 2026-11-02).
 *
 * On a profile that selects a ready video, the selection remembers the video it chose for the document and keeps to it until it ends, leaves the page, or reads
 * below ready with no source (no source object, no src on it, and, with no src attribute, none on a source child) while another video reads ready, so an ad,
 * a preview or a placeholder that readies later never takes a stream over from the main content. The kept video is answered while it reads ready to play and
 * none is answered while it reads below, its memory kept, so a stall is timed on the video the stream chose rather than handed to another one. The first call
 * that finds a ready video not ended makes the choice, and the video that takes over from one that gives way is chosen the same way. A choice that ends with
 * no other video ready is still answered, unremembered, so the monitor reads it ended. The memory is a weak reference private to the injected function, so
 * site scripts cannot reach it and a removed player is never held alive, and each new document starts with none. The first-video type keeps nothing and
 * answers the first video in the document.
 * @param page - The Puppeteer page to inject the helper into.
 */
export async function injectVideoSelector(page: Page): Promise<void> {

  await withEvaluateBound(() => page.evaluateOnNewDocument((): void => {

    let chosen: WeakRef<HTMLVideoElement> | undefined;

    // A video has a source while it holds a source object, a src that names one, or, with no src attribute of its own, a source child whose src names one,
    // because a src attribute, even an empty one, is what a video plays from over its children. Its currentSrc cannot show any of that, because Chrome keeps
    // the last address there once a page removes or empties the source (measured 2026-11-01).
    const withSrc = "[src]:not([src=\"\"])";
    const hasSource = (video: HTMLVideoElement): boolean => ((video.srcObject !== null) || video.matches(withSrc) ||
      (!video.hasAttribute("src") && (video.querySelector(":scope > source" + withSrc) !== null)));

    window.__prismcastSelectVideo = (type: string): HTMLVideoElement | null => {

      if(type !== "selectReadyVideo") {

        return document.querySelector("video");
      }

      const kept = chosen?.deref();
      const videos = Array.from(document.querySelectorAll("video"));
      const fresh = videos.find((v) => ((v !== kept) && (v.readyState >= 3) && !v.ended));

      // The choice is kept while it has a source, while no other video reads ready, or while it still reads ready itself, because removing a src starts no
      // load, so a video whose page removes its src mid-play reads ready on and gives way only once it reads below ready.
      if(kept?.isConnected && !kept.ended && (hasSource(kept) || !fresh || (kept.readyState >= 3))) {

        return (kept.readyState >= 3) ? kept : null;
      }

      chosen = fresh ? new WeakRef(fresh) : undefined;

      return fresh ?? videos.find((v) => (v.readyState >= 3)) ?? null;
    };
  }));
}

/**
 * Finds the appropriate context (frame or page) containing the video element. Some streaming sites embed their video player in an iframe, which creates a
 * separate document context. We need to find this iframe and operate within it to access the video element.
 *
 * The search process:
 * 1. If the profile doesn't need iframe handling, return the main page directly
 * 2. Wait for an iframe element to appear in the DOM
 * 3. Allow time for the iframe content to initialize (embedded players often load additional resources)
 * 4. Search through all frames to find one containing a video element
 * 5. Fall back to the main page if no iframe contains a video
 * @param page - The Puppeteer page object.
 * @param profile - The site profile indicating whether iframe handling is needed.
 * @param clock - The clock the iframe wait, the search's cadence and its window read; defaults to the system clock.
 * @returns The frame or page containing the video element.
 */
export async function findVideoContext(page: Page, profile: ResolvedSiteProfile, clock: Clock = systemClock): Promise<Frame | Page> {

  // For sites that don't use iframes (most common case), the video is directly in the main page document. Skip the iframe search.
  if(!profile.needsIframeHandling) {

    return page;
  }

  // Wait for an iframe element to appear in the page DOM. This ensures the site has created the embedded player container. The wait holds the video timeout on
  // the shared page wait, so it also ends at once with the stream or the page's close.
  await waitOnTunePage({ clock, describe: "an iframe on the page", page, ready: untilSelector(page, "iframe"), windowMs: CONFIG.streaming.videoTimeout });

  /* Poll for a video element to appear in any iframe, on the shared page wait: one scan of every frame is the read, the 200 ms cadence spaces the scans, and the
   * configured iframe delay is the wait's window. Complex embedded players (Brightcove, JW Player, etc.) load additional resources and scripts after the iframe
   * element appears, so the video may not be immediately available; a scan that finds one ends the wait straight away rather than waiting the window out. A scan
   * that meets a terminated stream answers "aborted", which ends the wait exactly as a hit does, and a wait that ends any other way - its window, the stream's
   * end or the page's close - finds nothing, so each falls through to the main-page fallback below.
   */
  let lastFrameCount = 0;
  let found: Frame | "aborted" | null = null;

  const read = async (): Promise<Frame | "aborted" | null> => {

    const pageFrames = page.frames();

    lastFrameCount = pageFrames.length;

    for(const frame of pageFrames) {

      // Skip the main frame since we're looking for video in iframes, not the main page.
      if(frame === page.mainFrame()) {

        continue;
      }

      try {

        // Check if this frame contains a video element. We use a short timeout (2 seconds) to prevent a single hanging frame from consuming the polling budget.
        // eslint-disable-next-line no-await-in-loop
        const hasVideo = await evaluateWithAbort(frame, (): boolean => {

          return !!document.querySelector("video");
        }, undefined, { clock, timeoutMs: 2000 });

        if(hasVideo) {

          return frame;
        }
      } catch(error) {

        // AbortError means stream was terminated - stop scanning immediately.
        if(error instanceof EvaluateAbortError) {

          return "aborted";
        }

        // Other errors (cross-origin, detached frame) - skip this frame and continue searching.
      }
    }

    return null;
  };

  try {

    found = await waitOnTunePage({ clock, describe: "a video in one of the page's frames", page,
      ready: untilRead({ cadenceMs: 200, clock, read, until: (scan): boolean => scan !== null }), windowMs: CONFIG.playback.iframeInitDelay });
  } catch {

    // The fallback below answers a search that ended without a video, whatever ended it.
  }

  if((found !== null) && (found !== "aborted")) {

    return found;
  }

  // No iframe contained a video, so fall back to the main page. This is a designed branch of the function's contract, not an error: it is reached transiently and
  // recoverably whenever the embedded player has not loaded yet - most commonly on a consent-gated site's first pass, where the player iframe is withheld until the
  // overlay handler accepts the consent and reloads. The authoritative failure signal, if the context genuinely has no playable video, is waitForVideoReady's
  // timeout downstream, which fails the tune or, on a first tune's first load, earns it its one reload; this fallback notice is therefore a DEBUG breadcrumb under
  // browser:video rather than a WARN that would cry wolf on every gated tune.
  LOG.debug("browser:video", "No iframe contained a video element; falling back to the main page context (searched %s frames).", Math.max(0, lastFrameCount - 1));

  // Check if the main page actually contains a video element.
  try {

    const mainPageHasVideo = await evaluateWithAbort(page, (): boolean => {

      return !!document.querySelector("video");
    });

    if(!mainPageHasVideo) {

      LOG.debug("browser:video", "Main page fallback: no video element found in the main page either.");
    }
  } catch(_error) {

    // Ignore evaluation errors - we'll return the page anyway and let the caller handle missing video. Also handles AbortError if stream is terminated.
  }

  return page;
}
