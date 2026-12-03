/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.ts: Video context and playback handling for PrismCast.
 */
import type { DocumentLoadBudget, Nullable, PlaybackWall, ResolvedSiteProfile, TuneResult, VideoSelectorType } from "../types/index.ts";
import type { ElementHandle, Frame, Page } from "puppeteer-core";
import { EvaluateAbortError, EvaluateTimeoutError, LOG, evaluateWithAbort, extractDomain, formatError, formatProseDuration, getStreamSignal, pollUntil, startTimer,
  timeoutSignal, withDisposingBound, withEvaluateBound } from "../utils/index.ts";
import { ProfilePickerError, passProfilePicker, watchForProfilePicker } from "./profilePicker.ts";
import { StreamLimitError, streamLimitShows, watchForStreamLimit } from "./streamLimit.ts";
import { classifyBlockedPage, isDeclaredMarkerRendered } from "./blockedPage.ts";
import { composeSignals, systemClock } from "homebridge-plugin-utils";
import { documentReloadCeilingMs, loadDocument, reloadDocument } from "./navigation.ts";
import { getProfilePicker, getServiceDisplayName, resolveSignInSubject } from "../config/services.ts";
import { getProviderForDomain, getProviderForSignIn, getStrategyNavigator, getStrategyPreparer, invalidateDirectUrl, resolveDirectUrl,
  selectChannel } from "./channelSelection.ts";
import { isPageGiveUp, isPageWaitError } from "./pageWait.ts";
import { readTuneLink, readTuneRefusal } from "./linkReading.ts";
import { untilRead, untilSelector, waitOnTunePage } from "./tuning/shared.ts";
import { CONFIG } from "../config/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { DeclaredProfilePicker } from "../config/services.ts";
import type { DocumentReadiness } from "./navigation.ts";
import type { EvaluateOptions } from "../utils/index.ts";
import type { OverlayPhase } from "./consent.ts";
import type { ProfilePickerOutcome } from "./profilePicker.ts";
import { TuneFailureError } from "./tuneFailure.ts";
import { getDomainConfig } from "../config/profiles.ts";
import { isChannelSelectionProfile } from "../types/index.ts";
import { recordSignInVerdict } from "./signInState.ts";
import { startOverlayHandling } from "./consent.ts";

/* These functions manage the video element lifecycle for streaming capture. The key challenges we solve:
 *
 * 1. Video context resolution: Video elements may be in the main page or nested inside iframes. Some streaming sites (like those using Brightcove or JW Player
 *    embedded via iframe) require searching through frames to find the video. We detect this based on the site profile's needsIframeHandling flag.
 *
 * 2. Video selection: Pages may have multiple video elements (ads, previews, main content). The selectReadyVideo strategy finds the video with readyState >= 3,
 *    which typically identifies the actively playing main content. The selectFirstVideo strategy simply takes the first video in DOM order.
 *
 * 3. Ready state detection: We wait for readyState >= 3 (HAVE_FUTURE_DATA) rather than readyState === 4 (HAVE_ENOUGH_DATA) because live streams continuously
 *    receive data and may never reach readyState 4. The >= 3 threshold indicates enough data is buffered to begin playback.
 *
 * 4. Fullscreen styling: To maximize capture quality, we apply CSS styles that make the video fill the entire viewport and raise it into the top layer, and for
 *    a video in a frame, style and raise each iframe element on the way up the same way in its parent's document, since a frame's viewport is its iframe
 *    element's box. PrismCast never asks the browser for native fullscreen: Chrome grants it only to a window with the keyboard focus, and the shared window
 *    rests minimized.
 *
 * 5. Volume enforcement: Some sites aggressively mute videos or lower volume. We enforce volume=1 and muted=false, and for particularly aggressive sites, we use
 *    Object.defineProperty to intercept and ignore attempts to change these values.
 *
 * 6. Recovery escalation: When playback stalls, we use increasingly aggressive recovery techniques:
 *    - Level 1: Basic play/unmute, fullscreen reapply - call play(), ensure audio is on, and reapply CSS-based fullscreen styling and dimensions.
 *    - Level 2: Reload source - reset video.src to empty, call load(), restore the original src, and let the player reinitialize.
 *    - Level 3: Full page navigation (handled in monitor.ts, not here).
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

/* These helper functions encapsulate common video element operations that are used in both initial setup and health monitoring. By centralizing these operations,
 * we ensure consistent behavior and reduce code duplication across the codebase.
 *
 * Video element selection uses a shared helper function (`__prismcastSelectVideo`) injected into the browser context via page.evaluateOnNewDocument(). This avoids
 * duplicating the selection logic in every evaluateWithAbort() call. The injection is registered in createPageWithCapture() (the single page creation point for
 * both initial setup and tab replacement) before the first navigation. It re-runs on all subsequent navigations (including L3 recovery), in the main frame and the
 * frames Puppeteer knows at attach, and a cross-site frame attached later can miss it. Each evaluate call references the pre-injected global rather than
 * re-declaring the pattern.
 *
 * checkVideoPresence() also reads every video element, for the count and the highest readyState, which no single selection gives, and asks the selection itself
 * whether a video is found, so presence and every other read agree on which video the stream has.
 *
 * - selectorType must be the first element of the args array passed to evaluateWithAbort.
 */

/**
 * Injects the shared video selector helper into the browser context. Called in createPageWithCapture() (setup.ts) after page creation and before navigation. The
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
 * Video state information returned by getVideoState(). Contains all properties needed to assess playback health.
 */
export interface VideoStateInfo {

  // Current playback position in seconds.
  currentTime: number;

  // Whether the video has ended.
  ended: boolean;

  // Whether the video has a media error.
  error: boolean;

  // Whether the video is muted.
  muted: boolean;

  // Network state (0=EMPTY, 1=IDLE, 2=LOADING, 3=NO_SOURCE).
  networkState: number;

  // Whether the video is paused.
  paused: boolean;

  // Ready state (0=NOTHING, 1=METADATA, 2=CURRENT_DATA, 3=FUTURE_DATA, 4=ENOUGH_DATA).
  readyState: number;

  // Intrinsic height of the video source in pixels. Reflects the provider's current ABR quality level. Zero when no video is loaded.
  videoHeight: number;

  // Intrinsic width of the video source in pixels. Reflects the provider's current ABR quality level. Zero when no video is loaded.
  videoWidth: number;

  // Current volume level (0-1).
  volume: number;
}

/**
 * Gets the current state of the video element for health monitoring. Returns null if no video element is found.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param options - The clock the read's bound arms on and how long that bound is. Omit the bound for the evaluate wrapper's default; a caller that already has
 *                  reason to suspect an unresponsive tab passes a shorter one, since it needs to tell a hung page from a live one rather than wait out a slow
 *                  answer.
 * @returns The video state or null if no video found.
 */
export async function getVideoState(context: Frame | Page, selectorType: VideoSelectorType, options: EvaluateOptions = {}): Promise<Nullable<VideoStateInfo>> {

  return evaluateWithAbort(context, (type: string): Nullable<VideoStateInfo> => {

    const video = window.__prismcastSelectVideo?.(type) ?? null;

    if(!video) {

      return null;
    }

    return {

      currentTime: video.currentTime,
      ended: video.ended,
      error: video.error !== null,
      muted: video.muted,
      networkState: video.networkState,
      paused: video.paused,
      readyState: video.readyState,
      videoHeight: video.videoHeight,
      videoWidth: video.videoWidth,
      volume: video.volume
    };
  }, [selectorType], options);
}

/**
 * Enforces volume settings on the video element. Sets muted to false and volume to 1. This is called periodically during health monitoring to counter sites that
 * aggressively mute videos.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 */
export async function enforceVideoVolume(context: Frame | Page, selectorType: VideoSelectorType): Promise<void> {

  await evaluateWithAbort(context, (type: string): void => {

    const video = window.__prismcastSelectVideo?.(type) ?? null;

    if(video) {

      video.muted = false;
      video.volume = 1;
    }
  }, [selectorType]);
}

/**
 * Mutes every video element currently on the page, silencing audio that does not belong to the channel being established. A multi-channel page auto-plays a
 * default livestream on load (Hulu's /live, for example), and with a capture pipeline already running that audio bleeds into the stream until channel selection
 * reaches the requested channel; a page reloaded to re-establish a channel meets the same default again. Two moments call for it: where a tune begins, and where
 * a re-establishment's playback initialization settles - the latter because playback establishment unmutes by a direct property write that an already-playing
 * element keeps until something mutes it again.
 *
 * Best-effort: a page with no video elements yet, or one in a transitional state, swallows the failure rather than failing the caller. The unmute that matters
 * happens naturally when startVideoPlayback() runs on the tuned channel.
 * @param page - The Puppeteer page object.
 */
export async function muteExistingVideos(page: Page): Promise<void> {

  try {

    await evaluateWithAbort(page, (): void => {

      for(const video of Array.from(document.querySelectorAll("video"))) {

        video.muted = true;
      }
    });
  } catch {

    // Best-effort. The page may still be loading, or there may be no video elements yet.
  }
}

/**
 * Suppresses audio on a browser page for native HLS streaming. Native mode fetches segments directly from the provider's CDN - the page's video element is not needed
 * for content delivery, but the page stays alive for token refresh. Without suppression, the video continues playing audibly on the local machine.
 *
 * Uses two complementary mechanisms: (1) an immediate evaluate() to mute all currently playing video elements, and (2) an evaluateOnNewDocument() prototype override
 * that intercepts future play() calls to mute before playback starts. The prototype override persists across page.goto() navigations on the same page, so token
 * refresh cycles are handled automatically. If the stream later falls back to capture mode (L3 recovery), tab replacement creates a fresh page without the override,
 * restoring normal audio capture.
 *
 * @param page - The Puppeteer page to suppress audio on.
 */
export async function suppressPageAudio(page: Page): Promise<void> {

  // Override HTMLMediaElement.prototype.play to mute before playback. This runs before site JavaScript on all future navigations (including token refresh via
  // page.goto), matching the pattern established in precaching.ts. The override persists on the same page instance - a new page created by tab replacement won't
  // inherit it.
  try {

    await withEvaluateBound(() => page.evaluateOnNewDocument((): void => {

      // eslint-disable-next-line @typescript-eslint/unbound-method -- Prototype interception: originalPlay is captured here and invoked with .call(this) below.
      const originalPlay = HTMLMediaElement.prototype.play;

      HTMLMediaElement.prototype.play = async function(this: HTMLMediaElement): Promise<void> {

        this.muted = true;

        return originalPlay.call(this);
      };
    }));
  } catch {

    // Best-effort, exactly like the immediate mute below. The page may be mid-navigation or tearing down as the stream switches to native delivery, and a failed
    // override must not abort the switch it accompanies. Future navigations on this page then play unmuted until the next suppression pass runs, which is
    // the cost the best-effort contract accepts.
  }

  // Mute any videos that are already playing. The prototype override only affects future play() calls, so existing playback needs a direct mute.
  try {

    await evaluateWithAbort(page, (): void => {

      for(const video of Array.from(document.querySelectorAll("video"))) {

        video.muted = true;
      }
    });
  } catch {

    // Best-effort. The page may be in a transient state during the native switch.
  }
}

/**
 * Validation result for checking if a video element exists and is accessible.
 */
export interface VideoValidationResult {

  // Whether a video element was found.
  found: boolean;

  // The video's readyState if found.
  readyState?: number;
}

/**
 * Validates that a video element exists and returns its ready state. Used after page navigation to verify recovery succeeded.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @returns Validation result indicating if video was found and its readyState.
 */
export async function validateVideoElement(context: Frame | Page, selectorType: VideoSelectorType): Promise<VideoValidationResult> {

  return evaluateWithAbort(context, (type: string): VideoValidationResult => {

    const video = window.__prismcastSelectVideo?.(type) ?? null;

    return video ? { found: true, readyState: video.readyState } : { found: false };
  }, [selectorType]);
}

/**
 * Result from checking video presence, distinguishing between "no video exists" and "video exists but not ready".
 */
export interface VideoPresenceResult {

  // Whether any video element exists in the DOM (regardless of readyState).
  anyVideoExists: boolean;

  // Maximum readyState among all video elements (or undefined if no videos exist).
  maxReadyState?: number;

  // Whether the profile's selection finds a video: for selectReadyVideo its kept or newly chosen video while that reads ready, or, when it keeps none and none
  // can be chosen, an ended video reading ready, answered unchosen; for selectFirstVideo any video. A document the selection was never injected into finds none.
  readyVideoFound: boolean;

  // Total number of video elements in the DOM.
  videoCount: number;
}

/**
 * Checks video presence in the context, returning detailed information about what videos exist and their states. This helps distinguish between:
 * - No video element exists at all (DOM issue, wrong context)
 * - Video elements exist but none are ready (buffering, still loading)
 * - Ready video exists (normal operation)
 *
 * This is useful when getVideoState returns null to determine if we should wait (video buffering) or escalate (no video at all).
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @returns Detailed presence information.
 */
export async function checkVideoPresence(context: Frame | Page, selectorType: VideoSelectorType): Promise<VideoPresenceResult> {

  return evaluateWithAbort(context, (type: string): VideoPresenceResult => {

    const videos = Array.from(document.querySelectorAll("video"));
    const videoCount = videos.length;

    if(videoCount === 0) {

      return { anyVideoExists: false, readyVideoFound: false, videoCount: 0 };
    }

    // Find the maximum readyState among all videos.
    const maxReadyState = Math.max(...videos.map((v) => v.readyState));

    // Whether the profile's selection finds a video, read through the selection itself so presence never counts a video the other reads would not act on.
    const readyVideoFound = (window.__prismcastSelectVideo?.(type) ?? null) !== null;

    return { anyVideoExists: true, maxReadyState, readyVideoFound, videoCount };
  }, [selectorType]);
}

/**
 * Reloads the video source to force the player to reinitialize. A video with a src attribute has it emptied, load() resets the player state and the attribute goes
 * back as written; load() then restarts the player, which is all a video with no src attribute needs, because load() selects again from its source children or
 * source object and no attribute write reaches the page. This is more disruptive than seeking but can fix players stuck in error states or with corrupted
 * internal state. The video it resets is the one the profile's selection chose, and the wait after the reload reads that selection
 * (readReloadedReadyState): the reset happens inside this one evaluate, so a video playing from its src, its source children or a source object keeps
 * that source through the reset and no read finds it without one, and on a profile that selects a ready video the selection keeps the reset video, answering
 * none while it reads below ready, even with another video on the page still ready. A video with no source left to restore, one whose page removed its src,
 * reads below ready with no source after the reset, so on that profile it gives way to another video reading ready, and the wait reads that video.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 */
export async function reloadVideoSource(context: Frame | Page, selectorType: VideoSelectorType): Promise<void> {

  await evaluateWithAbort(context, (type: string): void => {

    const video = window.__prismcastSelectVideo?.(type) ?? null;

    if(video) {

      const source = video.getAttribute("src");

      if(source !== null) {

        video.src = "";
        video.load();
        video.setAttribute("src", source);
      }

      video.load();
    }
  }, [selectorType]);
}

// How often the wait after a source reload reads the reloaded video's ready state.
const SOURCE_RELOAD_CADENCE_MS = 100;

/**
 * Reads the ready state of the video the profile's selection finds after a source reload: the first video on a profile that selects the first one, and on a
 * profile that selects a ready video the reset choice, which the selection answers as none until it reads ready again, or, for a choice with no source left to
 * restore, the video reading ready it gave way to.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param options - The clock the read's bound arms on and how long the bound is.
 * @returns The selected video's readyState, or -1 when the selection finds none.
 */
async function readReloadedReadyState(context: Frame | Page, selectorType: VideoSelectorType, options: EvaluateOptions): Promise<number> {

  return evaluateWithAbort(context, (type: string): number => window.__prismcastSelectVideo?.(type)?.readyState ?? -1, [selectorType], options);
}

/**
 * Starts video playback by ensuring the video is unmuted, at full volume, and playing. This combines volume enforcement with play() initiation for efficient single
 * round-trip execution in the browser context.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 */
export async function startVideoPlayback(context: Frame | Page, selectorType: VideoSelectorType): Promise<void> {

  await evaluateWithAbort(context, (type: string): void => {

    const video = window.__prismcastSelectVideo?.(type) ?? null;

    if(video) {

      // Ensure audio is enabled. Some sites mute videos by default or in response to various events.
      video.muted = false;
      video.volume = 1;

      // Call play() if the video is paused. The catch handles cases where autoplay is blocked (though our Chrome flags should prevent this).
      if(video.paused) {

        video.play().catch((): void => {

          // Ignore play errors - the monitor will retry if playback doesn't resume.
        });
      }
    }
  }, [selectorType]);
}

/**
 * Answers where a profile's plain loads and reloads end: at the main frame's DOMContentLoaded and a bounded network settle for a profile that waits for network
 * idle, and at the load event for every other.
 * @param profile - The site profile whose wait preference decides.
 * @returns The readiness its loads end at.
 */
function documentReadinessOf(profile: ResolvedSiteProfile): DocumentReadiness {

  return profile.waitForNetworkIdle ? "networkIdle" : "load";
}

/**
 * Puts the page on the given URL the way the profile's strategy enters its site: through the strategy's own navigator when its provider declares one, and
 * otherwise through a plain document load at the readiness the profile's wait preference names. Every navigation on the tune path, the re-establishment path,
 * and the recovery route comes through here, which is what lets a provider that owns its route onto its site take over that route without any caller knowing.
 * The page is prepared for the strategy first, whichever route it then takes, so an install the strategy's pages need is in place before the document loads.
 * A caller's budget reaches whichever route the page takes: the plain load, or the navigator, which hands it to the loads its route issues.
 * @param page - The Puppeteer page object.
 * @param url - The URL to navigate to.
 * @param profile - The site profile whose strategy and wait preference select the route.
 * @param budget - The load's ceiling and clock, which default as loadDocument defaults them.
 */
export async function navigateToPage(page: Page, url: string, profile: ResolvedSiteProfile, budget: DocumentLoadBudget = {}): Promise<void> {

  await getStrategyPreparer(profile)?.(page);

  const navigate = getStrategyNavigator(profile);

  if(navigate) {

    await navigate(page, url, budget);

    return;
  }

  await loadDocument(page, url, { ...budget, readiness: documentReadinessOf(profile) });
}

/**
 * Reloads the current page, mirroring navigateToPage's route. Every reload a tune runs goes through this one mechanism. An accepted embedded-player consent gate
 * only creates the player iframe on a fresh load, so a reload re-renders the page with consent persisted and the video resolves on the second pass. A first
 * tune whose player's own first load failed - its first manifest refused, or its readiness wait lapsed on a page that classifies as unknown - loads the page
 * again carrying the state the failed load set, which is what lets such a player resolve its stream on the second load. A guide that never rendered is cured
 * the same way: the reload is what gives channel selection a fresh surface to read. A strategy that owns its route re-enters at the page's current URL through
 * that route rather than reloading it, so the reload lands wherever the strategy would have put the page. The page is prepared for the strategy first, as a
 * navigation prepares it, so the reloaded document meets the same installs.
 *
 * Whichever route the reload takes, it runs inside documentReloadCeilingMs() on the tune's clock, the ceiling the first tune's reload forecast reads: the plain
 * reload waits under it, and a strategy's navigator is handed it as the budget its route runs inside, a pass over a profile selection screen the route meets
 * aside, whose polls hold ceilings of their own. A reload that gives up, its own wait's give-up or a route's lapse carrying one, warns and the tune goes on with
 * the page as it stands, because the player may already be present on a page that never finished reloading; every other failure propagates.
 * @param page - The Puppeteer page object.
 * @param profile - The site profile, whose strategy and waitForNetworkIdle flag select the reload route and its readiness.
 * @param clock - The tune's clock, which the reload's waits run on.
 */
async function reloadPage(page: Page, profile: ResolvedSiteProfile, clock: Clock): Promise<void> {

  await getStrategyPreparer(profile)?.(page);

  const navigate = getStrategyNavigator(profile);

  try {

    await (navigate ? navigate(page, page.url(), { ceilingMs: documentReloadCeilingMs(), clock }) :
      reloadDocument(page, { clock, readiness: documentReadinessOf(profile) }));
  } catch(error) {

    if(!isPageGiveUp(error)) {

      throw error;
    }

    LOG.warn("Page reload stopped waiting: %s.", formatError(error));
  }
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

/**
 * A readiness wait's lapse: the rejection the wait throws, the timeout it waited and the phrase naming the phase that lapsed.
 */
interface VideoReadyLapse {

  /** The rejection the wait throws once it has handed the lapse over, so a caller can tell this lapse's rejection from any other. */
  readonly error: unknown;

  /** The phrase naming the phase that lapsed. */
  readonly phrase: string;

  /** The timeout the wait waited, in milliseconds. */
  readonly timeoutMs: number;
}

/**
 * Options for waitForVideoReady().
 */
interface WaitForVideoReadyOptions {

  /** The clock the wait's one deadline is measured on. Defaults to the system clock. */
  readonly clock?: Clock;

  /** Takes the wait's lapse in place of the readiness warning, so a caller that may answer the lapse with a reload writes the one line its answer calls for. The
   * state's debug line stays in the wait. Absent, the wait writes the readiness warning itself.
   */
  readonly onLapse?: (lapse: VideoReadyLapse) => void;

  /** An abort signal; when aborted the wait is abandoned without emitting the timeout warning, so the caller can supersede it after accepting an embedded-player
   * consent gate that triggers a reload. It is read again once the wait has read the video's state, so a wait superseded during that read records nothing.
   */
  readonly signal?: AbortSignal;
}

/**
 * Answers the page that holds a video context: the page itself, or a frame's own page, which a wait on the frame watches for progress and for the page's close.
 * @param context - The frame or page.
 * @returns The page.
 */
function pageOf(context: Frame | Page): Page {

  return ("page" in context) ? context.page() : context;
}

/**
 * Writes the readiness warning for a wait's lapse, the one place its words live, so a wait and a caller it handed its lapse to write the same line.
 * @param lapse - The lapse, its timeout and the phrase naming the phase that lapsed.
 */
function warnVideoNotReady(lapse: VideoReadyLapse): void {

  LOG.warn("The video did not become playable within %s: %s.", formatProseDuration(lapse.timeoutMs), lapse.phrase);
}

/**
 * Waits for the video element to reach a ready state indicating it has loaded enough data to begin playback. We use readyState >= 3 (HAVE_FUTURE_DATA) as the
 * threshold because:
 *
 * - readyState 0 (HAVE_NOTHING): No data available
 * - readyState 1 (HAVE_METADATA): Duration and dimensions known, but no media data
 * - readyState 2 (HAVE_CURRENT_DATA): Data for current position available, but not enough for playback
 * - readyState 3 (HAVE_FUTURE_DATA): Enough data for current position plus at least a little ahead
 * - readyState 4 (HAVE_ENOUGH_DATA): Enough data to play through without buffering (for known-length media)
 *
 * Live streams continuously receive data and may never reach readyState 4, so we use >= 3 as the threshold. The health monitor handles any subsequent buffering
 * or playback issues.
 *
 * One deadline bounds the whole wait: the element wait and the playable wait share the one timeout, the playable wait taking whatever the element wait left of
 * it, so a wait lapses within the timeout it names whichever phase lapses. Each phase runs on the shared page wait, whose give-up at the deadline is the lapse.
 * The warning fires once, naming the phase that lapsed, and only for that give-up, or, when the caller passes onLapse, the lapse is handed to it in the
 * warning's place. A closed page or a destroyed context rejects a wait with its own error, which is the normal end of a tune its owner abandoned, a stream that
 * ended ends a wait with its own reason, and the evaluate bound's abort and timeout reject the read between the waits, for a stream that ended or a page that
 * stopped answering; each rethrows with nothing logged, and a wait its signal superseded, before its state read or during it, rethrows with nothing logged or
 * handed over.
 * @param context - The frame or page containing the video element.
 * @param profile - The site profile with video selection preferences.
 * @param options - The clock the deadline is measured on, an optional taker of the lapse and an optional abort signal (see WaitForVideoReadyOptions).
 */
export async function waitForVideoReady(context: Frame | Page, profile: ResolvedSiteProfile, options: WaitForVideoReadyOptions = {}): Promise<void> {

  const { clock = systemClock, onLapse, signal } = options;

  // Use the per-domain video timeout if configured, otherwise fall back to the global default.
  const timeout = profile.videoTimeout ?? CONFIG.streaming.videoTimeout;

  /* The time left of the one deadline, read as each wait is issued. Each wait holds that time as its window on the shared page wait, which watches the page that
   * holds the context, so it also ends at once with the stream or the page's close; a frame that detaches closes no page, and its wait rejects with the frame's
   * own error.
   */
  const elapsed = startTimer(clock);
  const remaining = (): number => Math.max(0, timeout - elapsed());
  const page = pageOf(context);

  // The phase a lapse belongs to, for the warning: the element wait's until it resolves, the playable wait's from then on.
  let phrase = "no video player appeared on the page";

  try {

    // First, wait for any video element to appear in the DOM. This catches cases where the video element is created dynamically by JavaScript. The optional abort
    // signal lets a caller abandon the wait cleanly - used when an embedded-player consent gate is accepted and the page is about to be reloaded.
    await waitOnTunePage({ clock, describe: "a video player on the page", page, ready: untilSelector(context, "video"), signal, windowMs: remaining() });

    phrase = "the video player appeared but never buffered enough to play";

    // Scroll the video into view to satisfy Chrome's Intersection Observer autoplay policy. Chrome suppresses autoplay for offscreen videos, preventing them from
    // buffering and reaching readyState >= 3. Scrolling the video into the viewport unblocks autoplay. This is a no-op when the video is already visible.
    const postScrollState = await evaluateWithAbort(context, (): string => {

      const video = document.querySelector("video");

      if(!video) {

        return "no video element";
      }

      video.scrollIntoView({ behavior: "instant", block: "center" });

      // Each source the selection reads, the src attribute as written so an absent one and an empty one read apart, a source child by the selector the selection
      // tests, and the address the video last loaded on its own, since it outlasts a source the page removes.
      const clip = (text: string): string => (text.length > 60) ? (text.slice(0, 60) + "...") : text;
      const src = video.getAttribute("src");

      return "readyState=" + String(video.readyState) + ", paused=" + String(video.paused) + ", muted=" + String(video.muted) +
        ", " + String(video.videoWidth) + "x" + String(video.videoHeight) + ", src=" + ((src === null) ? "absent" : ("\"" + clip(src) + "\"")) +
        ", sourceChild=" + String(video.querySelector(":scope > source[src]:not([src=\"\"])") !== null) + ", srcObject=" + String(video.srcObject !== null) +
        ", currentSrc=\"" + clip(video.currentSrc) + "\"";
    }, undefined, { clock });

    LOG.debug("browser:video", "Video state after scroll: %s.", postScrollState);

    if(profile.selectReadyVideo) {

      // For sites with multiple video elements, wait for the profile's selection to find a video. One that reads ready to play and has not ended becomes the
      // document's choice, the video every later read keeps to; with none such, an ended video reading ready ends the wait too, answered unchosen.
      await waitOnTunePage({ clock, describe: "a playable video", page, ready: async (slice): Promise<unknown> => context.waitForFunction(
        (type: string): boolean => (window.__prismcastSelectVideo?.(type) ?? null) !== null,
        { signal: slice.signal, timeout: 0 },
        buildVideoSelectorType(profile)
      ), signal, windowMs: remaining() });
    } else {

      // For standard sites with a single video, wait for that specific video to reach readyState >= 3.
      await waitOnTunePage({ clock, describe: "a playable video", page, ready: async (slice): Promise<unknown> => context.waitForFunction(
        (): boolean => {

          const video = document.querySelector("video");

          return !!video && (video.readyState >= 3);
        },
        { signal: slice.signal, timeout: 0 }
      ), signal, windowMs: remaining() });
    }
  } catch(error) {

    // An aborted wait is not a genuine readiness failure - the caller deliberately abandoned it (for example, after accepting an embedded-player consent gate that
    // triggers a reload). Rethrow without the misleading timeout diagnostics so it can be ignored upstream.
    if(signal?.aborted) {

      throw error;
    }

    // Only a lapsed deadline, the page wait's give-up, is a readiness failure. A closed page or a destroyed context rejects the waits with its own error, the
    // normal end of a tune whose page its owner closed, a stream that ended ends them with its own reason, and the evaluate bound's abort or timeout rejects the
    // read between them for a stream that ended or a page that stopped answering, so each rethrows raw with no warning beside it.
    if(!isPageWaitError(error)) {

      throw error;
    }

    // Capture the video element's state at the moment of timeout to aid diagnosis.
    const timeoutState = await evaluateWithAbort(context, (): string => {

      const videos = document.querySelectorAll("video");

      if(videos.length === 0) {

        return "no video elements in DOM";
      }

      // The same sources as the state after the scroll, for each video.
      const clip = (text: string): string => (text.length > 60) ? (text.slice(0, 60) + "...") : text;

      return Array.from(videos).map((v, i) => {

        const src = v.getAttribute("src");

        return "[" + String(i) + "] readyState=" + String(v.readyState) + ", paused=" + String(v.paused) + ", muted=" + String(v.muted) +
          ", " + String(v.videoWidth) + "x" + String(v.videoHeight) + ", src=" + ((src === null) ? "absent" : ("\"" + clip(src) + "\"")) +
          ", sourceChild=" + String(v.querySelector(":scope > source[src]:not([src=\"\"])") !== null) + ", srcObject=" + String(v.srcObject !== null) +
          ", currentSrc=\"" + clip(v.currentSrc) + "\"";
      }).join("; ");
    }, undefined, { clock }).catch((): string => "unable to query video state");

    // A wait its caller superseded while the state read ran is abandoned as one superseded before it is, so it records nothing and warns nothing.
    if(signal?.aborted) {

      throw error;
    }

    const lapse: VideoReadyLapse = { error, phrase, timeoutMs: timeout };

    if(onLapse) {

      onLapse(lapse);
    } else {

      warnVideoNotReady(lapse);
    }

    LOG.debug("browser:video", "Video state at timeout: %s.", timeoutState);

    throw error;
  }
}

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

/**
 * Locks the volume properties on the video element to prevent the site's JavaScript from muting our stream. Some sites (like France24) aggressively mute videos
 * or lower volume in response to various events. They may reset volume on play, on focus, on visibility change, or on a timer.
 *
 * This function uses Object.defineProperty to hold the element unmuted at full volume. Installing the lock writes that state through the element's own accessors,
 * because a player can mute the video between PrismCast's unmute and the lock, and every later write, the site's and PrismCast's alike, lands on that state
 * again. The overrides read the element's real state rather than a fixed answer, so the playback monitor sees what the capture hears. The property descriptors
 * are set to configurable: true so the browser can still access the underlying values for playback.
 *
 * The function is safe to call more than once - a __volumeLocked flag on the video element prevents applying the lock multiple times.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 */
export async function lockVolumeProperties(context: Frame | Page, selectorType: VideoSelectorType): Promise<void> {

  try {

    await evaluateWithAbort(context, (type: string): void => {

      const video = window.__prismcastSelectVideo?.(type) ?? null;

      // Skip if no video found or already locked. The __volumeLocked flag prevents applying the lock multiple times, which would cause issues with the
      // property descriptors.
      if(!video || (video as HTMLVideoElement & { __volumeLocked?: boolean }).__volumeLocked) {

        return;
      }

      // The element's own accessors, which the overrides below read and write through.
      const muted = Object.getOwnPropertyDescriptor(window.HTMLMediaElement.prototype, "muted");
      const volume = Object.getOwnPropertyDescriptor(window.HTMLMediaElement.prototype, "volume");

      // Writes the locked state, unmuted at full volume, onto the element itself.
      const hold = (): void => {

        muted?.set?.call(video, false);
        volume?.set?.call(video, 1);
      };

      // The install writes the locked state at once, because a player that muted the video before the lock ran would otherwise stay muted behind it.
      hold();

      // Override the muted property so every write, a mute included, lands on the locked state, while a read answers the element's real state.
      Object.defineProperty(video, "muted", {

        configurable: true,
        get: function(): boolean {

          return Boolean(muted?.get?.call(video));
        },
        set: function(): void {

          hold();
        }
      });

      // Override the volume property the same way, so every volume change lands on full volume.
      Object.defineProperty(video, "volume", {

        configurable: true,
        get: function(): number {

          return Number(volume?.get?.call(video));
        },
        set: function(): void {

          hold();
        }
      });

      // Mark the video as locked to prevent re-applying the lock.
      (video as HTMLVideoElement & { __volumeLocked?: boolean }).__volumeLocked = true;
    }, [selectorType]);

    LOG.debug("browser:video", "Volume properties locked successfully.");
  } catch(error) {

    // Volume locking is not critical to stream function - log a warning but don't fail the operation. Also handles AbortError if stream is terminated.
    LOG.warn("Could not lock volume properties: %s.", formatError(error));
  }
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

/**
 * Options for ensurePlayback() that control recovery behavior.
 */
interface EnsurePlaybackOptions {

  /** The clock the source-reload wait and its reads' bounds run on, and the one the fullscreen ladder below it is handed. Defaults to the system clock. */
  readonly clock?: Clock;

  /** The escalation level (1-2). Level 1 is basic play/unmute recovery. Level 2 adds video source reload. Defaults to 1. */
  readonly recoveryLevel?: number;
}

/**
 * Ensures the video is playing with proper audio settings. This is the core playback function that handles both initial setup and recovery from stalls. It is
 * safe to call more than once without adverse effects.
 *
 * Recovery escalation levels (higher levels include all lower-level actions):
 *
 * LEVEL 1 - Basic recovery (default):
 * - Set muted=false and volume=1
 * - Call play() if video is paused
 * - Ensure fullscreen with CSS styling, the profile's fullscreen button, and dimension verification
 * - Lock volume properties if profile requires it
 *
 * LEVEL 2 - Reload video source:
 * - All level 1 actions, plus:
 * - Reset video.src to empty, call load()
 * - Restore original src, call load() again
 * - Wait for the reloaded video to be ready to play, for at most the Source Reload Delay setting
 * - This forces the player to completely reinitialize, fixing stuck players
 *
 * Level 3 (full page navigation) is handled by the playback monitor, not this function. A stream that stops while a step runs ends the recovery after the step it
 * lands in, so no later step reaches the page. The fullscreen step's pauses take no signal, so a stop inside that step lets the rest of that step reach the page.
 * @param page - The Puppeteer page object.
 * @param context - The frame or page containing the video element.
 * @param profile - The site profile containing all behavior flags.
 * @param options - Optional recovery configuration. Omit for an initial tune, which runs level 1.
 */
export async function ensurePlayback(
  page: Page,
  context: Frame | Page,
  profile: ResolvedSiteProfile,
  options?: EnsurePlaybackOptions
): Promise<void> {

  const clock = options?.clock ?? systemClock;
  const selectorType = buildVideoSelectorType(profile);
  const level = options?.recoveryLevel ?? 1;

  // The recovery's stream signal, read once before its first call into the page. Termination aborts the signal and then unregisters it, so a step looking it up
  // after the stream ended would find nothing registered and reach the page as though the stream were live; the signal held from here still reads as aborted.
  const streamSignal = getStreamSignal();

  // LEVEL 2: Reload video source. This forces the player to completely reinitialize through a fresh load. This can fix players stuck in error states or with corrupted
  // internal state.
  if(level >= 2) {

    try {

      await reloadVideoSource(context, selectorType);

      /* Wait for the reloaded video to buffer enough to play (readyState 3, HAVE_FUTURE_DATA) before playback restarts and the monitor's grace begins, for at
       * most the Source Reload Delay setting. A read that fails counts as not ready, so a video that never readies goes on at the setting's figure. The bound
       * is a signal beside the poll's ceiling because the poll checks its ceiling only after a read, so a figure off the cadence would otherwise run on to the
       * read after it. The poll waits out a read it has started, so each read is bounded by the time the bound has left, on the same clock...a read a hung page
       * never answers ends at the figure rather than at the evaluate's own default bound. The poll's signal carries the stream's beside the bound, so a stop
       * ends the wait at once.
       */
      const reloadWaitMs = CONFIG.playback.sourceReloadDelay;
      const bound = timeoutSignal(reloadWaitMs, { clock });
      const elapsed = startTimer(clock);

      try {

        await pollUntil({ cadenceMs: SOURCE_RELOAD_CADENCE_MS, ceilingMs: reloadWaitMs, clock,
          read: async (): Promise<number> => readReloadedReadyState(context, selectorType, { clock, timeoutMs: Math.max(0, reloadWaitMs - elapsed()) })
            .catch((): number => -1),
          signal: composeSignals(streamSignal, bound.signal), until: (readyState): boolean => (readyState >= 3) });
      } finally {

        bound.cancel();
      }
    } catch(_error) {

      // Source reload errors are non-fatal - we continue with basic recovery actions.
    }

    // A stop during the reload or the wait ends the recovery here, because both are swallowed above and the play recovery would otherwise reach the page.
    if(streamSignal?.aborted) {

      return;
    }
  }

  // LEVEL 1: Basic play/unmute recovery. This is the minimum recovery action - ensure the video is playing with audio enabled. We do this before fullscreen so
  // the video is playing when we verify dimensions.
  try {

    await startVideoPlayback(context, selectorType);
  } catch(_error) {

    // Basic recovery errors are non-fatal - we continue with other actions.
  }

  // A stop during a level-1 step ends the recovery before the next one reaches the page.
  if(streamSignal?.aborted) {

    return;
  }

  // Ensure fullscreen with verification and retry. This clicks the profile's fullscreen button when it has one, applies the CSS styling that raises the video above
  // the page, verifies the video fills the viewport, and retries, escalating to important priority if needed.
  await ensureFullscreen(page, context, profile, selectorType, clock);

  if(streamSignal?.aborted) {

    return;
  }

  // Apply volume locking if the profile requires it. This prevents the site from muting the video after we've set volume.
  if(profile.lockVolumeProperties) {

    await lockVolumeProperties(context, selectorType);
  }
}

/* VideoTuneDeps is the set of cross-module tune collaborators initializePlayback and its failure-path diagnosis compose on: channel selection, the overlay-handling
 * poll and the provider lookup by domain on the main path, plus the sign-in subject resolver, the provider lookup by sign-in record, the domain configuration
 * lookup and the blocked-page classifier on the failure path. It is injected as a default parameter so a test can substitute stubs at the same injection point -
 * no loader mock - while production uses the real defaultVideoTuneDeps. The default is a shared module const, allocated once at load, because initializePlayback
 * is on the streaming hot path (every stream start and every recovery tune) and a per-call deps object would allocate on each tune. It is cycle-safe: none of
 * channelSelection/consent/blockedPage/profiles/services import video.ts, and every member is a hoisted function declaration, so the const's references resolve
 * at load with no temporal-dead-zone hazard. recordSignInVerdict stays a direct import - it is not a substituted collaborator (the test asserts the real sign-in
 * state). This is the collaborator-injection form of the library's Clock port.
 */
export interface VideoTuneDeps {

  readonly classifyBlockedPage: typeof classifyBlockedPage;

  /* The clock every timer, cadence and bound the tune and its failure-path diagnosis arm runs on. Production wires the system clock; a test wires a virtual clock
   * and drives the whole tune timeline from one advance rather than from a timer mock per module.
   */
  readonly clock: Clock;
  readonly getDomainConfig: typeof getDomainConfig;
  readonly getProviderForDomain: typeof getProviderForDomain;
  readonly getProviderForSignIn: typeof getProviderForSignIn;
  readonly resolveSignInSubject: typeof resolveSignInSubject;
  readonly selectChannel: typeof selectChannel;
  readonly startOverlayHandling: typeof startOverlayHandling;
}

const defaultVideoTuneDeps: VideoTuneDeps = { classifyBlockedPage, clock: systemClock, getDomainConfig, getProviderForDomain, getProviderForSignIn, resolveSignInSubject,
  selectChannel, startOverlayHandling };

// The phrase that follows a channel website's name when its TV provider refused the tuned channel with its own denial: the site is linked, and the TV provider's
// plan does not include the channel.
const PLAN_REFUSAL_PHRASE = "is linked, but your TV provider's plan doesn't include this channel";

/**
 * Answers a refusal stated for a tune's channel, a playback wall's or the TV provider plan's: one warning, and the error that carries the phrase, each naming the
 * service the phrase follows.
 * @param name - The service's name, as the phrase follows it.
 * @param phrase - The phrase that states the refusal.
 * @returns The refused tune's error.
 */
function refuseTune(name: string, phrase: string): TuneFailureError {

  LOG.warn("The tune failed because %s %s.", name, phrase);

  return new TuneFailureError({ kind: "refused", phrase }, "Tune failed: " + name + " " + phrase + ".");
}

/**
 * Classifies the still-open page of a failed tune, which holds the evidence of why the tune failed, into the error that should replace the failure. A confirmed
 * authentication wall on an address PrismCast knows - a provider's, or a site no provider owns whose domain a domain configuration carries, such as a channel website -
 * marks the address's sign-in subject needs-sign-in and answers an actionable error naming the provider or the site, which the login alert then lists; a wall on an
 * ad-hoc or unknown domain answers its error naming the domain and marks nothing, since no login alert row or login icon would read the mark and nothing would clear it;
 * a consent overlay answers the standing detect-and-guide text; anything unrecognized - including a classification that outruns its own time budget - answers null, which
 * leaves the failure as it stands. The classification is apart from the throw because a first tune's lapsed wait reads it before deciding whether an unrecognized page
 * earns a reload.
 *
 * A playback wall the provider declares is read first, ahead of the blocked-page classification. The wall is the provider's own statement of why a signed-in
 * viewer's channel does not play, so a shown wall answers its reason and marks nothing, while the rest of such a page can carry what the classifier reads as a
 * sign-in form, as a shown PIN prompt is. A wall shows only once a tune has switched to its channel, so it is read here rather than by the
 * classifier, which the discovery walks and the session renewal read as well.
 *
 * A channel website's TV provider refusing the tuned channel is read next, as a playback wall is, ahead of the link read and the classification: the site's own
 * answer says it is linked and that its TV provider's plan does not include the channel, so the answer is the plan's refusal, which marks nothing, records no
 * verdict and writes no link entry, and the link control such a page can still show is never read as the site needing its link. It is read only where the tune
 * reads the site's link, on a page still open, from the latest authorize answer that arrived after the instant the tune hands, the end of its channel
 * selection, since an answer before then authorizes whatever channel the page played first. Only the TV provider's own denial counts, since no other refusal
 * says the plan is why.
 *
 * Each answer is a TuneFailureError whose reason names what the page showed, so a caller judging the failure reads the reason and the message stays the sentence
 * the client and the log read.
 *
 * A stream limit screen the provider declares is read ahead of everything else and answers a StreamLimitError, marking nothing and warning nothing: the screen
 * says the account plays as many streams as the service allows, which no sign-in or wall describes, and the setup that reads the error writes the one line the
 * failure takes.
 * A failed tune of a channel website's site source asks the classification to read the page for the site's TV provider link, and a link wall it finds marks the
 * site carrying the link's kind, which the classification hands on beside the ask. A tune whose own network reading of the site's answers confirmed the link
 * asks for no link read, and a link wall the page read finds after the reading came to confirm the link answers nothing, since the site has said it is linked
 * whatever its page still shows. The link is read only where the requested address resolves to a site, so no sign-in record is marked carrying its kind.
 * @param page - The Puppeteer page object, still open at the point of failure.
 * @param requestedUrl - The URL this tune navigated to; its sign-in subject selects the provider and receives any needs-sign-in mark, the URL itself selects a
 *   site's domain configuration and names the site, and its registrable domain names a site PrismCast does not know.
 * @param providerLinkWall - Whether the classification reads the page for a TV provider link, true for a stream's establishment tune of a source on a channel
 *   website whose sign-in subject is a site and false for every other tune.
 * @param deps - The injected tune collaborators that resolve the sign-in subject, the provider and the domain configuration and classify the blocked page.
 * @param refusalAfter - The tune clock's monotonic reading after which an authorize answer can carry the plan's refusal: its reading as the tune's channel
 *   selection reached the channel; absent for a tune that ran no selection, whose watch has read every answer since before its navigation; and null where no refusal is
 *   read, as for the failure of a selection itself, which comes before any selection ended.
 * @returns The actionable error for a stream limit screen, a playback wall, the plan's refusal of a channel, a sign-in wall or a consent overlay, or null for an
 *   unrecognized page and for a link wall on a site whose own answer confirmed its link.
 */
export async function classifyBlockedTune(page: Page, requestedUrl: string, providerLinkWall: boolean,
  deps: VideoTuneDeps, refusalAfter?: Nullable<number>): Promise<Nullable<StreamLimitError | TuneFailureError>> {

  const domain = extractDomain(requestedUrl);

  /* The URL's sign-in subject is resolved once, and the provider is the one whose module names the subject's record, when one is registered, so the limit
   * screen and the walls read, the name logged and the mark filed all agree. The wall the provider's sign-in record declares (when defined) sharpens the
   * classification, and a provider match, or else a site's domain configuration, authorizes the needs-sign-in mark below.
   */
  const subject = deps.resolveSignInSubject(requestedUrl);
  const provider = (subject.kind === "signIn") ? deps.getProviderForSignIn(subject.id) : undefined;
  const limitScreen = provider?.streamLimit?.screenText;

  if(provider && (limitScreen !== undefined) && (await streamLimitShows(page, limitScreen, deps.clock))) {

    return new StreamLimitError(provider.label);
  }

  /* The provider's playback walls, read in declared order with one declared-marker read each, the first wall shown answering. A read that fails ends the wall
   * reads, since a page that could not answer one read is no likelier to answer the next, and the classification goes on as it would have, so a hung renderer
   * costs the wall reads one bound however many walls the provider declares.
   */
  const readWalls = async (): Promise<Nullable<PlaybackWall>> => {

    for(const wall of provider?.playbackWalls ?? []) {

      // eslint-disable-next-line no-await-in-loop
      if(await isDeclaredMarkerRendered(page, [wall.selector], deps.clock)) {

        return wall;
      }
    }

    return null;
  };

  const wall = await readWalls().catch((): null => null);

  if(wall && provider) {

    return refuseTune(provider.label, wall.reason);
  }

  // The plan's refusal answers only on a page still open, because a tune whose page closed under it failed for that close, whatever the site answered before it.
  if(providerLinkWall && (subject.kind === "site") && (refusalAfter !== null) && readTuneRefusal(page, refusalAfter) && !page.isClosed()) {

    return refuseTune(getServiceDisplayName(requestedUrl), PLAN_REFUSAL_PHRASE);
  }

  /* A linked page can keep its TV provider link control in view, so a tune whose own network reading of the site's answers confirmed the link reads the page for
   * no link wall. The reading is read twice, each time as it stands at that moment, since the classification runs inside the playback initialization while the
   * tune's watch still reads: here, so a confirmed tune reads no link at all, and again once the page read has found a link wall, because the classifier's
   * reads can take its whole bound and a confirming answer whose body the watch finishes reading meanwhile is one the first read could not see. The link is
   * read only where the address the tune requested resolves to a site, the one subject a mark carrying the link's kind belongs to. classifyBlockedPage is
   * never-throwing and self-bounded, so the call needs no timeout wrapper and no fallback catch: a timed-out or unreadable page classifies unknown internally,
   * and the original failure stands.
   */
  const linkWall = providerLinkWall && (subject.kind === "site") && (readTuneLink(page)?.verdict !== "confirmed");
  const classification = await deps.classifyBlockedPage(page, { clock: deps.clock, indicators: provider?.signIn.wall, providerLinkWall: linkWall, requestedUrl });

  switch(classification.kind) {

    case "authWall": {

      // A link wall on a site whose own answer has confirmed the link since the first read answers nothing, on a domain PrismCast knows and on one it does not
      // alike, so the original failure stands with no mark, no warning and no needs-login error.
      if(classification.providerLink && (readTuneLink(page)?.verdict === "confirmed")) {

        return null;
      }

      /* A wall on a domain PrismCast knows is marked before the error is answered, so the stream setup layer reads the needs-sign-in state while composing the
       * client-visible message for this very failure. A provider is named by its sign-in record's name; a site no provider owns, whose domain a domain
       * configuration carries, by the name the service list gives it, and the login alert lists that site by the mark.
       */
      const known = provider?.signIn.name ?? ((deps.getDomainConfig(requestedUrl) === undefined) ? null : getServiceDisplayName(requestedUrl));

      if(known !== null) {

        recordSignInVerdict(subject, { ask: classification.ask, providerLink: classification.providerLink, verdict: "loggedOut" });

        LOG.warn("The tune failed because %s needs you to log in (%s). Log in from the alert at the top of PrismCast's web page, or from this channel's login " +
          "icon in the channel table.", known, classification.evidence);

        return new TuneFailureError({ kind: "signIn" }, "Tune failed: " + known + " needs you to log in (" + classification.evidence + "). Log in from " +
          "the alert at the top of PrismCast's web page, or from this channel's login icon in the channel table.");
      }

      return new TuneFailureError({ kind: "signIn" }, "Tune failed: " + domain + " needs you to log in (" + classification.evidence + ").");
    }

    case "consentOverlay": {

      // A consent or cookie prompt is blocking the page. Surface actionable guidance in place of the cryptic underlying failure - the viewer dismisses it once in
      // setup or login mode and the choice persists.
      return new TuneFailureError({ kind: "consent" }, "This site is displaying a consent or cookie prompt that is blocking playback. Open it once in setup or " +
        "login mode and dismiss the prompt - your choice is remembered.");
    }

    default: {

      // Nothing recognizable on the page - the original failure stands, the most truthful report we have.
      return null;
    }
  }
}

/**
 * Diagnoses a failed tune by classifying the still-open page: the actionable error classifyBlockedTune answers for a stream limit screen, a playback wall, the
 * plan's refusal of a channel, a sign-in wall or a consent overlay replaces the failure, and an unrecognized page rethrows the original failure unchanged.
 * @param page - The Puppeteer page object, still open at the point of failure.
 * @param requestedUrl - The URL this tune navigated to; its registrable domain selects the provider and receives any needs-sign-in mark.
 * @param providerLinkWall - Whether the classification reads the page for a TV provider link, as classifyBlockedTune takes it.
 * @param originalError - The failure that triggered the diagnosis, rethrown as-is when the page classifies as unknown.
 * @param deps - The injected tune collaborators used to resolve the provider and classify the blocked page.
 * @param refusalAfter - The instant after which an authorize answer can carry the plan's refusal, as classifyBlockedTune takes it.
 * @returns Never resolves - every classification outcome throws.
 */
async function diagnoseBlockedTune(page: Page, requestedUrl: string, providerLinkWall: boolean, originalError: unknown, deps: VideoTuneDeps,
  refusalAfter: Nullable<number> | undefined): Promise<never> {

  throw (await classifyBlockedTune(page, requestedUrl, providerLinkWall, deps, refusalAfter)) ?? originalError;
}

// The time a first tune gives its player after a refused first manifest before reloading: long enough for a player's own retries to show whether it recovers,
// and short enough that a reload and its second wait still fit the establishment's bound.
export const MANIFEST_REFUSAL_GRACE_MS = 3000;

// The allowance a first tune's reload holds for the playback step after its second wait, which runs inside the same establishment bound.
export const POST_RELOAD_ALLOWANCE_MS = 5000;

/**
 * The first tune's reload option, present on a stream's first tune alone. It carries what the video wait's refusal and lapse triggers read: the bound the reload
 * must fit inside, the refusal the tune races, and the signal that ends the reload before it begins.
 */
export interface FirstTuneReload {

  // The establishment's bound in milliseconds from playback initialization's start, which a reload and its second pass must fit inside.
  readonly boundMs: number;

  // The interceptor's refusal promise, resolving with the HTTP status of a refused first manifest, or null when nothing observes the tune's manifests.
  readonly manifestRefusal: Nullable<Promise<number>>;

  // The stream's own signal, aborted when the stream is terminated, which ends the reload before it begins.
  readonly signal: AbortSignal;
}

/**
 * The facts firstTuneReloadFits() weighs: where the tune stands against its bound, and the timeouts a reload's second pass spends.
 */
export interface FirstTuneReloadFit {

  // The establishment's bound in milliseconds from playback initialization's start.
  readonly boundMs: number;

  // The milliseconds playback initialization has spent so far.
  readonly elapsedMs: number;

  // Whether the profile searches iframes for its video, which a second pass repeats.
  readonly iframe: boolean;

  // The iframe search's ceiling on the player's initialization, in milliseconds.
  readonly iframeInitDelayMs: number;

  // The iframe wait's timeout, the running configuration's video timeout, which the iframe search takes once more.
  readonly iframeWaitMs: number;

  // The ceiling the reload itself waits under, in milliseconds: documentReloadCeilingMs(), the answer the reload reads.
  readonly reloadCeilingMs: number;

  // The readiness wait's timeout, in milliseconds, which the second wait takes afresh.
  readonly videoTimeoutMs: number;
}

/**
 * Answers the time a first tune's reload and its second pass spend at most: the reload under its ceiling, the iframe search where the profile has
 * one (its iframe wait under the running configuration's video timeout and its initialization ceiling), the second readiness wait under the readiness wait's
 * own timeout, the profile's where it sets one, and the playback step after it.
 * @param fit - The timeouts the second pass spends.
 * @returns The second pass's worst case, in milliseconds.
 */
function firstTuneSecondPassMs(fit: Omit<FirstTuneReloadFit, "boundMs" | "elapsedMs">): number {

  const iframeSearchMs = fit.iframe ? (fit.iframeWaitMs + fit.iframeInitDelayMs) : 0;

  return fit.reloadCeilingMs + iframeSearchMs + fit.videoTimeoutMs + POST_RELOAD_ALLOWANCE_MS;
}

/**
 * Decides whether a first tune's reload fits what is left of the establishment's bound. A reload that cannot finish its second pass inside the bound would only
 * overrun it into the bound's own timeout, which the stream's failure classification reads as a capture-infrastructure error rather than the readiness failure
 * the tune already has, so a tune that ran long fails as it would have without the reload. The reload's ceiling bounds the whole reload, a strategy's route
 * included, because a navigator's route runs inside the budget it is handed; the one wait outside it is a pass over a profile selection screen the reloaded
 * route meets, whose polls hold ceilings of their own.
 * @param fit - Where the tune stands against its bound and the timeouts the second pass spends. See FirstTuneReloadFit.
 * @returns True when the elapsed time and the second pass's worst case together fit inside the bound.
 */
export function firstTuneReloadFits({ boundMs, elapsedMs, iframe, iframeInitDelayMs, iframeWaitMs, reloadCeilingMs, videoTimeoutMs }: FirstTuneReloadFit): boolean {

  return (elapsedMs + firstTuneSecondPassMs({ iframe, iframeInitDelayMs, iframeWaitMs, reloadCeilingMs, videoTimeoutMs })) <= boundMs;
}

// The outcome of the video wait's race: the wait resolved, an embed gate was accepted, a first tune's first manifest was refused and the grace ran out, the
// requested site's profile selection screen showed, carrying the declared screen and the address to load back once it is passed, or the requested site's stream
// limit screen showed, carrying the error that ends the tune.
type VideoWaitOutcome = { readonly kind: "gate" } | { readonly error: StreamLimitError; readonly kind: "limit" } |
  { readonly declared: DeclaredProfilePicker; readonly kind: "picker"; readonly returnTo: string } | { readonly kind: "refused"; readonly status: number } |
  { readonly kind: "video" };

/**
 * Optional behaviors for initializePlayback(). All fields are optional; an empty options object preserves the default tune flow.
 */
export interface InitializePlaybackOptions {

  /**
   * Present on a stream's first tune alone, never on a tab replacement, the native refresh or a recovery re-tune, because those re-establish a page a stream
   * already played. It lets the video wait reload the page once when the player's own first load failed: when the first manifest the tune observed was refused
   * and the video is still not playable MANIFEST_REFUSAL_GRACE_MS later, or when the readiness wait lapses on a page that classifies as unknown, the lapse trigger
   * reading the requested URL for that classification. Honored only by a tune that ran no channel selection (skipChannelSelection, or a profile with no channel
   * selector), because a reload after a guide walk lands on whatever the page then shows.
   */
  firstTune?: FirstTuneReload;

  /**
   * Forwarded to selectChannel() so the resolution layer can persist a resolved category selector (e.g., Fox "FOXD2C" -> "WXXD") back to the user's channel
   * store. The streaming setup layer constructs this closure with the channel key and service tag in scope.
   */
  persistResolution?: (resolvedSelector: string) => Promise<void>;

  /**
   * Set by the native refresh's re-establishment alone, which needs the channel's manifest rather than its picture and whose player can idle with the channel's
   * playlist already loaded. When true, a first readiness wait that lapses on a page the classification does not recognize ends the tune at the channel its
   * selection reached, with playableLapsed set, no reload and no playback step; the player-path check still applies, and a page the classification recognizes
   * still fails the tune.
   */
  playableVideoOptional?: boolean;

  /**
   * Set on a stream's establishment tune of a source on a channel website whose sign-in subject is a site, and on no other tune: a tab replacement, a recovery
   * re-tune and the native refresh carry none. When true, a failed tune's diagnosis also reads the page for the site's TV provider link once nothing else on
   * the page explained the failure, and a link wall it finds marks the site needing login at that link.
   */
  providerLinkWall?: boolean;

  /**
   * The URL this tune navigated to. When present, a failed tune diagnoses the still-open blocked page: a confirmed sign-in wall or consent overlay replaces the
   * generic failure with an actionable error, and an unrecognized page rethrows the original failure unchanged. A profile selection screen its site declares is
   * watched for during the video wait and passed after a failed channel selection. When absent, every failure propagates exactly as it occurred with no
   * classifier pass, and no profile selection screen is watched for or passed.
   */
  requestedUrl?: string;

  /**
   * When true, skip the channel selection phase entirely. Used when navigating directly to a cached watch URL that already targets the correct channel - only
   * video detection, playback, and fullscreen setup are needed.
   */
  skipChannelSelection?: boolean;
}

/**
 * Runs a span of the tune under a phase-scoped overlay-handling poll. Creates the abort controller, launches the poll fire-and-forget for the given phase, hands the
 * body an abort() it calls before diagnosing a blocked page (so the poll cannot keep clicking mid-classification), and always aborts the poll when the body settles.
 * The video wait manages its own poll directly because it composes the poll with the embed-gate race and the paired reload; every other span of the tune uses this
 * helper, which is why the phase is typed to exclude videoWait. The poll is launched through the injected deps, so every phase shares the single startOverlayHandling
 * call the video wait already uses.
 * @param page - The Puppeteer page object.
 * @param profile - The resolved site profile.
 * @param phase - The overlay phase covering this span (any phase but videoWait, whose choreography is bespoke).
 * @param deps - The injected tune collaborators; the covering poll is launched through deps.startOverlayHandling.
 * @param run - The span to run; receives an abort() that stops the covering poll immediately, for use before a blocked-page diagnosis.
 * @returns The span's result.
 */
async function withOverlayGuard<T>(page: Page, profile: ResolvedSiteProfile, phase: Exclude<OverlayPhase, "videoWait">, deps: VideoTuneDeps,
  run: (abort: () => void) => Promise<T>): Promise<T> {

  const controller = new AbortController();

  void deps.startOverlayHandling(page, profile, { clock: deps.clock, phase, signal: controller.signal });

  try {

    return await run(() => { controller.abort(); });
  } finally {

    controller.abort();
  }
}

/**
 * Performs all post-navigation channel initialization: selects the channel, finds the video context, clicks to play if needed, waits for video readiness, and
 * ensures playback with fullscreen styling. This function is separated from navigateToPage() so that retryOperation() in setup.ts can wrap only navigation with a
 * timeout, while channel selection and video setup run with their own internal time budgets (click retry loops, videoTimeout, etc.) without being killed by the
 * navigation timeout.
 *
 * When channel selection fails because the guide surface itself never rendered, the function reloads the page and retries selection once. That failure class is
 * transient - a rail whose lazy tiles never populated, an SPA shell that did not come up - and a reload is what cures it. A failure on a guide that did render,
 * such as a channel name that is simply not in the lineup, gets no retry: reading the same rendered guide again would fail the same way, more slowly.
 *
 * A requested site that declares a profile selection screen can show it over its guide or route to it in the guide's place, so a failed selection passes the
 * screen before anything else. A pass that answered the screen selects once more in place of that reload, and a screen the pass could not answer ends the tune
 * on the pass's error, which no reload or diagnosis could change.
 *
 * The video wait runs one second pass at most: after an accepted embed gate, after the requested site's profile selection screen showed during the wait and
 * was passed, or on a first tune that ran no channel selection when its player's own first load failed - the first manifest refused and the video still not
 * playable after a grace, or the readiness wait lapsed on a page that classifies as unknown. The screen enters the second pass through its pass and every
 * other trigger through a reload. Each second pass re-runs context resolution and a second readiness wait, never a third, and a first tune reloads only when
 * that second pass fits what is left of the establishment's bound and its stream is still running.
 *
 * Once the video is ready, a channel's tune whose provider declares its player page fails ahead of the playback step when the page stands on any other path.
 *
 * A tune whose playable video is optional keeps the channel its selection reached when its first wait lapses on a page the classification does not recognize: it
 * takes no reload and no playback step, still meets the player-path check, and answers that its video lapsed.
 *
 * @param page - The Puppeteer page object.
 * @param profile - The site profile containing all behavior flags.
 * @param options - Optional behaviors. See InitializePlaybackOptions.
 * @param deps - Injected tune collaborators for testing; defaults to defaultVideoTuneDeps in production.
 * @returns The video context (frame or page) for subsequent monitoring, a directTune flag when the channel was tuned via API interception, and playableLapsed
 *   when a tune whose playable video is optional ended without a playable video.
 */
export async function initializePlayback(page: Page, profile: ResolvedSiteProfile, options: InitializePlaybackOptions = {},
  deps: VideoTuneDeps = defaultVideoTuneDeps): Promise<TuneResult> {

  const elapsed = startTimer(deps.clock);

  // The tune's stream signal, read once as the tune starts. Termination aborts the signal and then unregisters it, so a check looking it up after the stream
  // ended would find nothing registered and go on as though the stream were live; the signal held from here still reads as aborted for the rest of the tune.
  const streamSignal = getStreamSignal();
  const { firstTune, persistResolution, playableVideoOptional = false, providerLinkWall = false, requestedUrl, skipChannelSelection = false } = options;

  // A tune runs a channel selection unless it skips one or its profile names no channel to select, which selectChannel answers at once.
  const runsSelection = !skipChannelSelection && isChannelSelectionProfile(profile);

  // A first tune may reload only when it ran no channel selection, because a reload after a guide walk lands on whatever the page then shows, a different channel
  // included, while a direct URL or a single-channel page reloads onto the channel it asked for.
  const reloadEligible = (firstTune !== undefined) && !runsSelection;

  // The profile selection screen the requested site declares, with the URL the tune loaded. The video wait watches for it and a failed selection passes it, and
  // a tune with no requested URL, or on a site that declares no screen, runs neither.
  const declaredPicker = (requestedUrl === undefined) ? null : getProfilePicker(requestedUrl);
  const picker = ((requestedUrl === undefined) || (declaredPicker === null)) ? null : { declared: declaredPicker, url: requestedUrl };

  // Passes a declared screen for a return address, loading the page back through the tune's own route, which runs inside a ceiling of the navigation timeout
  // on the tune's clock, a navigator's waits after its load included, so a load that never settles cannot hold the tune.
  const passPicker = async (declared: DeclaredProfilePicker, returnTo: string): Promise<ProfilePickerOutcome> => passProfilePicker(page, {

    clock: deps.clock,
    declared,
    navigate: async (url: string): Promise<void> => navigateToPage(page, url, profile, { ceilingMs: CONFIG.streaming.navigationTimeout, clock: deps.clock }),
    returnTo
  });

  // Mute any existing video elements to suppress wrong-channel audio during tuning. On SPA-based providers (Hulu, Fox, USA Network, etc.), a default livestream
  // auto-plays when the page loads. Since the capture pipeline is already running, this audio bleeds into the stream until channel selection completes and
  // ensurePlayback() unmutes the correct channel. For providers where no video exists yet, this is a harmless no-op.
  await muteExistingVideos(page);

  // The channel-selection walk, video-context resolution, and click-to-play run under a tuneSetup overlay poll, so a cookie banner or per-site modal that appears
  // during those phases is dismissed rather than silently burning their budgets. The guard aborts the poll at the phase boundary (its finally) before the video
  // wait launches its own poll, and each in-span failure aborts it explicitly before the blocked-page diagnosis so the poll cannot keep clicking mid-classification.
  const setup = await withOverlayGuard(page, profile, "tuneSetup", deps, async (abortGuard): Promise<{ context: Frame | Page; directTune: boolean;
    refusalAfter: number | undefined; }> => {

    // For multi-channel players (like usanetwork.com/live with multiple channels), select the desired channel from the UI. The selectChannel function checks the
    // profile's channelSelection strategy and channelSelector to determine if/how to select a channel. Skipped when navigating directly to a cached watch URL,
    // since the URL already targets the correct channel.
    let directTune = false;

    // The instant after which an authorize answer can carry the plan's refusal of the tuned channel, the tune clock's monotonic reading the link watch orders its
    // answers by: the moment a selection reached the channel, since an answer before then authorizes whatever channel the page played first, and none for a tune
    // that runs no selection, whose watch has read since before its navigation.
    let refusalAfter: number | undefined;

    if(!skipChannelSelection) {

      let channelResult = await deps.selectChannel(page, profile, { clock: deps.clock, persistResolution });

      if(!channelResult.success) {

        /* A selection can fail on the requested site's profile selection screen, which a site lays over its guide or routes to in the guide's place, so the
         * screen is passed first, on the page the selection left. A pass that answered it selects once more in place of the guide retry below; a screen the pass
         * could not answer ends the tune on the pass's error, which no reload or diagnosis could change. With no screen showing, the failure takes the guide
         * retry and the diagnosis as it would have. A ProfilePickerError the selection raised itself leaves from the call above and never reaches the pass.
         */
        const pass: ProfilePickerOutcome = (picker === null) ? { kind: "absent" } : await passPicker(picker.declared, picker.url);

        if(pass.kind === "failed") {

          throw pass.error;
        }

        if(pass.kind === "passed") {

          // The pass may have loaded the page back, which auto-plays its default channel again, so the page is muted before the second selection as it is after
          // the guide retry's reload.
          await muteExistingVideos(page);

          channelResult = await deps.selectChannel(page, profile, { clock: deps.clock, persistResolution });
        }

        /* The guide surface never rendered, so there was nothing for the strategy to read. That is the transient class - lazy tiles that never populated, an SPA
         * shell that did not come up, a stale overlay left across the grid - and a reload clears all of it at once, more thoroughly than dismissing anything
         * would. This is the coordinator's whole-selection retry, and a pass that answered a profile selection screen above takes its place: providers own the
         * cheap retries inside a single attempt, the coordinator owns this one.
         *
         * The budget it spends: the retry only fires after a selection has already failed, which for most providers costs up to videoTimeout and for Hulu - whose
         * grid strategy chains a list wait and a rows wait, each holding videoTimeout - twice that. The reload adds up to its ceiling, Hulu's route to its guide
         * included, and a reload whose route stops waiting warns and leaves the second selection the page as it stands. Hulu's worst case therefore runs past the
         * playback-initialization bound and is truncated by it, failing exactly as the un-retried attempt was already going to fail. The bound is deliberately
         * left where it is: the retry can never make a tune worse than the certain failure it replaces.
         * The video wait's first-tune reload never adds to this budget, because a tune that ran selection takes none, and it runs only when its own second pass
         * fits the ceiling.
         */
        if((pass.kind === "absent") && (channelResult.guideUnavailable === true)) {

          // A guide wait the tune's own stream ended answers as a guide that never rendered, but the stream's end says nothing about the page, so a tune whose
          // stream has ended leaves on that stream's reason rather than warning and reloading a page nobody is waiting on.
          streamSignal?.throwIfAborted();

          LOG.warn("Channel selection failed because the guide did not render: %s. Reloading the page and retrying once.",
            formatError(channelResult.reason ?? "Unknown reason"));

          await reloadPage(page, profile, deps.clock);

          // The reloaded page auto-plays its default channel again, and capture is live for the whole tune, so that audio would bleed into the recording until the
          // second selection lands. The re-establishment path mutes after its own reload for the same reason.
          await muteExistingVideos(page);

          channelResult = await deps.selectChannel(page, profile, { clock: deps.clock, persistResolution });
        }

        if(!channelResult.success) {

          const selectionError = new TuneFailureError({ kind: "notFound" }, "Channel selection failed: " + (channelResult.reason ?? "Unknown reason."),
            { cause: channelResult.cause });

          // With the requested URL in hand, diagnose the still-open page before failing - the selection may have failed because a sign-in wall or consent prompt is
          // where the guide should be. An unknown classification rethrows this same error, so the undiagnosed outcome is identical to the plain throw below. No
          // selection has reached the channel, so every authorize answer standing is another channel's and the diagnosis reads no plan's refusal.
          if(requestedUrl !== undefined) {

            // Stop the tuneSetup poll before probing the page, so it cannot keep clicking mid-classification; the guard's finally remains the safety net.
            abortGuard();

            await diagnoseBlockedTune(page, requestedUrl, providerLinkWall, selectionError, deps, null);
          }

          throw selectionError;
        }
      }

      refusalAfter = runsSelection ? deps.clock.monotonic() : undefined;
      directTune = channelResult.directTune ?? false;

      LOG.debug("timing:tune", "Channel selection complete. (+%sms)", elapsed());
    }

    // Find the video context, which may be an iframe for embedded players. Some streaming sites embed their video player in an iframe, requiring us to search
    // through frames to find the one containing the video element. For iframe-handling profiles this can reject with a raw selector timeout when the player iframe
    // never appears, so with the requested URL in hand the failure routes through the blocked-page diagnosis; an unknown classification rethrows the original
    // rejection unchanged.
    let context: Frame | Page;

    try {

      context = await findVideoContext(page, profile, deps.clock);
    } catch(contextError) {

      if(requestedUrl !== undefined) {

        // Stop the tuneSetup poll before probing the page, so it cannot keep clicking mid-classification; the guard's finally remains the safety net.
        abortGuard();

        await diagnoseBlockedTune(page, requestedUrl, providerLinkWall, contextError, deps, refusalAfter);
      }

      throw contextError;
    }

    LOG.debug("timing:tune", "Video context found. (+%sms)", elapsed());

    // For clickToPlay sites, we need to click an element to start playback. These players require user interaction to begin playing, even with autoplay enabled. If
    // clickSelector is set, we click that element (typically a play button overlay); otherwise we click the video element directly.
    if(profile.clickToPlay) {

      const clickTarget = profile.clickSelector ?? "video";

      try {

        // Wait for the click target to appear in the DOM, holding the video timeout on the shared page wait. Play button overlays may be rendered after initial page
        // load.
        await waitOnTunePage({ clock: deps.clock, describe: "the click-to-play target " + clickTarget, page, ready: untilSelector(context, clickTarget),
          windowMs: CONFIG.streaming.videoTimeout });
        await withEvaluateBound(() => context.click(clickTarget));

        LOG.debug("timing:tune", "Click-to-play complete. (+%sms)", elapsed());
      } catch(clickError) {

        LOG.warn("Could not click %s to initiate playback: %s.", clickTarget, formatError(clickError));
      }
    }

    return { context, directTune, refusalAfter };
  });

  let context = setup.context;
  const directTune = setup.directTune;

  // Wait for the video to become playable (readyState >= 3), while a fire-and-forget overlay-handling poll runs concurrently to reject cookie-consent banners,
  // accept embedded-player consent gates, and dismiss the profile's per-site modal. The poll never blocks the wait. If it accepts an embed gate, the in-flight wait
  // is abandoned and the page is reloaded once so the now-permitted player iframe is created and the video resolves on the second pass. A first tune reloads the
  // same way when its player's own first load failed: its first manifest was refused and the video is still not playable a grace later, or the wait lapsed on a
  // page that classifies as unknown. The requested site's profile selection screen, showing during the wait, abandons it the same way, and the screen's pass
  // takes the reload's place before the second pass. If the wait fails with a consent prompt still blocking the page, an actionable detect-and-guide error
  // replaces the cryptic selector timeout.

  // Signals an embed-gate acceptance, so the video wait below can be raced against it.
  const embedGate = Promise.withResolvers<"gate">();

  // Stops the overlay poll once the wait settles, so it does not keep interacting with a page that is already done.
  const overlayController = new AbortController();

  // Abandons the in-flight video wait when a second pass supersedes it, so the superseded wait rejects silently instead of logging a misleading readiness
  // timeout, and cancels a refused manifest's grace and ends the profile selection screen's watch once the race has settled, so no timer outlives the wait.
  const waitController = new AbortController();

  // Holds the tune to one second pass across every trigger: the embed gate, the profile selection screen, the refused first manifest and the lapsed first load.
  let reloaded = false;

  // Set when a tune whose playable video is optional keeps the channel its selection reached after its first wait lapsed, which skips the playback step.
  let playableLapsed = false;

  /* The first wait's lapse, which the wait hands here in place of its readiness warning, so the catch below writes the one line the lapse's answer calls for:
   * the merged line when the reload goes ahead, and the readiness warning on every other exit. The lapse is a field rather than a bare local because a closure
   * sets it, which the compiler's narrowing of a local cannot see.
   */
  const firstLapse: { lapse: Nullable<VideoReadyLapse> } = { lapse: null };

  void deps.startOverlayHandling(page, profile, {

    clock: deps.clock,
    onEmbedGateAccepted: (): void => {

      embedGate.resolve("gate");
    },
    phase: "videoWait",
    signal: overlayController.signal
  });

  /* Whether a first tune's refusal or lapse trigger may reload the page now: the tune is eligible and has not reloaded, its stream still runs, and the reload's
   * second pass fits what is left of the establishment's bound. A tune refused only for its stream or its bound says so at debug, naming what the bound has left
   * and what a reload needs, so a tune that kept waiting or failed with no reload carries its reason.
   */
  const reloadPermitted = (): boolean => {

    if(!reloadEligible || reloaded) {

      return false;
    }

    const fit: FirstTuneReloadFit = {

      boundMs: firstTune.boundMs,
      elapsedMs: elapsed(),
      iframe: profile.needsIframeHandling,
      iframeInitDelayMs: CONFIG.playback.iframeInitDelay,
      iframeWaitMs: CONFIG.streaming.videoTimeout,
      reloadCeilingMs: documentReloadCeilingMs(),
      videoTimeoutMs: profile.videoTimeout ?? CONFIG.streaming.videoTimeout
    };

    if(!firstTune.signal.aborted && firstTuneReloadFits(fit)) {

      return true;
    }

    LOG.debug("browser:video", "The first tune's reload is skipped because %s, with %sms left of the establishment bound and %sms needed for a reload.",
      firstTune.signal.aborted ? "its stream was terminated" : "the reload does not fit", fit.boundMs - fit.elapsedMs, firstTuneSecondPassMs(fit));

    return false;
  };

  /* The video wait's one second pass, the sequence every trigger shares, entered through the step its trigger hands it: the page reloaded, or the requested
   * site's profile selection screen passed. The video wait's own overlay poll is stopped first: it may accept an embed gate, which the page after the entry must
   * never see, and the post-reload poll takes over. The superseded first wait is abandoned, the entry runs, and context resolution and a second wait run under
   * the postReload poll, so a cookie banner or per-site modal that re-renders after the entry is still cleared. That poll's policy forbids the embed-gate accept:
   * a second acceptance would re-detect unrelated consent overlays elsewhere on the page (carousel video tiles on a site like france24), scroll one into view,
   * and click it - yanking the main player offscreen and suppressing its autoplay. The phase makes that misfire structurally impossible while keeping cookie
   * rejection and modal dismissal live. Nothing is muted after the entry, because ensurePlayback follows the second wait. The second wait takes a fresh full
   * deadline of its own.
   */
  const reloadOnce = async (enter: () => Promise<void>): Promise<Frame | Page> => {

    reloaded = true;
    overlayController.abort();
    waitController.abort();

    await enter();

    return withOverlayGuard(page, profile, "postReload", deps, async (): Promise<Frame | Page> => {

      const reloadedContext = await findVideoContext(page, profile, deps.clock);

      await waitForVideoReady(reloadedContext, profile, { clock: deps.clock });

      return reloadedContext;
    });
  };

  // The entry the embed gate, the refused first manifest and the lapsed first load take into the second pass: the page loaded again.
  const reload = async (): Promise<void> => reloadPage(page, profile, deps.clock);

  try {

    // The first wait, held apart from the race so a refusal that cannot reload keeps waiting on it.
    const firstWait = waitForVideoReady(context, profile, { clock: deps.clock, onLapse: (lapse): void => { firstLapse.lapse = lapse; },
      signal: waitController.signal }).then((): VideoWaitOutcome => ({ kind: "video" }));
    const gate = embedGate.promise.then((): VideoWaitOutcome => ({ kind: "gate" }));

    // The watch for the requested site's profile selection screen runs under the wait's controller, so it ends with the race. It answers null only once that
    // controller has ended it, when no race is left to answer, so that answer becomes a promise that never settles rather than an outcome.
    const screen = (picker === null) ? null : watchForProfilePicker(page, { clock: deps.clock, declared: picker.declared, signal: waitController.signal,
      url: picker.url }).then(async (returnTo): Promise<VideoWaitOutcome> => (returnTo === null) ? Promise.withResolvers<never>().promise :
      { declared: picker.declared, kind: "picker", returnTo });

    /* The watch for the stream limit screen the requested site's provider declares runs under the wait's controller as well, and answers the tune's error once
     * the screen shows, so a tune at the service's limit fails within a cadence of the screen rather than at the end of the wait. Its false answer comes only
     * once the controller has ended it, so it too becomes a promise that never settles.
     */
    const limitProvider = (requestedUrl === undefined) ? undefined : deps.getProviderForDomain(extractDomain(requestedUrl));
    const limitScreen = limitProvider?.streamLimit?.screenText;
    const limit = ((limitProvider === undefined) || (limitScreen === undefined)) ? null : watchForStreamLimit(page, { clock: deps.clock, screenText: limitScreen,
      signal: waitController.signal }).then(async (shown): Promise<VideoWaitOutcome> => shown ? { error: new StreamLimitError(limitProvider.label), kind: "limit" } :
      Promise.withResolvers<never>().promise);

    // The entries every race holds: the wait, the gate and, on a site that declares them, the watches for its profile selection screen and its stream limit screen.
    const racers = [ firstWait, gate, screen, limit ].filter((racer): racer is Promise<VideoWaitOutcome> => racer !== null);

    // A first tune whose first manifest the server refused gives its player the grace to recover on its own, then answers "refused" with the status. The grace
    // runs under the wait's controller, so it ends with the race rather than outliving it.
    const refusal = (reloadEligible && (firstTune.manifestRefusal !== null)) ? firstTune.manifestRefusal.then(async (status): Promise<VideoWaitOutcome> => {

      await deps.clock.delay(MANIFEST_REFUSAL_GRACE_MS, { signal: waitController.signal });

      return { kind: "refused", status };
    }) : null;

    /* Race the video wait against an embed-gate acceptance, the requested site's profile selection and stream limit screens and a first tune's refused first
     * manifest. A present gate is accepted within a few seconds, so it reliably wins against the much longer video timeout, and a screen wins as soon as its watch
     * reads it; a plain successful tune resolves "video" with the overlay poll and the watches cheap no-ops, and a video that plays within the refusal's grace
     * wins as well. A rejection of the wait - a lapse, a closed page - rejects the race, and the catch below diagnoses it and, for a first tune's lapse on an
     * unrecognized page, reloads.
     */
    let outcome = await Promise.race(refusal ? [ ...racers, refusal ] : racers);

    // A refusal that may not reload drops out of the race, and the tune waits on as a plain tune would, an accepted embed gate and each screen's watch included.
    if((outcome.kind === "refused") && !reloadPermitted()) {

      outcome = await Promise.race(racers);
    }

    switch(outcome.kind) {

      case "gate": {

        // The site withheld the player iframe behind a consent gate that we accepted; consent now persists, so a single reload re-renders the page with the player
        // present and the video resolves on the second pass. A consent overlay that genuinely persists past the reload falls through to the detect-and-guide path
        // below.
        LOG.debug("browser:consent", "Embedded-player consent gate accepted; reloading to resolve the player.");

        context = await reloadOnce(reload);

        break;
      }

      case "picker": {

        // The site showed its profile selection screen over the wait. The screen's pass enters the second pass in place of a reload, loading back the address the
        // page had before the screen where the screen routed away from it, and a screen the pass could not answer ends the tune on the pass's error.
        const { declared, returnTo } = outcome;

        context = await reloadOnce(async (): Promise<void> => {

          const pass = await passPicker(declared, returnTo);

          if(pass.kind === "failed") {

            throw pass.error;
          }
        });

        break;
      }

      case "limit": {

        // The service shows it plays no more streams for the account, which no reload, diagnosis or second wait changes, so the tune ends on the limit.
        throw outcome.error;
      }

      case "refused": {

        LOG.warn("The service refused this tune's first stream manifest with HTTP %s, and the video is still not playing %s later, so the page is " +
          "reloaded once.", outcome.status, formatProseDuration(MANIFEST_REFUSAL_GRACE_MS));

        context = await reloadOnce(reload);

        break;
      }

      default: {

        break;
      }
    }
  } catch(videoError) {

    // The race is over, so a refused manifest's grace still pending is cancelled and the profile selection screen's watch ended.
    waitController.abort();

    /* The first wait's lapse, when this rejection is the one it handed over. A rejection from anywhere else, a second wait's among them, reads none, and the
     * second wait writes its own readiness warning. Every exit below that does not reload writes the warning the first wait withheld, after whatever line the
     * exit's own reading writes, and the reload writes the merged line in its place.
     */
    const lapse = (firstLapse.lapse?.error === videoError) ? firstLapse.lapse : null;
    const warnLapse = (): void => {

      if(lapse) {

        warnVideoNotReady(lapse);
      }
    };

    // A profile selection screen the pass could not answer, met by the video wait's own pass or by a reload's navigator, is the tune's answer as it stands,
    // because the classifier could read the screen, or a PIN prompt behind it, as a sign-in wall. A stream limit screen the watch read stands the same way,
    // since nothing the classification or a reload could do changes it.
    if((videoError instanceof ProfilePickerError) || (videoError instanceof StreamLimitError)) {

      throw videoError;
    }

    // Playback never became ready. Without the requested URL there is nothing to classify the page against, so the failure propagates exactly as it occurred.
    if(requestedUrl === undefined) {

      warnLapse();

      throw videoError;
    }

    // Stop the overlay poll before probing the page, so it cannot keep clicking mid-classification. The finally below remains the safety net for every exit.
    overlayController.abort();

    // Classify the still-open page first - a provider's playback wall, a sign-in wall or a still-blocking consent prompt found there replaces the cryptic selector
    // timeout with an actionable error, and is never reloaded.
    const blocked = await classifyBlockedTune(page, requestedUrl, providerLinkWall, deps, setup.refusalAfter);

    if(blocked) {

      warnLapse();

      throw blocked;
    }

    // A tune whose playable video is optional answers a first wait that lapsed on an unrecognized page by keeping the channel its selection reached, because its
    // caller reads the channel's manifest rather than its picture. The lapse is written at debug in place of the readiness warning, and the tune leaves the catch
    // for the player-path check without the reload the lapse would otherwise earn. An unrecognized page whose first wait lapsed, rather than closed under it, on a
    // first tune that has not reloaded is the player's own first load failing, which one reload may cure. The lapse the wait handed over is that timeout, so no
    // lapse means no reload. Any other failure on an unrecognized page rethrows this same rejection unchanged.
    if(playableVideoOptional && (lapse !== null)) {

      LOG.debug("browser:video", "The video did not become playable within %s (%s), and the tune keeps the channel its selection reached.",
        formatProseDuration(lapse.timeoutMs), lapse.phrase);

      playableLapsed = true;
    } else if((lapse === null) || !reloadPermitted()) {

      warnLapse();

      throw videoError;
    } else {

      LOG.warn("The video did not become playable within %s on this tune's first load (%s), so the page is reloaded once.", formatProseDuration(lapse.timeoutMs),
        lapse.phrase);

      // The second wait's own failure is diagnosed and thrown, with no third wait; a second wait that resolves falls through to the playback step below, as
      // every other route through the wait does.
      try {

        context = await reloadOnce(reload);
      } catch(reloadError) {

        // The reload re-enters the strategy's navigator, which can meet a profile screen (Hulu's hub). A pass that could not answer it is the tune's answer as it
        // stands, because the classifier could read the screen, or a PIN prompt behind it, as a sign-in wall, and a stream limit screen stands the same way.
        if((reloadError instanceof ProfilePickerError) || (reloadError instanceof StreamLimitError)) {

          throw reloadError;
        }

        await diagnoseBlockedTune(page, requestedUrl, providerLinkWall, reloadError, deps, setup.refusalAfter);

        throw reloadError;
      }
    }
  } finally {

    overlayController.abort();
    waitController.abort();
  }

  if(!playableLapsed) {

    LOG.debug("timing:tune", "Video ready. (+%sms)", elapsed());
  }

  /* A channel's tune has reached its channel only on the page its provider's channels play on, so a ready video read on any other path fails the tune, whichever route
   * it took. The failure counts against a direct URL, which earns the tune its one retry through the guide. A tune with no channel selector asked for the page it is
   * on, so it is left alone.
   */
  if(profile.channelSelector) {

    const provider = deps.getProviderForDomain(extractDomain(page.url()));

    if(provider?.playerPathPattern && !provider.playerPathPattern.test(URL.parse(page.url())?.pathname ?? "")) {

      LOG.warn("The tune failed because %s did not open its player page.", provider.label);

      throw new TuneFailureError({ kind: "playerPage" }, "Tune failed: " + provider.label + " did not open its player page.");
    }
  }

  // A tune that kept its channel without a playable video has no playback to start, so it answers here.
  if(playableLapsed) {

    return { context, directTune, playableLapsed: true };
  }

  // Ensure playback is started, unmuted, and fullscreen. This clicks the profile's fullscreen button when it has one, applies the CSS styling that raises the
  // video above the page, and enforces volume settings.
  await ensurePlayback(page, context, profile, { clock: deps.clock });

  LOG.debug("timing:tune", "Playback ensured. (+%sms)", elapsed());

  return { context, directTune };
}

/**
 * Tunes to a channel by navigating to the URL and initializing video playback. This is the recovery path's tune: the playback monitor calls it to bring a stream
 * back by navigating the page again. Initial stream setup and native re-establishment reach the same phases through establishChannelPlayback in streaming/setup.ts,
 * which composes navigation and playback initialization with the per-path policy each of those callers carries. Both routes land in initializePlayback, so the
 * channel selection, video detection, and playback steps a recovered stream runs are the steps a fresh one ran.
 *
 * The tuning process:
 * 0. Check cache: If a direct watch URL is cached, navigate to it and skip channel selection. On failure, let the cache coordinator classify the cause to
 *    decide whether the entry survives, and fall through - unless a profile screen the pass could not answer, or a service's stream limit screen, stopped the
 *    attempt, which ends the tune, because the guide route would meet the same screen.
 * 1. Navigate: Load the target URL using site-appropriate wait conditions
 * 2. Select channel: For multi-channel players, click the desired channel in the UI
 * 3. Find video: Locate the video element (which may be in an iframe)
 * 4. Click to play: For Brightcove-style players, click the video to start playback
 * 5. Wait for ready: Ensure the video has buffered enough data to play
 * 6. Ensure playback: Start playback, unmute, and apply fullscreen styling
 *
 * Note: Stream context for logging is automatically retrieved from AsyncLocalStorage. Callers should wrap their stream handling code in runWithStreamContext() to
 * ensure log messages include the stream ID prefix.
 *
 * @param page - The Puppeteer page object.
 * @param url - The URL to navigate to.
 * @param profile - The site profile containing all behavior flags.
 * @param clock - The clock this tune's timing lines and every collaborator it composes run on; defaults to the system clock.
 * @returns The video context (frame or page) for subsequent monitoring, and a directTune flag when the channel was tuned via API interception.
 */
export async function tuneToChannel(page: Page, url: string, profile: ResolvedSiteProfile, clock: Clock = systemClock): Promise<TuneResult> {

  const tuneElapsed = startTimer(clock);

  // Check for a direct watch URL. If available, navigate directly to it and skip channel selection, avoiding guide page navigation entirely. On failure, hand the
  // cause to the cache coordinator - which keeps the entry when the failure says nothing about the URL - and fall through to the normal guide-based flow, unless
  // a profile screen the pass could not answer, or a stream limit screen, stopped the attempt.
  const cachedUrl = await resolveDirectUrl(profile, page);

  if(cachedUrl) {

    try {

      LOG.debug("timing:tune", "Using cached direct URL for %s.", profile.channelSelector ?? "unknown");

      await navigateToPage(page, cachedUrl, profile);

      LOG.debug("timing:tune", "Direct URL navigation complete. (+%sms)", tuneElapsed());

      /* The deps object is composed per tune only here - on a level-3 recovery, or under a test - because this is the one path that can be handed a clock other
       * than the system's. The module default stays the shared const every other tune reads.
       */
      const result = await initializePlayback(page, profile, { skipChannelSelection: true }, { ...defaultVideoTuneDeps, clock });

      LOG.debug("timing:tune", "Tune complete (cached). Total: %sms.", tuneElapsed());

      return result;
    } catch(error) {

      invalidateDirectUrl(profile, error);

      // The guide route enters the site through the same navigator, so a profile screen the pass could not answer here would stop the fallback as well, and a
      // service's stream limit screen stands in front of the guide route as it does in front of the cached URL.
      if((error instanceof ProfilePickerError) || (error instanceof StreamLimitError)) {

        throw error;
      }

      LOG.warn("Cached direct URL failed for %s: %s. Falling back to guide navigation.", profile.channelSelector ?? "unknown", formatError(error));
    }
  }

  // Normal flow: navigate to the guide page URL and perform full channel selection.
  await navigateToPage(page, url, profile);

  LOG.debug("timing:tune", "Navigation complete. (+%sms)", tuneElapsed());

  // Perform all post-navigation initialization: channel selection, video context resolution, click to play, video readiness, and fullscreen. The guide URL is carried
  // along so a failed tune can diagnose the blocked page; the cached-direct attempt above deliberately does not pass it, since every failure there but a profile
  // screen's falls back to this authoritative path.
  const result = await initializePlayback(page, profile, { requestedUrl: url }, { ...defaultVideoTuneDeps, clock });

  LOG.debug("timing:tune", "Tune complete. Total: %sms.", tuneElapsed());

  return result;
}
