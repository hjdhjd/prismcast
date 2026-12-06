/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * element.ts: The video element's reads and writes.
 */

import type { Frame, Page } from "puppeteer-core";
import type { Nullable, VideoSelectorType } from "../../../types/index.ts";
import { evaluateWithAbort, withEvaluateBound } from "../../../utils/index.ts";
import type { EvaluateOptions } from "../../../utils/index.ts";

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
  // page.goto), matching the pattern established in backgroundPage.ts. The override persists on the same page instance - a new page created by tab replacement won't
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

/**
 * Reads the ready state of the video the profile's selection finds after a source reload: the first video on a profile that selects the first one, and on a
 * profile that selects a ready video the reset choice, which the selection answers as none until it reads ready again, or, for a choice with no source left to
 * restore, the video reading ready it gave way to.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param options - The clock the read's bound arms on and how long the bound is.
 * @returns The selected video's readyState, or -1 when the selection finds none.
 */
export async function readReloadedReadyState(context: Frame | Page, selectorType: VideoSelectorType, options: EvaluateOptions): Promise<number> {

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
