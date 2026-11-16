/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.ts: Video context and playback handling for PrismCast.
 */
import type { DocumentLoadBudget, Nullable, PlaybackWall, ResolvedSiteProfile, TuneResult, VideoSelectorType } from "../types/index.ts";
import { EvaluateAbortError, LOG, evaluateWithAbort, extractDomain, formatError, formatProseDuration, getStreamSignal, pollUntil, startTimer, timeoutSignal,
  waitWithTimeout, withDisposingBound, withEvaluateBound } from "../utils/index.ts";
import type { EvaluateOptions, PollOutcome } from "../utils/index.ts";
import type { Frame, Page } from "puppeteer-core";
import { LoginOnScreenError, withTabSelected } from "./tabSelection.ts";
import { ProfilePickerError, passProfilePicker, watchForProfilePicker } from "./profilePicker.ts";
import { StreamLimitError, streamLimitShows, watchForStreamLimit } from "./streamLimit.ts";
import { classifyBlockedPage, isDeclaredMarkerRendered } from "./blockedPage.ts";
import { composeSignals, systemClock, waitWithSignal } from "homebridge-plugin-utils";
import { documentReloadCeilingMs, loadDocument, reloadDocument } from "./navigation.ts";
import { getProfilePicker, getServiceDisplayName } from "../config/services.ts";
import { getProvidersForDomain, getStrategyNavigator, getStrategyPreparer, invalidateDirectUrl, resolveDirectUrl, selectChannel } from "./channelSelection.ts";
import { isPageGiveUp, isPageWaitError } from "./pageWait.ts";
import { untilRead, untilSelector, waitOnTunePage } from "./tuning/shared.ts";
import { CONFIG } from "../config/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { DeclaredProfilePicker } from "../config/services.ts";
import type { DocumentReadiness } from "./navigation.ts";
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
 * 4. Fullscreen styling: To maximize capture quality, we apply CSS styles that make the video fill the entire viewport. This CSS-based approach works regardless
 *    of the site's native fullscreen mechanism.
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

/* Fullscreen activation queue. Chrome grants the Fullscreen API only to the tab its window has selected, whether or not that window holds the focus (measured
 * 2026-10-15), so a native sequence, and a correction that restores the fullscreen a sequence set up, each have to run with their own tab selected, and
 * streams activating at once would otherwise take the selection from each other mid-run. The queue serializes the native sequences and the corrections of
 * concurrent streams, each entry under FULLSCREEN_QUEUE_TIMEOUT; inside an entry, the work holds the tab selection through the selection executor and gives it
 * back when it returns. The bound's lapse ends the entry's wait on its work and aborts the signal the work's tab hold carries, so a hold the executor has yet
 * to grant takes nothing at its turn, while a hold already running finishes its own bounded steps. A native entry whose sequence never started then styles its
 * video through the styling-only sequence, and the queue moves on once that styling ends.
 */
let fullscreenQueue: Promise<void> = Promise.resolve();

/* How long a player's fullscreen may take to land before the raise goes ahead. After a fullscreen button's click or a fullscreen key's press, the page waits for
 * the change that trigger started and answers the moment it lands, so the bound is paid in full only by a trigger that starts no fullscreen. The page enforces it
 * on its own timer, so a slow round trip to the browser never stretches it.
 */
const FULLSCREEN_LANDING_BOUND_MS = 300;

/* The ceiling on a fullscreen sequence's hold of the tab selection. The longest sequence belongs to a profile that pairs a fullscreen button and a key with the
 * native path, each trigger waiting out FULLSCREEN_LANDING_BOUND_MS: an attempt pays the activation click's 100 ms pause, each trigger's wait, the 200 ms verify
 * wait and the 500 ms retry delay, the first attempt without the click and the last without the retry delay, and the escalation tail repeats the click, the
 * triggers and the verify wait. Those waits sum to 4.5 s, and the round trips between the steps bring a responsive page to about 5 s. Six seconds leaves that
 * room and still bounds a slow page: past the ceiling the selection goes back and the sequence's remaining steps run deselected into its own escalation and
 * warning. A correction holds the selection under the same ceiling. Its longest body is a frame's: an ancestor's exit and its settle, then the request and its
 * settle, each settle reading for at most FULLSCREEN_CHAIN_SETTLE_MS, which with their round trips come to about 2.5 s on a responsive page and fit inside the
 * ceiling with room to spare.
 */
const FULLSCREEN_SELECTION_CEILING_MS = 6000;

/* The bound on every evaluate and lookup a fullscreen correction makes, before the tab hold and inside it: its chain reads, an ancestor's exit, the request
 * and the raise. A read before the hold gives up as quickly as one inside it, and one inside the hold, under FULLSCREEN_SELECTION_CEILING_MS, gives up well
 * inside that ceiling: the correction then answers failed, raises the video and gives the selection back before the ceiling passes, where the default evaluate
 * bound would hold the tab past it.
 */
const FULLSCREEN_EVALUATE_TIMEOUT_MS = 2000;

// The wait between one read of the fullscreen chain and the next while a correction's step settles.
const FULLSCREEN_CHAIN_POLL_MS = 100;

// How long a correction's step in a frame reads the fullscreen chain for the video before it gives up on that step.
const FULLSCREEN_CHAIN_SETTLE_MS = 1000;

// The bound on one fullscreen queue entry's work, a native sequence's or a correction's, from the entry's turn to the moment the entry stops waiting on it.
const FULLSCREEN_QUEUE_TIMEOUT = 10000;

/**
 * The collaborators the fullscreen path composes on: the clock and the tab-selection primitive that a native sequence, and a correction restoring the fullscreen
 * that sequence set up, each run inside, each joining the fullscreen queue. It is injected as a default parameter for the same reason CreatePageWithCaptureDeps
 * is in streaming/setup.ts - a test drives the sequence or the correction and observes the selection it takes with no live Chrome, while production uses the
 * real primitive this module already imports.
 */
export interface FullscreenDeps {

  // The clock the ladder's settle sleeps, its retry pauses, and the activation click's own pause run on, the one the queue bound arms on, and the one a
  // correction's reads are bounded on.
  readonly clock: Clock;

  readonly withTabSelected: typeof withTabSelected;
}

// The production collaborator.
export const defaultFullscreenDeps: FullscreenDeps = { clock: systemClock, withTabSelected };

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
 * Applies fullscreen styling to the video element using CSS and raises it into the browser's top layer to maximize the capture area. This approach works for all
 * sites regardless of their native fullscreen mechanism (keyboard shortcuts, JavaScript API, etc.).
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
 * stacking context on the page, so no ancestor's transform, containment, or stacking can trap or cover it, and the styling writes nothing on any element but the
 * video. The video carries the popover attribute only while it shows, because the browser renders a hidden element that still carries it as display: none and
 * refuses a native fullscreen request on a showing one. A video that is itself the fullscreen element already sits in the top layer and only sheds the
 * attribute. When another element is fullscreen, native fullscreen placed that element later in the top layer than a video already showing, so the video is
 * hidden and shown again to sit above it. A manual popover answers no light dismiss and no close request, so a click or an Escape on the page leaves it raised.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param important - When true, applies styles with !important priority to override site JavaScript that actively fights style changes.
 * @param options - The clock the styling's evaluate is bounded on, and how long that bound is, for a caller whose own steps run under a bound of their own.
 */
export async function applyVideoStyles(context: Frame | Page, selectorType: VideoSelectorType, important = false, options: EvaluateOptions = {}): Promise<void> {

  await evaluateWithAbort(context, (type: string, useImportant: boolean): void => {

    // Find the video element using the appropriate selection strategy.
    const video = window.__prismcastSelectVideo?.(type) ?? null;

    if(!video) {

      return;
    }

    // Apply fullscreen-like styling via CSS. This is more reliable than the native fullscreen API because it needs no tab selection and can't be blocked by
    // the site's CSP. When important is true, we use setProperty with "important" priority to override site JavaScript that re-applies its own styles after our
    // basic assignment.
    const priority = useImportant ? "important" : "";

    video.style.setProperty("background", "black", priority);
    video.style.setProperty("border", "none", priority);
    video.style.setProperty("cursor", "none", priority);
    video.style.setProperty("height", "100%", priority);
    video.style.setProperty("left", "0", priority);
    video.style.setProperty("margin", "0", priority);
    video.style.setProperty("max-height", "none", priority);
    video.style.setProperty("max-width", "none", priority);
    video.style.setProperty("object-fit", "contain", priority);
    video.style.setProperty("padding", "0", priority);
    video.style.setProperty("position", "fixed", priority);
    video.style.setProperty("rotate", "none", priority);
    video.style.setProperty("scale", "none", priority);
    video.style.setProperty("top", "0", priority);
    video.style.setProperty("transform", "none", priority);
    video.style.setProperty("transition", "none", priority);
    video.style.setProperty("translate", "none", priority);
    video.style.setProperty("width", "100%", priority);

    const fullscreenElement = document.fullscreenElement;

    // A video that is the fullscreen element is already in the top layer, and the browser refuses to show a popover whose element is fullscreen.
    if(fullscreenElement === video) {

      video.removeAttribute("popover");

      return;
    }

    try {

      if(video.matches(":popover-open")) {

        // A showing video already sits above the page. A fullscreen element may have entered the top layer after the video did, so the video is shown again.
        if(!fullscreenElement) {

          return;
        }

        video.hidePopover();
      }

      video.setAttribute("popover", "manual");
      video.showPopover();
    } catch {

      // A show or hide the browser refuses leaves the video styled but outside the top layer, and the attribute goes with it so a hidden popover never renders as
      // nothing. The verification that follows judges whether the styling alone fills the viewport.
      video.removeAttribute("popover");
    }
  }, [ selectorType, important ], options);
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

/**
 * How the page's wait after a fullscreen button or key ended, and what it found there.
 */
export interface FullscreenWait {

  // Whether the document had a fullscreen element when the wait answered.
  readonly fullscreen: boolean;

  // How long the wait ran in the page, in milliseconds.
  readonly ms: number;

  // How the wait ended: already when the document's fullscreen state differed from the read before the trigger as the wait began, change on the document's
  // fullscreenchange, error on its fullscreenerror, and bound when FULLSCREEN_LANDING_BOUND_MS passed with neither.
  readonly tag: "already" | "bound" | "change" | "error";
}

/**
 * Waits in the page for the fullscreen change a fullscreen button's click or a fullscreen key's press started, and answers whether the document has a fullscreen
 * element once the wait ends. A page's fullscreen request lands after the call that made it returns, and the styling that follows raises the video into the top
 * layer, where a later entry draws above an earlier one: a raise ahead of the player's fullscreen is covered by the player's container, or makes the player's own
 * request on the video fail the ready check that refuses a showing popover. The browser sets the fullscreen element before it fires fullscreenchange, so a change
 * that landed before the wait began answers at once; otherwise the wait answers on the document's fullscreenchange, on its fullscreenerror for a request the
 * browser refused, or at its bound for a trigger that started nothing. It removes its listeners and clears its timer before it answers, so nothing it armed
 * outlives it, and each outcome is logged under browser:video.
 * @param context - The frame or page containing the video element, whose document the wait watches.
 * @param fullscreenBefore - Whether that document had a fullscreen element before the trigger ran.
 * @param trigger - The trigger the wait follows, which its debug line names.
 * @returns Whether the document has a fullscreen element as the wait ends, or the read before the trigger when the wait could not run.
 * @throws EvaluateAbortError when the stream ends during the wait, the way the read before the triggers propagates it.
 */
async function waitForFullscreenChange(context: Frame | Page, fullscreenBefore: boolean, trigger: "button" | "key"): Promise<boolean> {

  try {

    const wait = await evaluateWithAbort(context, async (before: boolean, boundMs: number): Promise<FullscreenWait> => {

      const started = performance.now();
      const answer = (tag: FullscreenWait["tag"]): FullscreenWait => {

        return { fullscreen: Boolean(document.fullscreenElement), ms: Math.round(performance.now() - started), tag };
      };

      const current = answer("already");

      if(current.fullscreen !== before) {

        return current;
      }

      const { promise, resolve } = Promise.withResolvers<FullscreenWait>();
      const listeners = new AbortController();

      const settle = (tag: FullscreenWait["tag"]): void => {

        listeners.abort();
        clearTimeout(timer);
        resolve(answer(tag));
      };

      const timer = setTimeout(() => settle("bound"), boundMs);

      document.addEventListener("fullscreenchange", () => settle("change"), { signal: listeners.signal });
      document.addEventListener("fullscreenerror", () => settle("error"), { signal: listeners.signal });

      return promise;
    }, [ fullscreenBefore, FULLSCREEN_LANDING_BOUND_MS ]);

    LOG.debug("browser:video", "The wait after the fullscreen %s answered %s in %sms.", trigger, wait.tag, wait.ms);

    return wait.fullscreen;
  } catch(error) {

    if(error instanceof EvaluateAbortError) {

      throw error;
    }

    LOG.debug("browser:video", "The wait after the fullscreen %s could not run, so it is read as reaching its bound: %s.", trigger, formatError(error));

    return fullscreenBefore;
  }
}

/**
 * Triggers fullscreen mode using the appropriate method for the site. Different sites have different fullscreen implementations:
 *
 * - Fullscreen button (fullscreenSelector): When configured, this is tried first by clicking the site's own fullscreen control, which uses the site's native
 *   mechanism and is the most reliable approach when the button is present.
 *
 * - Keyboard shortcuts (fullscreenKey): Many players use "f" as a keyboard shortcut that toggles fullscreen. We send this keypress to activate the player's
 *   native fullscreen mode, and only while nothing in the tab is fullscreen, because a retry or a monitor recovery that sent it again would take the player back
 *   out.
 *
 * - JavaScript Fullscreen API (useRequestFullscreen): Some players require calling video.requestFullscreen() directly. This may trigger browser permission
 *   prompts or be blocked by CSP, but works on many sites. The call runs only when the sequence uses the native API, because Chrome grants the request only to
 *   its window's selected tab, which that sequence holds. Every evaluate carries a user gesture, so the selection is what a request made outside the sequence
 *   lacks.
 *
 * Note that we also apply CSS-based fullscreen styling separately (in applyVideoStyles), which provides a reliable fallback when native fullscreen methods fail.
 * That styling raises the video into the top layer, so any native trigger first lowers it: the browser refuses a fullscreen request on a showing popover, and a
 * video raised above the page would take a click meant for the site's own fullscreen control. The raise also has to follow the fullscreen a trigger starts,
 * because a later entry in the top layer draws above an earlier one. The API branch awaits its own request, while a button's click and a key's press return
 * before the player's fullscreen lands, so after each the page waits for the change that trigger started, bounded by FULLSCREEN_LANDING_BOUND_MS.
 *
 * The step before the triggers reads whether the video's document already has a fullscreen element, which each wait measures its change against and the key's
 * guard reads. When the video sits in a frame, the guard also reads the page's main frame, because every fullscreen in the tab shows on the top document while
 * one made on the top page never reaches the frame's. The wait and the guard each have a limit on a profile whose video sits in a frame and which carries a
 * fullscreen button: page.click acts on the main frame, so the fullscreen the button starts lands on the top document, where the frame's wait never sees it and
 * runs to its bound, and the guard's read of the main frame, taken before the click, misses it too.
 * @param page - The Puppeteer page object, used for keyboard input, for clicking the fullscreen button when fullscreenSelector is configured, and for reading the
 *   main frame when the video sits in a frame.
 * @param context - The frame or page containing the video element.
 * @param profile - The site profile indicating fullscreen method.
 * @param selectorType - The video selector type for finding the element.
 * @param useNativeFullscreen - Whether the sequence uses the native Fullscreen API, which gates the requestFullscreen() call.
 */
export async function triggerFullscreen(
  page: Page,
  context: Frame | Page,
  profile: ResolvedSiteProfile,
  selectorType: VideoSelectorType,
  useNativeFullscreen: boolean
): Promise<void> {

  // A profile that declares no trigger, on a sequence that does not use the API, has nothing to run here and pays no round trip.
  if(!profile.fullscreenSelector && !profile.fullscreenKey && !useNativeFullscreen) {

    return;
  }

  /* Every fullscreen in the tab shows on the top document, while one made on the top page never reaches a frame's document, so when the video sits in a frame
   * the key's guard also reads the page's main frame. That read comes first, because the lowering below depends on whether the key will go out.
   */
  const topFullscreen = (profile.fullscreenKey && (context !== page)) ?
    await evaluateWithAbort(page, (): boolean => Boolean(document.fullscreenElement)) : false;

  /* Read whether the video's document already has a fullscreen element, and lower the video out of the top layer when a trigger will run: the button, the API,
   * or the key while nothing in the tab is fullscreen. Removing the popover attribute hides a showing popover and leaves no hidden one behind, where
   * hidePopover() would leave the attribute on a video the browser then renders as display: none, even once that video is the fullscreen element. The styling
   * that follows the triggers raises the video again, and a video no trigger will meet keeps its place in the top layer.
   */
  let fullscreen = await evaluateWithAbort(context, (type: string, lowerForTrigger: boolean, lowerForKey: boolean): boolean => {

    const fullscreenNow = Boolean(document.fullscreenElement);

    if(lowerForTrigger || (lowerForKey && !fullscreenNow)) {

      window.__prismcastSelectVideo?.(type)?.removeAttribute("popover");
    }

    return fullscreenNow;
  }, [ selectorType, Boolean(profile.fullscreenSelector) || useNativeFullscreen, Boolean(profile.fullscreenKey) && !topFullscreen ]);

  // Try clicking a fullscreen button if configured. This fires before keyboard and API methods because clicking the site's own fullscreen control is the most
  // reliable approach - it uses the site's native mechanism. The element existence check guards against toggle buttons that have changed state or disappeared
  // (e.g., after the player is already maximized). Keyboard and API methods serve as fallbacks below.
  if(profile.fullscreenSelector) {

    // The branch's configured selector is held in a const because the compiler does not carry a branch's narrowing into the bounded calls' closures.
    const fullscreenSelector = profile.fullscreenSelector;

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

      LOG.warn("Could not click fullscreen button %s: %s.", fullscreenSelector, formatError(error));
    }

    // The fullscreen a click starts lands after the click returns, so the page waits for that change before anything that follows reads or raises the video.
    if(clicked) {

      fullscreen = await waitForFullscreenChange(context, fullscreen, "button");
    }
  }

  // Try the keyboard shortcut if configured, typically "f". Common players toggle fullscreen on that key, so it goes out only while neither the video's document,
  // as last read, nor the page's main frame shows a fullscreen element, and the page then waits for the change the keypress started.
  if(profile.fullscreenKey && !fullscreen && !topFullscreen) {

    // The branch's configured key is held in a const because the compiler does not carry a branch's narrowing into the bounded call's closure.
    const fullscreenKey = profile.fullscreenKey;

    await withEvaluateBound(() => page.keyboard.type(fullscreenKey));
    await waitForFullscreenChange(context, fullscreen, "key");
  }

  // Try the JavaScript Fullscreen API when the sequence uses it. This calls video.requestFullscreen() which may trigger browser fullscreen mode. We await the
  // promise so the styling that follows meets the fullscreen state the request settled. The catch suppresses errors (the retry logic in ensureFullscreen handles
  // failures via document.fullscreenElement checking).
  if(useNativeFullscreen) {

    try {

      await evaluateWithAbort(context, async (type: string): Promise<void> => {

        const video = window.__prismcastSelectVideo?.(type) ?? null;

        // Request fullscreen if the API is available. Await the promise so the transition begins before we return.
        if(video?.requestFullscreen) {

          try {

            await video.requestFullscreen();
          } catch {

            // Fullscreen may be refused by browser policy, by CSP, or for a tab its window has not selected. The retry logic in ensureFullscreen handles this.
          }
        }
      }, [selectorType]);
    } catch(error) {

      LOG.debug("browser:video", "Could not trigger fullscreen: %s.", formatError(error));
    }
  }
}

/**
 * Verifies that the video element is filling the viewport, indicating that fullscreen styling was successfully applied. The measurement is the part of the video's
 * bounding rectangle that lands inside the viewport, which is what the capture composites. The raw box dimensions are the wrong instrument: a full-sized element
 * that a site's own transform has moved off-center still reports its full width and height while showing only the slice that remains on screen.
 *
 * The styling hands the video the viewport as its box and lets object-fit render the content's own aspect inside it, so a letterboxed picture is something the
 * box shows rather than a smaller box. Both axes are therefore asked the same question: a box that covers one of them and falls short on the other has been
 * clamped or moved by the page, which is the defeat this exists to catch. The threshold sits below a full viewport as measurement slack rather than shape
 * slack - a scrollbar or a strip of browser chrome the viewport metric counts, and CSS rounding at the box's edges.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @returns True if the video appears to be fullscreen, false if it does not, or null if the check could not be performed (e.g. context destroyed).
 */
export async function verifyFullscreen(context: Frame | Page, selectorType: VideoSelectorType): Promise<Nullable<boolean>> {

  try {

    return await evaluateWithAbort(context, (type: string): boolean => {

      const video = window.__prismcastSelectVideo?.(type) ?? null;

      if(!video) {

        return false;
      }

      const rect = video.getBoundingClientRect();
      const viewportWidth = window.innerWidth;
      const viewportHeight = window.innerHeight;

      /* How much of the box lands inside the viewport along one axis: the overlap between the box's span and the viewport's, clamped at zero for a box that
       * misses the viewport entirely. One helper serves both axes so the clip is expressed once, and it reads only the four values every rectangle carries.
       */
      const visibleExtent = (start: number, size: number, limit: number): number => Math.max(0, Math.min(start + size, limit) - Math.max(start, 0));

      // Calculate how much of the viewport the video fills in each dimension.
      const widthRatio = visibleExtent(rect.left, rect.width, viewportWidth) / viewportWidth;
      const heightRatio = visibleExtent(rect.top, rect.height, viewportHeight) / viewportHeight;

      // The share of each axis the box has to cover. What it leaves is room for the measurement to be slightly off, never room for a box of a different shape.
      const FILL_THRESHOLD = 0.85;

      const fillsWidth = widthRatio >= FILL_THRESHOLD;
      const fillsHeight = heightRatio >= FILL_THRESHOLD;

      return fillsWidth && fillsHeight;
    }, [selectorType]);
  } catch(_error) {

    // If we can't evaluate (page closed, frame detached), return null to signal that the check was inconclusive rather than reporting a false layout change.
    return null;
  }
}

/**
 * Checks whether the browser's native fullscreen mode is active by examining document.fullscreenElement. This is a stronger signal than CSS dimension checking
 * because it confirms the picture got past the player's own box: for a player embedded in an iframe, the dimension check measures the video against the frame's
 * viewport, which is the box the site sized on the top page, and only native fullscreen carries the picture beyond it. Used to verify requestFullscreen()
 * succeeded for profiles that rely on the JavaScript Fullscreen API.
 * @param context - The frame or page to check.
 * @returns True if native fullscreen is active, false otherwise.
 */
async function isNativeFullscreenActive(context: Frame | Page): Promise<boolean> {

  try {

    return await evaluateWithAbort(context, (): boolean => {

      return document.fullscreenElement !== null;
    });
  } catch {

    // If we can't evaluate (page closed, frame detached), assume fullscreen is not active.
    return false;
  }
}

/**
 * Clicks the center of the video element, a second source of user activation beside the one every evaluate carries. Puppeteer issues each evaluate with a user
 * gesture, so the request a retry sends has its activation whether or not the click lands, and the click adds a trusted one of its own: page.mouse.click()
 * dispatches real pointer events that Chrome recognizes as user gestures. The click may toggle play/pause on some players - the health monitor handles
 * re-starting playback if needed.
 *
 * Note: page.mouse.click() uses page-level coordinates, while getBoundingClientRect() inside an iframe returns iframe-relative coordinates. A profile that turns
 * the native call on for an iframe-embedded player carries both useRequestFullscreen and needsIframeHandling, so for those tunes the computed point can be
 * offset from the real video position. That is tolerated here: the click only adds a trusted user gesture, which any in-page click provides - it does not need
 * to land precisely on the video - and the evaluate's own gesture stands whether or not it lands.
 * @param page - The Puppeteer page object.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param clock - The clock the pause after the click runs on.
 */
async function clickVideoForActivation(page: Page, context: Frame | Page, selectorType: VideoSelectorType, clock: Clock): Promise<void> {

  try {

    const coords = await evaluateWithAbort(context, (type: string): Nullable<{ x: number; y: number }> => {

      const video = window.__prismcastSelectVideo?.(type) ?? null;

      if(!video) {

        return null;
      }

      const rect = video.getBoundingClientRect();

      return { x: rect.left + (rect.width / 2), y: rect.top + (rect.height / 2) };
    }, [selectorType]);

    if(coords) {

      await withEvaluateBound(() => page.mouse.click(coords.x, coords.y));
      await clock.delay(100);
    }
  } catch {

    // Click failure is non-fatal - the retry's request still carries the user gesture its own evaluate supplies.
  }
}

/**
 * Ensures the video is displayed fullscreen with verification and retry logic. For profiles that use the native Fullscreen API, this serializes through a
 * promise-chain mutex so only one tab activates fullscreen at a time - Chrome grants the API to the tab its window has selected, and concurrent tabs would take
 * the selection from each other. When skipNativeFullscreen is true (monitor recovery), the mutex is bypassed entirely.
 * @param page - The Puppeteer page object for keyboard input.
 * @param context - The frame or page containing the video element.
 * @param profile - The site profile indicating fullscreen method.
 * @param selectorType - The video selector type for finding the element.
 * @param skipNativeFullscreen - When true, skips Fullscreen API-specific actions (click-for-activation, native fullscreen verification, API retries). CSS styling
 *   still runs, and so do the fullscreen button and the keyboard shortcut, each followed by the page's wait for the fullscreen it starts, the shortcut only while
 *   nothing in the tab is fullscreen. Used during monitor recovery, which holds no tab selection for a request to run in and where click-for-activation can
 *   interfere with playback.
 * @param deps - The injected tab-selection collaborator; defaults to defaultFullscreenDeps. Threaded so a test observes the selection a sequence takes without a
 *   live Chrome, the same collaborator-injection boundary CreatePageWithCaptureDeps uses in streaming/setup.ts.
 */
export async function ensureFullscreen(
  page: Page,
  context: Frame | Page,
  profile: ResolvedSiteProfile,
  selectorType: VideoSelectorType,
  skipNativeFullscreen?: boolean,
  deps: FullscreenDeps = defaultFullscreenDeps
): Promise<void> {

  const useNativeFullscreen = profile.useRequestFullscreen && !skipNativeFullscreen;

  // Inject a persistent stylesheet to hide site-specific overlay elements (e.g., player control bars, toolbars) that would otherwise appear in the captured stream.
  // The style tag persists for the page lifetime. Duplicate injections from recovery calls are harmless because the reapplied rules produce the same computed
  // style, though each call does add another <style> tag to the DOM.
  if(profile.hideSelector) {

    const css = profile.hideSelector + " { display: none !important; }";

    try {

      // The tag stays in the page, so the handle naming it is released at once, and one that lands after the bound gave up is released as it arrives.
      const tag = await withDisposingBound(() => page.addStyleTag({ content: css }), async (late) => late?.dispose());

      void tag.dispose();
    } catch {

      // A page that refuses the stylesheet still runs the fullscreen sequence below, with the overlays it would have hidden left in place.
    }
  }

  // CSS-only path (monitor recovery or profiles without native fullscreen). No serialization needed - CSS styling works fine from background tabs.
  if(!useNativeFullscreen) {

    return runFullscreenSequence(page, context, profile, selectorType, false, deps.clock);
  }

  // Native fullscreen path. Serialize through the fullscreen queue so only one tab at a time goes through select -> requestFullscreen -> verify. Without this,
  // concurrent streams take the selection from each other and all fullscreen attempts silently fail.
  fullscreenQueue = fullscreenQueue.then(async (): Promise<void> => {

    /* The entry's bound, as a signal the tab hold carries beside the wait below: a hold the selection executor has yet to grant when the bound lapses takes
     * nothing at its turn, so a lapsed entry's native sequence never runs late on a page that has moved on.
     */
    const bound = timeoutSignal(FULLSCREEN_QUEUE_TIMEOUT, { clock: deps.clock, reason: new Error("Fullscreen queue entry timed out.") });

    // Whether the body began the native sequence. It is widened to boolean because the compiler cannot see the assignment made inside the body's closure.
    let started = false as boolean;

    try {

      await waitWithSignal(deps.withTabSelected(page, async (): Promise<void> => {

        // A body that runs after the bound lapsed, its select having begun just before, leaves the page to the styling-only sequence the entry runs instead.
        if(bound.signal.aborted) {

          return;
        }

        started = true;

        await runFullscreenSequence(page, context, profile, selectorType, true, deps.clock);
      }, { ceilingMs: FULLSCREEN_SELECTION_CEILING_MS, signal: bound.signal }), bound.signal);
    } catch(error) {

      // A login on screen refused the hold before it took anything, which is no failure: the video is styled below, and the correction restores the native
      // fullscreen once the login ends.
      if(error instanceof LoginOnScreenError) {

        LOG.debug("browser:video", "A login is on screen, so the video is styled without its native fullscreen.");
      } else {

        LOG.warn("Fullscreen queue entry failed: %s.", formatError(error));
      }
    } finally {

      bound.cancel();
    }

    /* An entry whose native sequence never started still styles its video, through the styling-only sequence the CSS-only path runs, and does so before the
     * queue moves on, so no later entry's sequence overlaps it. A sequence that started is left to finish inside its own hold when the bound lapses
     * mid-sequence, so no second sequence ever runs beside it on the page. A styling-only sequence that fails warns, as the entry's other failures do, and the
     * tune keeps recording, the monitor's styling pass meeting the page again. So no native entry rejects, and the queue chains on each entry with no failure for
     * a later one to inherit.
     */
    if(!started) {

      try {

        await runFullscreenSequence(page, context, profile, selectorType, false, deps.clock);
      } catch(error) {

        LOG.warn("Fullscreen queue entry failed: %s.", formatError(error));
      }
    }
  });

  await fullscreenQueue;
}

/**
 * Runs the fullscreen sequence with verification and retry logic. This function orchestrates the fullscreen process:
 *
 * 1. Initial attempt: Trigger native fullscreen by the profile's own mechanism, then apply the CSS styling that raises the video into the top layer
 * 2. Verify: Check video dimensions and, when the native Fullscreen API is in use, confirm document.fullscreenElement is set
 * 3. Simple retry: If verification fails, click the video, a second source of user activation beside the evaluate's own, and retry
 * 4. Escalate: If simple retries fail, re-apply the styling at important priority, after a final activation click and trigger when the native call is in use
 *
 * The retry approach handles timing issues (page still initializing). Every evaluate already carries a user gesture, so a request has its activation on any
 * attempt, and the click a retry adds on the native path is a trusted gesture of its own beside it; what the native path needs and monitor recovery lacks is
 * the tab selection the caller holds for the whole sequence. The trigger runs before the styling because native fullscreen places its element in the top
 * layer, and a raise that follows it is what keeps the video above that element. The escalation writes nothing beyond the video's own style: the top layer
 * already keeps every other element from trapping or covering the video, so what is left to answer is a site that overrides the ordinary styling pass, which
 * important priority outranks.
 * @param page - The Puppeteer page object for keyboard input.
 * @param context - The frame or page containing the video element.
 * @param profile - The site profile indicating fullscreen method.
 * @param selectorType - The video selector type for finding the element.
 * @param useNativeFullscreen - Whether to use the native Fullscreen API (click-for-activation, API verification). The caller selects the tab for the whole
 *   sequence when this is set, because Chrome grants the API to the selected tab.
 * @param clock - The clock every settle and retry pause in the ladder runs on.
 */
async function runFullscreenSequence(
  page: Page,
  context: Frame | Page,
  profile: ResolvedSiteProfile,
  selectorType: VideoSelectorType,
  useNativeFullscreen: boolean,
  clock: Clock
): Promise<void> {

  // Configuration for retry behavior. These values are tuned for typical page load timing.
  const maxSimpleRetries = 3;
  const retryDelay = 500;
  const verifyDelay = 200;

  /* The pause before each verification gives the browser time to apply the styling and any fullscreen request, which a fullscreen that already holds has had,
   * so a read taken at once that finds the video filling the viewport and, on the native path, the document's fullscreen active stands in for the read after
   * the pause. Every other reading pays the pause and reads again as the verification below does, so each retry, escalation and warning comes from the read
   * taken after the pause. A fullscreen the site undoes just after a read that found it holding is left to the monitor's styling pass and its correction.
   * Answers whether the read taken at once found the fullscreen holding.
   */
  const pauseUnlessHeld = async (): Promise<boolean> => {

    if((await verifyFullscreen(context, selectorType) === true) && (!useNativeFullscreen || await isNativeFullscreenActive(context))) {

      return true;
    }

    await clock.delay(verifyDelay);

    return false;
  };

  for(let attempt = 1; attempt <= maxSimpleRetries; attempt++) {

    // On retry when the native Fullscreen API is in use, click the video, a second source of user activation beside the user gesture the request's own evaluate
    // carries, so a retry meets the request with a trusted click's activation as well.
    if((attempt > 1) && useNativeFullscreen) {

      // eslint-disable-next-line no-await-in-loop
      await clickVideoForActivation(page, context, selectorType, clock);
    }

    // Trigger native fullscreen using the site's preferred method (fullscreen button, keyboard shortcut, or JavaScript API).
    // eslint-disable-next-line no-await-in-loop
    await triggerFullscreen(page, context, profile, selectorType, useNativeFullscreen);

    // Apply CSS styles to make the video fill the viewport and raise it into the top layer, after the trigger so the raise follows any native request.
    // eslint-disable-next-line no-await-in-loop
    await applyVideoStyles(context, selectorType);

    // Wait a moment for fullscreen to take effect, unless it already holds. The browser needs time to process the style changes and any fullscreen API calls.
    // eslint-disable-next-line no-await-in-loop
    const heldAtAttempt = await pauseUnlessHeld();

    // Verify that fullscreen succeeded by checking video dimensions.
    // eslint-disable-next-line no-await-in-loop
    const isFullscreen = heldAtAttempt || await verifyFullscreen(context, selectorType);

    if(isFullscreen) {

      // For profiles that use the Fullscreen API, also verify that native fullscreen is active. CSS styling alone makes verifyFullscreen() pass based on
      // dimensions, but those are measured inside the player's own box, and the browser's native fullscreen mode is what carries an iframe player past it.
      if(useNativeFullscreen) {

        // eslint-disable-next-line no-await-in-loop
        const nativeActive = heldAtAttempt || await isNativeFullscreenActive(context);

        if(!nativeActive) {

          if(attempt < maxSimpleRetries) {

            LOG.debug("browser:video", "Native fullscreen not active (attempt %s/%s). Retrying with user activation.", attempt, maxSimpleRetries);

            // eslint-disable-next-line no-await-in-loop
            await clock.delay(retryDelay);
          }

          continue;
        }
      }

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

  // When the native Fullscreen API is in use, click for a second source of activation beside the evaluate's own and trigger once more, ahead of the styling so
  // the raise follows the request.
  if(useNativeFullscreen) {

    await clickVideoForActivation(page, context, selectorType, clock);
    await triggerFullscreen(page, context, profile, selectorType, useNativeFullscreen);
  }

  await applyVideoStyles(context, selectorType, true);

  // Final verification after the escalation, paused for as an attempt's is.
  const heldAtEscalation = await pauseUnlessHeld();
  const finalCheck = heldAtEscalation || await verifyFullscreen(context, selectorType);

  if(!finalCheck) {

    LOG.warn("Fullscreen could not be verified, even after forcing the fullscreen styling. The video may not fill the captured picture.");

    return;
  }

  // When the native Fullscreen API is in use, also verify native fullscreen is active after escalation.
  if(useNativeFullscreen) {

    const nativeActive = heldAtEscalation || await isNativeFullscreenActive(context);

    if(!nativeActive) {

      LOG.warn("The video fills its viewport but native fullscreen is not active. The capture may be confined to the player's own box.");

      return;
    }
  }

  LOG.debug("browser:video", "Fullscreen succeeded after the styling was re-applied at important priority.");
}

// The fullscreen correction.

/**
 * Who holds the fullscreen chain a native sequence sets up: the video, another element in some document on the chain, or nobody, the fullscreen having dropped
 * out.
 */
export type FullscreenOwner = "none" | "other" | "video";

/**
 * An ancestor holding another element above the frame below it on the way to a video its own document still holds: the takeover an ancestor's exit mends.
 */
interface FullscreenTakeover {

  // The ancestor whose document holds another element.
  readonly ancestor: Frame;

  // The frame below the ancestor, whose element the ancestor's fullscreen element is compared with.
  readonly frame: Frame;
}

/**
 * The fullscreen chain as one walk reads it: who holds it, what the video's own document holds, and where an ancestor's exit can mend it.
 */
interface FullscreenChain {

  // What the video's own document holds.
  readonly own: FullscreenOwner;

  // Who holds the whole chain, the answer readFullscreenOwner gives.
  readonly owner: FullscreenOwner;

  // The ancestor holding another element above a video its own document holds, or null when the walk found no such ancestor.
  readonly takeover: Nullable<FullscreenTakeover>;
}

/**
 * Runs one function in an ancestor's document against the element of the frame below it on the way to the video, so every such call, an ancestor's read and
 * its exit among them, takes the one lookup. The frame's element is looked up through withDisposingBound, so a hung lookup holds the call no longer than any
 * evaluate, and a lookup the bound interrupts has its handle disposed if one arrives later. The handle a lookup hands back is released once the function has
 * run, whatever it answers.
 * @param frame - The frame whose element the function is handed.
 * @param parent - The ancestor, the frame's parent frame, whose document the function runs in.
 * @param pageFunction - The function the ancestor's document runs, handed the frame's element.
 * @param options - The clock the lookup and the evaluate are bounded on, and how long that bound is.
 * @returns What the function answers, or null when the frame has no element to look up.
 * @throws What the lookup or the ancestor's evaluate rejects with, the bound's own lapse among it.
 */
async function evaluateAgainstFrame<T>(frame: Frame, parent: Frame, pageFunction: (frameElement: unknown) => T,
  options: EvaluateOptions): Promise<Nullable<Awaited<T>>> {

  // A lookup the bound gave up on can still hand back a handle, which nothing else holds to release.
  const element = await withDisposingBound(() => frame.frameElement(), async (late) => late?.dispose(), options);

  if(!element) {

    return null;
  }

  try {

    return await evaluateWithAbort(parent, pageFunction, [element], options);
  } finally {

    void element.dispose();
  }
}

/**
 * Reads whether one ancestor document holds the chain: whether its fullscreen element is the frame below it on the way to the video.
 * @param frame - The frame whose element the ancestor's fullscreen element is compared with.
 * @param parent - The ancestor, the frame's parent frame.
 * @param options - The clock the lookup and the evaluate are bounded on, and how long that bound is.
 * @returns "video" when the ancestor's fullscreen element is the frame, "other" when it is another element, "none" when it has none, and null when the frame
 *          has no element to look up.
 * @throws What the lookup or the ancestor's evaluate rejects with, the bound's own lapse among it.
 */
async function readAncestorHold(frame: Frame, parent: Frame, options: EvaluateOptions): Promise<Nullable<FullscreenOwner>> {

  return evaluateAgainstFrame(frame, parent, (frameElement: unknown): FullscreenOwner => {

    const fullscreenElement = document.fullscreenElement;

    if(!fullscreenElement) {

      return "none";
    }

    return (fullscreenElement === frameElement) ? "video" : "other";
  }, options);
}

/**
 * Exits a takeover in the ancestor's document that holds it. Exiting pops the other element from that document's fullscreen, which, in an out-of-process frame (where
 * it was observed), leaves the frame below it in front, so the chain comes back without the video ever leaving its own document's fullscreen. An exit that also takes
 * the video out of its own document's fullscreen leaves the chain naming no takeover, and the correction's request step restores it. The document is read at the call,
 * and it exits only while its fullscreen element is another element than that frame, so a takeover that ended before the call is left as it stands, the frame back in
 * front or nothing fullscreen there at all.
 * @param takeover - The ancestor holding another element, beside the frame below it.
 * @param options - The clock the lookup and the evaluate are bounded on, and how long that bound is.
 * @throws What the lookup, the ancestor's evaluate or its exit rejects with, the bound's own lapse among it.
 */
async function exitFullscreenTakeover(takeover: FullscreenTakeover, options: EvaluateOptions): Promise<void> {

  await evaluateAgainstFrame(takeover.frame, takeover.ancestor, async (frameElement: unknown): Promise<void> => {

    const fullscreenElement = document.fullscreenElement;

    if(fullscreenElement && (fullscreenElement !== frameElement)) {

      await document.exitFullscreen();
    }
  }, options);
}

/**
 * Walks the fullscreen chain a native sequence sets up: the selected video as its document's fullscreen element and, when the video sits in a frame, each frame
 * on the way up as its parent document's fullscreen element. The walk exists because no one document shows the whole chain: a takeover by the top page shows
 * only in the top document, whose fullscreen element is then something other than the frame, and a frame's own takeover only in the frame's document, since
 * every document above it still holds the frame.
 *
 * The video's document is read first, and another element fullscreen there is the owner with no ancestor read. Otherwise each ancestor is read against the
 * element of the frame below it, and the first ancestor holding another element is the owner and ends the walk. That ancestor is named as the takeover only above
 * a video its own document still holds, the one break an ancestor's exit mends; above a video its document does not hold, a request restores the chain. A frame
 * that reads detached ends the walk with null rather than reading on, because a detached frame's parentFrame() reads as the top, and so does a frame whose
 * element cannot be found.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param options - The clock every evaluate and lookup of the walk is bounded on, and how long that bound is.
 * @returns The chain, or null when the selector finds no video, a frame on the way up has no element to look up, or a frame reads detached.
 * @throws What any evaluate or lookup of the walk rejects with, the bound's own lapse among it.
 */
async function walkFullscreenChain(context: Frame | Page, selectorType: VideoSelectorType, options: EvaluateOptions): Promise<Nullable<FullscreenChain>> {

  const own = await evaluateWithAbort(context, (type: string): Nullable<FullscreenOwner> => {

    const video = window.__prismcastSelectVideo?.(type) ?? null;

    if(!video) {

      return null;
    }

    const fullscreenElement = document.fullscreenElement;

    if(!fullscreenElement) {

      return "none";
    }

    return (fullscreenElement === video) ? "video" : "other";
  }, [selectorType], options);

  if(own === null) {

    return null;
  }

  // A page is the top document, so only a frame has ancestors to read.
  if((own === "other") || !("parentFrame" in context)) {

    return { own, owner: own, takeover: null };
  }

  let owner: FullscreenOwner = own;

  for(let frame: Frame = context; ;) {

    if(frame.detached) {

      return null;
    }

    const parent = frame.parentFrame();

    if(!parent) {

      return { own, owner, takeover: null };
    }

    // Sequential by design: each ancestor is read against the frame below it, and an ancestor holding another element ends the walk.
    // eslint-disable-next-line no-await-in-loop
    const held = await readAncestorHold(frame, parent, options);

    if(held === null) {

      return null;
    }

    if(held === "other") {

      return { own, owner: "other", takeover: (own === "video") ? { ancestor: parent, frame } : null };
    }

    if(held === "none") {

      owner = "none";
    }

    frame = parent;
  }
}

/**
 * Reads who holds the fullscreen chain a native sequence sets up, through the one walk a correction reads too, so the monitor's steady ticks and a correction
 * never judge the chain by different reads.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param options - The clock every evaluate and lookup of the read is bounded on, and how long that bound is.
 * @returns "other" when any document on the chain holds a fullscreen element off it, "video" when the whole chain holds, "none" when the fullscreen dropped out,
 *          and null when the selector finds no video or any read fails.
 */
export async function readFullscreenOwner(context: Frame | Page, selectorType: VideoSelectorType,
  options: EvaluateOptions = {}): Promise<Nullable<FullscreenOwner>> {

  try {

    return (await walkFullscreenChain(context, selectorType, options))?.owner ?? null;
  } catch {

    return null;
  }
}

/**
 * How a correction answered. It declined when the caller's check before the tab hold read false, or when the tab hold was refused because a login is on screen,
 * and was not needed when the chain held, could not be read, or the stream ended; once it took the tab hold, it restored the chain or failed, and each of those
 * answers carries the cause the chain read found.
 */
export type FullscreenRestore = { readonly result: "declined" | "not-needed" } |
  { readonly cause: Exclude<FullscreenOwner, "video">; readonly result: "failed" | "restored" };

/* A correction's progress through its queue entry, the one value the queue bound's lapse, the check right before the tab hold and the tab hold's body each read:
 * reading the chain; holding, from the moment the work asks the selection executor for the tab hold, with the cause the read found; or answered.
 */
type CorrectionProgress = { readonly phase: "answered" } | { readonly cause: Exclude<FullscreenOwner, "video">; readonly phase: "holding" } |
  { readonly phase: "reading" };

/**
 * Restores the fullscreen chain a native sequence set up once a site takes it or it drops out. The correction is one entry on the fullscreen queue, so it runs
 * after any native sequence in flight and before any queued after it. At its turn it reads the chain and stops there when the chain holds or cannot be read.
 * Otherwise it asks the caller whether it may take the tab hold, and with leave runs its steps inside a hold of the tab selection under
 * FULLSCREEN_SELECTION_CEILING_MS. Every evaluate carries a user gesture, so the tab selection is all an exit or a request needs beyond it.
 *
 * When the chain read found the video's own document holding the video under an ancestor holding another element, that ancestor's document exits its fullscreen first,
 * popping the takeover, which, in an out-of-process frame (where it was observed), leaves the frame below it in front without the video ever leaving fullscreen.
 * Otherwise, or when that exit leaves the chain still broken, the request step acts on the page as it stands at the step's start. With no exit before it, a frame's chain
 * is walked once more and the correction answers restored when it holds the video, and in a page, whose one document is the whole chain, the request's evaluate does
 * nothing while the video is its document's fullscreen element, so a chain that healed while the correction waited for its hold is never exited and re-entered. Otherwise
 * one evaluate in the video's document makes the request: in a frame, that document exits its own fullscreen while the video holds it, because the browser answers a
 * request on a video that is already its document's fullscreen element by changing nothing, then the video's popover attribute is removed, since the browser refuses a
 * fullscreen request on a showing popover, and the video's fullscreen is requested, which per the Fullscreen standard fullscreens every frame up to the top page. Each
 * exit and each request reads its document at the call and acts only on what that document holds then, so a takeover that ended while the correction waited for its hold,
 * or a video that lost its document's fullscreen meanwhile, is never exited.
 *
 * Each step then settles: the whole chain is read on the poll policy until it holds the video, for FULLSCREEN_CHAIN_SETTLE_MS in a frame, because an
 * out-of-process ancestor reflects a change later than the frame's own call resolves, and once in a page, whose one document is the whole chain. The correction
 * answers restored from inside the tab hold as soon as a settle reads the video, so the give-back never turns a landed fix into a failure. The exit's settle
 * also ends once the chain names no takeover, and an exit that did not restore the chain goes on to the request; a request whose settle never reads the
 * video fails.
 *
 * A tab hold that ends without a fix, a step or a read rejecting, a settle ending on the entry's answer or the request's settle finding no fix, raises the
 * video again at important priority before it returns, once the entry has answered. A request takes the video out of the top layer so the browser will grant
 * it, and with no fullscreen to hold it there, a video left lowered sits inside its player's box, where any ancestor's transform, containment or stacking can
 * trap or cover it until a later correction lands; the raise puts it back where the native sequence's escalation leaves it. A fix needs no raise, because the
 * fullscreen video already sits in the top layer, and a tab hold that was refused, or a body that finds its entry answered, made no request to undo.
 *
 * The entry's work runs under FULLSCREEN_QUEUE_TIMEOUT, and the answer is given once, by whichever of the work's result, its error and the bound's lapse comes first.
 * Before the tab hold, an error, a failed chain read among them, or the bound's lapse answers not-needed and logs nothing, the way a read that answers null does, and a
 * read that finishes after the lapse takes no tab hold. Once the work asks for the tab hold, every answer but a fix is a failure, a player that swaps its video or
 * reloads its frame in answer to the request among them, so a lapse while the selection executor still holds the request back fails too. An answer given from outside the
 * tab hold's body - the bound's lapse, or an answer before the hold - aborts the signal the hold carries, so a hold the executor grants after it takes nothing at its
 * turn, a body that runs all the same, its select having begun before the abort, finds its entry answered and only takes the selection and gives it back, and a step
 * whose settle the abort ends, or whose read returns after the answer, asks nothing more of the page, the body going straight to the raise, unless that read found the
 * chain holding the video, which needs none. An answer the body gives leaves that signal alone, so the queue entry waits through the body and the give-back. The stream's
 * end answers not-needed wherever it lands, and once the entry has answered the work logs nothing more.
 * @param page - The page whose tab the hold selects.
 * @param context - The frame or page containing the video element.
 * @param selectorType - The video selector type for finding the element.
 * @param mayHold - Whether the correction may still take the tab hold, asked right before it.
 * @param deps - The clock and the tab-selection primitive; defaults to defaultFullscreenDeps.
 * @returns How the correction answered. It never rejects, so no later queue entry inherits a rejection.
 */
export async function restoreVideoFullscreen(page: Page, context: Frame | Page, selectorType: VideoSelectorType, mayHold: () => boolean,
  deps: FullscreenDeps = defaultFullscreenDeps): Promise<FullscreenRestore> {

  const { promise, resolve } = Promise.withResolvers<FullscreenRestore>();
  const options: EvaluateOptions = { clock: deps.clock, timeoutMs: FULLSCREEN_EVALUATE_TIMEOUT_MS };
  const lapse = new Error("The fullscreen correction did not finish within " + formatProseDuration(FULLSCREEN_QUEUE_TIMEOUT) + ".");

  // Whether the video sits in a frame, whose chain runs through documents above it, rather than in the page, whose one document is the whole chain.
  const inFrame = "parentFrame" in context;

  // The signal the tab hold carries, aborted by an answer given from outside the hold's body.
  const holdSignal = new AbortController();

  let progress: CorrectionProgress = { phase: "reading" };

  // Whether the entry has answered, read afresh at each check, because the bound's lapse can answer the entry while the work waits on any of its steps.
  const answered = (): boolean => progress.phase === "answered";

  // Gives the entry's one answer. Whichever answer comes first is the entry's, so a later one does nothing.
  const answer = (restore: FullscreenRestore): void => {

    if(answered()) {

      return;
    }

    progress = { phase: "answered" };
    resolve(restore);
  };

  /* Gives an answer from outside the tab hold's body - before the hold, or at the bound's lapse - and aborts the hold's signal with it, so a hold the selection
   * executor grants after this answer takes nothing. An answer the body gives leaves the signal alone, so the queue entry waits through the body and the
   * give-back, as it does for every hold.
   */
  const answerOutsideHold = (restore: FullscreenRestore): void => {

    answer(restore);
    holdSignal.abort();
  };

  // Answers a failure, the work's own or the bound's lapse, through the giver its caller names, the one for answers from outside the tab hold's body unless the
  // body gives it: a failure before the tab hold, or the stream's end anywhere, is no correction to count.
  const fail = (error: unknown, give: (restore: FullscreenRestore) => void = answerOutsideHold): void => {

    if(progress.phase === "answered") {

      return;
    }

    if((progress.phase === "reading") || (error instanceof EvaluateAbortError)) {

      give({ result: "not-needed" });

      return;
    }

    LOG.debug("browser:video", "Restoring the fullscreen to the video failed: %s.", formatError(error));

    give({ cause: progress.cause, result: "failed" });
  };

  // Whether a reading finds the whole chain holding the video, the one reading a step answers restored on.
  const holdsVideo = (chain: Nullable<FullscreenChain>): boolean => chain?.owner === "video";

  /* Reads the whole chain on the poll policy until a reading meets the step's predicate, for FULLSCREEN_CHAIN_SETTLE_MS in a frame and once in a page, a reading
   * of null polling on. The poll carries the hold's signal, which aborts only once the entry has answered from outside the body, so an aborted settle reads
   * nothing after that answer.
   */
  const settle = async (until: (chain: Nullable<FullscreenChain>) => boolean): Promise<PollOutcome<Nullable<FullscreenChain>>> => pollUntil({

    cadenceMs: FULLSCREEN_CHAIN_POLL_MS,
    ceilingMs: inFrame ? FULLSCREEN_CHAIN_SETTLE_MS : 0,
    clock: deps.clock,
    read: async (): Promise<Nullable<FullscreenChain>> => walkFullscreenChain(context, selectorType, options),
    signal: holdSignal.signal,
    until
  });

  /* Runs the tab hold's steps and answers whether a reading found the whole chain holding the video: the ancestor's exit and its settle when the chain read
   * named a takeover, and otherwise one walk in a frame, so a chain that healed while the correction waited for its hold is left as it stands; then the request
   * and its settle, unless an earlier reading found the video or the entry has answered. A step or a read that rejects rejects this too.
   */
  const restoreChain = async (takeover: Nullable<FullscreenTakeover>): Promise<boolean> => {

    if(takeover) {

      await exitFullscreenTakeover(takeover, options);

      // The exit's settle also ends once the chain names no takeover, because the request is then what can restore it.
      const exited = await settle((chain): boolean => holdsVideo(chain) || ((chain !== null) && (chain.takeover === null)));

      // Once the entry has answered, the body asks nothing more of the page. The settle's status alone cannot show it, because the poll checks its predicate
      // before the signal, so a read in flight at the answer can still land satisfied.
      if((exited.status === "aborted") || answered()) {

        return false;
      }

      if(holdsVideo(exited.value)) {

        return true;
      }
    } else if(inFrame) {

      const current = await walkFullscreenChain(context, selectorType, options);

      // The bound can lapse while the walk is in flight, and the body then asks nothing more of the page.
      if(answered()) {

        return false;
      }

      if(holdsVideo(current)) {

        return true;
      }
    }

    await evaluateWithAbort(context, async (type: string, reenter: boolean): Promise<void> => {

      const video = window.__prismcastSelectVideo?.(type) ?? null;

      if(!video) {

        return;
      }

      // A page's one document is its whole chain, so a video holding that document's fullscreen needs no request. In a frame, a request on a video that
      // already holds its document's fullscreen changes nothing in the browser, so that document exits first and the request re-enters the whole chain.
      if(document.fullscreenElement === video) {

        if(!reenter) {

          return;
        }

        await document.exitFullscreen();
      }

      video.removeAttribute("popover");

      await video.requestFullscreen();
    }, [ selectorType, inFrame ], options);

    return (await settle(holdsVideo)).status === "satisfied";
  };

  const work = async (): Promise<void> => {

    try {

      const chain = await walkFullscreenChain(context, selectorType, options);

      if((chain === null) || (chain.owner === "video")) {

        answerOutsideHold({ result: "not-needed" });

        return;
      }

      // The bound can lapse while the read runs, and the queue has then moved on without this entry.
      if(answered()) {

        return;
      }

      if(!mayHold()) {

        answerOutsideHold({ result: "declined" });

        return;
      }

      const cause = chain.owner;

      progress = { cause, phase: "holding" };

      await deps.withTabSelected(page, async (): Promise<void> => {

        // A body the executor runs after the entry answered, its select having begun before the answer aborted the hold's signal, asks for nothing and raises
        // nothing, so the hold only takes the selection and gives it back.
        if(answered()) {

          return;
        }

        try {

          if(await restoreChain(chain.takeover)) {

            answer({ cause, result: "restored" });

            return;
          }

          if(!answered()) {

            LOG.debug("browser:video", "The video's fullscreen request resolved, and the fullscreen chain still does not hold the video.");
          }

          answer({ cause, result: "failed" });
        } catch(error) {

          // A rejection answers through the entry's failure path before the raise below runs, so the failure's debug line names the step's or the read's own error.
          fail(error, answer);
        }

        try {

          await applyVideoStyles(context, selectorType, true, options);
        } catch {

          // The entry has already answered, so a raise the page refuses has nothing left to report to, and the next correction or styling pass meets the same page.
        }
      }, { ceilingMs: FULLSCREEN_SELECTION_CEILING_MS, signal: holdSignal.signal });
    } catch(error) {

      // A login on screen refused the tab hold before it took anything, so the correction declines, counting, logging and raising nothing.
      if(error instanceof LoginOnScreenError) {

        answerOutsideHold({ result: "declined" });

        return;
      }

      fail(error);
    }
  };

  fullscreenQueue = fullscreenQueue.then(async (): Promise<void> => {

    try {

      await waitWithTimeout(work(), FULLSCREEN_QUEUE_TIMEOUT, { clock: deps.clock, reason: lapse });
    } catch(error) {

      fail(error);
    }
  });

  return promise;
}

/* The handler each page's fullscreen watch reports to, enrolled by the stream's monitor. Keying on the page makes an entry live exactly as long as its page, and
 * the binding reads it at each change, so a monitor that moves to a replacement page moves its enrollment with it.
 */
const fullscreenWatches = new WeakMap<Page, () => void>();

/**
 * Installs the fullscreen watch on a capture page whose profile requests the video's fullscreen: a binding the page reports each fullscreen change through, and
 * a listener that calls it in the main frame and the frames Puppeteer knows at attach, where a cross-site frame attached later can miss it. The listener carries no
 * top-document guard, because Chrome fires no fullscreenchange in an ancestor document whose fullscreen element is already the frame: a takeover inside an embedded
 * player's frame is heard only in that frame, while the top page's own takeover and an exit are heard in the documents they change. It listens in the capture phase,
 * so it hears a change before a site's own listener can stop it. The listener is registered through evaluateOnNewDocument and the binding is exposed on the page,
 * so each survives the page's navigations, as the activation heal's do.
 * @param page - The capture page to install the watch on.
 */
export async function installFullscreenWatch(page: Page): Promise<void> {

  await withEvaluateBound(() => page.exposeFunction("__prismcastFullscreenChange", (): void => {

    fullscreenWatches.get(page)?.();
  }));

  await withEvaluateBound(() => page.evaluateOnNewDocument((): void => {

    document.addEventListener("fullscreenchange", (): void => {

      void window.__prismcastFullscreenChange?.();
    }, { capture: true });
  }));
}

/**
 * Enrolls the handler a page's fullscreen watch reports each change to, in place of any handler enrolled for that page before.
 * @param page - The page whose watch reports to the handler.
 * @param handler - What each fullscreen change on the page runs.
 * @returns A remover that deletes the enrollment only while it still holds this handler, so a remover run after a later enrollment leaves that one in place.
 */
export function watchFullscreenChanges(page: Page, handler: () => void): () => void {

  fullscreenWatches.set(page, handler);

  return (): void => {

    if(fullscreenWatches.get(page) === handler) {

      fullscreenWatches.delete(page);
    }
  };
}

/**
 * Options for ensurePlayback() that control recovery behavior.
 */
interface EnsurePlaybackOptions {

  /** The clock the source-reload wait and its reads' bounds run on, and the one the fullscreen ladder below it is handed. Defaults to the system clock. */
  readonly clock?: Clock;

  /** The escalation level (1-2). Level 1 is basic play/unmute recovery. Level 2 adds video source reload. Defaults to 1. */
  readonly recoveryLevel?: number;

  /** When true, skips native Fullscreen API actions (click-for-activation, API verification, API retries) during the fullscreen step. CSS styling still runs,
   * and so do the fullscreen button and the keyboard shortcut, each followed by the page's wait for the fullscreen it starts, the shortcut only while nothing in
   * the tab is fullscreen. Used by the monitor during recovery, which holds no tab selection for a request to run in and where click-for-activation can toggle
   * playback state. The monitor's own healthy ticks handle the ongoing styling re-apply and restore a native fullscreen a site takes or drops, independently of
   * this step. Defaults to false.
   */
  readonly skipNativeFullscreen?: boolean;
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
 * - Ensure fullscreen with CSS styling, keyboard shortcuts, and dimension verification. When skipNativeFullscreen is set, Fullscreen API-specific actions are
 *   skipped because recovery holds no tab selection for a request to run in, and click-for-activation can interfere with playback recovery.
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
 * @param options - Optional recovery configuration. Omit for initial tune (full fullscreen behavior, level 1).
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

  // Ensure fullscreen with verification and retry. This triggers native fullscreen, applies the CSS styling that raises the video above the page, verifies the video
  // fills the viewport, and retries, escalating to important priority if needed.
  /* The default path hands the ladder the shared collaborator const and allocates nothing; a call that carries its own clock composes one deps object over
   * that const for this call alone, so the module default stays the object every other tune reads.
   */
  await ensureFullscreen(page, context, profile, selectorType, options?.skipNativeFullscreen,
    options?.clock ? { ...defaultFullscreenDeps, clock: options.clock } : defaultFullscreenDeps);

  if(streamSignal?.aborted) {

    return;
  }

  // Apply volume locking if the profile requires it. This prevents the site from muting the video after we've set volume.
  if(profile.lockVolumeProperties) {

    await lockVolumeProperties(context, selectorType);
  }
}

/* VideoTuneDeps is the set of cross-module tune collaborators initializePlayback and its failure-path diagnosis compose on: channel selection, the overlay-handling
 * poll and the provider lookup on the main path, plus that lookup, the domain configuration lookup and the blocked-page classifier on the failure path. It is
 * injected as a default parameter so a test can substitute stubs at the same injection point - no loader mock - while production uses the real
 * defaultVideoTuneDeps. The default is a shared module const, allocated once at load, because initializePlayback is on the streaming hot path (every stream start
 * and every recovery tune) and a per-call deps object would allocate on each tune. It is cycle-safe: none of channelSelection/consent/blockedPage/profiles import
 * video.ts, and every member is a hoisted function declaration, so the const's references resolve at load with no temporal-dead-zone hazard.
 * recordSignInVerdict stays a direct import - it is not a substituted collaborator (the test asserts the real domain-auth state). This is the
 * collaborator-injection form of the library's Clock port.
 */
export interface VideoTuneDeps {

  readonly classifyBlockedPage: typeof classifyBlockedPage;

  /* The clock every timer, cadence and bound the tune and its failure-path diagnosis arm runs on. Production wires the system clock; a test wires a virtual clock
   * and drives the whole tune timeline from one advance rather than from a timer mock per module.
   */
  readonly clock: Clock;
  readonly getDomainConfig: typeof getDomainConfig;
  readonly getProvidersForDomain: typeof getProvidersForDomain;
  readonly selectChannel: typeof selectChannel;
  readonly startOverlayHandling: typeof startOverlayHandling;
}

const defaultVideoTuneDeps: VideoTuneDeps = { classifyBlockedPage, clock: systemClock, getDomainConfig, getProvidersForDomain, selectChannel, startOverlayHandling };

/**
 * Classifies the still-open page of a failed tune, which holds the evidence of why the tune failed, into the error that should replace the failure. A confirmed
 * authentication wall on a domain PrismCast knows - a provider's, or a site no provider owns whose domain a domain configuration carries, such as a channel
 * website - marks the domain needs-sign-in and answers an actionable error naming the provider or the site, which the login alert then lists; a wall on an
 * ad-hoc or unknown domain answers its error naming the domain and marks nothing, since no login alert row or login icon would read the mark and nothing would
 * clear it; a consent overlay answers the standing detect-and-guide text; anything unrecognized - including a classification that outruns its own time budget -
 * answers null, which leaves the failure as it stands. The classification is apart from the throw because a first tune's lapsed wait reads it before deciding
 * whether an unrecognized page earns a reload.
 *
 * A playback wall the provider declares is read first, ahead of the blocked-page classification. The wall is the provider's own statement of why a signed-in
 * viewer's channel does not play, so a shown wall answers its reason and marks nothing, while the rest of such a page can carry what the classifier reads as a
 * sign-in form, as a shown PIN prompt is. A wall shows only once a tune has switched to its channel, so it is read here rather than by the
 * classifier, which the discovery walks and the session renewal read as well.
 *
 * Each answer is a TuneFailureError whose reason names what the page showed, so a caller judging the failure reads the reason and the message stays the sentence
 * the client and the log read.
 *
 * A stream limit screen the provider declares is read ahead of everything else and answers a StreamLimitError, marking nothing and warning nothing: the screen
 * says the account plays as many streams as the service allows, which no sign-in or wall describes, and the setup that reads the error writes the one line the
 * failure takes.
 * @param page - The Puppeteer page object, still open at the point of failure.
 * @param requestedUrl - The URL this tune navigated to; its registrable domain selects the provider and receives any needs-sign-in mark, and the URL itself
 *   selects a site's domain configuration and names the site.
 * @param deps - The injected tune collaborators that resolve the provider and the domain configuration and classify the blocked page.
 * @returns The actionable error for a stream limit screen, a playback wall, a sign-in wall or a consent overlay, or null for an unrecognized page.
 */
export async function classifyBlockedTune(page: Page, requestedUrl: string, deps: VideoTuneDeps): Promise<Nullable<StreamLimitError | TuneFailureError>> {

  const domain = extractDomain(requestedUrl);

  // Resolve the provider whose sign-in record's state key is this domain, when one is registered. The wall its sign-in record declares (when defined) sharpens
  // the classification, and a provider match, or else a site's domain configuration, authorizes the needs-sign-in mark below.
  const provider = deps.getProvidersForDomain(domain)[0];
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

    LOG.warn("The tune failed because %s %s.", provider.label, wall.reason);

    return new TuneFailureError({ kind: "refused", wall: wall.reason }, "Tune failed: " + provider.label + " " + wall.reason + ".");
  }

  // classifyBlockedPage is never-throwing and self-bounded, so the call needs no timeout wrapper and no fallback catch: a timed-out or unreadable page classifies
  // unknown internally, and the original failure stands.
  const classification = await deps.classifyBlockedPage(page, { clock: deps.clock, indicators: provider?.signIn.wall, requestedUrl });

  switch(classification.kind) {

    case "authWall": {

      /* A wall on a domain PrismCast knows is marked before the error is answered, so the stream setup layer reads the needs-sign-in state while composing the
       * client-visible message for this very failure. A provider is named by its sign-in record's name; a site no provider owns, whose domain a domain
       * configuration carries, by the name the service list gives it, and the login alert lists that site by the mark.
       */
      const known = provider?.signIn.name ?? ((deps.getDomainConfig(requestedUrl) === undefined) ? null : getServiceDisplayName(requestedUrl));

      if(known !== null) {

        recordSignInVerdict(domain, { ask: classification.ask, verdict: "loggedOut" });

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
 * Diagnoses a failed tune by classifying the still-open page: the actionable error classifyBlockedTune answers for a stream limit screen, a playback wall, a
 * sign-in wall or a consent overlay replaces the failure, and an unrecognized page rethrows the original failure unchanged.
 * @param page - The Puppeteer page object, still open at the point of failure.
 * @param requestedUrl - The URL this tune navigated to; its registrable domain selects the provider and receives any needs-sign-in mark.
 * @param originalError - The failure that triggered the diagnosis, rethrown as-is when the page classifies as unknown.
 * @param deps - The injected tune collaborators used to resolve the provider and classify the blocked page.
 * @returns Never resolves - every classification outcome throws.
 */
async function diagnoseBlockedTune(page: Page, requestedUrl: string, originalError: unknown, deps: VideoTuneDeps): Promise<never> {

  throw (await classifyBlockedTune(page, requestedUrl, deps)) ?? originalError;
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
  const { firstTune, persistResolution, playableVideoOptional = false, requestedUrl, skipChannelSelection = false } = options;

  // A first tune may reload only when it ran no channel selection, because a reload after a guide walk lands on whatever the page then shows, a different channel
  // included, while a direct URL or a single-channel page reloads onto the channel it asked for.
  const reloadEligible = (firstTune !== undefined) && (skipChannelSelection || !isChannelSelectionProfile(profile));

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
  const setup = await withOverlayGuard(page, profile, "tuneSetup", deps, async (abortGuard): Promise<{ context: Frame | Page; directTune: boolean }> => {

    // For multi-channel players (like usanetwork.com/live with multiple channels), select the desired channel from the UI. The selectChannel function checks the
    // profile's channelSelection strategy and channelSelector to determine if/how to select a channel. Skipped when navigating directly to a cached watch URL,
    // since the URL already targets the correct channel.
    let directTune = false;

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
          // where the guide should be. An unknown classification rethrows this same error, so the undiagnosed outcome is identical to the plain throw below.
          if(requestedUrl !== undefined) {

            // Stop the tuneSetup poll before probing the page, so it cannot keep clicking mid-classification; the guard's finally remains the safety net.
            abortGuard();

            await diagnoseBlockedTune(page, requestedUrl, selectionError, deps);
          }

          throw selectionError;
        }
      }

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

        await diagnoseBlockedTune(page, requestedUrl, contextError, deps);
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

    return { context, directTune };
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
    const limitProvider = (requestedUrl === undefined) ? undefined : deps.getProvidersForDomain(extractDomain(requestedUrl))[0];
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
    const blocked = await classifyBlockedTune(page, requestedUrl, deps);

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

        await diagnoseBlockedTune(page, requestedUrl, reloadError, deps);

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

    const provider = deps.getProvidersForDomain(extractDomain(page.url()))[0];

    if(provider?.playerPathPattern && !provider.playerPathPattern.test(URL.parse(page.url())?.pathname ?? "")) {

      LOG.warn("The tune failed because %s did not open its player page.", provider.label);

      throw new TuneFailureError({ kind: "playerPage" }, "Tune failed: " + provider.label + " did not open its player page.");
    }
  }

  // A tune that kept its channel without a playable video has no playback to start, so it answers here.
  if(playableLapsed) {

    return { context, directTune, playableLapsed: true };
  }

  // Ensure playback is started, unmuted, and fullscreen. This triggers native fullscreen, applies the CSS styling that raises the video above the page, and
  // enforces volume settings.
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
