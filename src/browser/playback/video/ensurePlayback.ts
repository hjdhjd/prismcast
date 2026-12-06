/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * ensurePlayback.ts: The volume lock and ensurePlayback, the playback step a tune and a recovery run on the video.
 */

import type { Frame, Page } from "puppeteer-core";
import { LOG, evaluateWithAbort, formatError, getStreamSignal, pollUntil, startTimer, timeoutSignal } from "../../../utils/index.ts";
import type { ResolvedSiteProfile, VideoSelectorType } from "../../../types/index.ts";
import { composeSignals, systemClock } from "homebridge-plugin-utils";
import { readReloadedReadyState, reloadVideoSource, startVideoPlayback } from "./element.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import { buildVideoSelectorType } from "./selection.ts";
import { ensureFullscreen } from "./fullscreen.ts";

/* Volume enforcement: Some sites aggressively mute videos or lower volume. We enforce volume=1 and muted=false, and for particularly aggressive sites, we use
 * Object.defineProperty to intercept and ignore attempts to change these values.
 *
 * Recovery escalation: When playback stalls, we use increasingly aggressive recovery techniques:
 * - Level 1: Basic play/unmute, fullscreen reapply - call play(), ensure audio is on, and reapply CSS-based fullscreen styling and dimensions.
 * - Level 2: Reload source - reset video.src to empty, call load(), restore the original src, and let the player reinitialize.
 * - Level 3: Full page navigation (handled in monitor.ts, not here).
 */

// How often the wait after a source reload reads the reloaded video's ready state.
const SOURCE_RELOAD_CADENCE_MS = 100;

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
