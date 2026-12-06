/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * readiness.ts: The video readiness wait.
 */

import type { Frame, Page } from "puppeteer-core";
import { LOG, evaluateWithAbort, formatProseDuration, startTimer } from "../../../utils/index.ts";
import { untilSelector, waitOnTunePage } from "../../tuning/shared.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { ResolvedSiteProfile } from "../../../types/index.ts";
import { buildVideoSelectorType } from "./selection.ts";
import { isPageWaitError } from "../../page/pageWait.ts";
import { systemClock } from "homebridge-plugin-utils";

/* Ready state detection: We wait for readyState >= 3 (HAVE_FUTURE_DATA) rather than readyState === 4 (HAVE_ENOUGH_DATA) because live streams continuously
 * receive data and may never reach readyState 4. The >= 3 threshold indicates enough data is buffered to begin playback.
 */

/**
 * A readiness wait's lapse: the rejection the wait throws, the timeout it waited and the phrase naming the phase that lapsed.
 */
export interface VideoReadyLapse {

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
export function warnVideoNotReady(lapse: VideoReadyLapse): void {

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
