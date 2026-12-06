/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageCapture.ts: The page-with-capture establishment and its navigation with retry.
 */

import type { CaptureStream, VideoBitrateMode } from "../../capture/index.ts";
import { DirectUrlEstablishmentError, PageClosedRetriesExhaustedError } from "./setupFailure.ts";
import type { Frame, Page } from "puppeteer-core";
import { LOG, TimeLimitError, formatError, formatProseDuration, maxRetryDuration, retryOperation, startTimer } from "../../utils/index.ts";
import { MICROSECONDS_PER_SECOND, noteClassifiedCaptureFailure } from "./captureProbe.ts";
import type { Nullable, PixelSize, ResolvedSiteProfile } from "../../types/index.ts";
import { SHARED_WINDOW_TOPOLOGY, syncWindowVisibility } from "../../browser/window/sharedWindow.ts";
import { STREAM_INIT_TIMEOUT_MESSAGE, captureLock, retireRawStream } from "./captureTurn.ts";
import { computeDirectTuneKind, establishChannelPlayback, establishmentBudgetMs } from "./channelPlayback.ts";
import { emulateCaptureSurface, installActivationHeal, reaffirmCaptureSurface } from "../../browser/window/surfaceEmulation.ts";
import { frameRateFloorFor, keyFrameIntervalSecondsFor, shedBoundFramesFor } from "../codec.ts";
import { getCurrentBrowser, noteBrowserCaptureImpaired } from "../../browser/chrome/browserAccess.ts";
import { installStreamPageLogging, registerManagedPage, unregisterManagedPage } from "../../browser/window/managedPages.ts";
import { invalidateDirectUrl, resolveDirectUrl } from "../../browser/tuning/channelSelection.ts";
import { isPageGiveUp, isPageWaitError } from "../../browser/page/pageWait.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE } from "../../types/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { CaptureAbandonedError } from "./captureLock.ts";
import type { CaptureProbeOutcome } from "./captureProbe.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { CaptureStreamOptions } from "../../browser/window/tabCapture.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { FirstTuneReload } from "../../browser/playback/reloadBudget.ts";
import type { ManifestInterceptorHandle } from "../../browser/network/manifestInterceptor.ts";
import { ProfilePickerError } from "../../browser/page/profilePicker.ts";
import type { StreamSettings } from "../../config/settings/streamSettings.ts";
import { acquireCaptureStream } from "../../browser/window/tabCapture.ts";
import { createCaptureSession } from "./captureSession.ts";
import { injectVideoSelector } from "../../browser/playback/video/selection.ts";
import { installAdRetryHold } from "../../browser/page/adRetryHold.ts";
import { installManifestInterceptor } from "../../browser/network/manifestInterceptor.ts";
import { loadDocument } from "../../browser/page/navigation.ts";
import { navigateToPage } from "../../browser/playback/playback.ts";
import { openSharedWindowTab } from "../../browser/window/tabs.ts";
import { startOverlayHandling } from "../../browser/page/consent.ts";
import { watchTuneLink } from "../../browser/signIn/linkReading.ts";

/* createPageWithCapture(): Creates a browser page, starts media capture, navigates to the URL, and sets up video playback. This is the reusable core that both
 * initial stream setup and tab replacement recovery use.
 *
 * The separation allows tab replacement recovery, built in replacementCapture.ts and invoked by the monitor, to reuse the capture setup logic without duplicating code.
 * When a browser tab becomes unresponsive, the recovery handler calls createPageWithCapture() to establish a fresh page while the existing capture keeps serving, then
 * swaps to the new page under the same stream ID.
 *
 * createPageWithCapture() handles:
 * - Browser page creation with CSP bypass
 * - Media stream initialization (the capture extension's encoded samples, muxed to fMP4)
 * - Navigation with retry
 * - Video element detection and playback setup
 */

/**
 * Thrown by the capture-lock task when it finds the page already closed at the instant its turn is granted (a browser crash during the turn-wait). createPageWithCapture
 * catches it to drive the closed-page recursion outside the lock, so the turn releases at once rather than the recursion running while the turn is held. Module-private:
 * it never crosses the function boundary.
 */
class PageClosedDuringTurnError extends Error {

  public constructor() {

    super("Page closed while waiting for its capture turn.");
    this.name = "PageClosedDuringTurnError";
  }
}

// Maximum number of times createPageWithCapture() will retry when it detects that the page was closed while waiting for its turn on the capture lock (e.g., due to a
// browser crash). An explicit guard prevents unbounded recursion.
export const MAX_PAGE_CLOSED_RETRIES = 3;

/**
 * Options for creating a page with capture.
 */
export interface CreatePageWithCaptureOptions {

  // The bitrate mode the stream asks its captures for, the one its registry entry carries, so every capture a stream establishes, its tab replacements included,
  // asks for the mode the stream started with.
  bitrateMode: VideoBitrateMode;

  // The stream's capture codec string, the one its registry entry carries, so every capture a stream establishes, its tab replacements included, encodes in the
  // codec, profile and level the stream started with.
  codecString: string;

  // Told once the capture lock resolves with the establishment's capture stream, before the tune navigates, so a caller can time what follows from the acquisition
  // rather than from a wait for the lock. A re-entry, the closed-page recursion's or the refusal retry's, carries it on and tells it at its own acquisition.
  onCaptureAcquired?: () => void;

  // Forwarded to initializePlayback() and ultimately selectChannel(). Persists a category-selector resolution (e.g., Fox "FOXD2C" -> "WXXD") to the user's channel
  // store so subsequent tunes start with the concrete selector. Construction belongs to the streaming setup layer where the key of the tuned source is in scope;
  // createPageWithCapture forwards it without inspection. Omit for ad-hoc URL streams that have no stable channel record to update.
  persistResolution?: (resolvedSelector: string) => Promise<void>;

  // The resolved site profile for video handling.
  profile: ResolvedSiteProfile;

  // Forwarded to initializePlayback(): whether a failed tune reads its page for the site's TV provider link. It also runs the tune's network reading of the
  // site's answers from before the tune navigates, which the failed tune's classification and the play read. setupStream forwards the attempt's own, and a tab
  // replacement carries none.
  providerLinkWall?: boolean;

  // The stream's settings. The capture's bitrates, its frame-rate bounds, and its keyframe interval read them, so every capture a stream establishes, its tab
  // replacements included, runs at the values the stream started with.
  settings: StreamSettings;

  // The stream's termination signal, the one registered with its pending entry and aborted by terminateStream. The capture verdict's wait ends at it and the
  // closed-page recursion checks it before re-entering, so an establishment whose stream was terminated mid-tune stops rather than starting another page and
  // capture for a stream nobody holds. A replacement's tune itself ends at it too, so a replacement whose stream is terminated mid-tune stops tuning at once.
  readonly signal: AbortSignal;

  // When true, the direct watch URL is not resolved at all and the establishment navigates to the guide URL. Set by setupStream's guide fallback, whose whole
  // purpose is to take the path a resolved URL would have bypassed. Skipping the resolver rather than discarding its answer is what makes a second
  // DirectUrlEstablishmentError structurally impossible on the fallback attempt: with no direct URL in play, the branch that throws it is never entered.
  skipDirectUrl?: boolean;

  // When true, skips CDP manifest interception. Set for a channel locked to screen capture (forceCapture) and when the probe cache already has a "drm" result
  // for this channel, avoiding a CDP observer that can produce nothing a DRM stream could use.
  skipManifestInterception?: boolean;

  // The stream's capture surface, the one its registry entry carries. The page is emulated at it and the encoder constraints are held to it, so every capture a
  // stream establishes, its tab replacements included, renders at the surface the stream started with.
  surface: PixelSize;

  // When true, this establishment is replacing the page of a stream that is already running rather than starting a new one. It gates manifest interception: a
  // replacement has nothing to adjudicate, because the channel was verified on the tune that first established the stream. It also races the replacement's tune
  // against the end of its fresh capture, so a recording that dies mid-tune fails the replacement at once rather than leaving it to tune a dead capture.
  tabReplacement?: boolean;

  // The URL to navigate to and capture.
  url: string;

  // Internal retry counter for the page-closed-during-turn recovery. Callers should not set this - it is incremented automatically when createPageWithCapture()
  // retries after detecting a dead page from a browser crash that occurred while it waited for its turn on the capture lock.
  _pageClosedRetries?: number;

  // Internal marker for the refusal recovery. Callers should not set this - it is set automatically when createPageWithCapture()'s establishment re-enters itself
  // after Chrome refused the capture start and the probe returned a verdict, and it is what holds that recovery to exactly one attempt per logical establishment.
  _refusalRetried?: boolean;
}

/**
 * Result from creating a page with capture. Contains everything needed to create a segmenter and continue with stream setup.
 */
export interface CreatePageWithCaptureResult {

  // The capture-pipeline composite owning the capture recording. The caller attaches the fMP4 segmenter via captureSession.attachSegmenter() and owns its
  // disposal thereafter.
  captureSession: CaptureSession;

  // The video context (page or frame containing the video element).
  context: Frame | Page;

  // Whether the channel was tuned via a direct mechanism (a cached URL, API interception, or a profile with no DOM-based channel-selection step at all)
  // rather than DOM interaction; the last case has nothing for the manifest interceptor to wait through.
  directTune: boolean;

  // Manifest interceptor handle for native streaming, or null if interception was not installed.
  manifestInterception: Nullable<ManifestInterceptorHandle>;

  // The browser page for this capture.
  page: Page;
}

// Page and Capture Creation.

/**
 * Disposes a browser page acquired during stream setup: unregisters it from managed-page tracking and closes it if still open. The close is fire-and-forget with a
 * debug log on error, because a page that fails to close during setup cleanup has no caller left to report to. Used as the DisposableStack disposer for pages in
 * createPageWithCapture and setupStream, and by the setup-result cleanup closure, so every setup-phase page teardown flows through one definition.
 * @param page - The page to dispose.
 */
export function disposePage(page: Page): void {

  unregisterManagedPage(page);

  if(!page.isClosed()) {

    page.close().catch((error: unknown) => {

      LOG.debug("streaming:setup", "Page close error during setup cleanup: %s.", formatError(error));
    });
  }
}

/* CreatePageWithCaptureDeps is the cross-module collaborator set createPageWithCapture composes on at the browser boundary: the shared-browser accessor, the capture
 * acquisition, and the overlay-handling poll the static-capture branch fires. It is injected as a default parameter, mirroring VideoTuneDeps in
 * browser/playback/playback.ts and PrecachingDeps in browser/background/precachingDeps.ts, so a test can substitute stubs at the same collaborator-injection boundary -
 * no loader mock - while production uses the real defaultCreatePageWithCaptureDeps built from the functions this module already imports. syncWindowVisibility belongs
 * here for a reason of its own: the tune's page load restores the shared window and the sync that closes the establishment settles it again, and injecting the sync is
 * what lets a test observe that ordering without a real window. emulateCaptureSurface is injected for the same reason: the emulated surface has to be declared on the
 * page before capture acquires it, and the ordering assertion has to observe it landing there. So are the surface re-affirmation steps - the activation heal installed
 * before acquisition and the re-issue that closes the establishment - which reach the page through the same boundary rather than being called on it directly, so a test's
 * hand-built page double stays as small as the pipeline it drives. So is the stream page's event logging installed beside them, whose listeners a hand-built page double
 * then need not carry. So is the page creation itself, which runs through the tabs.ts module rather than a bare browser call, so a test observes that the capture
 * page is asked for through that primitive rather than opened wherever Chrome would put it. The managed-page registration (registerManagedPage, unregisterManagedPage)
 * stays a direct import because it mutates an in-process page set and needs no substitution; the remaining direct calls are reached through the page double itself or are
 * not exercised on the paths the tests drive. This is the collaborator-injection form of the library's Clock port.
 */
export interface CreatePageWithCaptureDeps {

  readonly acquireCaptureStream: typeof acquireCaptureStream;

  // The classification hand-off, injected for a reason the others share: the acquisition catch decides whether to retry on what this answers, so proving both
  // directions of that decision needs a verdict a test can script.
  readonly awaitCaptureVerdict: (error: unknown) => Promise<Nullable<CaptureProbeOutcome>>;

  // The clock the navigate step measures its deadline on and runs its backoff and its loads on, a static capture's load among them. Production hands the system
  // clock through defaultCreatePageWithCaptureDeps; a test hands its own, so the tune's page waits run on the timeline it drives.
  readonly clock: Clock;

  readonly emulateCaptureSurface: typeof emulateCaptureSurface;
  readonly getCurrentBrowser: typeof getCurrentBrowser;
  readonly installActivationHeal: typeof installActivationHeal;
  readonly installStreamPageLogging: typeof installStreamPageLogging;
  readonly openSharedWindowTab: typeof openSharedWindowTab;
  readonly reaffirmCaptureSurface: typeof reaffirmCaptureSurface;
  readonly startOverlayHandling: typeof startOverlayHandling;
  readonly syncWindowVisibility: typeof syncWindowVisibility;
}

export const defaultCreatePageWithCaptureDeps: CreatePageWithCaptureDeps = { acquireCaptureStream, awaitCaptureVerdict: noteClassifiedCaptureFailure, clock: systemClock,
  emulateCaptureSurface, getCurrentBrowser, installActivationHeal, installStreamPageLogging, openSharedWindowTab, reaffirmCaptureSurface, startOverlayHandling,
  syncWindowVisibility };

/**
 * Answers the first-tune reload option an establishment hands its tune, without the bound establishChannelPlayback states. A tab replacement takes none, because
 * it re-establishes a page its stream already played; every other establishment is a stream's first tune, each fresh invocation with a fresh page and a fresh
 * interception, and carries the interception's refusal promise, null when nothing observes its manifests, beside the stream's own signal.
 * @param options - The establishment's stream signal and whether it is a tab replacement.
 * @param handle - The interceptor observing this establishment, or null when nothing observes it.
 * @returns The option without its bound, or null for a tab replacement.
 */
export function firstTuneReload(options: Pick<CreatePageWithCaptureOptions, "signal" | "tabReplacement">,
  handle: Nullable<ManifestInterceptorHandle>): Nullable<Omit<FirstTuneReload, "boundMs">> {

  if(options.tabReplacement) {

    return null;
  }

  return { manifestRefusal: handle?.manifestRefusal ?? null, signal: options.signal };
}

/**
 * Creates a browser page with media capture and navigates to the URL. This is the reusable core function used by both initial stream setup and tab replacement
 * recovery. It handles:
 * - Creating a new browser page with CSP bypass
 * - Initializing media capture (the capture extension's encoded samples, muxed to fMP4)
 * - Navigating to the URL with retry
 * - Setting up video playback via navigateToPage() + initializePlayback()
 * - Re-entering itself once, on a fresh page through a freshly acquired browser, when Chrome refuses the capture start and the mid-life probe's verdict says a
 *   second attempt has something to start from
 *
 * The caller is responsible for:
 * - Creating the segmenter and attaching it to the capture session via captureSession.attachSegmenter()
 * - Registering/updating the stream in the registry
 * - Starting/updating the health monitor
 *
 * On failure the function disposes everything it acquired, so the caller owns only what a successful return hands over. It is also the one place a failed
 * establishment is handed to the capture verdict: whichever step failed, from the browser acquisition to the window's last settle, the failure is offered to
 * the verdict once, as it leaves.
 *
 * @param options - Options for page and capture creation.
 * @param deps - The injected browser-boundary collaborators (see CreatePageWithCaptureDeps); defaults to defaultCreatePageWithCaptureDeps, so a test can drive this
 * function without a live Chrome.
 * @returns The page, context, and capture session (which owns the capture stream).
 * @throws DirectUrlEstablishmentError when a resolved direct watch URL failed on evidence against it (the hint is already evicted); the browser supervisor's own
 *   refusal errors from the browser accessor unchanged; a PageClosedRetriesExhaustedError when Chrome crashed during capture initialization more times than the
 *   retry cap allows; for a replacement whose tune was ended, the stream signal's reason when its stream was terminated mid-tune, or the capture session's end
 *   reason when its fresh recording died mid-tune; otherwise the page-creation, capture-initialization, or navigation failure as it was raised.
 */
export async function createPageWithCapture(options: CreatePageWithCaptureOptions,
  deps: CreatePageWithCaptureDeps = defaultCreatePageWithCaptureDeps): Promise<CreatePageWithCaptureResult> {

  // The failures the establishment answers itself, recorded by identity as it raises them: a refusal whose verdict it already waited on, a replacement's tune
  // ended by its stream or its capture, and a direct watch URL's failure, which asks for one more attempt rather than for a verdict.
  const answered = new Set<unknown>();

  try {

    return await establishPageWithCapture(options, deps, answered);
  } catch(error) {

    /* Every other failure is handed to the verdict here, once, whatever step raised it. The closed-page and refusal re-entries run inside the establishment rather
     * than through this function, so a re-entry's failure reaches this catch as its own and no other, and nothing is offered twice. The stream's own termination
     * reason is no evidence about the browser, so it is not offered either. The classifier behind the hand-off decides what the failure says about the browser:
     * a protocol timeout reads as capture infrastructure by its class name and its message marker, and an evaluate bound's lapse (an EvaluateTimeoutError after
     * DEFAULT_EVALUATE_TIMEOUT) by its type, a TimeLimitError. Nothing waits on the verdict, because the caller answers its client at once.
     */
    if(!answered.has(error) && !(options.signal.aborted && (error === options.signal.reason))) {

      void deps.awaitCaptureVerdict(error);
    }

    throw error;
  }
}

/**
 * The establishment createPageWithCapture runs: it opens the page, prepares it, acquires the capture and tunes, disposing everything it acquired on a failure.
 * Each of its re-entries, the closed-page recursion and the refusal retry, calls it directly with the same record, so createPageWithCapture's one hand-off sees
 * each logical establishment's failure once.
 * @param options - Options for page and capture creation.
 * @param deps - The injected browser-boundary collaborators.
 * @param answered - The record of failures this establishment answers itself, which createPageWithCapture's hand-off passes over. The establishment adds each
 *   such failure as it raises it.
 * @returns The page, context, and capture session (which owns the capture stream).
 */
async function establishPageWithCapture(options: CreatePageWithCaptureOptions, deps: CreatePageWithCaptureDeps,
  answered: Set<unknown>): Promise<CreatePageWithCaptureResult> {

  const captureElapsed = startTimer();
  const { bitrateMode, codecString, profile, settings, surface, url } = options;

  // Acquire every resource on a DisposableStack so that any throw - in capture initialization, navigation, or playback setup - disposes them structurally as the
  // function unwinds, in last-acquired-first order (capture session before page, so the capture stream is destroyed and the recording's stop goes out while the
  // browser is still connected, before the page closes). On success we move() the stack to disarm it and transfer ownership to the caller. This centralizes
  // teardown that would otherwise be repeated in each failure path, and keeps the manifest interceptor inside the same teardown on every exit.
  using resources = new DisposableStack();

  /* Create browser page. The establishment goes on to start a capture, so a browser that can no longer start one refuses here, before a page exists. The page is
   * opened as a tab of the shared window rather than wherever Chrome would place it, because the shared window is the one window of this process and the one the
   * visibility policy manages: a capture tab Chrome placed in any other window would keep that window alive and leave the policy managing a window the capture is
   * not in. The tab arrives unselected, so a user working in another tab is never moved out of it, and with no opener, so its renderer is its own. A stream terminated
   * while the browser was being acquired opens no tab.
   */
  const browser = await deps.getCurrentBrowser("capture");

  options.signal.throwIfAborted();

  const page = await deps.openSharedWindowTab(browser, { deps: SHARED_WINDOW_TOPOLOGY });

  // Register the page as held in flight: the registry does not record it against the stream until setup finishes, so the mark is what keeps stale page cleanup
  // from closing it mid-tune.
  registerManagedPage(page, { inFlight: true });
  resources.adopt(page, disposePage);

  // Emulate the stream's capture surface before anything else touches the page and well before capture acquires it: the dimensions the encoder is held to and the
  // pixel density the compositor rasters at are both settled here, on a page nothing has overridden yet, and a failure unwinds through the DisposableStack exactly
  // as every later step does.
  await deps.emulateCaptureSurface(page, surface);

  await page.setBypassCSP(true);

  // Inject the shared video selector helper into the browser context. This must happen before navigation so the helper is available when evaluate calls run during
  // initializePlayback (startVideoPlayback, applyVideoStyles, verifyFullscreen, lockVolumeProperties) and subsequent health monitoring (getVideoState).
  await injectVideoSelector(page);

  // Hold an ad SDK's config retries beside it, so a loop behind a DNS filter cannot grow the renderer's heap until it crashes.
  await installAdRetryHold(page);

  // Install the tab-activation heal alongside it, before capture is acquired, so the page carries its listener from its first document onward: when a user's
  // click selects this tab, the capture's composition moves back to the emulated surface about a second later.
  await deps.installActivationHeal(page);

  // Install the stream page's event logging beside it. The establishment runs in its stream's context, which the install binds each handler to, so whatever the
  // page hits from here on logs under this stream's prefix.
  deps.installStreamPageLogging(page);

  // The capture-pipeline composite, assigned once the capture stream exists and registered on the DisposableStack the moment it is built.
  let captureSession: CaptureSession;

  // Initialize media stream capture. The whole capture-init phase runs inside one try so a browser crash detected at turn grant drives the closed-page recursion,
  // while every other failure unwinds through the DisposableStack.
  try {

    // The keyframe interval is the stream's segment duration in media time, so each segment the segmenter cuts holds one group of pictures.
    const streamOptions: CaptureStreamOptions = {

      audioBitsPerSecond: settings.audioBitsPerSecond,

      // The request names only a mode this machine can hold, the stream's carried decision, so the acquired-capture warning in tabCapture.ts fires only for a
      // genuine refusal.
      bitrateMode,
      codec: codecString,
      frameRate: settings.frameRate,
      keyFrameIntervalUs: keyFrameIntervalSecondsFor(settings.segmentDuration) * MICROSECONDS_PER_SECOND,
      minFrameRate: frameRateFloorFor(settings.frameRate),
      shedBoundFrames: shedBoundFramesFor(settings.frameRate),
      videoBitsPerSecond: settings.videoBitsPerSecond,

      /* The dimension bounds hold the track to exactly the surface emulateCaptureSurface declared on this page, the one the stream carries, so the encoder is
       * constrained to the dimensions the page was emulated at, on its first capture and on every tab replacement alike.
       *
       * Both frame-rate bounds hold the stream's frame rate, so the track is held to exactly the rate the stream started with, on its first capture and on every
       * tab replacement alike. The configuration load keeps that rate inside the range the setting's metadata declares, 60 being the live-TV ceiling and 30 the
       * floor below which motion judders. The readiness probe's options live in probeCaptureOptions, which holds both frame-rate bounds at its own fixed rate and takes
       * fixed bitrates of its own, because a probe encodes a layout surface for a few seconds and no stream's settings apply to it.
       */
      videoConstraints: {

        mandatory: {

          maxFrameRate: settings.frameRate,
          maxHeight: surface.height,
          maxWidth: surface.width,
          minFrameRate: settings.frameRate,
          minHeight: surface.height,
          minWidth: surface.width
        }
      }
    };

    // Acquire the raw capture stream through the capture lock. The lock serializes acquisition against every other capture init process-wide and holds the turn
    // until this task's promise settles, so no two inits collide. Every timing bound is read here, at the call, because captureTurn.ts's module-scope lock captured
    // nothing from CONFIG.
    const stream = await captureLock.run(async (signal: AbortSignal): Promise<CaptureStream> => {

      // If Chrome crashed while this task waited for its turn, the page is dead. Throw a typed error so the turn releases at once and the closed-page recursion runs
      // OUTSIDE the lock, on a fresh page.
      if(page.isClosed()) {

        throw new PageClosedDuringTurnError();
      }

      /* Initialize capture under the lock's signal, which the lock aborts when the caller's deadline passes. A start the deadline abandoned is ended by that signal
       * inside the recording, which withdraws its route, closes an arrived socket and destroys its stream before it rejects, so the turn settles with nothing of
       * the start left behind; the check immediately below is where this task decides what becomes of a capture whose start had already settled when the
       * deadline passed.
       */
      const raw = await deps.acquireCaptureStream(page, streamOptions, { signal });

      // The caller deadline fired after the start had settled, too late for the signal to end it: retire the stream this task just produced - destroy plus the
      // stop confirmation - inside the turn, then reject, so no path strands a live capture on a closing page or mistakes a retired stream for a usable one.
      if(signal.aborted) {

        await retireRawStream(raw, systemClock);

        throw new CaptureAbandonedError();
      }

      return raw;
    }, {

      deadlineMessage: STREAM_INIT_TIMEOUT_MESSAGE,
      deadlineMs: CONFIG.streaming.navigationTimeout,

      /* A capture initialization that holds the lock this long is evidence about the browser rather than about the stream: the wedge fires only after this task's
       * own deadline has already failed the tune, so the tune is lost either way and what is left to decide is what the browser can still be trusted with.
       * Recording it marks the instance this task ran against, which refuses later capture starts at once and relaunches the browser when nothing depends on it -
       * the same response the probe's verdict takes, reached from the other direction. A start wedged inside the extension never reaches this net: the lock's
       * signal ends it at the deadline, and the browser is marked through the verdict's probe instead, so the wedge is left to whatever in the task the signal
       * cannot end.
       */
      onWedge: (): void => {

        void noteBrowserCaptureImpaired(browser, "capture initialization wedged past the recovery bound");
      },
      turnWaitMs: CONFIG.streaming.navigationTimeout
    });

    // Wrap the capture stream as one self-disposing pipeline unit, and register it for structural teardown. The caller attaches the segmenter once it is created.
    captureSession = createCaptureSession({ rawCaptureStream: stream });
    resources.use(captureSession);

    // The establishment holds its capture from here, which a caller timing the tune from the acquisition starts its clock at.
    options.onCaptureAcquired?.();
  } catch(error) {

    // A browser crash detected at turn grant surfaces as PageClosedDuringTurnError: the page is dead, so unregister it, bump the retry counter, and start over on a
    // fresh page on the new browser. The recursion runs here, outside the lock, so the turn was already released the instant the task threw. The retry cap prevents
    // unbounded recursion during a crash loop.
    if(error instanceof PageClosedDuringTurnError) {

      unregisterManagedPage(page);

      // The turn wait this recursion follows is bounded by the lock, never by the stream, so a stream terminated while it waited stops here instead of starting
      // over on a fresh page.
      options.signal.throwIfAborted();

      const retryCount = options._pageClosedRetries ?? 0;

      if(retryCount >= MAX_PAGE_CLOSED_RETRIES) {

        throw new PageClosedRetriesExhaustedError();
      }

      return await establishPageWithCapture({ ...options, _pageClosedRetries: retryCount + 1 }, deps, answered);
    }

    /* Chrome refuses a first capture start now and then, browser-wide, and a fresh Chrome accepts at once - so this refusal is a question about the browser, and
     * the probe is what answers it. The wait is worth it because the answer is exactly what the tune needs: every one of its outcomes IS the retry policy, read
     * off getCurrentBrowser("capture") on the way back in. A `captured` verdict means the browser is healthy and the re-entry meets the same instance. A `failed`
     * verdict on an otherwise idle browser means the relaunch has already run by the time the verdict settles, so the re-entry meets the fresh one. A `failed`
     * verdict while a stream is established or another tune is mid-setup means the relaunch could not run, and the re-entry draws the impaired refusal the
     * supervisor already answers with - a quiet 503 rather than a second failed establishment.
     *
     * The failed attempt's resources are released BEFORE the wait rather than on the way out. The relaunch a failed verdict triggers waits for every in-flight
     * page to be gone, and this page is one of them, so a tune still holding its page would be waiting on a relaunch its own page forbids. Disposing here empties
     * the stack, which leaves its scope-exit disposal a no-op on every path out of this block.
     *
     * One retry, and the marker travels through the closed-page recursion's options spread on purpose: a browser crash recovery that follows a refusal retry must
     * not buy a second one, because the bound is per logical establishment rather than per invocation.
     *
     * The wait ends at the stream's termination signal, because the probe can run for seconds and a stream terminated meanwhile has nothing left to retry for.
     * That bound is the retry's only guard and needs no check of its own beside it: nothing yields between the wait's settlement and the re-entry below.
     */
    if(formatError(error).includes(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE) && !options._refusalRetried) {

      resources.dispose();

      // The verdict this waits on is the refusal's hand-off, so the refusal is recorded as answered, and a rethrow of it below takes no second one.
      answered.add(error);

      const verdict = await waitWithSignal(deps.awaitCaptureVerdict(error), options.signal);

      // No published browser, or a probe that never obtained its turn: neither is evidence about the browser, so there is nothing a second establishment would
      // be starting from. The refusal travels as the tune's own failure.
      if(!verdict || (verdict.kind === "inconclusive")) {

        throw error;
      }

      LOG.info("Chrome refused to start the tab capture, and PrismCast's capture check %s, so the capture is retried once.",
        (verdict.kind === "captured") ? "passed" : "failed");

      return await establishPageWithCapture({ ...options, _refusalRetried: true }, deps, answered);
    }

    // Every other rejection - a caller-deadline CaptureDeadlineError, a refusal the one retry has already been spent on, or any other capture-init failure - just
    // unwinds, and createPageWithCapture hands it to the verdict as it leaves, because a browser that cannot start captures is worth marking whoever asked.
    // Resource teardown (the page, and the capture session once built) is handled by the DisposableStack as this throw unwinds the function scope.
    throw error;
  }

  /* Navigate and set up playback. For static capture profiles, just navigate without video setup. Whether the tune navigated to a resolved direct watch URL is
   * set inside the tune once the resolution answers, and the catch reads it whether or not the tune got further. Its declaration is widened to boolean because
   * the compiler cannot see an assignment made inside the tune's closure, and would otherwise read the catch's direct-URL check as always false.
   */
  let context: Frame | Page;
  let strategyDirectTune: boolean;
  let usedDirectUrl = false as boolean;

  // Install the CDP manifest interceptor immediately before the navigate-and-tune fork, so its observation window opens after the capture-lock and acquisition
  // (which the observer would otherwise idle through) and spans exactly the phases that produce manifests: navigation with retry, channel selection, and video
  // setup. The install decision is gated on tab replacement and the skip flag only - static-capture profiles install too, since they stay native-HLS eligible
  // through the interception's presence, so the guard sits upstream of the fork and both branches inherit it. The navigation allowance handed to the budget is
  // this path's worst-case retry duration, backoff sleeps included, which is also the navigate step's own deadline, computed once here so the step and the
  // window read one value; establishmentBudgetMs owns why the window has to outlive that allowance and every phase after it, direct tunes included.
  const navigateBudgetMs = maxRetryDuration({

    backoffJitter: CONFIG.recovery.backoffJitter,
    maxAttempts: CONFIG.streaming.maxNavigationRetries,
    maxBackoffDelay: CONFIG.recovery.maxBackoffDelay,
    timeoutMs: CONFIG.streaming.navigationTimeout
  });

  const interceptionBudgetMs = establishmentBudgetMs(navigateBudgetMs);

  const manifestInterception = (!options.tabReplacement && !options.skipManifestInterception) ? await installManifestInterceptor(page, interceptionBudgetMs) : null;

  // Register the interception on the resource stack after the capture session, so on an unwind it disposes first. Its disposal is a CDP observer detach with no
  // ordering dependency on the capture session or the page; the only ordered teardown pair is capture-session-before-page (the recording's stop while the browser is
  // still connected), which both this stack and the later owned stack preserve.
  if(manifestInterception) {

    resources.use(manifestInterception);
  }

  /* A tune that reads a channel website's TV provider link reads the site's own network answers on its page from before the tune navigates, so the failed tune's
   * classification and the play each read what the site answered. The watch is held for this establishment's own scope, apart from the resources the caller
   * takes over, so every exit stops it by construction: a throw as the establishment unwinds and success as it returns, the page's entry keeping the reading it
   * reached, which the play reads once the establishment has returned. A static capture makes no tune and so no watch.
   */
  using linkWatch = (options.providerLinkWall && !profile.staticCapture) ? watchTuneLink(page, systemClock) : null;

  /* A replacement's tune ends on its stream's termination and on its own fresh recording dying under it, which the capture session's end signal carries. Each
   * death leaves the tune nothing to finish, so the wait below ends the moment one lands, and the DisposableStack's disposal of the session and the page as that
   * failure unwinds is what ends the tune's inner steps, each of which then dies on the closed page. A first tune takes no race: its dead capture is answered
   * when the segmenter attaches, with the stream terminated and no health mark written, and a native-eligible stream never reads its capture, so a race there
   * would turn each into a failed setup.
   */
  const tuneSignal = options.tabReplacement ? AbortSignal.any([ options.signal, captureSession.end ]) : null;

  try {

    // Both establishment branches run inside the one tune, so a replacement's race covers whichever branch its profile takes.
    const tune = async (): Promise<{ context: Frame | Page; strategyDirectTune: boolean }> => {

      if(!profile.staticCapture) {

        // Check for a direct watch URL, unless the caller has asked for the guide path outright. When one is available, navigate directly to it and skip channel
        // selection, avoiding guide page navigation entirely. On a failure the coordinator blames the URL for, the catch block below evicts the hint and leaves this
        // function typed, and setupStream re-invokes once with the resolution skipped so the tune still gets its guide attempt.
        const directUrl = options.skipDirectUrl ? null : await resolveDirectUrl(profile, page);

        usedDirectUrl = !!directUrl;

        const navigationUrl = directUrl ?? url;

        /* Phase 1 (navigation) and phase 2 (channel selection + video setup) run through the shared establishment composition, so the step order this path uses -
         * navigate, stamp the observation epoch, initialize playback under channelPlayback.ts's PLAYBACK_INIT_TIMEOUT safety net - is the same order the
         * re-establishment path runs. When navigating to a cached direct URL, channel selection is skipped because the URL already targets the correct channel.
         * The composition places no outer timeout around channel selection: each sub-step (selectChannel, waitForVideoReady, etc.) carries its own internal
         * timeout via videoTimeout and the click retry constants.
         */
        const tuneResult = await establishChannelPlayback(page, profile, manifestInterception, {

          // A first tune alone earns the video wait's reload when the player's own first load fails, so a tab replacement carries no first-tune option.
          initOptions: { firstTune: firstTuneReload(options, manifestInterception) ?? undefined, persistResolution: options.persistResolution,
            providerLinkWall: options.providerLinkWall, requestedUrl: navigationUrl, skipChannelSelection: usedDirectUrl },

          // Navigate with retry under the step's deadline, the one the interception window above is sized from. The retry ladder is this path's own policy,
          // kept separate from channel selection so its bounds do not race the internal click retry loops in channel selection strategies (guideGrid can take
          // 15-20 seconds for binary search + click retries).
          navigate: async (): Promise<void> => navigateWithRetry({ clock: deps.clock, deadlineMs: navigateBudgetMs, page, profile, signal: options.signal,
            url: navigationUrl })
        });

        return { context: tuneResult.context, strategyDirectTune: tuneResult.directTune ?? false };
      }

      await loadDocument(page, url, { clock: deps.clock, readiness: "load" });

      // A static capture navigates once and takes the page as-is, with no channel selection or video wait, so it never reaches the tune path's overlay poll. Launch
      // a bounded staticCapture poll so a cookie banner or per-site modal is dismissed on the captured page. There is no controller: the phase's window bounds it and
      // a closed page stops it via the tick-error taxonomy. Any dismissal click lands in the captured pixels, which is exactly the intent for a static capture.
      void deps.startOverlayHandling(page, profile, { phase: "staticCapture" });

      return { context: page, strategyDirectTune: false };
    };

    ({ context, strategyDirectTune } = await (tuneSignal ? waitWithSignal(tune(), tuneSignal) : tune()));
  } catch(error) {

    // A tune the signal ended is evidence about neither the URL it navigated to nor the browser's capture start: its stream was terminated, or its fresh
    // recording died under it. Its reason leaves as it arrived, ahead of the direct-URL blame below, and recorded as answered, because a capture's end often
    // names the capture extension, a signature the verdict's classifier would otherwise read as a fault of the browser.
    if(tuneSignal?.aborted) {

      answered.add(tuneSignal.reason);

      throw tuneSignal.reason;
    }

    // If a direct watch URL was used, offer the failure to the cache coordinator, which evicts the live and persisted hints when the failure is evidence against
    // the URL and reports that verdict back. The retention policy lives there and is read from there - this file never re-derives which failures count.
    const urlEvidence = usedDirectUrl && invalidateDirectUrl(profile, error);

    // Window presentation is deliberately left alone here. A first tune's failure arrives at the terminate path, which settles the window once the entry is torn
    // down. A tab replacement's failure on a page still open leaves its stream running on the existing capture, and the monitor settles the window once the
    // replacement is exhausted. On a page that already died the monitor ends the stream at that point instead, and its termination settles the window.
    // Resource teardown (capture session, interceptor, page) is handled by the DisposableStack as this throw unwinds the function scope; the capture session
    // disposes first, destroying the capture stream before the page closes, so the stop's ordering is preserved.

    /* A failure the coordinator blamed on the URL is worth one more attempt down the guide path, so it leaves this function typed for setupStream to act on. An
     * establishment timeout qualifies: the retry is a whole fresh invocation, so there is no abandoned first attempt still driving a page, no one-shot manifest
     * interception handle to reuse, and no direct-tune marker to reset - the retry gets its own page, handle, and markers, which is exactly what a fresh tune
     * would get. The failures the retention policy keeps the URL for rethrow raw: nothing about them says the URL is wrong.
     *
     * A failure that leaves this function typed is not a verdict on the establishment at all - it is a request for one more attempt - so it is recorded as
     * answered, and the attempt that follows raises its own failure through createPageWithCapture's hand-off. Offering both would hand the readiness detector two
     * failures for a single logical setup, which is one setup speaking twice about one browser's fate. The establishment timeout is exactly the shape where that
     * matters, because it is both a failure the URL can be blamed for and one that carries a capture-infrastructure signature.
     */
    if(urlEvidence) {

      const urlFailure = new DirectUrlEstablishmentError(error);

      answered.add(urlFailure);

      throw urlFailure;
    }

    /* The standing attempt's failure unwinds to createPageWithCapture's hand-off, which starts the verdict without waiting on it. A failure this far in has already
     * spent a navigation, a channel selection and any reload a first tune ran inside its bound, so a second whole tune would double the client's wait for
     * something no verdict can change: the capture start, the one step a fresh browser would do differently, already succeeded.
     */
    throw error;
  }

  /* Both establishment branches join here, which is why the re-affirmation sits at this point: re-issuing the page's own declared metrics is what leaves the
   * capture composing the emulated surface rather than the window's fitted view of it, whatever became of the tab's selection while the establishment ran.
   */
  await deps.reaffirmCaptureSurface(page);

  // Re-settle the window now that the page is established. The tune's page load restores the shared window, so a pass here returns it to where the policy puts it
  // after the tune, as every other transition does.
  await deps.syncWindowVisibility();

  LOG.debug("timing:startup", "Page with capture ready. Total: %sms.", captureElapsed());

  // Success: transfer ownership of the page, interceptor, and capture session out of the scope guard. move() empties the stack so its scope-exit disposal is a no-op
  // and the caller becomes responsible for disposing what it now holds.
  resources.move();

  return {

    captureSession,
    context,

    // The kind the interception is finalized against, derived by the shared formula from this path's tune facts and the profile.
    directTune: computeDirectTuneKind({ profile, strategyDirectTune, usedDirectUrl }),

    manifestInterception,
    page
  };
}

/**
 * What the tune's navigate step puts on which URL, and the deadline it has to do it in.
 */
interface NavigateWithRetryOptions {

  // The clock the step's deadline is measured on, as a difference of its monotonic readings, and its backoff and its loads run on. Defaults to the system clock.
  readonly clock?: Clock;

  // The step's deadline, in milliseconds from its start: the ladder's worst case, computed by the caller from the navigation timeout.
  readonly deadlineMs: number;

  // The tune's page.
  readonly page: Page;

  // The site profile whose strategy and wait preference select the route.
  readonly profile: ResolvedSiteProfile;

  // The stream's own signal, which aborts when the stream is stopped.
  readonly signal: AbortSignal;

  // The URL to navigate to.
  readonly url: string;
}

/**
 * Puts the tune's page on its URL under the retry ladder, every attempt inside one deadline. retryOperation re-navigates on a failed attempt.
 *
 * Every route runs the same ladder, the plain document load, the network-idle load and a provider's own route alike: each attempt has the time left of the
 * deadline, as the attempt's bound and as the ceiling its loads wait under, which a load holds at or under PAGE_WAIT_LIMIT_MS. Of the page wait's give-ups
 * only a stall re-navigates, since a page that stopped making progress may load on a fresh attempt. A page still loading when its ceiling arrives ends the
 * step there, because a page that kept loading for its whole ceiling is slow rather than stuck, and a new navigation would only start its load over. An
 * attempt starting at or past the deadline gives up at once, and a failure once the deadline is spent leaves unretried, since no attempt could follow it, so
 * the ladder overruns its deadline by one backoff at most, which the interception window's margin covers.
 *
 * A profile screen the pass could not answer passes through unretried and unwarned: a navigator that enters its site through the screen (Hulu's hub) meets
 * it inside an attempt, a retry would meet it again, and an attempt warning would repeat the pass's own sentence. So does every failure once the stream's own
 * signal has aborted, whatever it says, which retryOperation's own pass-through reads from the signal the step hands it: a stopped stream has nobody waiting on
 * its tune, and the stream's state rather than a failure's wording is what says it was stopped.
 *
 * The stream's signal also ends the step the moment its stream is stopped. retryOperation hands it to the library's loop, whose backoff wait ends on it and which
 * answers its reason, and each attempt's wait ends on it beside the attempt's bound, while the abort gate reads it before every attempt. So a stream stopped
 * during an attempt or a backoff leaves the step at once with its own reason and starts no further attempt. That reason is no capture fault and no evidence
 * about the browser, so the stopped tune answers 500 and hands the capture verdict nothing, and its failure closes the page, which ends the load still running.
 *
 * The step's own time limit is one TimeLimitError naming its deadline, the type the stream's failure classification reads PrismCast's own time limits by to
 * answer 503 and to hand the capture verdict its failure. It is the reason the attempt's bound lapses with and what an attempt starting past the deadline
 * throws, so a step that ran out of time leaves with it as it stands and names no wait it never watched. Every other give-up leaves as a TimeLimitError that
 * states the give-up itself and carries it as its cause: the page wait's, a Puppeteer wait's timeout, or a route's own lapse carrying one of those as its
 * cause, as Hulu's route names the wait its guide never landed in. The step's own lapse alone names the deadline, because a give-up already names the limit its
 * wait held, so one that arrives as the deadline is spent is stated the same way. The step knows a give-up by its type and a route's lapse by the give-up it
 * carries, and its own lapse is neither, so no message text decides which failures it restates; every other failure leaves as it stands.
 * @param options - The page, its URL, its profile, the stream's signal, the step's deadline and the clock it runs on. See NavigateWithRetryOptions.
 * @throws The step's lapse when its deadline ran out, a TimeLimitError stating a give-up, the stream's own reason when it was stopped, or the last attempt's
 *   other failure as it stands.
 */
async function navigateWithRetry({ clock = systemClock, deadlineMs, page, profile, signal, url }: NavigateWithRetryOptions): Promise<void> {

  const startedAt = clock.monotonic();
  const remainingMs = (): number => Math.max(0, deadlineMs - (clock.monotonic() - startedAt));

  // The step's own lapse, one object for the whole step, carrying no cause and naming no wait, so it is no give-up isPageGiveUp reads and leaves as it stands.
  const deadline = formatProseDuration(deadlineMs);
  const stepLapse = new TimeLimitError("The page did not finish loading within " + deadline + ".");

  // The failures that end the step unretried: a page wait's ceiling, and any failure once the deadline is spent.
  const endsStep = (error: unknown): boolean => (isPageWaitError(error) && (error.kind === "ceiling")) || (remainingMs() === 0);

  try {

    await retryOperation({

      backoffJitter: CONFIG.recovery.backoffJitter,
      clock,
      description: "page navigation for " + url,
      maxAttempts: CONFIG.streaming.maxNavigationRetries,
      maxBackoffDelay: CONFIG.recovery.maxBackoffDelay,
      operation: async (): Promise<void> => {

        const ceilingMs = remainingMs();

        if(ceilingMs === 0) {

          throw stepLapse;
        }

        await navigateToPage(page, url, profile, { ceilingMs, clock });
      },
      shouldAbort: () => page.isClosed(),
      shouldPassThrough: (error: unknown): boolean => (error instanceof ProfilePickerError) || endsStep(error),
      signal,
      timeoutMs: remainingMs,
      timeoutReason: stepLapse
    });
  } catch(error) {

    if(!isPageGiveUp(error)) {

      throw error;
    }

    throw new TimeLimitError(formatError(error) + ".", { cause: error });
  }
}
