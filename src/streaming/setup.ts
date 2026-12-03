/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.ts: Common stream setup logic for PrismCast.
 */
import type { Browser, Frame, Page } from "puppeteer-core";
import { BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError, CaptureLaunchError, SHARED_WINDOW_TOPOLOGY, acquireCaptureStream,
  emulateCaptureSurface, emulateLayoutSurface, getBrowserInstance, getCaptureImpairment, getCurrentBrowser, installActivationHeal, installStreamPageLogging,
  noteBrowserCaptureImpaired, noteBrowserCaptureRestored, reaffirmCaptureSurface, registerManagedPage, syncWindowVisibility,
  unregisterManagedPage } from "../browser/index.ts";
import { CAPTURE_BASELINE_CODEC, CAPTURE_SOURCE_UNAVAILABLE_MESSAGE, isChannelSelectionProfile } from "../types/index.ts";
import { CaptureAbandonedError, CaptureDeadlineError, CaptureTurnTimeoutError, createCaptureLock } from "./captureLock.ts";
import type { CaptureStream, CaptureStreamOptions } from "../browser/index.ts";
import type { DeliveredSizeEvent, MonitorHandle, RecoveryMetrics, TabReplacementResult } from "./recovery.ts";
import { FINALIZE_SETTLE_DELAY, installManifestInterceptor } from "../browser/manifestInterceptor.ts";
import type { FirstTuneReload, InitializePlaybackOptions } from "../browser/video.ts";
import { LOG, TimeLimitError, chromeFetch, extractDomain, formatError, formatProseDuration, getStreamContext, hasWebScheme, isProtocolTimeoutError, isSessionClosedError,
  maxRetryDuration, retryOperation, runOutsideStreamContext, runWithStreamContext, someInErrorChain, startTimer, timeoutSignal, waitWithTimeout,
  withEvaluateBound } from "../utils/index.ts";
import { MALFORMED_URL_MESSAGE, URL_REQUIRED_MESSAGE, isHeldChannel, mutateChannels } from "../config/userChannels.ts";
import type { ManifestInterceptionResult, ManifestInterceptorHandle, ManifestInterceptorOptions } from "../browser/manifestInterceptor.ts";
import type { MonitorCallbacks, MonitorStreamInfo } from "./monitor.ts";
import type { Nullable, PixelSize, ResolvedChannel, ResolvedSiteProfile, TuneResult, UrlValidationResult } from "../types/index.ts";
import { frameRateFloorFor, getCaptureCodecString, keyFrameIntervalSecondsFor, shedBoundFramesFor } from "./codec.ts";
import { getChannelServiceLabel, getServiceDisplayName, getSourceLabel, getSourceSignInSubject, hasPredefinedSuffix } from "../config/services.ts";
import { getProfileForChannel, getProfileForUrl, resolveProfile } from "../config/profiles.ts";
import { getProviderByStrategy, invalidateDirectUrl, resolveDirectUrl } from "../browser/channelSelection.ts";
import { initializePlayback, injectVideoSelector, muteExistingVideos, navigateToPage } from "../browser/video.ts";
import { isPageGiveUp, isPageWaitError } from "../browser/pageWait.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import { CONFIG } from "../config/index.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { ProbeCacheIdentity } from "../native/probe.ts";
import { ProfilePickerError } from "../browser/profilePicker.ts";
import { StreamLimitError } from "../browser/streamLimit.ts";
import type { StreamSettings } from "../config/streamSettings.ts";
import { TuneFailureError } from "../browser/tuneFailure.ts";
import type { TuneFailureReason } from "../browser/tuneFailure.ts";
import type { VideoBitrateMode } from "../capture/index.ts";
import { createCaptureSession } from "./captureSession.ts";
import { getCachedEncryption } from "../native/probe.ts";
import { getSignInState } from "../config/health.ts";
import { installAdRetryHold } from "../browser/adRetryHold.ts";
import { isCaptureInfrastructureError } from "./recovery.ts";
import { isKnownProfile } from "../config/userProfiles.ts";
import { loadDocument } from "../browser/navigation.ts";
import { monitorPlaybackHealth } from "./monitor.ts";
import { openSharedWindowTab } from "../browser/tabSelection.ts";
import { startOverlayHandling } from "../browser/consent.ts";
import { watchTuneLink } from "../browser/linkReading.ts";

/* This module contains the common stream setup logic for HLS streaming. At its core are createPageWithCapture() and setupStream():
 *
 * 1. createPageWithCapture(): Creates a browser page, starts media capture, navigates to the URL, and sets up video playback. This is the reusable core that both
 *    initial stream setup and tab replacement recovery use.
 *
 * 2. setupStream(): Orchestrates stream creation by calling createPageWithCapture(), then starting the health monitor. This is the
 *    entry point for new stream requests.
 *
 * Beside them, the module holds the shared channel playback establishment (establishChannelPlayback), native manifest re-establishment
 * (reestablishChannelManifest), the capture-system verification (verifyCaptureSystem), and the passive mid-life capture detector.
 *
 * The separation allows tab replacement recovery, built in hls.ts and invoked by the monitor, to reuse the capture setup logic without duplicating code. When a
 * browser tab becomes unresponsive, the recovery handler calls createPageWithCapture() to establish a fresh page while the existing capture keeps serving, then
 * swaps to the new page under the same stream ID.
 *
 * createPageWithCapture() handles:
 * - Browser page creation with CSP bypass
 * - Media stream initialization (the capture extension's encoded samples, muxed to fMP4)
 * - Navigation with retry
 * - Video element detection and playback setup
 *
 * setupStream() additionally handles:
 * - Request validation (URL format only)
 * - Health monitor startup
 * - Cleanup function creation
 */

// Capture initialization is serialized through a task-scoped lock. Chrome's tabCapture extension can only initialize one capture at a time - a second start while
// one is in flight fails with "Cannot capture a tab with an active stream" - so every acquisition runs as a task on this one process-wide lock, which holds the
// turn until the task's promise settles. Once a capture is established it runs concurrently with other captures without issue.

// The wedge-derivation policy for the capture lock. A task held past max(CAPTURE_WEDGE_FLOOR_MS, deadline + CAPTURE_WEDGE_MARGIN_MS) without settling invokes its
// onWedge callback so the call site can route it into browser recovery. The floor is the wedge bound at the normal navigation timeout; the margin keeps the wedge
// strictly later than any larger caller deadline.
const CAPTURE_WEDGE_FLOOR_MS = 30000;
const CAPTURE_WEDGE_MARGIN_MS = 5000;

// The one production capture lock. It takes no config-derived values: setup.ts's module body runs before initializeConfiguration(), and streaming.* saves mutate the
// live CONFIG binding mid-process, so every timing bound is read per call at the call sites instead.
const captureLock = createCaptureLock({ clock: systemClock, wedgeFloorMs: CAPTURE_WEDGE_FLOOR_MS, wedgeMarginMs: CAPTURE_WEDGE_MARGIN_MS });

/**
 * Counts the capture starts waiting for the production capture lock: the calls linked into its chain and neither granted their turn nor given up. A tune's walk
 * reads it before it tunes a second source beside a slow attempt, so a head start spends no second capture while other captures queue for the lock.
 * @returns How many capture starts wait for their turn.
 */
export function countCaptureWaiters(): number {

  return captureLock.waiting();
}

// The bound on how long the capture extension may take to confirm a recording stopped, after a raw capture stream is destroyed and before the owning page is
// closed. Destroying the stream sends the stop request; the extension answers by closing its socket once its encoders have closed without a flush, its tracks
// have stopped and its pending sends have drained, and that answer is what CaptureStream.stopped carries. The stop has to land while the browser is still
// connected, or Chrome's tabCapture state lingers and the next acquisition draws "Cannot capture a tab with an active stream". The ceiling bounds the case
// where the answer can never arrive - a browser that is already gone - so a page close is never held hostage to it.
const STOP_RECORDING_CEILING_MS = 3000;
const STOP_RECORDING_CEILING_MESSAGE = "The capture extension did not confirm the recording stopped in time.";

// The slack the probe's teardown gets beyond the stop confirmation itself: the managed-page unregister and the page close that follow it.
const PAGE_CLOSE_MARGIN_MS = 2000;

// The teardown allowance the mid-life probe's outer lock deadline adds over its acquisition criterion bound. The pass/fail criterion times the acquisition alone;
// this allowance lets the destroy-and-confirm teardown complete inside the turn without counting against that criterion. It is derived from the stop ceiling it
// has to outlast rather than written as a second number beside it, so the two cannot drift apart. A teardown that hangs past the allowance trips the outer
// deadline and is reported as a capture-infrastructure failure.
const PROBE_TEARDOWN_ALLOWANCE_MS = STOP_RECORDING_CEILING_MS + PAGE_CLOSE_MARGIN_MS;

// The playback-initialization safety-net timeout. Channel selection plus video setup runs after navigation with no outer timeout racing its internal click
// retries; for guideGrid strategies a selection failure triggers an overlay dismiss and retry, which doubles the channel-selection budget. 45 seconds accommodates
// that retry while still preventing a pathological hang if multiple internal timeouts chain sequentially. Consumed by both the phase-2 race and the interception
// budget below.
const PLAYBACK_INIT_TIMEOUT = 45000;

// Margin folded into the interception budget beyond the phases it explicitly sizes: the small span between phase-2 finishing and finalize firing (the
// capture-surface re-affirmation and the window-visibility sync, setupStream's pre-verification work) plus true slack. The interception window is a leak bound for
// a tune that dies without unwinding, not a latency bound - no healthy path waits on it - so its generosity costs nothing.
const INTERCEPTION_BUDGET_MARGIN_MS = 5000;

// The caller-visible capture-timeout messages, each defined once so the lock's deadline errors and any assertion test read the exact text. A deadline error
// carrying one is a TimeLimitError, which isCaptureInfrastructureError reads by its type, so the wording states what ran out and decides no classification.
export const STREAM_INIT_TIMEOUT_MESSAGE = "Stream initialization timed out.";
export const CAPTURE_PROBE_TIMEOUT_MESSAGE = "Capture probe timed out.";

/**
 * Retires a raw capture stream: destroys it so the stop request goes out while the browser is still connected, then waits for the extension to confirm the
 * recording stopped before the caller closes the page. This is the destroy-and-confirm core shared by the mid-life probe's success teardown and every path that
 * must retire a capture stream produced after its caller had already abandoned the turn. It is the async sibling of captureSession.ts's disposer, which tears the
 * composed capture pipeline down synchronously: this helper awaits the confirmation because a page close follows it directly, and unlike the composed disposer it
 * is used on abandoned paths where the page may already be closed, so the stop side is then best-effort.
 *
 * It never throws. A confirmation that does not arrive inside the ceiling is warned about and then stepped past, because holding a page open for a browser that
 * has stopped answering helps nobody.
 * @param stream - The raw capture stream to retire.
 * @param clock - Clock bounding the stop confirmation. Defaults to the system clock; tests inject a virtual clock.
 */
export async function retireRawStream(stream: CaptureStream, clock: Clock = systemClock): Promise<void> {

  stream.destroy();

  try {

    await waitWithTimeout(stream.stopped, STOP_RECORDING_CEILING_MS, { clock, reason: new Error(STOP_RECORDING_CEILING_MESSAGE) });
  } catch {

    LOG.warn("The capture extension did not confirm the recording stopped within %s; closing the page regardless.", formatProseDuration(STOP_RECORDING_CEILING_MS));
  }
}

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

/**
 * Thrown by createPageWithCapture when the page was found closed at its capture turn more times than MAX_PAGE_CLOSED_RETRIES allows. The turn is granted before
 * any navigation, so every page that closed had loaded no site, and the failure is the browser's instability rather than anything about the tune's source.
 */
export class PageClosedRetriesExhaustedError extends Error {

  public constructor() {

    super("Chrome crashed too many times during capture initialization.");
    this.name = "PageClosedRetriesExhaustedError";
  }
}

/**
 * Thrown by createPageWithCapture when an establishment that navigated to a resolved direct watch URL failed on evidence against that URL - the coordinator's own
 * verdict, read from invalidateDirectUrl, never re-derived here. It says one thing to the caller: the hint has already been evicted, and a fresh attempt down the
 * guide path is worth making. setupStream is the one caller that acts on it; every other caller sees an ordinary establishment failure carrying the original
 * rejection as its cause.
 */
export class DirectUrlEstablishmentError extends Error {

  public constructor(cause: unknown) {

    // The underlying failure travels in the message as well as in cause, because the callers that do not act on the type - tab replacement above all - log the
    // message alone, and a wrapper that swallowed the reason would make this path harder to diagnose than an untyped throw.
    super("Direct watch URL establishment failed: " + formatError(cause) + ".", { cause });
    this.name = "DirectUrlEstablishmentError";
  }
}

// Maximum number of times createPageWithCapture() will retry when it detects that the page was closed while waiting for its turn on the capture lock (e.g., due to a
// browser crash). An explicit guard prevents unbounded recursion.
export const MAX_PAGE_CLOSED_RETRIES = 3;

// Maximum time in milliseconds to wait for a single capture probe's acquisition to respond. Shared by the launch-gate verification (verifyCaptureSystem) and the
// mid-life re-verification, so both tiers exercise the capture path with the same bound.
const CAPTURE_PROBE_TIMEOUT_MS = 5000;

// The capture probe's own encoding: a fixed frame rate and fixed bitrates, because a probe encodes a layout surface for a few seconds and no stream's
// settings apply to it.
const PROBE_AUDIO_BITS_PER_SECOND = 128000;
const PROBE_FRAME_RATE = 30;
const PROBE_VIDEO_BITS_PER_SECOND = 3000000;

// Microseconds in a second, the unit a capture's keyframe interval is carried in.
const MICROSECONDS_PER_SECOND = 1000000;

// Types.

/**
 * Factory function type for creating tab replacement handlers. Called by setupStream with the stream's ids once it has resolved the profile, allowing the caller to
 * create a handler with access to all necessary context.
 */
export type TabReplacementHandlerFactory = (
  numericStreamId: number,
  streamId: string,
  profile: ResolvedSiteProfile
) => () => Promise<Nullable<TabReplacementResult>>;

/**
 * Options for setting up a stream.
 */
export interface StreamSetupOptions {

  // The bitrate mode the stream asks its captures for, as its pending registry entry carries it.
  bitrateMode: VideoBitrateMode;

  // The resolved channel definition (with canonical-to-variant identity inheritance applied) if streaming a named channel.
  channel?: ResolvedChannel;

  // The channel name (key) if streaming a named channel.
  channelName?: string;

  // Channel selector for multi-channel sites. Only used for ad-hoc streams (no channel definition). For predefined channels, the selector comes from
  // channel.channelSelector via getProfileForChannel.
  channelSelector?: string;

  // Click selector for play button overlays. Only used for ad-hoc streams. For predefined channels, the selector comes from the profile definition.
  clickSelector?: string;

  // Whether to click an element to start playback. Only used for ad-hoc streams. For predefined channels, this comes from the profile definition.
  clickToPlay?: boolean;

  // The stream's capture codec string, as its pending registry entry carries it.
  codecString: string;

  // The stream's recovery metrics, which the health monitor counts into, for a tune of a source the stream may move to mid-stream. A stream's first tune is given
  // none, and its monitor starts them.
  metrics?: RecoveryMetrics;

  // The pending registry entry's numeric id, so the health monitor and other internal state reference the stream the registry holds.
  numericStreamId: number;

  // The hand-off each establishment tells once the capture lock grants it its capture, which a walk times a slow attempt's head start from, so an attempt that
  // waited for the lock behind other captures is judged by how long it has held one. A tune nothing times is given none.
  onCaptureAcquired?: () => void;

  /* The recorder the stream's health monitor reports its first-minute observation to: the size its channel delivered once the first healthy minute closes, and
   * any larger size after. Only a stream with a channel identity has records to keep, so a stream given none has a monitor that observes nothing.
   */
  onDeliveredSize?: (event: DeliveredSizeEvent) => void;

  // The stream owner's hand-offs the health monitor tells that the source the stream plays struggles or recovered, so the owner can tune the channel's next
  // source in the background while the source's next tab replacement runs. A tune with no owner racing its source is given neither.
  onSourceRecovered?: MonitorCallbacks["onSourceRecovered"];
  onSourceStruggling?: MonitorCallbacks["onSourceStruggling"];

  // The stream owner's answer the health monitor asks whether a limit screen its page navigation met ends the source. A tune with no owner of its sources is
  // given none, and its monitor fails such a navigation as any other.
  onStreamLimit?: MonitorCallbacks["onStreamLimit"];

  // Factory function to create a tab replacement handler. Called with the stream's ids once the profile is resolved, so the handler holds the ids and the
  // profile. If not provided, tab replacement recovery is disabled.
  onTabReplacementFactory?: TabReplacementHandlerFactory;

  // Whether the factory's handler closes the stream's tab before it tunes the replacement, which the stream's health monitor is told through its callbacks.
  replacementClosesFirst?: boolean;

  // The probe-cache identity this stream resolves under, built by completeStreamSetup - the one caller holding both the true per-stream key and the binding it
  // is stamped from on every entry path. Required, because a stream without one could only look the cache up under a partial identity.
  probeIdentity: ProbeCacheIdentity;

  // Override the autodetected profile with a specific profile name.
  profileOverride?: string;

  // Whether the establishment's failed tune reads its page for the site's TV provider link, true only for an attempt whose source is on a channel website whose
  // sign-in subject is a site. It also runs the tune's network reading of the site's answers from before the tune navigates, which the failed tune's
  // classification and the play read. Forwarded to every establishment the setup makes, its guide fallback's included.
  providerLinkWall?: boolean;

  // The stream's settings, which its captures and its health monitor read for the stream's whole life.
  settings: StreamSettings;

  /* The stream's termination signal, from the controller registered under the stream's string id when its pending entry was registered, which terminateStream
   * aborts. Each establishment carries it, and the evaluate calls inside read the same controller through the stream context, so each stops the moment the stream
   * ends, however many establishments the setup has made by then.
   */
  signal: AbortSignal;

  // The key of the source the tune reaches, which a resolved selector is written back to. Undefined for ad-hoc URL streams.
  sourceKey?: string;

  // The stream's monotonic start, the Clock port's monotonic reading as its registry entry was created, which the health monitor's status counts the stream's
  // running time from.
  startMonotonic: number;

  // The stream's start instant, the epoch millisecond instant its registry entry was created, which the health monitor's status reports as the stream's start.
  startTime: number;

  // Whether to treat this as a static page capture (no video element detection or playback monitoring).
  staticCapture?: boolean;

  // The pending registry entry's string id, for log correlation.
  streamId: string;

  // The stream's capture surface, as its pending registry entry carries it.
  surface: PixelSize;

  // The URL to stream. Required.
  url: string;
}

/**
 * Result from setting up a stream.
 */
export interface StreamSetupResult {

  // The capture-pipeline composite owning the capture stream. The caller attaches the fMP4 segmenter via captureSession.attachSegmenter() once it is created,
  // installs the session on the registry entry, and owns its disposal thereafter.
  captureSession: CaptureSession;

  // The channel display name if streaming a named channel.
  channelName: Nullable<string>;

  // Whether the channel was tuned via a direct mechanism (a cached URL, API interception, or a profile with no DOM-based channel-selection step at all)
  // rather than DOM interaction; the last case has nothing for the manifest interceptor to wait through.
  directTune: boolean;

  // Cleanup function to release all resources. Safe to call multiple times.
  cleanup: () => Promise<void>;

  // Manifest interceptor handle from the CDP listener installed before navigation. Contains the interception promise and a finalize() function that the caller
  // invokes after channel selection is complete. Null if the interceptor was not installed: a channel locked to screen capture, a DRM-cached binding, or an
  // install that failed.
  manifestInterception: Nullable<ManifestInterceptorHandle>;

  // Unique numeric ID for this stream.
  numericStreamId: number;

  // The browser page for this stream.
  page: Page;

  // The probe-cache identity this stream resolves under, echoed back so the native chain and the registry entry read the same value the setup path looked the
  // cache up with.
  probeIdentity: ProbeCacheIdentity;

  // The resolved site profile.
  profile: ResolvedSiteProfile;

  // The name of the resolved profile (e.g., "dynamic", "standard", "default").
  profileName: string;

  // Friendly service display name, read from the channel when one is tuned, so a profile mapped to its own service names it, and from the URL domain via DOMAIN_CONFIG
  // otherwise (e.g., "Hulu" for hulu.com). Used for SSE status display.
  serviceName: string;

  // The playback health monitor handle. Exposes the live recovery metrics (read in the termination prologue) and a self-contained dispose that stops the monitor.
  monitor: MonitorHandle;

  // Unique string ID for log correlation (e.g., "nbc-abc123").
  streamId: string;

  // The URL being streamed.
  url: string;
}

/**
 * Error thrown when stream setup fails. Includes HTTP status code and user-friendly message for the response.
 */
export class StreamSetupError extends Error {

  public readonly statusCode: number;
  public readonly userMessage: string;

  constructor(message: string, statusCode: number, userMessage: string, options?: ErrorOptions) {

    super(message, options);

    this.name = "StreamSetupError";
    this.statusCode = statusCode;
    this.userMessage = userMessage;
  }
}

/**
 * Answers whether a setup failure is the browser refusing the tune: a StreamSetupError whose cause is one of the refusals setupStream's catch builds ahead of
 * its classifier - the browser unavailable while its governor cools or shutdown begins, a launch superseded by a readiness loss, or a browser marked unable to
 * start captures. Such a refusal is the browser's state and no evidence about the channel, which did nothing. The predicate reads the refusal classes this
 * module already imports, so a caller judging a failure needs none of them.
 * @param error - The setup failure.
 * @returns True when the failure is a browser refusal.
 */
export function isBrowserRefusal(error: unknown): boolean {

  if(!(error instanceof StreamSetupError)) {

    return false;
  }

  return [ BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError ].some((refusal) => error.cause instanceof refusal);
}

// The failures a tune's phrase names: the reasons a tune's page shows, a refusal apart because it carries its own phrase, a service's stream limit, a profile
// selection screen, the local network being down, and the failures setupStream raises with no page to read.
type TuneFailurePhraseKey = Exclude<TuneFailureReason["kind"], "refused"> | "invalidUrl" | "limit" | "network" | "profilePicker" | "unplayed" | "verification";

/**
 * What a failed tune's phrase was read from: a failure the phrase table names, or "refused" for a refusal stated for the channel, whose phrase it carries: a
 * playback wall's own declared reason, or a TV provider's plan that does not include the channel.
 */
export type TuneFailureKey = TuneFailurePhraseKey | "refused";

/**
 * How a walk over a channel's sources reads one source's failed tune: whether the walk ends on it or tries the next source, whether it counts against the source
 * or is excused, the phrase that follows the source's label wherever the failure is named, and the failure the phrase was read from.
 */
export interface TuneFailureReading {

  // Whether the failure is the tune's but no fault of the source tried: the browser's, the capture system's or the local network's, which the next source would
  // meet as well, a service's stream limit, which says the service is busy, or a failed name lookup or a browser that stopped answering, which say nothing about
  // the source. The channel's health shows such a failure as a failed tune, and no count of the source's failures reads it.
  readonly excused: boolean;

  // "stop" ends the walk on this failure, and "next" tries the channel's next source.
  readonly kind: "next" | "stop";

  // Whether the failure counts against the source tried, the one rule every count of a source's failures reads: the failure is the source's own, so the walk
  // moves on from it. A failure the walk stops on, a stream limit, a failed name lookup and a browser that stopped answering count against no source.
  readonly marks: boolean;

  // The phrase that follows the source's label, as in "Hulu did not find the channel".
  readonly phrase: string;

  // The failure the phrase was read from, as in "notFound", which tells a sign-in wall from the rest whatever its phrase reads.
  readonly reason: TuneFailureKey;
}

// The phrase that follows a source's label for each failure a tune can name, and "did not start playing" for a failure none of them names. The stream's owner
// reads the limit's phrase here for a stream that moves off a source at a limit screen mid-stream, so a limit reads alike at a tune and mid-stream.
export const TUNE_FAILURE_PHRASES: Readonly<Record<TuneFailurePhraseKey, string>> = {

  consent: "showed a consent prompt",
  invalidUrl: "has an invalid URL",
  limit: "is at its stream limit",
  network: "could not load because the network is down",
  notFound: "did not find the channel",
  playerPage: "did not open its player page",
  profilePicker: "stayed on its profile selection screen",
  signIn: "needs login",
  unplayed: "did not start playing",
  verification: "failed tune verification"
};

/* The Chrome network errors that mean this machine's own network is down or changing. Every source would meet one while it stands, so a navigation that fails
 * with one ends the walk, as a browser refusal does, and counts against no source.
 */
const LOCAL_NETWORK_ERRORS = [ "net::ERR_INTERNET_DISCONNECTED", "net::ERR_NETWORK_CHANGED", "net::ERR_NETWORK_IO_SUSPENDED" ];

/* The Chrome network error that means a name lookup failed, which can fail for one service's site while the rest of the internet works, so the walk tries the
 * next source, and which says nothing about the source, so it counts against none. A host name that does not exist, net::ERR_NAME_NOT_RESOLVED, is the
 * source's own failure and counts against it.
 */
const NAME_LOOKUP_ERRORS = ["net::ERR_NAME_RESOLUTION_FAILED"];

/**
 * Names a failure the phrase table holds, with the key it was read from.
 * @param reason - The failure's key in the phrase table.
 * @returns The phrase and its key.
 */
function namedTuneFailure(reason: TuneFailurePhraseKey): Pick<TuneFailureReading, "phrase" | "reason"> {

  return { phrase: TUNE_FAILURE_PHRASES[reason], reason };
}

/**
 * Names a failed tune by the phrase that follows its source's label, with the failure the phrase was read from: what the source's page showed where the failure
 * carries it, a refusal by the phrase it carries, a playback wall's declared reason or the plan's refusal, and the tune check and an invalid URL by the status
 * setupStream raises each with, which carry no cause and which no other failure it raises answers with.
 * @param error - The setup failure.
 * @returns The phrase and its key.
 */
function tuneFailurePhrase(error: StreamSetupError): Pick<TuneFailureReading, "phrase" | "reason"> {

  const { cause } = error;

  if(cause instanceof TuneFailureError) {

    return (cause.reason.kind === "refused") ? { phrase: cause.reason.phrase, reason: "refused" } : namedTuneFailure(cause.reason.kind);
  }

  if(cause instanceof StreamLimitError) {

    return namedTuneFailure("limit");
  }

  if(cause instanceof ProfilePickerError) {

    return namedTuneFailure("profilePicker");
  }

  switch(error.statusCode) {

    case 400: {

      return namedTuneFailure("invalidUrl");
    }

    case 502: {

      return namedTuneFailure("verification");
    }

    default: {

      return namedTuneFailure("unplayed");
    }
  }
}

/**
 * Reads a failed tune as a walk over a channel's sources does, the one reading of a failure the walk takes. A failure that is the browser's, the capture
 * system's or the local network's, which the next source would meet as well, ends the walk: a failure setupStream did not shape, which stands as an unexpected
 * error, a browser refusal, a capture turn or capture deadline that lapsed, a launch gate that failed, a page found closed at every capture turn, a capture start
 * Chrome refused again, which no type carries and its text names, and a navigation that failed because this machine's network is down or changing, named as
 * such. Every other failure tries the next source.
 *
 * A failure counts against the source tried when it is the source's own, which is when the walk moves on from it rather than stopping: a failure the walk stops
 * on would meet the next source as well, and a service's stream limit says the service is busy rather than that the source failed, so each of those is excused,
 * a failed tune that counts against no source. A failed name lookup, and a browser that stopped answering, read as a protocol command Chrome never answered or
 * a target or session that closed anywhere in the failure's cause chain, try the next source as any other failure does and are excused as well, since neither
 * says anything about the source.
 *
 * A navigation's network error is read from the text of the establishment's failure, which setupStream's catch carries as the cause: Puppeteer rejects a
 * failed navigation with the error Chrome named followed by the address, and a route that restates the failure keeps that text in its own message.
 * @param error - The failure the tune raised.
 * @returns How the walk reads the failure.
 */
export function classifyTuneFailure(error: unknown): TuneFailureReading {

  if(!(error instanceof StreamSetupError)) {

    return { excused: true, kind: "stop", marks: false, ...namedTuneFailure("unplayed") };
  }

  const { cause } = error;
  const causeText = formatError(cause);
  const captureFailed = [ CaptureDeadlineError, CaptureLaunchError, CaptureTurnTimeoutError, PageClosedRetriesExhaustedError ].some((type) => cause instanceof type) ||
    causeText.includes(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE);

  if(isBrowserRefusal(error) || captureFailed) {

    return { excused: true, kind: "stop", marks: false, ...tuneFailurePhrase(error) };
  }

  if(LOCAL_NETWORK_ERRORS.some((code) => causeText.includes(code))) {

    return { excused: true, kind: "stop", marks: false, ...namedTuneFailure("network") };
  }

  const unanswered = someInErrorChain(cause, (link) => isProtocolTimeoutError(link) || isSessionClosedError(link));

  if(unanswered || NAME_LOOKUP_ERRORS.some((code) => causeText.includes(code)) || (cause instanceof StreamLimitError)) {

    return { excused: true, kind: "next", marks: false, ...tuneFailurePhrase(error) };
  }

  return { excused: false, kind: "next", marks: true, ...tuneFailurePhrase(error) };
}

/**
 * The reading of a walk's own time limit, which cuts each attempt still tuning: the attempt did not start playing, as Active streams' failed row names it, and the
 * cut is the walk's rather than the source's, so it counts against no source. The walk ends at its limit whatever the reading's kind, so the kind is the one an
 * unplayed tune reads.
 */
export const TIME_LIMIT_READING: TuneFailureReading = { excused: true, kind: "next", marks: false, ...namedTuneFailure("unplayed") };

/**
 * Names the source a channel's tune tries, as every surface names it: the label its channel's list gives the source's key, as the Sources cell shows it, and the
 * channel's own label for a key the list does not hold, which its profile sets and the URL alone cannot name. setupStream's service name and the walk's fallback
 * line read this, so a source reads alike wherever a tune names it.
 * @param channel - The channel as the source resolves it.
 * @param sourceKey - The source's key, when the tune has one.
 * @returns The source's label.
 */
export function labelTuneSource(channel: Pick<ResolvedChannel, "profile" | "service" | "url">, sourceKey: string | undefined): string {

  return (sourceKey ? getSourceLabel(sourceKey) : null) ?? getChannelServiceLabel(channel);
}

/**
 * Prepends sign-in guidance to a user-facing failure message when the sign-in subject of the source the failing attempt tuned is currently marked needs-sign-in. A
 * confirmed login wall on the service is the most likely cause of a failed tune there, and the message gives the remedy, the login alert at the top of PrismCast's
 * web page first and the channel's login icon in the channel table beside it - the underlying error stays in the message so the original failure remains
 * identifiable. The subject is the attempt's own source's, the service the message names, so an attempt that falls back from a source marked needs-sign-in is
 * never told that another one needs it. Returns the message unchanged for ad-hoc URL streams, which tune no source, for sources whose subject cannot be
 * resolved, and for subjects not marked needs-sign-in.
 *
 * Exported for unit-test coverage of the guidance composition. Production callers reach this only through setupStream's failure paths, never directly.
 * @param userMessage - The user-facing failure message being composed.
 * @param sourceKey - The key of the source the failing attempt tuned, or null/undefined for ad-hoc URL streams.
 * @param serviceName - The service's display name, used to name who needs the sign-in.
 * @returns The user message, led by sign-in guidance when the source's sign-in subject is marked needs-sign-in.
 */
export function withSignInGuidance(userMessage: string, sourceKey: Nullable<string> | undefined, serviceName: string): string {

  if(!sourceKey) {

    return userMessage;
  }

  const subject = getSourceSignInSubject(sourceKey);

  if(!subject || (getSignInState(subject)?.status !== "needsLogin")) {

    return userMessage;
  }

  return serviceName + " needs login. Log in from the alert at the top of PrismCast's web page, or from this channel's login icon in the channel table. " +
    userMessage;
}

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

// Request ID Generation.

/**
 * Generates a short alphanumeric request ID for log correlation. The ID is 6 characters to keep log messages readable while providing enough uniqueness for
 * practical debugging. With 36 possible characters (a-z, 0-9), there are 2.1 billion possible IDs, making collisions unlikely during any debugging session.
 * @returns A 6-character alphanumeric string.
 */
function generateRequestId(): string {

  const chars = "abcdefghijklmnopqrstuvwxyz0123456789";
  const bytes = new Uint8Array(6);

  crypto.getRandomValues(bytes);

  let result = "";

  for(const byte of bytes) {

    result += chars.charAt(byte % chars.length);
  }

  return result;
}

/**
 * Generates a concise stream identifier for logging purposes. The identifier combines the channel name or hostname with a unique request ID, making it easy to
 * trace related log messages. We prefer the channel name when available because it's more meaningful than a hostname.
 * @param channelName - The channel name if streaming a named channel.
 * @param url - The URL being streamed.
 * @returns A concise stream identifier.
 */
export function generateStreamId(channelName: string | undefined, url: string | undefined): string {

  const requestId = generateRequestId();

  // If we have a channel name, use it as the prefix. Channel names are short and meaningful (e.g., "nbc", "espn").
  if(channelName) {

    return channelName + "-" + requestId;
  }

  // For direct URL requests, use the concise domain as the prefix.
  if(url) {

    return extractDomain(url) + "-" + requestId;
  }

  // Fallback when neither channel name nor URL is available. This shouldn't happen in normal operation but provides a valid ID for edge cases.
  return "unknown-" + requestId;
}

// URL Validation.

/**
 * Validates a URL before attempting to navigate to it. This function checks for supported protocols, prevents local file access, and ensures the URL is properly
 * formatted. Validating URLs before navigation prevents security issues and provides clear error messages.
 * @param url - The URL to validate.
 * @returns Validation result with optional reason for failure.
 */
export function validateStreamUrl(url: string | undefined): UrlValidationResult {

  // A URL is required. This catches both undefined and empty string.
  if(!url) {

    return { reason: URL_REQUIRED_MESSAGE, valid: false };
  }

  try {

    const parsed = new URL(url);

    // We support the web's own schemes, which hasWebScheme reads, and chrome: as the one addition, which internal pages like chrome://gpu use for diagnostics.
    // Other protocols (javascript:, data:, blob:) are not supported.
    if(!hasWebScheme(parsed.protocol) && (parsed.protocol !== "chrome:")) {

      return { reason: "URL must be a web address.", valid: false };
    }

    return { valid: true };
  } catch(_error) {

    // The URL constructor throws for invalid URLs, which answer with the sentence the channel URL check shares.
    return { reason: MALFORMED_URL_MESSAGE, valid: false };
  }
}

// Page and Capture Creation.

/**
 * Disposes a browser page acquired during stream setup: unregisters it from managed-page tracking and closes it if still open. The close is fire-and-forget with a
 * debug log on error, because a page that fails to close during setup cleanup has no caller left to report to. Used as the DisposableStack disposer for pages in
 * createPageWithCapture and setupStream, and by the setup-result cleanup closure, so every setup-phase page teardown flows through one definition.
 * @param page - The page to dispose.
 */
function disposePage(page: Page): void {

  unregisterManagedPage(page);

  if(!page.isClosed()) {

    page.close().catch((error: unknown) => {

      LOG.debug("streaming:setup", "Page close error during setup cleanup: %s.", formatError(error));
    });
  }
}

/* CreatePageWithCaptureDeps is the cross-module collaborator set createPageWithCapture composes on at the browser boundary: the shared-browser accessor, the capture
 * acquisition, and the overlay-handling poll the static-capture branch fires. It is injected as a default parameter, mirroring VideoTuneDeps in browser/video.ts and
 * PrecachingDeps in browser/precaching.ts, so a test can substitute stubs at the same collaborator-injection boundary - no loader mock - while production uses the real
 * defaultCreatePageWithCaptureDeps built from the functions this module already imports. syncWindowVisibility belongs here for a reason of its own: the tune's page
 * load restores the shared window and the sync that closes the establishment settles it again, and injecting the sync is what lets a test observe that ordering
 * without a real window. emulateCaptureSurface is injected for the same reason: the emulated surface has to be declared on the page before capture acquires it, and
 * the ordering assertion has to observe it landing there. So are the surface re-affirmation steps - the activation heal installed before acquisition and the re-issue
 * that closes the establishment - which reach the page through the same boundary rather than being called on it directly, so a test's hand-built page double stays as
 * small as the pipeline it drives. So is the stream page's event logging installed beside them, whose listeners a hand-built page double then need not carry. So is the
 * page creation itself, which runs through the tab-selection module rather than a bare browser call, so a test observes that the capture page is asked for through
 * that primitive rather than opened wherever Chrome would put it. The managed-page registration (registerManagedPage, unregisterManagedPage) stays a direct import
 * because it mutates an in-process page set and needs no substitution; the remaining direct calls are reached through the page double itself or are not exercised on
 * the paths the tests drive. This is the collaborator-injection form of the library's Clock port.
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

const defaultCreatePageWithCaptureDeps: CreatePageWithCaptureDeps = { acquireCaptureStream, awaitCaptureVerdict: noteClassifiedCaptureFailure, clock: systemClock,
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
    // until this task's promise settles, so no two inits collide. Every timing bound is read here, at the call, because the module-scope lock captured nothing
    // from CONFIG.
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
         * navigate, stamp the observation epoch, initialize playback under the module-scope PLAYBACK_INIT_TIMEOUT safety net - is the same order the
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

// URL Redirect Resolution.

/**
 * Resolves a URL's final destination by following HTTP redirects. This is used for profile detection when a channel's URL belongs to an indirection service (e.g.,
 * FruitDeepLinks) whose domain has no profile mapping. By following redirects, we discover the actual streaming site's domain and can resolve the correct profile.
 *
 * Uses a HEAD request to avoid downloading response bodies. The 3-second timeout ensures stream startup isn't blocked by slow or unreachable indirection services.
 * This resolver holds no clock of its own, so that bound takes the port's default, the system clock.
 *
 * @param url - The URL to resolve.
 * @returns The final URL after following all redirects, or null on any error.
 */
async function resolveRedirectUrl(url: string): Promise<Nullable<string>> {

  const bound = timeoutSignal(3000);

  try {

    const response = await chromeFetch(url, { method: "HEAD", signal: bound.signal });

    return response.url;
  } catch {

    return null;
  } finally {

    bound.cancel();
  }
}

// Stream Setup.

/**
 * Constructs the persistResolution callback for a tune. When the resolution layer in selectChannel() converts a category selector to a concrete per-user call sign,
 * this callback writes the result to the user's channel store on the source the tune reached - the same delta shape produced by manual edits in the web UI. A source
 * removed while the tune ran gets no entry, because a selector with no URL beside it could tune nothing, and the write decides that inside the store's queue, so a
 * delete that landed first is seen. Returns a Promise that resolves once the write is committed; resolution-layer errors thrown from the underlying file store are
 * surfaced for caller-side logging but do not abort the tune (selectChannel attaches a .catch on the returned promise).
 *
 * Safe to call more than once at the storage layer: writing the same selector twice is a no-op (the file store deduplicates identical deltas via normalization).
 * The closure does not pre-check whether the value differs - the underlying store handles that.
 * @param sourceKey - The key of the source the tune reached (e.g., "fox-foxone").
 * @returns Async callback that persists the resolved selector to the channel store.
 */
function buildPersistResolutionCallback(sourceKey: string): (resolvedSelector: string) => Promise<void> {

  return async (resolvedSelector: string): Promise<void> => {

    await mutateChannels((data) => {

      if(!isHeldChannel(sourceKey, data.channels)) {

        return;
      }

      const existing = data.channels[sourceKey] ?? {};

      data.channels[sourceKey] = { ...existing, channelSelector: resolvedSelector };

      LOG.debug("tuning:selector", "Writing resolved selector \"%s\" to channel store as \"%s\".", resolvedSelector, sourceKey);
    });
  };
}

/* Decides whether the manifest a tune's interception selected belongs to the channel the profile selects, using the provider's own verifier when one exists. The
 * provider and channelSelector gates run before the interception promise is awaited, so a stream with nothing to verify never waits on the interception
 * here...the promise's settle time belongs only to the paths that consume it. Verification is gated to master-kind selections because a provider verifier like
 * Fox's reads the channel call sign from a fixed segment of the master CDN URL, and a media (chunklist) URL has a different path shape the verifier was never
 * calibrated for - a false tune-failure on a correct stream. Providers without a verifier, profiles without a channelSelector, non-master selections, and a null
 * interception all verify vacuously: the gates upstream are the only identity signal we have there, so the answer the state supports is no objection rather than a guess.
 *
 * @param interceptionPromise - The interception promise from the handle the tune finalized, awaited only once the gates above admit a verifier.
 * @param profile - The resolved site profile whose strategy names the provider and whose channelSelector names the expected channel.
 * @returns A human-readable failure reason when the manifest belongs to a different channel, or null when it verifies (including every vacuous case).
 */
export async function verifyManifestSelection(interceptionPromise: Promise<Nullable<ManifestInterceptionResult>>,
  profile: ResolvedSiteProfile): Promise<Nullable<string>> {

  const provider = getProviderByStrategy(profile.channelSelection.strategy);

  if(!provider?.verifyManifestForChannel || !profile.channelSelector) {

    return null;
  }

  const interception = await interceptionPromise;

  if(interception?.selectedKind !== "master") {

    return null;
  }

  return provider.verifyManifestForChannel(interception.manifestUrl, profile.channelSelector);
}

// Channel Establishment.

/**
 * Sizes the interception observation window for one establishment run. The observer has to outlive every phase that can feed it: the caller's own navigation
 * allowance (retry-aware on the tune path, a single attempt on the refresh path), the bounded playback initialization - a first tune's one reload and its second
 * wait included, since they run inside that bound - the settle the interceptor waits out before it resolves, and a margin covering the small span between those
 * phases. A window that expired mid-establishment would resolve with whatever the page load captured rather than the channel the selection landed on, which is
 * the outcome this budget forecloses. Because no healthy path waits on the timer - it is a leak bound for an establishment that dies without unwinding - its
 * generosity costs nothing.
 * @param navigationAllowanceMs - The caller's worst-case navigation allowance, including any retry backoff its own policy performs.
 * @returns The observation window, in milliseconds.
 */
export function establishmentBudgetMs(navigationAllowanceMs: number): number {

  return navigationAllowanceMs + PLAYBACK_INIT_TIMEOUT + FINALIZE_SETTLE_DELAY + INTERCEPTION_BUDGET_MARGIN_MS;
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

/**
 * Derives the direct-tune kind the interception is finalized against. A tune is direct when the route was a cached direct watch URL, when the strategy itself
 * resolved a direct tune through API interception, or when the profile has no DOM-based channel-selection step to run at all. The refresh path always navigates
 * the configured channel url with full selection, so it never has a cached direct URL to report and omits that term entirely.
 * @param options - The resolved profile plus the tune facts the kind reads: whether a cached direct URL was taken (absent on paths that cannot take one) and
 *   whether the strategy resolved a direct tune of its own.
 * @returns True when the interception should adjudicate as a direct tune.
 */
export function computeDirectTuneKind(options: { profile: ResolvedSiteProfile; strategyDirectTune: boolean; usedDirectUrl?: boolean }): boolean {

  return (options.usedDirectUrl ?? false) || options.strategyDirectTune || !isChannelSelectionProfile(options.profile);
}

/* The browser-boundary collaborator establishChannelPlayback composes on. Playback initialization is the one step that drives a live page, so injecting it lets
 * the composition's choreography be driven without Chrome while production runs the real function this module already imports. This is the
 * collaborator-injection form of the library's Clock port, the same shape CreatePageWithCaptureDeps uses.
 */
export interface EstablishChannelPlaybackDeps {

  readonly initializePlayback: typeof initializePlayback;
}

const defaultEstablishChannelPlaybackDeps: EstablishChannelPlaybackDeps = { initializePlayback };

/* The per-path policy establishChannelPlayback carries. Everything that legitimately differs between the tune and the refresh arrives through here, so the step
 * order stays the composition's while each caller keeps the decisions that are genuinely its own.
 */
export interface EstablishChannelPlaybackOptions {

  // Options forwarded to playback initialization; each path supplies its own (the tune threads firstTune, persistResolution, providerLinkWall and
  // skipChannelSelection, the refresh supplies requestedUrl and playableVideoOptional). A first tune's option arrives without its bound, which the composition
  // completes, because the function that applies the bound is the one that states it.
  initOptions: Omit<InitializePlaybackOptions, "firstTune"> & { readonly firstTune?: Omit<FirstTuneReload, "boundMs"> };

  // Performs the caller's navigation policy in full - the tune wraps its retry ladder here, the refresh navigates single-attempt. The composition awaits this
  // before stamping the epoch, so the policy stays the caller's while the ordering stays the composition's.
  navigate: () => Promise<void>;

  // Invoked once when playback initialization settles - success, failure, or a late completion after the bounded wait lapsed. The caller closes over whatever
  // context the hook needs; the refresh path uses it to restore its mute. A tune's reading of a channel website's TV provider link takes no hook: the reading
  // stops when the tune's establishment ends, its page's entry keeping the reading it reached.
  onInitSettled?: () => void;
}

/**
 * Establishes a channel on a page: navigate under the caller's own policy, stamp the interception's observation epoch, then run playback initialization under
 * the module's safety-net bound. The tune path and the native refresh capability both run this, so the sequence and its ordering are written exactly once and
 * only per-path policy differs.
 * @param page - The page being established.
 * @param profile - The resolved site profile whose strategy drives navigation and channel selection.
 * @param handle - The interceptor observing this establishment, or null when nothing is observing it (a tab replacement, a skipped interception for a
 * capture-locked or DRM-cached channel, or an install that failed).
 * @param options - The caller's navigation policy, its initialization options, and an optional settlement hook. See EstablishChannelPlaybackOptions.
 * @param deps - Injected browser-boundary collaborator; defaults to the real playback initializer in production.
 * @returns The result playback initialization produced: the video context for subsequent monitoring, and the strategy's direct-tune flag where it resolved one.
 * @throws The caller's navigation failure, the initialization's own failure, or the bound's timeout error when the bound lapses first.
 */
export async function establishChannelPlayback(page: Page, profile: ResolvedSiteProfile, handle: Nullable<ManifestInterceptorHandle>,
  options: EstablishChannelPlaybackOptions, deps: EstablishChannelPlaybackDeps = defaultEstablishChannelPlaybackDeps): Promise<TuneResult> {

  const { initOptions, navigate, onInitSettled } = options;

  await navigate();

  // Channel selection begins here, so the observation epoch is stamped now - manifests seen earlier belong to page load (a guide page's auto-played default
  // channel), and guide-tune selection prefers a master observed after this point. A null handle means nothing is observing, so there is no epoch to stamp.
  handle?.markChannelSelectionStart();

  // A first tune's reload must fit the bound applied below, so the option is completed with that bound here.
  const { firstTune, ...forwarded } = initOptions;
  const initPromise = deps.initializePlayback(page, profile, firstTune ? { ...forwarded, firstTune: { ...firstTune, boundMs: PLAYBACK_INIT_TIMEOUT } } : forwarded);

  /* The settlement hook runs on the initialization's own settlement rather than a fixed step after the wait below, because only the promise knows which of
   * success, failure, or a late completion actually happened - and a late completion is reachable, since the wait abandons rather than cancels: a lapsed
   * initialization is not stopped, it winds down on its own bounded internal phases and can finish afterward. The trailing catch is the whole safety net for
   * the hook itself, absorbing a hook that throws as well as a structurally-permitted async hook that rejects, so this chain can never become a rejection
   * source of its own.
   */
  if(onInitSettled) {

    void initPromise.finally(() => onInitSettled()).catch(() => { /* The bounded wait below owns the initialization's failure. */ });
  }

  return waitWithTimeout(initPromise, PLAYBACK_INIT_TIMEOUT,
    { reason: new TimeLimitError("Playback initialization timed out after " + formatProseDuration(PLAYBACK_INIT_TIMEOUT) + ".") });
}

/**
 * Adjudicates what an establishment's interception selected: finalize it against the accurate direct-tune kind, then confirm the manifest belongs to the channel
 * the profile names. The tune path and the native refresh capability both run this, so finalize-then-verify is written exactly once.
 *
 * The stage hands on the interception promise rather than a resolved result, which is what keeps verifyManifestSelection's latency rule holding - its provider
 * and selector gates run before the promise is awaited, so a stream with nothing to verify never waits on the interception here.
 * @param handle - The interceptor this establishment installed, still observing.
 * @param profile - The resolved site profile whose strategy names the provider and whose channelSelector names the expected channel.
 * @param directTune - The direct-tune kind to finalize against.
 * @returns A human-readable failure reason when the manifest belongs to a different channel, or null when it verifies (including every vacuous case).
 */
export async function adjudicateChannelSelection(handle: ManifestInterceptorHandle, profile: ResolvedSiteProfile,
  directTune: boolean): Promise<Nullable<string>> {

  handle.finalize(directTune);

  return verifyManifestSelection(handle.promise, profile);
}

/**
 * Sets up a stream: validates input, creates browser page, initializes capture, navigates to URL, and starts health monitoring.
 *
 * This function handles all common stream setup logic. The caller is responsible for:
 * - Creating the segmenter and attaching it to the returned capture session (via captureSession.attachSegmenter), or upgrading to native streaming
 * - Registering the stream in the registry
 * - Triggering cleanup when the stream ends
 *
 * @param options - Stream configuration options.
 * @param onSourceFailed - The stream owner's hand-off the monitor invokes when it gives up on the source, with the ending that names why.
 * @param deps - The injected browser-boundary collaborators (see CreatePageWithCaptureDeps), forwarded to every establishment attempt this function makes and
 * read directly by its cleanup closure; defaults to defaultCreatePageWithCaptureDeps. Threaded for the same reason createPageWithCapture takes them: a test drives
 * the establishment sequence - including its guide fallback - without a live Chrome.
 * @returns Setup result with capture session, cleanup function, and metadata.
 * @throws StreamSetupError if setup fails with appropriate status code and message.
 */
export async function setupStream(options: StreamSetupOptions, onSourceFailed: MonitorCallbacks["onSourceFailed"],
  deps: CreatePageWithCaptureDeps = defaultCreatePageWithCaptureDeps): Promise<StreamSetupResult> {

  const { bitrateMode, channel, channelName, channelSelector, clickSelector, clickToPlay, codecString, metrics, numericStreamId, onCaptureAcquired, onDeliveredSize,
    onSourceRecovered, onSourceStruggling, onStreamLimit, onTabReplacementFactory, probeIdentity, profileOverride, providerLinkWall, replacementClosesFirst, settings,
    signal, sourceKey, staticCapture, streamId, surface, url } = options;

  // The stream's starts are its registry entry's, taken at registration, so the health monitor's status and the tune-time line report the one instant the
  // registry holds, and the status counts the stream's running time from the one monotonic reading it holds.
  const { startMonotonic, startTime } = options;

  // Resolve the profile for this stream. If the original URL's domain has no mapping (profileName === "default"), try following HTTP redirects to discover the
  // actual destination domain. This supports indirection services like FruitDeepLinks that use redirect URLs to route to the actual streaming site.
  let profileResult = channel ? getProfileForChannel(channel) : getProfileForUrl(url);

  if(profileResult.profileName === "default") {

    const urlToResolve = channel?.url ?? url;

    if(urlToResolve) {

      const resolvedUrl = await resolveRedirectUrl(urlToResolve);

      if(resolvedUrl && (resolvedUrl !== urlToResolve)) {

        const redirectResult = getProfileForUrl(resolvedUrl);

        if(redirectResult.profileName !== "default") {

          profileResult = redirectResult;

          LOG.debug("streaming:setup", "Resolved redirect for profile detection: %s -> %s (%s).", urlToResolve, resolvedUrl, redirectResult.profileName);
        }
      }
    }
  }

  let profile = profileResult.profile;
  let profileName = profileResult.profileName;

  // Wrap the setup in stream context for log correlation.
  return runWithStreamContext({ channelName: channel?.name, streamId, url }, async () => {

    // Apply profile override if specified.
    if(profileOverride) {

      // An override may name any profile that exists: a builtin from any source through the single lookup, or one of the user's own. The UI profile catalog is
      // not the oracle here - it omits the provider profiles, which a direct override may legitimately ask for.
      if(isKnownProfile(profileOverride)) {

        profile = resolveProfile(profileOverride);
        profileName = profileOverride;

        LOG.debug("streaming:setup", "Profile overridden to '%s' via query parameter.", profileOverride);
      } else {

        LOG.warn("Unknown profile override '%s', using resolved profile.", profileOverride);
      }
    }

    /* A channel that named a profile and did not get it should hear about it once, at the moment it matters. Resolution reports the substitution on its return
     * rather than logging it, because the playlist render and the channel table call the same resolver and would repeat the message on every fetch and every
     * draw. Comparing profileName against the resolver's keeps a query-parameter override quiet: when ?profile= replaces the resolution wholesale, the
     * substitution the resolver reported is not what tunes.
     */
    if(profileResult.overriddenProfile && (profileName === profileResult.profileName)) {

      LOG.warn("Channel %s specifies the %s profile, which requires a channel selector the channel does not define; tuning with the %s profile instead.",
        channel?.name ?? channelName ?? url, profileResult.overriddenProfile, profileName);
    }

    // Apply static capture override if specified.
    if(staticCapture) {

      profile = { ...profile, staticCapture: true };
    }

    // Merge the ad-hoc channel selector into the profile if provided. This must happen after the profile override block above, which replaces the profile object
    // wholesale and would discard an earlier merge. For predefined channels, getProfileForChannel already handles the merge from channel.channelSelector.
    if(channelSelector) {

      profile = { ...profile, channelSelector };
    }

    // Merge the ad-hoc clickToPlay and clickSelector options into the profile. clickSelector implies clickToPlay. For ad-hoc streams, these enable clicking an
    // element to start playback - either the video element (clickToPlay alone) or a play button overlay (clickToPlay + clickSelector).
    if(clickToPlay || clickSelector) {

      profile = { ...profile, clickToPlay: true, ...(clickSelector ? { clickSelector } : {}) };
    }

    // The stream's name for log lines: the friendly channel name, then the channel key, then the URL's domain.
    const streamLabel = channel?.name ?? channelName ?? extractDomain(url);

    // Compute the friendly service display name once for use in the monitor and the setup result: a tuned channel's source by the label every surface names it with,
    // and an ad-hoc URL by its domain's service.
    const serviceName = channel ? labelTuneSource(channel, sourceKey) : getServiceDisplayName(url);

    // Create the tab replacement handler if a factory was provided. This is done after profile resolution so the handler has access to the final profile.
    const onTabReplacement = onTabReplacementFactory ? onTabReplacementFactory(numericStreamId, streamId, profile) : undefined;

    // Validate URL.
    const validation = validateStreamUrl(url);

    if(!validation.valid) {

      LOG.error("Invalid URL requested: %s - %s.", url, validation.reason ?? "Unknown error");

      throw new StreamSetupError(
        "Invalid URL: " + (validation.reason ?? "Unknown error"),
        400,
        validation.reason ?? "Invalid URL."
      );
    }

    // Concurrent-stream capacity is reserved upstream at the registration site (reserveStreamSlot in hls.ts) before this stream's pending entry is registered, so
    // the new stream is excluded from its own check. We deliberately do NOT re-check here: by the time setupStream runs, getStreamCount() already includes this
    // stream's pending entry, so a count-based check would double-count it against its own slot and reject at the legitimate boundary - after the client has
    // already received a preroll playlist. reserveStreamSlot is the single source of truth for the capacity decision; setupStream's sole caller (completeStreamSetup)
    // always reserves before reaching here.

    // Create page and start capture using the shared function. This handles browser page creation, capture initialization, and navigation with retry.
    let captureResult: CreatePageWithCaptureResult;

    try {

      /* Skip CDP manifest interception when the channel is locked to screen capture, or when the probe cache already knows this stream's binding resolves to
       * DRM. The per-channel override short-circuits first, so a forced channel never installs the interceptor: nothing intercepts a manifest, no native
       * attempt runs, no probe fires, and the encryption cache stays untouched by that stream. The cache half avoids creating a CDP observer that can produce
       * nothing a DRM stream could use; every stream carries an identity, ad-hoc URLs included, so that lookup needs no guard. The lookup reads the setup clock's
       * monotonic reading, the timeline the probe ages and stamps its entries on.
       */
      const skipInterception = (channel?.forceCapture === true) || (getCachedEncryption(probeIdentity, deps.clock.monotonic()) === "drm");

      // Build the persistResolution closure for the tuned source. When the resolution layer in selectChannel() converts a category selector to a concrete call sign,
      // this closure writes the result to the user's channel store on that source - the same shape produced when a user manually edits the selector via the web UI.
      // Omitted for ad-hoc URL streams (no channel record to update) and for a channel's original, whose :predefined key names no stored entry.
      const persistResolution = (sourceKey && !hasPredefinedSuffix(sourceKey)) ? buildPersistResolutionCallback(sourceKey) : undefined;

      const attemptOptions: CreatePageWithCaptureOptions = {

        bitrateMode,
        codecString,
        onCaptureAcquired,
        persistResolution,
        profile,
        providerLinkWall,
        settings,
        signal,
        skipManifestInterception: skipInterception,
        surface,
        url
      };

      /* The establishment, with its one guide fallback. A failure the coordinator blamed on a direct watch URL arrives here typed, with the hint already evicted;
       * one more invocation with the resolution skipped is exactly what the next tune would do, and doing it now spares the client a whole failed request. The
       * fallback runs after the first attempt's DisposableStack has unwound, so it gets a fresh page, a fresh manifest-interception handle, and usedDirectUrl
       * naturally false - the direct-tune marker and the manifest finalizer are computed per invocation and need no reset. Only the typed error is caught here;
       * every other failure, the fallback's own included, falls to setupStream's catch below so one classification block serves both attempts identically.
       *
       * The worst case it can produce: a stale hint plus a genuinely broken guide costs two establishments before the classified failure. On the preroll-fed HLS
       * path the client stays fed throughout; on the blocking callers - pretune, MPEG-TS, an ad-hoc play - the alternative is the same second establishment run by
       * the caller's own retry, one request later.
       */
      const establish = async (): Promise<CreatePageWithCaptureResult> => {

        try {

          return await createPageWithCapture(attemptOptions, deps);
        } catch(error) {

          if(!(error instanceof DirectUrlEstablishmentError)) {

            throw error;
          }

          // The first attempt's typed failure can still arrive after the stream was terminated, from a step the stream's signal does not end, so the signal is
          // read here and a terminated stream stops rather than tuning again through the guide.
          signal.throwIfAborted();

          LOG.warn("The direct watch URL for %s did not establish playback. Retrying once through the provider's guide.", streamLabel);

          return await createPageWithCapture({ ...attemptOptions, skipDirectUrl: true }, deps);
        }
      };

      captureResult = await establish();
    } catch(error) {

      // The browser supervisor's acquire() rejects with these while the capture system is recovering: BrowserUnavailableError when the relaunch governor is cooling
      // (degraded) or once shutdown has begun with no browser published, BrowserSupersededError when an in-flight launch was abandoned by a readiness-loss. Both are
      // transient "retry me" conditions, so they map to a 503 back-off (Channels DVR honors the Retry-After the route attaches to a 503). We handle them first and
      // WITHOUT an error log: the supervisor raises the loud degraded alarm once on the transition, so the per-request 503s during the cooldown must stay quiet
      // rather than spam an error on every Channels DVR retry. They carry no capture-infrastructure signature, so without this explicit branch the
      // classifier below would make them a 500 the client never backs off from. This must precede isCaptureFailure.
      if((error instanceof BrowserUnavailableError) || (error instanceof BrowserSupersededError)) {

        throw new StreamSetupError("Chrome temporarily unavailable.", 503, "The capture system is recovering. Please retry shortly.", { cause: error });
      }

      /* The browser is alive and still serving the captures it started, but it can no longer start another, so this tune is refused before a page is even opened.
       * Quiet like its sibling above, because the alarm fired once when the mark was recorded. The message differs because the wait ends differently: the client is
       * waiting on a re-check that captures, or on the relaunch once nothing holds the browser, rather than on a cooldown to elapse. The re-check runs on the
       * restart tick, not from here, so a refused tune starts nothing and answers at once.
       */
      if(error instanceof BrowserCaptureImpairedError) {

        throw new StreamSetupError("Chrome temporarily unavailable.", 503, "Chrome could not start a capture. It is re-checked periodically and will relaunch " +
          "as soon as nothing is using it. Please retry shortly.", { cause: error });
      }

      /* A service's stream limit screen stopped the tune, and the service plays nothing more for the account until one of its streams ends, so the client is
       * backed off with a 503 naming the limit. It is quiet like the refusals above: the screen is no failure of the channel or of its sign-in, so it carries no
       * sign-in guidance and writes no error line, and the one line it takes is the warning its caller writes as the tune's failure is reported.
       */
      if(error instanceof StreamLimitError) {

        throw new StreamSetupError(error.message, 503, serviceName + " is at its stream limit. Try again once a stream on it ends.", { cause: error });
      }

      /* createPageWithCapture disposes everything it acquired on failure (the capture session, the interceptor, and the page), so nothing is left here to clean
       * up. Whether the failure is logged is read from the stream's own state rather than from the failure's wording: a stream stopped while it tuned has nobody
       * waiting on its failure, whatever the failure says, while a failure on a stream still live is logged whatever it says, a swapped frame, a redirect or a
       * crashed session among them.
       */
      if(!signal.aborted) {

        LOG.error("Stream setup failed for %s: %s.", url, formatError(error));
      }

      /* Capture infrastructure errors should return 503 to signal Channels DVR to back off. These include a browser whose capture system failed a launch gate,
       * Chrome capture state issues, capture-lock turn-wait timeouts, and stream initialization failures. Using 503 with Retry-After prevents retry storms when
       * there's a systemic issue. The read here is purely for the client-facing status, through the one judgment the capture verdict's hand-off reads as well,
       * isCaptureFailure. The side effect that judgment also drives - handing the failure to the passive mid-life capture detector - fires in
       * createPageWithCapture's one hand-off as the failure leaves it, where every caller of the establishment reaches it rather than only this one.
       */
      const isCaptureError = isCaptureFailure(error);

      // A failed tune on a service currently marked needs-sign-in most likely failed AT the auth wall, so the user-facing message leads with the remedy.
      throw new StreamSetupError("Stream error.", isCaptureError ? 503 : 500, withSignInGuidance("Failed to start stream.", sourceKey, serviceName), { cause: error });
    }

    const { captureSession, context, directTune, manifestInterception, page } = captureResult;

    // Hold the page, capture session, and interceptor on a scope guard so a tune-verification failure below disposes them structurally rather than repeating the
    // teardown inline. Push order mirrors the capture-setup resource stack (page, capture session, interception): the interception is registered last so it disposes
    // first, but its disposal is a CDP observer detach with no ordering dependency on either peer; the pair that must stay ordered is capture-session-before-page,
    // so the capture stream is destroyed and the recording's stop goes out while the browser is still connected, ahead of the page close. On success we move()
    // the guard and hand ownership to the cleanup closure (and, once the session is installed on the registry entry, to terminateStream).
    using owned = new DisposableStack();

    owned.adopt(page, disposePage);
    owned.use(captureSession);

    if(manifestInterception) {

      owned.use(manifestInterception);
    }

    // Tune verification. The shared adjudication stage finalizes the manifest interceptor and confirms the captured master manifest URL belongs to the channel
    // that was just tuned. This step makes setupStream "verified by construction" - every consumer of StreamSetupResult (HLS preroll, HLS blocking, MPEG-TS,
    // native proxy, capture mode) receives a stream guaranteed to be on the requested channel without having to opt in or coordinate. Streams with no manifest
    // interception at all (a channel locked to screen capture, a DRM-cached binding, or an install that failed) have nothing to adjudicate and skip the step
    // entirely; verifyManifestSelection owns which of the remaining ones it can speak to. A failure reason throws StreamSetupError so the existing failure path
    // marks channel health, terminates the pending registry entry, and surfaces a clear error - never silently delivers the wrong channel. The scope guard disposes
    // the capture session, interceptor, and page as the throw unwinds.
    if(manifestInterception) {

      const verifyError = await adjudicateChannelSelection(manifestInterception, profile, directTune);

      if(verifyError) {

        const failureLabel = channel?.name ?? channelName ?? url;

        throw new StreamSetupError("Tune verification failed: " + verifyError, 502,
          withSignInGuidance("Tune verification failed for " + failureLabel + ". " + verifyError, sourceKey, serviceName));
      }
    }

    // Monitor stream info for status updates.
    const monitorStreamInfo: MonitorStreamInfo = {

      channelName: channel?.name ?? null,
      metrics,
      numericStreamId,
      serviceName,
      settings,
      startMonotonic,
      startTime
    };

    // Start the health monitor for this stream.
    const monitor = monitorPlaybackHealth(page, context, profile, url, streamId, monitorStreamInfo, { onDeliveredSize, onSourceFailed, onSourceRecovered,
      onSourceStruggling, onStreamLimit, onTabReplacement, replacementClosesFirst });

    // Cleanup function. Releases all resources associated with the stream. Safe to call more than once. completeStreamSetup uses it as the fallback teardown
    // when the pending entry is terminated before the capture session is installed on it; once installed, terminateStream disposes the same session (safe to
    // call disposal more than once). Disposes the capture session (destroy -> stop) before closing the page so the recording's stop goes out while the browser
    // is connected.
    let cleanupCompleted = false;

    const cleanup = async (): Promise<void> => {

      if(cleanupCompleted) {

        return;
      }

      cleanupCompleted = true;

      monitor.dispose();
      captureSession.dispose();
      disposePage(page);

      // Settle the window against the policy now that this stream's resources are gone.
      await deps.syncWindowVisibility();
    };

    // Success: transfer ownership out of the scope guard. The cleanup closure and, once the session is installed on the registry entry, terminateStream become
    // responsible for disposing the page and capture session; the interceptor, already finalized and verified above, continues into the native upgrade.
    owned.move();

    // Return the setup result.
    return {

      captureSession,
      channelName: channel?.name ?? null,
      cleanup,
      directTune,
      manifestInterception,
      monitor,
      numericStreamId,
      page,
      probeIdentity,
      profile,
      profileName,
      serviceName,
      streamId,
      url
    };
  });
}

// Channel Re-establishment.

/**
 * Options for re-establishing a stream's channel on its page.
 */
export interface ReestablishChannelManifestOptions {

  // The channel display name, used only to enrich the log context; null for an ad-hoc URL stream.
  channelName: Nullable<string>;

  // The live browser page to re-establish on. Supplied by the caller rather than captured, so a caller holding a page this stream has moved to drives the
  // re-establishment against the page it actually owns.
  page: Page;

  // The stream's resolved site profile, which decides the navigation wait strategy, the overlay policy, and the channel-selection strategy.
  profile: ResolvedSiteProfile;

  // The stream's string ID, which establishes the log context when the caller supplies none.
  streamIdStr: string;

  // The stream's configured channel URL. The re-establishment always navigates here and always runs channel selection.
  url: string;
}

/* The collaborators the re-establishment composes on, each defaulting to production: the playback initializer the shared establishment runs, the playlist
 * observer its interceptor installs, and the window sync every exit settles through. They are the ports the establishment and the interceptor already take, so a
 * suite drives the refresh's whole choreography without Chrome.
 */
export type ReestablishChannelManifestDeps = Partial<EstablishChannelPlaybackDeps & Pick<CreatePageWithCaptureDeps, "syncWindowVisibility">> &
  Pick<ManifestInterceptorOptions, "observeFactory">;

/* Re-establishes a stream's channel on its page and returns the fresh manifest interception, for the native token-refresh path. It runs the same establishment
 * composition the tune path runs - navigate under this path's own policy, stamp the observation epoch, initialize playback under the shared bound, then adjudicate
 * what the interception selected - so there is exactly one establishment sequence in this system. The deliberate divergences from the tune path are each owned here.
 * Navigation is single-attempt: both callers of the refresh chain bring their own retry ladders (the proactive timer re-arms failures with bounded backoff, and the
 * monitor escalates a persisting stall to capture fallback), so retrying inside would stack ladders and stretch a recovery the project wants fast. The route is
 * always the configured channel url with full channel selection: a cached direct URL and a skipped selection belong to the tune's own optimization, and the
 * re-establishment takes the click-verified route instead, so the kind it finalizes against carries no cached-direct-URL term. And a category selector's
 * re-resolved call sign is not persisted here: persistence belongs to the tune lifecycle, and the recovery paths already re-tune without it. Playback
 * initialization is bounded by the same race the tune uses, with the same abandon-on-timeout semantics; the remnant is bounded and act-limited - its phases expire
 * on their own internal timeouts, its consent poll can only reject cookie banners and dismiss per-site modals within its fixed window, and a later navigation on
 * the page force-settles whatever remains - so a subsequent refresh attempt starting on this page meets at worst a dying consent poll, never a competing channel
 * click. Failures normalize to null with a warning rather than throwing - the caller is a background refresh cycle whose ladder already owns the endgame. The body
 * runs under the stream's log context so the composed primitives' own lines carry the stream prefix: the ambient context is kept when a caller already established
 * one (the monitor's recovery path carries a richer context, show-name resolution included, that a nested run would replace rather than merge), and is supplied
 * only on the proactive timer's path, which has none. The page's audio is re-muted on the initialization's own settlement rather than at any fixed step: playback
 * establishment unmutes by direct property write, so an already-playing element stays audible until re-muted, and attaching the re-mute to the initialization
 * promise covers every outcome - success, failure, and a timed-out attempt whose establishment completes late - while the play-override the native upgrade
 * registered keeps future play() calls muted without re-registration. The navigation loads a page, which restores a minimized shared window, so every exit
 * settles the window afterwards, which covers every caller of the refresh chain: the proactive token refresh and the monitor's native reload.
 *
 * The refresh needs the channel's manifest rather than its picture, so its tune alone runs with its playable video optional: a player that idles after the
 * selection loaded the channel still yields the interception. Without a playing video to confirm the click, a guide tune accepts only a playlist that arrived
 * after its selection began. The epoch is stamped before the selection walk, so a default channel that loads during the walk passes that fence, and a
 * provider's verifier is what guards that case.
 *
 * @param options - The stream facts the re-establishment closes over. See ReestablishChannelManifestOptions.
 * @param deps - The playback initializer, playlist observer and window sync the refresh composes on, each defaulting to production. See
 *   ReestablishChannelManifestDeps.
 * @returns The verified manifest interception, or null when the channel could not be re-established.
 */
export async function reestablishChannelManifest(options: ReestablishChannelManifestOptions,
  deps: ReestablishChannelManifestDeps = {}): Promise<Nullable<ManifestInterceptionResult>> {

  const { channelName, page, profile, streamIdStr, url } = options;
  const { initializePlayback: initialize = defaultEstablishChannelPlaybackDeps.initializePlayback, observeFactory,
    syncWindowVisibility: settleWindow = defaultCreatePageWithCaptureDeps.syncWindowVisibility } = deps;

  const establish = async (): Promise<Nullable<ManifestInterceptionResult>> => {

    try {

      // The navigation allowance is one load's ceiling of the navigation timeout, since this path navigates once by design. The navigate below waits under it
      // and the observer's budget is sized from it, each reading this one value; establishmentBudgetMs owns why the observer has to outlive that allowance and
      // every step after it.
      const navigationAllowanceMs = CONFIG.streaming.navigationTimeout;
      const budgetMs = establishmentBudgetMs(navigationAllowanceMs);

      // Scope-bind the interceptor with "using" so its CDP observer is disposed on every exit from this function, including the early returns below.
      using handle = await installManifestInterceptor(page, budgetMs, { observeFactory });

      if(!handle) {

        LOG.warn("The channel for %s could not be re-established: the manifest interceptor did not install.", channelName ?? url);

        return null;
      }

      // Establish the channel through the shared composition: navigate, stamp the observation epoch - which fences anything the reloaded page auto-played so it
      // cannot win adjudication over the channel the selection lands on - then run playback initialization under the same bound the tune path uses.
      const tuneResult = await establishChannelPlayback(page, profile, handle, {

        initOptions: { playableVideoOptional: true, requestedUrl: url },

        // Navigate through the profile's own route, single-attempt by design, under the allowance above. A navigation failure throws to the catch below and
        // normalizes to null.
        navigate: async (): Promise<void> => {

          await navigateToPage(page, url, profile, { ceilingMs: navigationAllowanceMs });
        },

        // Restore the page's mute when the initialization settles. Playback establishment unmutes by direct property write, so an element that is already
        // playing stays audible until it is re-muted, and attaching the restore to the settlement is what covers every outcome rather than only the happy one.
        onInitSettled: (): void => {

          void muteExistingVideos(page);
        }
      }, { initializePlayback: initialize });

      // Adjudicate against this route's facts: the kind formula gets no cached-direct-URL term here, because the route above never takes one.
      const directTune = computeDirectTuneKind({ profile, strategyDirectTune: tuneResult.directTune ?? false });
      const verifyError = await adjudicateChannelSelection(handle, profile, directTune);

      // On a verifier-bearing master path the adjudication has already awaited this promise; on the vacuous path this await is the one that waits out the
      // finalize settle. Reading it before the verification result is contract rather than preference: an establishment that intercepted nothing has to report
      // exactly that, and the verification gates raise no objection for a null interception anyway, so the check order is what keeps each warning accurate to
      // its own outcome.
      const interception = await handle.promise;

      if(!interception) {

        LOG.warn("The channel for %s could not be re-established: no manifest was intercepted.", channelName ?? url);

        return null;
      }

      // A guide tune whose video never became playable has no picture confirming its click, so only a playlist from after its selection began answers it; one
      // from before is the page's own auto-played default.
      if(tuneResult.playableLapsed && !directTune && !interception.afterSelectionStart) {

        LOG.warn("The channel for %s could not be re-established: no playlist arrived after its selection began, and its video never became playable.",
          channelName ?? url);

        return null;
      }

      if(verifyError) {

        LOG.warn("The re-established channel for %s did not verify: %s", channelName ?? url, verifyError);

        return null;
      }

      return interception;
    } catch(error) {

      LOG.warn("The channel for %s could not be re-established: %s.", channelName ?? url, formatError(error));

      return null;
    } finally {

      // Not awaited, so the refresh's answer is not held behind the minimize's settle; the executor runs the pass outside this stream's context.
      void settleWindow();
    }
  };

  // Keep a caller's own context rather than nesting a thinner one inside it - the monitor's recovery context carries show-name resolution this frame cannot
  // rebuild - and establish one only where none exists, which is the proactive refresh timer's bare callback.
  if(getStreamContext()) {

    return establish();
  }

  return runWithStreamContext({ channelName: channelName ?? undefined, streamId: streamIdStr, url }, establish);
}

// Capture Readiness Verification.

/**
 * Verifies that a freshly-launched Chrome instance can actually capture, by running a real capture acquisition against a throwaway page on it. This is the
 * capability tier of the browser launch gate: the composition root hands it to the browser adapter as its capture probe, which runs it inside launchReadyBrowser,
 * so a browser is published as ready only after its capture capability is verified - at boot AND at every relaunch, not just startup. It exercises the exact
 * acquisition path that fails when the capture extension is unregistered, so a dead extension is detected immediately rather than causing every subsequent
 * stream request to fail.
 *
 * Each attempt creates a temporary page, attempts a short capture, and tears down both cleanly. The teardown waits for the extension to confirm the recording
 * stopped, bounded by a ceiling, before closing the page, so Chrome's tabCapture state is released rather than lingering into the first real request.
 *
 * After a system reboot or a fresh relaunch, Chrome's display stack or capture extension may not be ready immediately. The probe retries up to PROBE_MAX_ATTEMPTS
 * times with a delay between attempts, giving the system time to settle before giving up. At boot this prevents a rapid restart storm where the service manager
 * relaunches PrismCast repeatedly, each attempt orphaning a Chrome process; at relaunch it provides in-launch settling before the supervisor counts a launch failure.
 * @param browser - The Chrome instance to verify (the local instance being launched, passed in rather than re-acquired to avoid re-entering the launch in flight).
 * @param clock - The clock the wait between attempts and each attempt's own timing run on. Defaults to the system clock.
 * @param open - The open each attempt's page goes through. Defaults to the tab-selection module's own; a test injects a recording one.
 * @throws CaptureLaunchError when every attempt failed.
 */
export async function verifyCaptureSystem(browser: Browser, clock: Clock = systemClock, open: typeof openSharedWindowTab = openSharedWindowTab): Promise<void> {

  const PROBE_MAX_ATTEMPTS = 3;
  const PROBE_RETRY_DELAY = 5000;

  for(let attempt = 1; attempt <= PROBE_MAX_ATTEMPTS; attempt++) {

    // The launch gate runs its capture probe OFF the capture lock, deliberately: it fires before the supervisor publishes the browser, while the adapter has no
    // current browser, so a wedged gate task would have no recovery target and would jam the shared lock. GATE mode keeps the acquisition bounded internally instead.
    // eslint-disable-next-line no-await-in-loop -- Sequential retries are intentional; each probe must complete before deciding whether to retry.
    const result = await attemptCaptureProbe(browser, { boundMs: CAPTURE_PROBE_TIMEOUT_MS, kind: "gate" }, clock, open);

    // Probe succeeded.
    if(result === null) {

      return;
    }

    // If we have retries remaining, log a warning and wait before the next attempt.
    if(attempt < PROBE_MAX_ATTEMPTS) {

      LOG.warn("Capture probe attempt %d of %d failed: %s. Retrying in %ds.", attempt, PROBE_MAX_ATTEMPTS, formatError(result), PROBE_RETRY_DELAY / 1000);

      // eslint-disable-next-line no-await-in-loop -- Deliberate delay between sequential retry attempts.
      await clock.delay(PROBE_RETRY_DELAY);
    } else {

      /* On Windows the probe's own error rarely names the cause, and two conditions account for nearly every failure there: a virtualization layer sitting between
       * Chrome and the display, and a profile that will not load an unpacked extension. Naming both in the thrown message saves the user a support round trip.
       * The message is unchanged on every other platform, and the hint follows the probe's own text so the cause the probe named still leads. The failure's
       * status comes from its type rather than from any wording here, so the hint is free to read as plain advice.
       */
      const windowsHint = (process.platform === "win32") ? " On Windows, Hyper-V or WSL can interfere with Chrome's capture pipeline, and Chrome refuses to " +
        "load the capture extension unless the profile has extension developer mode enabled." : "";

      // The probe's message is a diagnostic fragment that may or may not end in a period, so we terminate it before appending a sentence of our own.
      const detail = ((windowsHint.length > 0) && !result.endsWith(".")) ? (result + ".") : result;

      throw new CaptureLaunchError("Capture system verification failed after " + String(PROBE_MAX_ATTEMPTS) + " attempts: " + detail + windowsHint);
    }
  }
}

/**
 * The capture probe's operating mode. The launch gate bounds the acquisition with a signal of its own (a pre-publish bypass off the capture lock); the mid-life
 * path runs on the capture lock, which owns the outer bounds, so its acquisition runs under the lock's signal and is SELF-TIMED against the criterion: the
 * pass/fail judgment counts the acquisition's own latency alone, never the teardown that follows it. That span covers the acquisition whole, every wait inside it
 * included: what is judged is how long this browser took to hand over a capture, not how promptly one step of the protocol answered. boundMs is the criterion in
 * each arm; the mid-life arm also carries the lock's AbortSignal, which ends an acquisition the outer deadline abandoned and is how a probe the deadline
 * abandoned after its acquisition settled reports itself as a failure rather than as a pass.
 */
type CaptureProbeMode = { boundMs: number; kind: "gate" } | { boundMs: number; kind: "midlife"; signal: AbortSignal };

/**
 * Returns the options the capture probe acquires with. The probe encodes at the baseline codec's string, whatever the codec allowlist says, because the probe is
 * no stream with a codec decision of its own, and its start resolves only once the encoder has produced a keyframe, so a probe that passes has proved encoding
 * rather than acceptance. It runs at its own fixed frame rate, a keyframe a second and fixed bitrates of its own, because it encodes a layout surface for a
 * few seconds and no stream's settings apply to it. The constraints are held to the dimensions the probe page's layout declaration returned, so the probe holds
 * its track to the surface the page actually carries rather than to a second read of the preset.
 *
 * Exported for unit-test coverage of the options, which attemptCaptureProbe() acquires with only behind a real browser.
 * @param surface - The surface the probe page's layout declaration returned.
 * @returns The capture stream options.
 */
export function probeCaptureOptions(surface: PixelSize): CaptureStreamOptions {

  return {

    audioBitsPerSecond: PROBE_AUDIO_BITS_PER_SECOND,

    // The probe holds the variable mode as it holds its own fixed bitrates, so its verdict at the launch gate and at a re-verification never depends on the mode
    // an operator chose for streams.
    bitrateMode: "variable",
    codec: getCaptureCodecString(CAPTURE_BASELINE_CODEC, { bitrate: PROBE_VIDEO_BITS_PER_SECOND, frameRate: PROBE_FRAME_RATE, height: surface.height,
      width: surface.width }),
    frameRate: PROBE_FRAME_RATE,
    keyFrameIntervalUs: MICROSECONDS_PER_SECOND,

    // The floor at the probe's own rate retunes nothing, so a probe encodes its few seconds at the one rate it asked for.
    minFrameRate: PROBE_FRAME_RATE,
    shedBoundFrames: shedBoundFramesFor(PROBE_FRAME_RATE),
    videoBitsPerSecond: PROBE_VIDEO_BITS_PER_SECOND,
    videoConstraints: {

      mandatory: {

        maxFrameRate: PROBE_FRAME_RATE,
        maxHeight: surface.height,
        maxWidth: surface.width,
        minFrameRate: PROBE_FRAME_RATE,
        minHeight: surface.height,
        minWidth: surface.width
      }
    }
  };
}

/**
 * Executes a single capture probe attempt. Creates a temporary page on the given browser, tries to start a capture stream, and tears everything down cleanly. A
 * failed attempt never throws in any mode: it returns null on success or an error-message string on failure, so callers branch on the string. Opening the page
 * and emulating its layout surface run inside the same try as the acquisition, so a rejection from either is reported the same way, releasing the page when one
 * was opened, and the gate's retry loop goes on to its next attempt. The modes differ only in how the acquisition is bounded - see CaptureProbeMode.
 * @param browser - The Chrome instance to probe.
 * @param mode - The operating mode: gate (an acquisition bounded by a signal of its own) or midlife (self-timed acquisition on the lock).
 * @param clock - Clock used for the open, the mid-life self-timing and the teardown confirmation, the self-timing a difference of its monotonic readings.
 *   Defaults to the system clock.
 * @param open - The open the attempt's page goes through. Defaults to the tab-selection module's own.
 * @returns Null on success, or an error message string on a failed attempt.
 */
async function attemptCaptureProbe(browser: Browser, mode: CaptureProbeMode, clock: Clock = systemClock,
  open: typeof openSharedWindowTab = openSharedWindowTab): Promise<Nullable<string>> {

  // The page the attempt opened, held outside the try so the catch can release it. It stays null until the open resolves, so an open that rejects leaves the catch
  // no page to close.
  let openedPage: Nullable<Page> = null;

  try {

    /* The probe's page opens as a tab of the shared window in every mode, for the reason a stream's page does. A page created the plain way lands wherever
     * Chrome's own rule sends it, and at the launch gate the shared window has just been opened minimized, which the open leaves as it is. Mid-life the browser
     * is serving streams, and a probe tab Chrome placed in any other window would hold that window open for as long as the probe took.
     */
    const page = await open(browser, { clock, deps: SHARED_WINDOW_TOPOLOGY });

    openedPage = page;
    registerManagedPage(page);

    // The probe page carries the preset-sized layout at the display's density, the layout every layout page declares, while a capture page declares its own
    // capture surface. The probe's acquisition keeps the shape the field validated.
    const surface = await withEvaluateBound(() => emulateLayoutSurface(page), { clock });

    // Tears the probe page down cleanly: retire the raw capture stream (destroy plus the stop confirmation) while the browser is still connected, unregister the
    // managed page, then close it. The launch gate, whose acquisition is bounded by a signal of its own, calls it on success; the mid-life probe, the only one
    // that self-times its acquisition, calls it before judging that latency, so the page is torn down whether the acquisition lands inside the bound or past it.
    const teardown = async (stream: CaptureStream): Promise<void> => {

      await retireRawStream(stream, clock);
      unregisterManagedPage(page);

      if(!page.isClosed()) {

        await withEvaluateBound(() => page.close(), { clock });
      }
    };

    const streamOptions = probeCaptureOptions(surface);

    /* GATE mode: bound the acquisition with a signal of its own, created here and handed through the acquisition's context. A lapse ends the start inside the
     * recording, which withdraws its route, closes an arrived socket and destroys its stream before it rejects with the probe's timeout, so nothing of a lapsed
     * start arrives late to be retired and successive gate attempts never run against one another.
     */
    if(mode.kind === "gate") {

      const timeoutError = new Error(CAPTURE_PROBE_TIMEOUT_MESSAGE);
      const bound = timeoutSignal(mode.boundMs, { clock, reason: timeoutError });

      let stream: CaptureStream;

      try {

        stream = await acquireCaptureStream(page, streamOptions, { signal: bound.signal });
      } finally {

        bound.cancel();
      }

      await teardown(stream);

      LOG.info("Capture system verified successfully.");

      return null;
    }

    // MID-LIFE mode: await the acquisition under the lock's signal and self-time it. The turn (owned by the lock) spans the whole task, but the pass/fail
    // CRITERION is the acquisition's own latency against boundMs, measured without racing or abandoning anything, so the teardown that follows never counts
    // against it.
    const startedAt = clock.monotonic();
    const stream = await acquireCaptureStream(page, streamOptions, { signal: mode.signal });
    const elapsed = clock.monotonic() - startedAt;

    await teardown(stream);

    // Report failure when the caller abandoned this probe at the lock's outer deadline (unobservable in practice - the lock already rejected the caller - but it
    // reports the abandonment as a returned string, the way every failed capture here is reported, and prevents stranding a capture), or when the acquisition's
    // own latency exceeded the criterion bound.
    if(mode.signal.aborted || (elapsed > mode.boundMs)) {

      return CAPTURE_PROBE_TIMEOUT_MESSAGE;
    }

    LOG.info("Capture system verified successfully.");

    return null;
  } catch(error) {

    const errorMessage = formatError(error);

    // Clean up the test page, when the attempt got as far as opening one.
    if(openedPage) {

      unregisterManagedPage(openedPage);

      if(!openedPage.isClosed()) {

        openedPage.close().catch(() => { /* Fire-and-forget during error cleanup. */ });
      }
    }

    return errorMessage;
  }
}

// Passive Mid-Life Capture-Death Detection.

/* A browser can be capture-ready at launch and lose its capture capability later - the extension wedges, tabCapture stalls, a display reconfiguration leaves the
 * process unable to start another capture while the captures already running continue - without ever firing a "disconnected" event, so neither the launch gate nor
 * the disconnect handler would catch it. This detector uses a signal that is already happening: a stream-setup failure carrying a capture-infrastructure
 * signature. The probe is the arbiter, serialized through the capture lock so it can never race a real stream's capture acquisition. A probe that never obtained a
 * turn is no verdict at all, because a busy lock is evidence about load rather than about the browser. On a confirmed failure the one recovery action runs: mark
 * the browser, which leaves its running captures alone, refuses new capture starts at acquire(), and leaves the adapter to decide when the relaunch is safe.
 *
 * The verdict is a shared promise rather than a task nobody holds, and that is what lets a single caller wait on it. A tune Chrome refused the capture start for
 * is that caller: it has nothing to serve until the browser's fate is settled, and a relaunched browser is exactly what would serve it. Every other failure hands
 * its error over and walks on, so no healthy response is ever delayed by a probe. One slot holds the verdict for as long as it is unsettled, which is what makes
 * a burst cheap: a dozen tunes refused in the same second share one probe, one verdict, and one relaunch.
 *
 * The same slot is the mark's other end. While a marked browser's streams hold its relaunch off, the restart tick asks the slot to re-check it, and a probe that
 * captures clears the mark it was for on the instance it probed, so new tunes and tab replacements are served again with no relaunch at all. The re-check and a
 * setup failure's verdict share the one slot, so a re-check that outlasts a tick, or that arrives while a verdict is being reached, joins that verdict rather
 * than spending the capture lock twice, and the mark a verdict reads as it begins is the only one its captured answer can clear.
 */

// The verdict being reached right now, or null when none is. Every caller that arrives while one is unsettled is handed this same promise.
let captureVerdictInFlight: Nullable<Promise<Nullable<CaptureProbeOutcome>>> = null;

/**
 * What one mid-life capture probe established about the browser. A `captured` outcome is the browser proving it can still start a capture; `failed` is the verdict
 * the mark rests on; `inconclusive` is the probe never having run, which is evidence of neither.
 */
export type CaptureProbeOutcome =
  { readonly kind: "captured" } |
  { readonly kind: "failed"; readonly reason: string } |
  { readonly kind: "inconclusive"; readonly reason: string };

/**
 * Classifies a throw from the probe's run on the capture lock into a verdict or the absence of one. A turn-wait timeout means the probe never got to run: with
 * other streams tuning at the same moment it queued behind their legitimate acquisitions, and a lock that is busy says something about load, not about the browser
 * - a holder that is genuinely hung marks the browser through its own wedge. Every other value, the outer deadline above all, means the probe held its turn and its
 * own acquisition did not settle, which is exactly the failure the mark exists for. Pure and total, so a test can assert the distinction the detector rests on
 * without a browser.
 * @param error - The value the lock run threw.
 * @returns The outcome the detector acts on.
 */
export function classifyCaptureProbeFailure(error: unknown): CaptureProbeOutcome {

  if(error instanceof CaptureTurnTimeoutError) {

    return { kind: "inconclusive", reason: formatError(error) };
  }

  return { kind: "failed", reason: formatError(error) };
}

/**
 * What one mid-life capture probe runs under: the bound its acquisition is judged against, and the clock it runs on.
 */
interface MidlifeProbeOptions {

  // The criterion the probe's acquisition is self-timed against, in milliseconds: the longest the acquisition may take to respond.
  readonly boundMs: number;

  // The clock the probe's open, its self-timing and its teardown confirmation run on, the self-timing a difference of its monotonic readings. Defaults to the
  // system clock.
  readonly clock?: Clock;
}

/**
 * Runs one capture probe as a task on the capture lock, so it cannot race a concurrent capture acquisition (which would draw a spurious "Cannot capture a tab
 * with an active stream"). The lock holds the turn across the probe's full task - the acquisition plus the stop confirmation inside attemptCaptureProbe - so the
 * next initialization does not start until the probe's capture is fully released. The mid-life probe self-times its acquisition against its bound; the lock's
 * outer deadline adds a teardown allowance over it as a safety net.
 * @param browser - The Chrome instance to probe.
 * @param options - The self-timed criterion and the clock the probe runs on. See MidlifeProbeOptions.
 * @returns Captured when the browser started a capture, failed when it could not, inconclusive when the probe never obtained its turn.
 */
async function probeCaptureSerialized(browser: Browser, { boundMs, clock = systemClock }: MidlifeProbeOptions): Promise<CaptureProbeOutcome> {

  try {

    const failure = await captureLock.run((signal: AbortSignal): Promise<Nullable<string>> => attemptCaptureProbe(browser, { boundMs, kind: "midlife", signal },
      clock), {

      deadlineMessage: CAPTURE_PROBE_TIMEOUT_MESSAGE,
      deadlineMs: boundMs + PROBE_TEARDOWN_ALLOWANCE_MS,

      // The probe's wedge is a loud warning only, never a second verdict: by wedge time the detector has already marked this browser from the returned failure
      // (the outer deadline always fires first, because the lock derives the wedge bound to land strictly after the deadline), so a mark raised here would land
      // on an instance that already carries one.
      onWedge: (): void => {

        LOG.warn("A mid-life capture probe has wedged past the recovery bound; Chrome was already marked when the probe's deadline fired, so this wedge " +
          "is informational.");
      },
      turnWaitMs: CONFIG.streaming.navigationTimeout
    });

    return (failure === null) ? { kind: "captured" } : { kind: "failed", reason: failure };
  } catch(error) {

    return classifyCaptureProbeFailure(error);
  }
}

/**
 * Answers whether a failure is the capture system's: a browser whose capture system failed a launch gate, read by its type, a CaptureLaunchError, so the gate's
 * messages are free to state what happened, and every other failure as isCaptureInfrastructureError (recovery.ts) reads it. Every reader of the judgment,
 * setupStream's client-facing status and the capture verdict's hand-off among them, reads it here, so the readers never disagree about a failure.
 * @param error - The establishment's failure.
 * @returns True when the failure is the capture system's.
 */
function isCaptureFailure(error: unknown): boolean {

  return (error instanceof CaptureLaunchError) || isCaptureInfrastructureError(error);
}

/**
 * Classifies an establishment failure and, when it is the capture system's, hands it to the passive mid-life detector.
 *
 * This sits at the acquisition chokepoint rather than in one caller's catch, so every path that establishes a capture gets the detection: a fresh stream's setup,
 * a tab replacement, and anything added later. createPageWithCapture hands it every failure its establishment raises, at any step, which is what extends the
 * coverage across phases - a page-setup call that ran past its bound, a refused capture start, and the playback-initialization timeout, a TimeLimitError the
 * classifier reads by its type.
 *
 * Classification is skipped for the typed direct-URL failure: a failure blamed on a direct watch URL leaves createPageWithCapture wrapped for a retry and
 * classifies nothing, and the standing attempt that follows it classifies for both. The refusal retry is the deliberate exception - the acquisition catch classifies the
 * first refusal and waits on its verdict, because waiting on that verdict is the retry policy. A retry that is refused again, or whose navigation then fails,
 * classifies a second time: the shared in-flight slot or the impairment already recorded against the browser absorbs that call when the first verdict is still
 * pending or marked the browser, and otherwise it is a fresh question about a browser that has failed again since its last verdict.
 *
 * DirectUrlEstablishmentError is excluded here as well, as the backstop that keeps the skip true of a call site added later rather than as a filter the existing
 * call site depends on: createPageWithCapture's hand-off never offers one, because the establishment records the one it throws as a failure it answered itself.
 * @param error - The failure the establishment is about to rethrow.
 * @returns The verdict the detector reached, or null when this failure called for none.
 */
async function noteClassifiedCaptureFailure(error: unknown): Promise<Nullable<CaptureProbeOutcome>> {

  if((error instanceof DirectUrlEstablishmentError) || !isCaptureFailure(error)) {

    return null;
  }

  return await noteCaptureInfrastructureFailure();
}

/**
 * The collaborators the verdict is reached through, whichever entry started it, a setup failure or the restart tick's re-check: the published-browser read, the
 * mark already recorded against it, the mark this verdict may record, the clear a captured re-check makes, and the probe that decides. Injected as a default
 * parameter in the shape CreatePageWithCaptureDeps uses, so a test drives the one shared slot, the awaited mark and the clear without a capture lock, a browser,
 * or a Chrome behind them.
 */
export interface CaptureVerdictDeps {

  // The clock the verdict's probe runs on, handed to the probe each verdict starts. Production hands the system clock through defaultCaptureVerdictDeps; a test
  // hands its own, so the probe's self-timing runs on the timeline it drives.
  readonly clock: Clock;

  readonly getBrowserInstance: typeof getBrowserInstance;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly noteBrowserCaptureImpaired: typeof noteBrowserCaptureImpaired;
  readonly noteBrowserCaptureRestored: typeof noteBrowserCaptureRestored;
  readonly probe: (browser: Browser, options: Pick<MidlifeProbeOptions, "clock">) => Promise<CaptureProbeOutcome>;
}

/**
 * The production collaborators, with the probe bound to the criterion every mid-life verdict is judged against. Exported for unit-test coverage of that bound,
 * which the probe reaches only through a verdict, so a test hands these with a browser double and a clock of its own and reads the bound the probe judges by.
 */
export const defaultCaptureVerdictDeps: CaptureVerdictDeps = { clock: systemClock, getBrowserInstance, getCaptureImpairment, noteBrowserCaptureImpaired,
  noteBrowserCaptureRestored, probe: (browser: Browser, { clock }: Pick<MidlifeProbeOptions, "clock">): Promise<CaptureProbeOutcome> => probeCaptureSerialized(browser,
    { boundMs: CAPTURE_PROBE_TIMEOUT_MS, clock }) };

/**
 * Passive mid-life capture-death detection, called from the stream-setup failure path when the failure carries a capture-infrastructure signature. It re-verifies
 * the browser's capture capability with a lock-serialized probe and, on a confirmed failure, marks the browser: its running captures continue, new capture starts
 * are refused at acquire(), and the adapter relaunches it once nothing depends on it. Any refused start is worth a probe - a browser that is demonstrably
 * capturing for someone else can still be unable to start another - while a browser that already carries a mark needs no second verdict, so the reason on record
 * is handed back instead.
 *
 * The returned promise settles only once everything the verdict set in motion has settled, the relaunch a `failed` outcome triggers included. That is the whole
 * reason a caller can act on it: a tune that re-acquired the browser the instant the mark landed would meet the retiring instance's drain, where acquire() rejects
 * rather than joins, while one that waits for this promise meets the fresh browser or a refusal that means what it says. The promise never rejects; the absence of
 * a verdict is a null rather than a throw.
 *
 * It is deliberately not async, and neither is startCaptureVerdict, which reaches the verdict for it: every caller in a burst has to hand back the SAME promise
 * object, because what they are waiting on is the browser's one verdict rather than their own call's. An async wrapper would give each caller a distinct promise
 * that merely adopts it, and the shared identity the single-flight slot exists to provide would stop being observable at this boundary.
 * @param deps - The injected collaborators; defaults to the production ones.
 * @returns The verdict, or null when no browser is published to reach one about.
 */
export function noteCaptureInfrastructureFailure(deps: CaptureVerdictDeps = defaultCaptureVerdictDeps): Promise<Nullable<CaptureProbeOutcome>> {

  // A verdict already being reached is the verdict every later caller gets. Read first so a burst short-circuits before the browser lookup below is even
  // performed, and so no second probe can ever spend the capture lock on a question that is already being answered.
  if(captureVerdictInFlight) {

    return captureVerdictInFlight;
  }

  // A readiness probe needs a connected browser to exercise. If none is published, a disconnect already handled the readiness loss and there is nothing to judge.
  const browser = deps.getBrowserInstance();

  if(!browser) {

    return Promise.resolve(null);
  }

  /* A refused start against a browser that is already marked belongs to a tune that acquired it an instant before the mark landed. The verdict is recorded and
   * the relaunch is scheduled, so a probe here would spend the capture lock re-establishing what is already known. The recorded reason answers instead, and what
   * happens next is the caller's own re-acquire to discover from the supervisor.
   */
  const impairment = deps.getCaptureImpairment();

  if(impairment) {

    return Promise.resolve({ kind: "failed", reason: impairment.reason });
  }

  return startCaptureVerdict(browser, deps);
}

/**
 * The restart tick's re-check of a marked browser, which the composition root hands the browser adapter as its recheckCapture port. It runs one probe through the
 * verdict slot, and the mark it reads at its start is the one a captured answer clears, on the instance it probed. A verdict already being reached is joined
 * rather than doubled, a re-check that outlasts a tick included. With no browser published or no mark standing it resolves at once, because a re-check that
 * captured during the tick's own await can have cleared the mark before this call, and the port's contract is the re-check of a marked browser. A refused tune
 * never reaches it: the refusal answers its 503 at once and starts nothing.
 * @param deps - The injected collaborators; defaults to the production ones.
 * @returns A promise settling once the re-check, or the verdict it joined, has settled.
 */
export async function recheckCaptureCapability(deps: CaptureVerdictDeps = defaultCaptureVerdictDeps): Promise<void> {

  if(captureVerdictInFlight) {

    await captureVerdictInFlight;

    return;
  }

  const browser = deps.getBrowserInstance();

  if(!browser || (deps.getCaptureImpairment() === null)) {

    return;
  }

  await startCaptureVerdict(browser, deps);
}

/**
 * Reaches one verdict on the browser in the single-flight slot, the body every entry shares: it fills the slot, probes, acts on the outcome and empties the slot
 * as the verdict settles. The mark standing as the probe starts is read before the probe, so a captured answer clears that mark alone - a mark that lands
 * mid-probe, after a verdict started with none, is never erased by it. Deliberately not async, for the identity reason noteCaptureInfrastructureFailure states.
 *
 * The body runs as no stream's work, from every entry. Every failure in a burst and every re-check that arrives while it is unsettled joins it, so the stream
 * whose failure started it is only the first of them: in that stream's context, its end would abort the probe's bounded calls and decide the verdict for every
 * caller joined to it. runOutsideStreamContext returns the body's promise as it starts it, so the slot holds that one promise.
 * @param browser - The published instance the verdict is about.
 * @param deps - The injected collaborators.
 * @returns The slot's promise, which settles with the outcome once everything it set in motion has settled.
 */
function startCaptureVerdict(browser: Browser, deps: CaptureVerdictDeps): Promise<Nullable<CaptureProbeOutcome>> {

  const standing = deps.getCaptureImpairment();

  captureVerdictInFlight = runOutsideStreamContext(async (): Promise<Nullable<CaptureProbeOutcome>> => {

    try {

      const outcome = await deps.probe(browser, { clock: deps.clock });

      switch(outcome.kind) {

        case "failed": {

          /* The probe confirmed the browser cannot start a capture though it is still connected. We pass the exact instance we probed, so a disconnect and
           * relaunch during the probe leaves the fresh browser unmarked. The mark is awaited rather than fired off, because the relaunch it can start is the thing a
           * waiting tune is waiting for: settling this promise ahead of that relaunch would hand the tune a browser mid-teardown. A re-check that fails meets the
           * mark it was for: the supervisor declines the second mark, the first winning, and the adapter returns before its idle check, so the mark, its reason
           * and its alarm stand as they were.
           */
          await deps.noteBrowserCaptureImpaired(browser, outcome.reason);

          break;
        }

        case "inconclusive": {

          LOG.debug("streaming:setup", "Mid-life capture re-verification could not obtain a turn on the capture lock (%s); no verdict.", outcome.reason);

          break;
        }

        case "captured": {

          /* The browser started a capture, so it is healthy. For a setup failure's verdict, the failure that brought us here belonged to the stream rather than to
           * the browser; for a re-check, the mark it was for is cleared on the instance probed. The supervisor declines a clear whose mark is gone - replaced, or
           * ended by a relaunch while the probe ran - and that is the one case worth a line.
           */
          if(standing && !deps.noteBrowserCaptureRestored(browser, standing)) {

            LOG.debug("streaming:setup", "The re-check captured, but the mark it was for is gone, so nothing is cleared.");
          }

          break;
        }
      }

      return outcome;
    } finally {

      // The slot empties as this verdict settles, so the next capture-infrastructure failure asks the browser afresh rather than reading an answer about a
      // moment that has passed.
      captureVerdictInFlight = null;
    }
  });

  return captureVerdictInFlight;
}
