/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * monitor.ts: Playback health monitoring for PrismCast.
 */
import type { CircuitBreakerState, DeliveredSizeEvent, DeliveredSizeObservation, MonitorHandle, RecoveryMetrics, ResolutionPeak,
  TabReplacementResult } from "./recovery.ts";
import { EvaluateTimeoutError, LOG, capitalize, formatError, formatProseDuration, formatResolution, getAbortSignal, isCategoryEnabled, isPageDeathError,
  isSessionClosedError, runWithStreamContext, startTimer, withDisposingBound, withEvaluateBound } from "../utils/index.ts";
import type { Frame, Page } from "puppeteer-core";
import type { NativeStreamIdentity, StreamRegistryEntry } from "./registry.ts";
import type { Nullable, PixelSize, ResolvedSiteProfile, VideoState } from "../types/index.ts";
import { RECOVERY_METHODS, checkCircuitBreaker, classifyNativeSegmentHealth, clearPendingRecovery, computeNextRecoveryLevel, createRecoveryMetrics,
  deriveStreamHealth, describeResolutionOutcome, formatIssueType, formatRecoveryDuration, getIssueCategory, getIssueDescription, getRecoveryMethod,
  isResolutionDegraded, nextNativeIssueRecord, observeDeliveredSize, recordFailureStart, recordRecoveryAttempt, recordRecoveryProgress, recordRecoverySuccess,
  resetCircuitBreaker, resolutionAreaRatio, shouldTriggerRecovery, updateResolutionPeak } from "./recovery.ts";
import type { StreamHealthStatus, StreamStatus } from "./statusEmitter.ts";
import { applyNativeQualityRefresh, getCaptureBitrateMode, getCaptureSurface, getCaptureVideoRate, getStream, getStreamMemoryUsage, getStreamSegmenter,
  isCaptureIdentity, isHardwareAccelerated, makePendingCaptureIdentity } from "./registry.ts";
import { applyVideoStyles, buildVideoSelectorType, checkVideoPresence, enforceVideoVolume, ensurePlayback, findVideoContext, getVideoState, readFullscreenOwner,
  restoreVideoFullscreen, tuneToChannel, validateVideoElement, verifyFullscreen, watchFullscreenChanges } from "../browser/video.ts";
import { emitStreamHealthChanged, projectSourceAttempts } from "./statusEmitter.ts";
import { getCaptureImpairment, isLoginOnScreen, reaffirmCaptureSurface, syncWindowVisibility } from "../browser/index.ts";
import { CONFIG } from "../config/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { FMP4SegmenterResult } from "./fmp4Segmenter.ts";
import type { FullscreenRestore } from "../browser/video.ts";
import { StreamLimitError } from "../browser/streamLimit.ts";
import type { StreamSettings } from "../config/streamSettings.ts";
import { captureCodecName } from "./codec.ts";
import { clearNativeInitState } from "./hlsSegments.ts";
import { clearProbeCache } from "../native/probe.ts";
import { getChannelLogo } from "../config/userChannels.ts";
import { getClientSummary } from "./clients.ts";
import { getShowName } from "./showInfo.ts";
import { largerSize } from "../types/index.ts";
import { refreshNativeManifest } from "../native/index.ts";
import { systemClock } from "homebridge-plugin-utils";

/* Live video streams can fail in many ways: the network can drop, the player can stall, the site can auto-pause, or ads can break playback. The health monitor
 * watches for these failures and attempts recovery. This is essential for unattended DVR recording where the user cannot manually intervene.
 *
 * The monitor runs on a configurable interval (default: 2 seconds) and performs these checks:
 *
 * 1. Video progression: Compares currentTime to previous check. If currentTime has not advanced by at least STALL_THRESHOLD (0.1 seconds), the video is considered
 *    stalled. However, a single stall is not enough to trigger recovery - we require more than STALL_COUNT_THRESHOLD (default 2, so 3+) consecutive stalls to avoid
 *    reacting to momentary hiccups. Pause detection uses the same threshold - the video.paused property must be true for more than STALL_COUNT_THRESHOLD consecutive
 *    checks before triggering L1 recovery. This filters out transient rebuffer pauses where the player briefly pauses to refill its buffer and resumes on its own.
 *
 * 2. Buffering detection: Checks readyState and networkState to detect active buffering. Live streams occasionally buffer due to network conditions, so we allow a
 *    BUFFERING_GRACE_PERIOD (default 10 seconds) before declaring a stall. This prevents unnecessary recovery during normal buffering. A page whose video exists
 *    but never becomes ready to play leaves the gentle rungs nothing to act on, since they act on the selected video, so once that has lasted the buffering grace
 *    and the play and source-reload graces together, the monitor navigates the page as it does for a video it cannot find.
 *
 * 3. Volume enforcement: Some sites aggressively mute videos (e.g., France24). The monitor checks and restores volume on every interval to ensure audio capture.
 *
 * 4. Issue-aware recovery: When issues are detected, recovery is tailored to the issue type:
 *    - Paused issues: Try Level 1 (play/unmute) first, then escalate to Level 2 if that fails.
 *    - Buffering issues: Skip Level 1 (ineffective for buffering) and go directly to Level 2.
 *    - If Level 2 has already been attempted, skip to Level 3 (second L2 attempts always fail).
 *
 *    Recovery levels:
 *    - Level 1: Basic play/unmute and fullscreen (only for paused issues).
 *    - Level 2: Reload video source (first attempt has ~58% success rate).
 *    - Level 3: Full page navigation (the most disruptive option; two consecutive failures fall back to source reload, and repeated failures can trip the
 *      circuit breaker or hit the page-reload rate limit).
 *
 * 5. Circuit breaker: If too many failures occur within a time window (default: 10 failures in 5 minutes), the source the stream plays is considered
 *    fundamentally broken and the circuit breaker trips, giving up on that source, which the stream's owner answers with the channel's next source or the
 *    stream's end. This prevents endless recovery attempts that consume resources.
 *
 * 6. Escalation reset: After SUSTAINED_PLAYBACK_REQUIRED (60 seconds) of healthy playback, the escalation level resets to 0, the source reload tracking clears, every
 *    failure counter (including the consecutive navigation-failure tally) clears, and the circuit breaker resets. This allows a stream that recovered to start fresh,
 *    rather than immediately escalating to aggressive recovery on the next issue.
 *
 * The monitor is designed to be resilient to page navigations and context changes. When a page navigation recovery is performed, the monitor updates its context
 * reference to the new video context.
 */

/**
 * Result from attempting page navigation recovery.
 */
interface PageNavigationRecoveryResult {

  // The new video context if recovery succeeded, undefined otherwise.
  newContext?: Frame | Page;

  // Whether recovery succeeded (video element found and validated).
  success: boolean;
}

/**
 * The stream's identity and settings, passed to the monitor for its status updates and its health checks.
 */
export interface MonitorStreamInfo {

  channelName: Nullable<string>;
  numericStreamId: number;
  serviceName: string;

  /* The recovery metrics the stream keeps across the sources it plays, which the monitor of a source the stream may move to counts into, so the stream's end
   * summary counts every source's recoveries. A stream's first monitor is given none and starts them.
   */
  metrics?: RecoveryMetrics;

  // The stream's settings. The monitor's tick interval reads them, so the monitor judges the stream by the values it started with.
  settings: StreamSettings;

  startTime: number;
}

// Monitor state interfaces.

/**
 * Native stream health tracking state. Used when the stream is in native mode to monitor segment delivery health.
 */
interface NativeHealthState {

  issueTime: Nullable<number>;
  issueType: Nullable<string>;
  lastCheckedSegmentIndex: number;
  lastSegmentAdvanceTime: number;
  recoveryAttempts: number;
}

/**
 * Recovery lifecycle state. Tracks escalation level, failure counters, and recovery flags that control which recovery method to use and when.
 */
interface RecoveryState {

  escalationLevel: number;
  graceUntil: number;
  inProgress: boolean;

  /* The instant the most recent disruption began - any recovery action the monitor takes, from the play/unmute rung to a tab replacement - or null before the
   * first. It is written only beside the in-progress flag and never cleared, so it outlives the flag and the grace window, which is what lets the
   * first-minute observation ask whether a recovery began inside its window however long ago that recovery finished.
   */
  lastDisruptionAt: Nullable<number>;
  lastRecoveryTime: number;
  pauseCount: number;
  sourceReloadAttempted: boolean;
  stallCount: number;
  totalAttempts: number;
}

/**
 * Resolution degradation monitoring state. Tracks ABR quality relative to the best resolution the stream has delivered.
 */
interface ResolutionState {

  consecutiveDegradedReadings: number;

  // The instant from which a first step the page navigation limit deferred may try again, zero until a step is first deferred.
  deferredUntil: number;

  /* The reading the count was last incremented on, null until the first counted reading. It is current only while the count is positive, and the line that
   * reports a run healing on its own reads it only then, so no site that zeroes the count has to clear it as well.
   */
  degradedReading: Nullable<PixelSize>;

  graceEnd: number;

  /* The largest-area intrinsic reading seen while playback was progressing, null until the first such reading and growing only, because the page's rendition ladder
   * is fixed for the stream and a drop below RESOLUTION_RATIO_THRESHOLD of its area is what "degraded" means. The record's accepted flag says the ladder already
   * ran to acceptance at this size; it clears when the picture returns to the peak (the episode is over) or when a larger reading replaces the record (the source
   * proved more), and never through the recovery resets, so an unrelated recovery cannot re-run the ladder inside one degraded episode.
   */
  peak: Nullable<ResolutionPeak>;

  /* How many counted readings the run has gone without climbing, the reading that began the run or last climbed included. It starts again at one when a run
   * begins and at each climb, rises by one with every other counted reading, and is read only while the count is positive, as the degraded reading is, so no
   * site that zeroes the count has to clear it as well.
   */
  readingsSinceClimb: number;

  // The ladder step in flight: none, page reload issued, or tab replacement issued.
  recoveryAttempt: 0 | 1 | 2;

  /* The largest reading of the run, which a later reading has to exceed to count as a climb, null until the first run begins. Like the readings since the climb,
   * it is written when a run begins and at each climb and read only while the count is positive.
   */
  runBest: Nullable<PixelSize>;
}

/**
 * Segment production tracking state. Monitors post-recovery segment verification and continuous segment staleness.
 */
interface SegmentState {

  lastCheckedIndex: number;
  lastSegmentAdvanceTime: number;
  preRecoveryIndex: Nullable<number>;
  productionStalled: boolean;

  // The segmenter the staleness check last read, or null before it reads one, so a tick that finds a segmenter it has not seen starts the check's clock there.
  seenSegmenter: Nullable<FMP4SegmenterResult>;

  waitStartTime: Nullable<number>;
}

/**
 * A delivery window still waiting for its capture to cut a segment past the index the window started at.
 */
interface WaitingDeliveryWindow {

  readonly phase: "waiting";

  // The index the window started at, which a reading has to find the segmenter past to open the window.
  readonly startIndex: number;
}

/**
 * A delivery window open from its capture's first delivery, not yet read as held.
 */
interface OpenDeliveryWindow {

  // The instant of the reading that first found the segmenter past the window's starting index, which a held window times its recovery to.
  readonly firstDeliveryAt: number;

  // The index the window's latest reading found, which the next reading has to find risen.
  readonly lastIndex: number;

  // The instant of the reading that last found the index risen, the first delivery's until a later reading finds it risen again, which a held tab's freeze
  // check times the source's freeze from.
  readonly lastRiseAt: number;

  readonly phase: "open";
}

/**
 * A delivery window a reading found held: its capture kept delivering for a full staleness timeout past its first delivery.
 */
interface HeldDeliveryWindow {

  // The instant of the window's first delivery.
  readonly firstDeliveryAt: number;

  readonly phase: "held";
}

/**
 * Whether a capture has kept delivering since an index, as each check that asks whether a capture came free reads it: waiting for a first segment past that index,
 * open from that first delivery, or held once a reading a full staleness timeout past the first delivery finds the index still rising. A capture that cuts a
 * segment and freezes, or cuts several inside its window and then freezes, opens a window that never holds.
 */
type DeliveryWindow = HeldDeliveryWindow | OpenDeliveryWindow | WaitingDeliveryWindow;

/**
 * What a fullscreen episode counts in every phase, from the first correction that answers a lost fullscreen chain to the episode's close.
 */
interface FullscreenEpisodeTally {

  // The corrections in the episode that took their tab hold, answering restored or failed.
  readonly attempts: number;

  // Whether the episode's first relapse has logged its line, which no later relapse repeats.
  readonly relapsed: boolean;

  // The failed attempts and the relapses in the episode, the count the back-off doubles on.
  readonly setbacks: number;

  // The clock instant of the episode's last stuck warning, or null before its first.
  readonly stuckWarnedAt: Nullable<number>;
}

/**
 * A fullscreen episode that holds: the chain read whole when the episode entered this phase, and the episode waits out a minute of ticks before it closes, so a
 * site that undoes each fix inside that minute meets the back-off rather than a fresh episode.
 */
interface HoldingFullscreenEpisode extends FullscreenEpisodeTally {

  // The tick from which a steady reading of the whole chain closes the episode.
  readonly closeAtTick: number;

  // What the hold began on, which picks the close's line: a correction's fix, or the chain coming back without one.
  readonly origin: "chain" | "correction";

  readonly phase: "holding";
}

/**
 * A fullscreen episode that is trying: its last attempt failed or its hold met a loss, and its next attempt waits on the back-off.
 */
interface TryingFullscreenEpisode extends FullscreenEpisodeTally {

  readonly phase: "trying";

  // The tick from which a trigger may correct again.
  readonly retryAtTick: number;
}

/**
 * The fullscreen correction's episode: holding while the chain it restored waits out its minute, or trying while it waits on the back-off. Each transition
 * replaces the record, so a reading that finds the record it started with knows nothing moved the episode in between.
 */
type FullscreenEpisode = HoldingFullscreenEpisode | TryingFullscreenEpisode;

/* MonitorDeps is the cross-module collaborator set the monitor reaches other layers through: the capture-impairment read the recovery ladder consults before offering tab
 * replacement, the window-visibility sync, and the fullscreen correction's collaborators - the login check every take of the shared window's selection reads, which
 * holds a correction off while a login is on screen, the fullscreen chain read a steady tick takes, the correction that restores the chain, and the enrollment that
 * hears the page's own fullscreen changes. The window-visibility sync settles the shared window after each monitor action that can restore it: a page-navigation
 * recovery on every exit, a tab replacement that failed while its stream continues, and a fullscreen correction that took the tab hold, and after the native
 * fallback's deferred revert as well. It is injected as a default parameter, mirroring CreatePageWithCaptureDeps in
 * streaming/setup.ts and VideoTuneDeps in browser/video.ts, so a test can substitute stubs at the same collaborator-injection boundary - no loader mock - while
 * production uses the real defaultMonitorDeps built from the functions this module already imports. The impairment read belongs here for a reason of its own: a
 * replacement starts a fresh capture, so whether one can succeed is a fact about the browser, and injecting the read is what lets a test drive the ladder's availability
 * decision without a live Chrome. The correction's collaborators belong here for the same reason: each reaches a live page, a tab hold or the login session, and
 * injecting them is what lets a test drive an episode through its every transition. The set carries the library's Clock as one of its members: every grace window, every
 * navigation and segment mark, every recovery instant, and the tick's own cadence read it, so production wires the system clock while a test wires a virtual clock and
 * drives the monitor's whole timeline from one advance.
 */
export interface MonitorDeps {

  readonly clock: Clock;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly isLoginOnScreen: typeof isLoginOnScreen;
  readonly readFullscreenOwner: typeof readFullscreenOwner;
  readonly restoreVideoFullscreen: typeof restoreVideoFullscreen;
  readonly syncWindowVisibility: typeof syncWindowVisibility;
  readonly watchFullscreenChanges: typeof watchFullscreenChanges;
}

const defaultMonitorDeps: MonitorDeps = { clock: systemClock, getCaptureImpairment, isLoginOnScreen, readFullscreenOwner, restoreVideoFullscreen,
  syncWindowVisibility, watchFullscreenChanges };

/* The reason each way the monitor gives up on a source names, keyed by the ending it hands the stream's owner. A termination names it in the stream's end line, so
 * the log says which failure ended each stream, and the endings that share a reason read it from one entry.
 */
export const STREAM_END_REASONS = {

  breakerTripped: "recovery kept failing",
  captureStalled: "capture stalled",
  fallbackUnavailable: "capture fallback unavailable",
  recordingEnded: "recording ended",
  rendererCrashed: "renderer crashed",
  replacementFailed: "tab replacement failed",
  streamLimit: "stream limit reached",
  tabClosed: "tab closed",
  tabStayedStuck: "tab stayed stuck",
  tabUnresponsive: "tab stopped responding",
  videoNeverReady: "video never became ready",
  videoNotFound: "video player not found"
} as const;

// Each way the monitor gives up on the source a stream plays, the ending it hands the stream's owner.
export type StreamEndKind = keyof typeof STREAM_END_REASONS;

/* The endings another source could fix, each with the phrase that follows the source's label when a stream moves off it: each says the source itself stopped
 * playing, which a tune of another source answers. A stream limit screen a recovery meets is fixable as well, since a source on another service answers it, and
 * takes the phrase a tune names a limit by, which the stream's owner reads from the tune's own phrase table, so a limit reads alike at a tune and mid-stream.
 * Every other ending is reached only when no replacement can start, which on a stream given a replacement handler is a browser that can start no capture, and
 * so ends the stream, since another source's tune would meet the same browser.
 */
export const SOURCE_FAILURE_PHRASES = {

  breakerTripped: "kept failing its recovery",
  replacementFailed: "could not replace its tab",
  tabStayedStuck: "stayed stuck through its tab replacements",
  videoNeverReady: "had no video ready to play",
  videoNotFound: "lost its video player"
} as const satisfies Partial<Record<StreamEndKind, string>>;

// An ending another source could fix: one whose phrase the monitor names, or the stream limit screen a recovery met.
export type FixableEnding = keyof typeof SOURCE_FAILURE_PHRASES | "streamLimit";

/**
 * Reads whether another source could fix an ending, the one test the stream's owner applies before it moves a stream.
 * @param ending - The ending the monitor handed.
 * @returns True when the ending is one another source could fix.
 */
export function isFixableEnding(ending: StreamEndKind): ending is FixableEnding {

  return (ending === "streamLimit") || Object.hasOwn(SOURCE_FAILURE_PHRASES, ending);
}

// How many counted tab replacement rounds, each exhausting on a page still open with the tab not come free between them, end the stream, its tab stuck past what a
// fresh capture frees. The stream's ending error line names this count in words, so the two change together.
const STUCK_ROUNDS_TO_END = 2;

// How many of a stream's own segment durations may pass with no new segment, while a ready tab of the channel's next source is held beside the stream, before the
// source reads as frozen and the stream moves to that tab. The held tab can take over at once, so its freeze is read in segments rather than at the staleness
// check's bound, and never later than that bound.
const HELD_TAB_FREEZE_SEGMENTS = 3;

/**
 * What a dead recording's answer writes, which the cause the tick's dead-recording check read decides: the line that announces the death, and the line that gives
 * up on the source when no replacement can start.
 */
interface DeadRecordingLines {

  // The error that gives up on the source when no replacement can start, formatted with the reason none can.
  readonly givingUp: string;

  // The warning that announces the death, or null for a death another line has already announced.
  readonly warning: Nullable<string>;
}

// The lines of a dead recording's answer, keyed by its cause as STREAM_END_REASONS names the ending. A crash announces nothing, because the stream's page logging has
// already warned of it.
const DEAD_RECORDING_LINES = {

  recordingEnded: { givingUp: "The tab's recording ended and tab replacement is unavailable (%s) - giving up on this source.",
    warning: "The tab's recording ended while the stream still held it, so the capture pipeline is dead." },
  rendererCrashed: { givingUp: "The tab's renderer crashed and tab replacement is unavailable (%s) - giving up on this source.", warning: null },
  tabClosed: { givingUp: "The tab closed and tab replacement is unavailable (%s) - giving up on this source.",
    warning: "The tab closed while the stream still held it, so the capture pipeline is dead." }
} as const satisfies Record<string, DeadRecordingLines>;

// What the tick's dead-recording check can read as a dead recording's cause.
type DeadRecordingCause = keyof typeof DEAD_RECORDING_LINES;

/**
 * What a page navigation taken for a video the monitor cannot play names, which the cause that sent the stream there decides: the issue the stream's status
 * reports, the clause the page-reload limit's line ends on, and the ending the monitor hands the stream's owner when that limit gives up on the source.
 */
interface VideoNavigationEnding {

  // The ending the monitor hands the stream's owner when the page-reload limit gives up on the source.
  readonly ending: StreamEndKind;

  // The issue the stream's status names as its last.
  readonly issueType: string;

  // What the stream cannot recover without, the clause the page-reload limit's line ends on.
  readonly limitClause: string;
}

// The endings of the page navigation the monitor takes for a video it cannot play: one for a page that shows no video at all, and one for a page whose video
// exists but never becomes ready to play.
const VIDEO_NAVIGATION_ENDINGS = {

  neverReady: { ending: "videoNeverReady", issueType: "buffering", limitClause: "cannot recover without a video ready to play" },
  notFound: { ending: "videoNotFound", issueType: "video not found", limitClause: "cannot recover without video element" }
} as const satisfies Record<string, VideoNavigationEnding>;

/**
 * The per-stream hand-offs the monitor reports to its stream's owner. They are the owner's, built for this one stream, where MonitorDeps holds the process-wide
 * collaborators every monitor shares, so they travel as their own options object rather than as members of the deps.
 */
export interface MonitorCallbacks {

  /* Hands the stream's owner the ending whenever the monitor gives up on the source the stream plays, the ending naming why. The monitor stops before it hands
   * the ending, and the owner moves the stream to the channel's next source where another source could fix the ending, or ends the stream under its reason.
   */
  readonly onSourceFailed: (ending: StreamEndKind) => void;

  /* Receives the stream's first-minute observation: the size its channel delivered, learned once the first healthy minute closes, and any larger size a later
   * reading raises it to. Optional, because only a stream with a channel identity has records to keep, so a monitor given none observes nothing.
   */
  readonly onDeliveredSize?: (event: DeliveredSizeEvent) => void;

  /* Tells the stream's owner that the source the stream plays came free: a stuck-round tally that stood was cleared by a delivery window that held, whether a
   * replacement's capture or the stream's own resumed capture filled it. Optional, because only an owner that tunes ahead of a struggling source listens.
   */
  readonly onSourceRecovered?: () => void;

  /* Tells the stream's owner that the source the stream plays struggles: a failed stuck round raised the stuck-round tally short of the round that gives the
   * source up, so the owner may tune the channel's next source in the background while the source's next replacement runs. Optional, as its partner is.
   */
  readonly onSourceStruggling?: () => void;

  /* Answers a stream limit screen the tune of a page navigation met, as the stream's owner: whether the limit ends the source, which it does only while PrismCast
   * holds the stream's peers on the service, the stream's own session and another device's screen reading alike with none held. The owner learns the limit it
   * ends the source on. Optional, because only an owner of the stream's sources answers it, so a monitor given none fails such a navigation as any other.
   */
  readonly onStreamLimit?: () => boolean;

  /* Replaces the stream's tab with a fresh page and capture. When none is supplied, or the browser is marked as unable to start captures, a tab that stays
   * unresponsive past the timeout threshold gives up on the source, an ending that ends the stream, because nothing else can recover it.
   */
  readonly onTabReplacement?: () => Promise<Nullable<TabReplacementResult>>;

  /* Whether the replacement closes the stream's tab before it tunes the fresh one, which a service holding one stream needs. Such a replacement ends whatever
   * the outgoing tab was still playing, so a trigger whose stream is playing takes none, and its release disposes the stream's capture before every tune, so the
   * failed-replacement net reads this to end a stream whose round failed, whether or not the outgoing tab closed.
   */
  readonly replacementClosesFirst?: boolean;
}

/**
 * Whether a tick's reading may be judged as the size the source delivers: playback progressing, not paused, errored or ended, outside the recovery grace window,
 * and with non-zero intrinsic dimensions. A reading outside those conditions describes a player that is stalled, recovering or not yet sized, so the resolution
 * peak and the first-minute observation, which each read sizes, take only what passes here.
 * @param options - The tick's reading and the facts about it the gate weighs.
 * @param options.isProgressing - Whether the video advanced since the previous tick.
 * @param options.state - The tick's video state.
 * @param options.withinRecoveryGrace - Whether the monitor is inside the post-recovery grace window.
 * @returns True when the reading may be judged.
 */
function isGatedResolutionReading({ isProgressing, state, withinRecoveryGrace }: { isProgressing: boolean; state: VideoState; withinRecoveryGrace: boolean }): boolean {

  return isProgressing && !state.paused && !state.error && !state.ended && !withinRecoveryGrace && (state.videoWidth !== 0) && (state.videoHeight !== 0);
}

/**
 * Releases what a native relay left on a stream's entry once a capture has taken the stream over, a native fallback's replacement or a switch to another source
 * spliced in where the relay stood, so every capture that takes a relay's place answers its end with the one release.
 *
 * The relay's separate audio state clears, so the HLS handler serves the capture segmenter's variant playlist rather than a master playlist whose audio and video
 * variants point at segments nothing updates. Its initialization segments are released, because they belong to a source the stream has left and the
 * memory report reads their byte counter with no mode gate. The probe cache for the channel clears, so the channel's next tune does not attempt native streaming
 * again. The nativeContainer label needs no reset, since it lives on the native identity the entry has left.
 *
 * The identity is then labeled with the codec the entry carries, the decision the capture was established in, and with the acceleration of the encoder that
 * capture resolved. The splice carried forward the label the outgoing identity held, which here is the pending shape a fallback's pre-flip installed, and before
 * that the label read off the service's manifest, a feed the stream has left. This is the one sanctioned within-variant spread: the capture session
 * and the page the splice installed are left exactly as they are.
 * @param entry - The stream's registry entry, holding the capture that took the stream over.
 */
export function releaseRelayState(entry: StreamRegistryEntry): void {

  entry.hls.hasAudio = false;
  entry.hls.audioPlaylist = "";
  entry.hls.audioSegments.clear();
  entry.hls.audioSegmentBytes = 0;
  entry.hls.videoPlaylist = "";

  clearNativeInitState(entry.id);
  clearProbeCache(entry.info.storeKey);

  if(isCaptureIdentity(entry)) {

    entry.identity = { ...entry.identity, captureCodec: captureCodecName(entry.codec), hardwareAccelerated: entry.identity.captureSession?.encoder.hardware ?? false };
  }
}

/**
 * Monitors video playback health and attempts escalating recovery when issues are detected. This function runs on an interval, checking video state and triggering
 * increasingly aggressive recovery actions when playback stalls, pauses, or errors occur.
 *
 * The monitor includes a circuit breaker that gives up on the source the stream plays after a configurable number of consecutive failures within a time window,
 * handing the stream's owner that ending. This prevents endless recovery attempts on fundamentally broken sources.
 *
 * Tab replacement recovery: When the browser tab becomes unresponsive (3+ consecutive evaluate timeouts), the monitor triggers tab replacement via the
 * onTabReplacement callback. On a service that declares it holds one stream, the stuck tab is closed before the fresh one tunes, and a round that fails gives up
 * on the source. On every other service, a fresh tab with its own capture tunes while the hung one keeps serving, then is swapped in, and the stream continues. This is
 * more reliable than page.goto-based recovery because a hung tab may not respond to navigation commands.
 *
 * The first-minute observation: a capture stream given an onDeliveredSize callback reports the largest size its first healthy minute delivered once that minute
 * closes with no recovery begun inside it, and every larger size a later reading shows after that.
 *
 * The struggling source: a failed stuck round that leaves the source short of its end tells the owner the source struggles, a delivery window that clears a
 * standing tally tells it the source recovered, and the handle answers whether such a window is open. While the owner holds a ready tab of the channel's next
 * source beside the stream, the hold's freeze check reads the open window's latest segment against HELD_TAB_FREEZE_SEGMENTS of the stream's own segment
 * duration and answers the source's freeze, the staleness check starting no replacement meanwhile.
 *
 * A tick acts only while the stream's entry holds no page or holds the page this monitor watches, so the monitor of a tab the owner holds beside the stream
 * reports and recovers nothing until the stream moves to that tab.
 *
 * A stream limit screen a recovery meets: a limit the replacement handler learned ends its round with no retry, a resolution round's stream playing on as at an
 * exhausted round and every other round giving up on the source with the limit's ending, while a page navigation's limit gives up on the source only when the
 * owner's answer says it ends the source, and otherwise fails the navigation as any failed navigation does.
 *
 * The fullscreen correction: on a profile whose sequence requests the video's fullscreen, the monitor restores the fullscreen chain that sequence set up when a
 * site takes it or it drops out, at once on the page's own fullscreen change and on the steady ticks as the backstop, each episode's later attempts waiting on a
 * back-off that slows to about one a minute.
 *
 * The returned cleanup function should be called when the stream ends to stop monitoring and release resources.
 *
 * @param page - The Puppeteer page object.
 * @param context - The frame or page containing the video element.
 * @param profile - The site profile for behavior configuration.
 * @param url - The URL of the stream, needed for page reload recovery.
 * @param streamId - A concise identifier for the stream, used in log messages.
 * @param streamInfo - Stream metadata for status updates.
 * @param callbacks - The stream owner's hand-offs: the ending that gives up on the source, the optional delivered-size recorder, the optional word that the source
 *                    struggles or recovered, the optional answer to a page navigation's limit screen, and the optional tab replacement.
 * @param deps - The injected browser-boundary collaborators; defaults to defaultMonitorDeps. Threaded so a test drives the ladder's availability decision, the
 *               window sync and the fullscreen correction without a live Chrome.
 * @returns A MonitorHandle exposing the live recovery metrics (getMetrics), whether a delivery window that clears the stuck-round tally is open
 *          (deliveryWindowOpen), the held tab's freeze check (holdReadyTab), and a self-contained dispose that stops the monitor's polling interval and removes
 *          its enrollment in the page's fullscreen watch.
 */
export function monitorPlaybackHealth(
  page: Page,
  context: Frame | Page,
  profile: ResolvedSiteProfile,
  url: string,
  streamId: string,
  streamInfo: MonitorStreamInfo,
  callbacks: MonitorCallbacks,
  deps: MonitorDeps = defaultMonitorDeps
): MonitorHandle {

  const { onDeliveredSize, onSourceFailed, onSourceRecovered, onSourceStruggling, onStreamLimit, onTabReplacement, replacementClosesFirst = false } = callbacks;

  /* Monitor state. These track the video's behavior over time and control recovery decisions. Mutable variables are organized into typed state objects by subsystem
   * (recovery, segments, native health, resolution) to clarify ownership and interaction boundaries. Variables that don't belong to a specific subsystem remain as
   * standalone declarations.
   */

  // The current page reference. This can change after tab replacement recovery, when the old tab is closed and a new one is created. We use a mutable variable so we
  // can update the reference after replacement.
  let currentPage = page;

  // Whether the current page's renderer crashed, which the dead-recording check names as the death ahead of the ended recording and the closed tab the crash's close
  // leaves. The crash's handler sets it, and the swap or a refused close clears it.
  let rendererCrashed = false;

  /* How many ticks pass between capture-surface re-affirmations, and the count of ticks since this stream's monitor started. Thirty ticks is about a minute at the
   * default cadence, which is the resolution the catch-all is aiming for: fast enough that no disturbance survives long in a recording, slow enough that the
   * command costs nothing measurable next to the health reads the same tick performs. The count is also the timeline the fullscreen correction's back-off, an
   * episode's hold and the page metrics read are measured on, so each pauses with the ticks while a recovery runs.
   */
  const SURFACE_REAFFIRM_TICK_INTERVAL = 30;

  let reaffirmTickCounter = 0;

  /* A minute of ticks at this stream's own cadence, read once from the stream's settings. The fullscreen correction's back-off caps at it, an episode holds for
   * it before it closes, and the reinforcement counts it as its stuck onset, so each is about a minute at any monitor interval rather than a fixed count of ticks
   * whose length the interval sets.
   */
  const MINUTE_OF_TICKS = Math.ceil(60000 / streamInfo.settings.monitorInterval);

  // Five minutes of ticks at this stream's own cadence, the interval between reads of the stream page's object heap and metrics.
  const PAGE_METRICS_TICK_INTERVAL = Math.ceil(300000 / streamInfo.settings.monitorInterval);

  // The bytes in the binary megabyte the page metrics line states the heap in, the unit it prints as MB.
  const BYTES_PER_MEGABYTE = 1048576;

  // A byte count as the page metrics line and the object heap warning state it.
  const formatMegabytes = (bytes: number): string => (bytes / BYTES_PER_MEGABYTE).toFixed(1) + " MB";

  /* The used size of a stream page's object heap at which the monitor warns. That heap holds the objects the browser's own garbage collector keeps, which the page
   * metrics' JavaScript heap does not count. A healthy page stays far under this size, and a page losing memory to a request loop passes it long before its renderer
   * crashes (measured 2026-11-03). The read covers the renderer of the page's top frame, so objects in a cross-origin frame's renderer go unread.
   */
  const PAGE_OBJECT_HEAP_WARNING_BYTES = 512 * BYTES_PER_MEGABYTE;

  // The page the object heap warning last fired for, so each page warns once and the fresh page a replacement brings can warn again. Page identity says all of that,
  // so nothing resets it.
  let objectHeapWarnedPage: Nullable<Page> = null;

  // How long a stuck warning waits to repeat while its problem lasts, the correction's and the reinforcement's alike, so a problem that lasts is still reported
  // without a warning on every capped attempt.
  const STUCK_WARNING_REPEAT_MS = 900000;

  /* The fullscreen correction's dispatch: idle, a correction running, or a correction running with a fullscreen change heard during it, which earns one re-run
   * once it ends. Written only by correctFullscreen and its dispatch's finally.
   */
  let fullscreenDispatch: "idle" | "rerun" | "running" = "idle";

  // The fullscreen episode in progress, or null while no lost fullscreen is being answered.
  let fullscreenEpisode: Nullable<FullscreenEpisode> = null;

  // The remover of this monitor's enrollment in its page's fullscreen watch, or null while nothing is enrolled.
  let removeFullscreenWatch: Nullable<() => void> = null;

  // The video's currentTime from the previous check. Used to detect whether the video is progressing. Null on first check since we have no previous value.
  let lastTime: Nullable<number> = null;

  /* Timestamp when buffering started, or null if not currently buffering. Used to apply the buffering grace period - we don't trigger recovery for buffering until
   * it exceeds BUFFERING_GRACE_PERIOD - and to time an episode in which a video exists but none is ready to play, which navigates the page once it has lasted
   * the buffering grace and the gentle rungs' graces together. A tick that reads a video that is not buffering clears it, and so do a re-search that validates a
   * video, a tick that finds the stream native, the page navigation for a video the monitor cannot play once its stop check has passed, and every reset that
   * gives the stream a fresh start, while a tick that finds no video at all leaves it, so a page that loses its video for a tick does not restart the episode.
   */
  let bufferingStartTime: Nullable<number> = null;

  // Timestamps of recent page reloads within the PAGE_RELOAD_WINDOW. Used to enforce MAX_PAGE_RELOADS limit. Old entries are pruned on each check.
  let pageReloadTimestamps: number[] = [];

  // Counter for consecutive page navigation failures. If navigation fails twice in a row, we fall back to source reload (level 2) instead. This prevents getting
  // stuck in a loop when navigation itself is the problem.
  let consecutiveNavigationFailures = 0;

  /* Graduated fullscreen reinforcement counter. Counts consecutive ticks where verifyFullscreen() returns false. On tick 1 we apply basic CSS styles (sufficient
   * for well-behaved sites like Hulu). On tick 2+ we escalate to !important priority to override sites that actively fight style changes, and from the stuck
   * onset, a minute of ticks, the reinforcement warns. Reset to 0 when the video fills the viewport again, and by resetRecoveryCounters.
   */
  let fullscreenReapplyCount = 0;

  // The clock instant of the reinforcement's last stuck warning, or null while none stands. Every reading of the video filling the viewport clears it, while
  // resetRecoveryCounters leaves it, so a problem that lasts across a recovery still warns only every STUCK_WARNING_REPEAT_MS.
  let fullscreenReapplyWarnedAt: Nullable<number> = null;

  // The stopped marker. stopMonitoring raises it together with disposing the interval, and in-flight awaits read it so they apply nothing once the monitor has
  // stopped.
  let intervalCleared = false;

  /* Serialization flag for the tick body. The interval fires on its schedule whether or not the previous tick's async body has settled, so without this a single
   * slow evaluate - bounded only by the evaluate timeout, seven and a half intervals long at the default cadence - stacks concurrent bodies that each mutate the
   * shared counters and can each independently reach a recovery decision. With it, one dispatched tick body is the most that can be in flight.
   *
   * The scope is exactly that: the dispatched body. A native-mode recovery is launched fire-and-forget from inside a tick and outlives the body that started it,
   * and recoveryState.inProgress is the guard covering that window - which is why every native recovery entry point raises that flag synchronously before its
   * first await, and why a future native recovery path must do the same or it runs under neither guard.
   */
  let tickInProgress = false;

  // Whether the tick has returned at its held-off gate, the stream's entry holding a page other than this monitor's, since the monitor last acted. The held-off
  // gate sets it, and the first tick past the gate clears it.
  let heldOff = false;

  // The current video context (page or frame). This can change after a page navigation recovery, when we need to find the new video context.
  let currentContext: Frame | Page = context;

  // Circuit breaker state. Tracks total failures within a time window and trips (terminates the stream) when too many failures occur.
  const circuitBreaker: CircuitBreakerState = { firstFailureTime: null, totalFailureCount: 0 };

  /* The stuck-round tally: how many counted tab replacement rounds have failed since the tab last came free, each on a page still open, and the delivery window
   * from the segment index the latest one ended at. A round fails when its attempts exhaust, or when its replacement's capture has not kept delivering by the
   * time the next replacement begins. The stream reports an error while the tally stands and ends at STUCK_ROUNDS_TO_END. The tally clears once a capture keeps
   * delivering past the index recorded, the window holding whether a replacement's capture or the stream's own resumed one fills it, and never on the
   * sustained-healthy stretch that clears the breaker, because a stalled capture under a page whose video keeps playing reads healthy on every tick and would
   * clear the tally the stall's own round raised.
   */
  const stuckRounds: { count: number; window: DeliveryWindow } = { count: 0, window: { phase: "waiting", startIndex: 0 } };

  /* The last tab replacement while its fresh capture has not kept delivering: the delivery window from the segment index the capture's segmenter started at, and
   * the round its trigger began. A replacement recovers the stream once that window holds, and a replacement that begins, or a death the monitor answers,
   * before then finds this one's round failed. Null while no replacement awaits its window.
   */
  let undeliveredReplacement: Nullable<{ readonly round: TabReplacementRound; readonly window: DeliveryWindow }> = null;

  /* The held tab's freeze check while the owner holds a ready tab of the channel's next source beside the stream: the answer that moves the stream to the held tab,
   * or null while no tab is held. Every reading of an open delivery window reads it, and the reading that finds the window's latest segment older than the freeze
   * bound clears it and calls the answer, so the answer runs once. The hold's disposal clears it, and so does the monitor's stop.
   */
  let heldTabFreeze: Nullable<{ readonly answer: () => void }> = null;

  // Counter for consecutive "video not found" occurrences. We apply a grace period before triggering recovery to handle momentary context invalidation or readyState
  // fluctuations. Reset to 0 when video is found.
  let videoNotFoundCount = 0;

  /* Counter for consecutive evaluate timeouts. When the browser tab becomes unresponsive, evaluate() calls time out instead of returning data. The counter drives
   * two things: the three-strike threshold that triggers tab replacement recovery (when the callback is provided), and the timeout the next state read is issued
   * with - any non-zero value arms the short confirmation probe below. Reset to 0 on a successful getVideoState() and on every other piece of direct evidence
   * that the tab answers evaluates.
   */
  let consecutiveTimeouts = 0;

  /* Evaluate bound for a state read issued while a timeout streak is open. One full-length timeout is what detects a hung tab; the reads that follow only have
   * to tell a still-hung tab from a responsive one, and a tab that answers at all answers well inside this. At the default cadence three strikes then accumulate
   * in roughly twenty seconds - one full timeout to detect, two short probes to confirm - rather than three full timeouts.
   *
   * The bound is fixed rather than derived from the operator's monitor interval: how quickly a tab must answer to count as alive is a property of the tab, not of
   * how often we poll it, and the wall-clock to replacement scales with the chosen interval either way.
   */
  const UNRESPONSIVE_PROBE_TIMEOUT = 2000;

  // Last known video state for status reporting.
  let lastVideoState: Nullable<VideoState> = null;

  // Recovery metrics tracked throughout the stream's lifetime, the stream's own when it moved here from another source.
  const metrics = streamInfo.metrics ?? createRecoveryMetrics();

  // Last issue tracking for UI display. Stores what triggered recovery and when, so users can see stream history.
  let lastIssueType: Nullable<string> = null;
  let lastIssueTime: Nullable<number> = null;

  // Recovery grace periods in milliseconds, indexed by recovery level (L0 = no recovery, L1 = play/unmute, L2 = source reload, L3 = page reload). After a recovery
  // action we wait this long before checking for new issues to give the action time to take effect. L1 is a quick action. L2 and L3 need more time for
  // rebuffering or navigation to complete.
  const recoveryGracePeriods: readonly [number, number, number, number] = [ 0, 3000, 10000, 10000 ];

  // Segment stall timeout (10 seconds). After L2/L3 recovery completes, if no new segments are produced within this window, the capture pipeline is considered
  // dead and we escalate directly to tab replacement. This catches the case where recovery reports success but the capture's encoders have silently died.
  const SEGMENT_STALL_TIMEOUT = 10000;

  // Segment staleness timeout. When no new segments have been produced for this duration, the capture pipeline is considered dead even though the video element may
  // appear healthy. This catches the case where the capture's encoders silently stop emitting data without raising an error - the input stream stays "open" but no
  // data events fire. A fragment arrives once per keyframe interval, which is the segment duration, so the 20-second threshold is twice the longest interval the
  // segment duration setting admits, which keeps normal delivery from reading as stale.
  const SEGMENT_STALENESS_TIMEOUT = 20000;

  // How long a delivery window's latest segment may stand before the held tab's freeze check reads the source as frozen: HELD_TAB_FREEZE_SEGMENTS of the stream's
  // own segment duration, which its settings carry in seconds, or the staleness timeout when that is sooner.
  const HELD_TAB_FREEZE_MS = Math.min(HELD_TAB_FREEZE_SEGMENTS * streamInfo.settings.segmentDuration * 1000, SEGMENT_STALENESS_TIMEOUT);

  // Resolution degradation detection. When the video element's intrinsic resolution falls well below the best the stream has delivered, the service's ABR is stuck
  // on a low rendition. The threshold is a fraction of that best reading by pixel area. The field's stuck renditions read 3 to 11 percent of their peaks - 320x180
  // and 416x234 against peaks from 1280x720 to 1920x1080 - while the one-rung downshift an adaptive player paces on its own reads 28 percent (1024x576 against
  // 1920x1080) and 41 (against 1600x900) and heals on its own, as a live read of CNN's player showed with no frame dropped. A quarter sits between the two:
  // every stuck rendition on record fails it, a one-rung dip passes it, and a source whose best is 720p is never judged against a surface it cannot fill. Each
  // recovery this detector drives is a capture restart, so the line is drawn where the picture has collapsed, not merely shrunk.
  const RESOLUTION_RATIO_THRESHOLD = 1 / 4;

  // Grace period in milliseconds after stream start and after each recovery action. Gives ABR time to ramp up before flagging degradation.
  const RESOLUTION_GRACE_PERIOD = 30000;

  /* How long a degraded picture must go without climbing before the ladder takes a step, measured in readings at this stream's own monitor interval. A run
   * counts from its first reading, and a reading larger than every earlier one in the run starts the count again, so a step is taken only for a picture that
   * has stopped climbing. An adaptive player climbs out of a low rendition on its own, a rung at a time and often minutes apart, and a page navigation sends it
   * back to its opening rendition, so a step taken while the picture is still climbing costs the recording a discontinuity to restart a climb the player was
   * already making. A climb is judged against the run's largest reading rather than the one before it, so a picture wavering among low renditions cannot
   * hold the ladder off past this period. Every step of the ladder waits out the same period.
   */
  const RESOLUTION_NO_CLIMB_PERIOD = 300000;

  // Fixed margin in milliseconds before the maxContinuousPlayback limit at which a proactive reload is triggered. Two minutes provides enough time for page
  // navigation and video reinitialization to complete before the site enforces its cutoff.
  const PROACTIVE_RELOAD_MARGIN_MS = 120000;

  // Timestamp of the most recent full page navigation. Used to calculate elapsed continuous playback for proactive reload when maxContinuousPlayback is configured.
  // Initialized to the clock's reading because the monitor starts immediately after stream setup establishes playback, meaning a page load just completed. Reset
  // after any successful page navigation recovery or tab replacement, but NOT after source reloads (L2) which preserve the page's JavaScript context.
  let lastPageNavigationTime = deps.clock.now();

  // Pre-compute the selector type string for video element selection. This is passed to evaluate() calls.
  const selectorType = buildVideoSelectorType(profile);

  // Capture stream context for re-establishing on each interval tick. AsyncLocalStorage context is lost when entering the callback timer. The show name
  // resolver is lazy - it reads from the live show name cache at log time, so messages always reflect the current program even as shows change mid-stream.
  const streamContext = {

    channelName: streamInfo.channelName ?? undefined,
    showNameResolver: (): string => getShowName(streamInfo.numericStreamId),
    streamId,
    url
  };

  // Recovery state. Tracks escalation level, failure counters, and recovery lifecycle flags that control the decision to trigger recovery and which method to use.
  const recoveryState: RecoveryState = {

    escalationLevel: 0,
    graceUntil: 0,
    inProgress: false,
    lastDisruptionAt: null,
    lastRecoveryTime: 0,
    pauseCount: 0,
    sourceReloadAttempted: false,
    stallCount: 0,
    totalAttempts: 0
  };

  /* Whether the ladder can offer tab replacement at this moment. The handler builds the replacement before it disposes anything, and a browser marked as unable
   * to start captures refuses the fresh capture at its acquisition - so on a marked browser an attempt can only fail, the ladder treats replacement as unavailable,
   * and every decline site keeps the behavior it already has for a stream that was given no handler. The mark is read on each decision rather than captured once,
   * because it can land at any point in a stream's life.
   */
  const canReplaceTab = (): boolean => (onTabReplacement !== undefined) && (deps.getCaptureImpairment() === null);

  // The reason a replacement cannot proceed, put into words in one place so every message that has to explain a decline says the same thing.
  const tabReplacementUnavailableReason = (): string => (onTabReplacement ? "the browser can no longer start captures" : "no tab replacement handler");

  // Segment production state. Tracks post-recovery segment verification and continuous segment staleness monitoring. After L2/L3 recovery, we verify segments are
  // actually being produced. Independently, we watch the segment index on every tick to detect spontaneous capture pipeline death (a dead pipeline stops
  // producing segments while the video element appears healthy).
  const segmentState: SegmentState = {

    lastCheckedIndex: 0,
    lastSegmentAdvanceTime: deps.clock.now(),
    preRecoveryIndex: null,
    productionStalled: false,
    seenSegmenter: null,
    waitStartTime: null
  };

  // Native stream health state. Only used when the stream is in native mode. Tracks segment delivery health to detect stalled streams where the service's manifest
  // stops advancing or segments stop arriving. Native recovery uses recoveryState.inProgress rather than a separate flag, since the interval callback already checks
  // that flag before dispatching to either the native or capture-mode health check path.
  const nativeHealthState: NativeHealthState = {

    issueTime: null,
    issueType: null,
    lastCheckedSegmentIndex: 0,
    lastSegmentAdvanceTime: deps.clock.now(),
    recoveryAttempts: 0
  };

  // Resolution degradation monitoring. Separate from the recovery escalation (L1-L3 plus tab replacement) which handles broken playback. Resolution degradation is a
  // quality issue - the stream works but at lower than the best it has delivered. Uses its own tracking and two-step escalation: page reload, then tab replacement,
  // each step and the acceptance after them waiting until the degraded picture has gone RESOLUTION_NO_CLIMB_PERIOD without climbing.
  const resolutionState: ResolutionState = {

    consecutiveDegradedReadings: 0,
    deferredUntil: 0,
    degradedReading: null,
    graceEnd: deps.clock.now() + RESOLUTION_GRACE_PERIOD,
    peak: null,
    readingsSinceClimb: 0,
    recoveryAttempt: 0,
    runBest: null
  };

  /* The first-minute observation, folded through observeDeliveredSize in recovery.ts on every capture tick that gets past the resolution check. It is separate
   * from the resolution state and no recovery reset touches it: the window measures what the channel delivers from the stream's first gated reading on, and a
   * recovery inside it disqualifies the observation rather than restarting it.
   */
  let deliveredSizeObservation: DeliveredSizeObservation = { phase: "pending" };

  // How long the current degradation has lasted, as prose: the consecutive degraded readings times this stream's own monitor interval. The figure is a lower
  // bound when a tick is skipped while a read is still outstanding, because a skipped tick takes no reading.
  const degradedFor = (): string => formatProseDuration(resolutionState.consecutiveDegradedReadings * streamInfo.settings.monitorInterval);

  // The readings RESOLUTION_NO_CLIMB_PERIOD spans at this stream's own monitor interval, rounded up so the wait never falls short of the period.
  const noClimbReadings = Math.ceil(RESOLUTION_NO_CLIMB_PERIOD / streamInfo.settings.monitorInterval);

  /**
   * Checks segment delivery health for native streams. Detects stalled streams by comparing the proxy's segment index and last segment timestamp against thresholds.
   * Recovery escalates through these levels:
   *
   * - L1: Re-fetch manifest (handled by the proxy's internal retry loop - consecutive failures up to the threshold)
   * - L2: Reload page for fresh tokens (same mechanism as proactive token refresh, but triggered by segment staleness)
   * - L3: Fall back to capture mode via tab replacement (stops native proxy, creates fresh page with capture pipeline)
   *
   * Note: The `recoveryState.inProgress` guard at the top of the interval callback prevents re-entry during async L2/L3 recovery. The native path does not need its
   * own guard - it reuses the shared flag.
   *
   * @param entry - The stream registry entry for the native stream.
   */
  function checkNativeStreamHealth(entry: StreamRegistryEntry): void {

    // The narrow happens here rather than being inherited from the tick's dispatch: a narrowing does not cross a function call, and the entry's identity can be
    // replaced by a fallback that ran between the dispatch and this frame. A stream that is no longer native has nothing here to check.
    const identity = entry.identity;

    if(identity.mode !== "native") {

      emitStatusUpdate();

      return;
    }

    const proxy = identity.nativeProxy;
    const now = deps.clock.now();
    const currentSegmentIndex = proxy.getSegmentIndex();
    const lastSegmentTime = proxy.getLastSegmentTime();
    const targetDuration = proxy.getTargetDuration();
    const consecutiveErrors = proxy.getConsecutiveErrors();
    const storeKey = entry.info.storeKey;

    // Fast path: if the proxy hit its error threshold and stopped itself, trigger L3 fallback immediately. This avoids waiting for the staleness threshold when hard
    // errors (HTTP 403, network failures) have already been detected by the proxy's internal retry loop.
    if(proxy.hasErrored()) {

      nativeHealthState.issueType = "proxy error";
      nativeHealthState.issueTime = now;

      if(deferFallbackInsideGrace(entry, identity)) {

        return;
      }

      LOG.debug("native:monitor", "Native proxy errored for %s. Initiating capture fallback.", storeKey);

      // The caller establishes the stream context for this interval tick, so the fire-and-forget recovery promise inherits it across its async continuations.
      void executeNativeL3Fallback(entry);

      return;
    }

    // Check if new segments have been produced since the last tick.
    if(currentSegmentIndex > nativeHealthState.lastCheckedSegmentIndex) {

      nativeHealthState.lastCheckedSegmentIndex = currentSegmentIndex;
      nativeHealthState.lastSegmentAdvanceTime = now;

      // Clear any previous issue tracking when segments are flowing.
      if(nativeHealthState.issueType) {

        nativeHealthState.issueType = null;
        nativeHealthState.issueTime = null;
        nativeHealthState.recoveryAttempts = 0;

        LOG.debug("native:monitor", "Native stream healthy for %s. Segments advancing (index %s).", storeKey, currentSegmentIndex);
      }
    }

    // Calculate staleness: time since the last new segment was produced.
    const stalenessMs = now - nativeHealthState.lastSegmentAdvanceTime;

    // Classify health and the warranted escalation via the pure classifyNativeSegmentHealth core in recovery.ts. The shell below owns the side effects the core
    // leaves out: issue-timestamp recording, diagnostic logging, and firing the returned recovery action.
    const decision = classifyNativeSegmentHealth({

      consecutiveErrors,
      lastSegmentTime,
      recoveryAttempts: nativeHealthState.recoveryAttempts,
      stalenessMs,
      targetDurationMs: targetDuration * 1000
    });

    /* Advance the recorded issue through the pure rule in recovery.ts: an unchanged cause keeps its original start time across ticks, and a changed cause takes
     * both the new label and a fresh stamp. A stream that degrades from fetch errors into a segment stall therefore reports the stall it is actually in.
     */
    const issueRecord = nextNativeIssueRecord(nativeHealthState, decision.issueType, now);

    nativeHealthState.issueTime = issueRecord.issueTime;
    nativeHealthState.issueType = issueRecord.issueType;

    const staleSec = Math.round(stalenessMs / 1000);

    // Diagnostic logging mirrors the classification. The staleness threshold reported is 2x the target duration in seconds.
    if(decision.health === "recovering") {

      LOG.debug("native:monitor", "Native stream recovering for %s. Consecutive errors: %s.", storeKey, consecutiveErrors);
    } else if(decision.health === "stalled") {

      LOG.debug("native:monitor", "Native stream stalled for %s. No new segments in %ss (threshold: %ss).", storeKey, staleSec, Math.round(targetDuration * 2));
    }

    // L2: at 4x target duration on the first attempt, reload the page for fresh tokens - recovering from auth expiry where the manifest URL is still valid but
    // segment URLs are rejected. The proxy continues serving cached segments during the reload.
    if(decision.action === "l2") {

      LOG.warn("Native stream stalled for %s. No new segments in %ss. Attempting recovery.", storeKey, staleSec);

      nativeHealthState.recoveryAttempts++;

      // The caller establishes the stream context for this interval tick, so the fire-and-forget recovery promise inherits it across its async continuations.
      void executeNativeL2Recovery(entry);

      return;
    }

    // L3: at 4x target duration once an L2 attempt has already been made and the stall persists, fall back to capture mode via tab replacement.
    if(decision.action === "l3") {

      if(deferFallbackInsideGrace(entry, identity)) {

        return;
      }

      LOG.warn("Falling back to capture mode for %s: native streaming stalled after recovery attempt.", storeKey);

      // The caller establishes the stream context for this interval tick, so the fire-and-forget recovery promise inherits it across its async continuations.
      void executeNativeL3Fallback(entry);

      return;
    }

    emitNativeStatus(entry, identity, decision.health);
  }

  /**
   * Holds a native capture fallback at the decision site while the recovery grace window is open, reporting the stream as recovering instead of entering the
   * fallback cycle. Every native trigger - a relay that stopped itself on its error threshold, a stall the ladder has escalated to its last rung - describes a
   * condition that holds on every tick once it is true. Without this read the whole cycle - the mode pre-flip, the attempt, the revert, the window sync, the
   * warning - would run on every tick inside a window every other trigger is respecting. Nothing is lost by waiting, since neither condition is curing itself in
   * the meantime, and the status still goes out so the display keeps advancing. The replacement primitive's own entry gate stays the guarantee beneath this: a
   * gate here can be forgotten, that one cannot be bypassed.
   *
   * The status is recovering for every trigger, because a fallback being held is a recovery in progress from the display's point of view.
   *
   * @param entry - The stream registry entry.
   * @param identity - The stream's native identity, narrowed by the caller.
   * @returns True when the fallback was held, which is the caller's signal to return without entering it.
   */
  function deferFallbackInsideGrace(entry: StreamRegistryEntry, identity: NativeStreamIdentity): boolean {

    if(!isWithinRecoveryGrace()) {

      return false;
    }

    LOG.debug("native:monitor", "Capture fallback for %s waits for the recovery grace window to close.", entry.info.storeKey);

    emitNativeStatus(entry, identity, "recovering");

    return true;
  }

  /**
   * Emits a status update with native-specific health classification. Populates meaningful fields (health, issue tracking, memory, clients) and zeroes video-specific
   * fields that are not applicable to native streams.
   *
   * @param entry - The stream registry entry.
   * @param identity - The stream's native identity, narrowed by the caller so the manifest quality members are read without a second mode test.
   * @param health - The health status to report.
   */
  function emitNativeStatus(entry: StreamRegistryEntry, identity: NativeStreamIdentity, health: StreamHealthStatus): void {

    if(intervalCleared) {

      return;
    }

    const now = deps.clock.now();
    const memoryBytes = getStreamMemoryUsage(entry).total;
    const channelKey = entry.info.storeKey;
    const clientSummary = getClientSummary(streamInfo.numericStreamId, now);

    // Native streams have no recovery ladder, so we reuse escalationLevel purely as a UI severity encoding rather than as a recovery-level index: healthy maps to 0,
    // stalled to 1, and recovering to 2. The intended ordering is stalled < recovering because an actively-recovering stream warrants a stronger visual signal than one
    // that has merely stalled.
    const escalation = (health === "stalled") ? 1 : ((health === "recovering") ? 2 : 0);

    const status: StreamStatus = {

      bufferingDuration: null,
      captureBitrate: null,
      captureBitrateMode: null,
      captureCodec: identity.captureCodec,
      captureFrameRate: null,
      captureResolution: null,
      captureSurfaceReason: null,
      channel: streamInfo.channelName,
      clientCount: clientSummary.total,
      clients: clientSummary.clients,
      currentTime: 0,
      duration: Math.round((now - streamInfo.startTime) / 1000),
      escalationLevel: escalation,
      hardwareAccelerated: isHardwareAccelerated(entry),
      health,
      id: streamInfo.numericStreamId,
      lastIssueTime: nativeHealthState.issueTime,
      lastIssueType: nativeHealthState.issueType,
      lastRecoveryTime: null,
      logoUrl: channelKey ? (getChannelLogo(channelKey) ?? "") : "",
      memoryBytes,
      nativeBandwidth: identity.nativeBandwidth,
      nativeResolution: identity.nativeResolution,
      networkState: 0,
      pageReloadsInWindow: 0,
      readyState: 0,
      recoveryAttempts: nativeHealthState.recoveryAttempts,
      serviceName: streamInfo.serviceName,
      showName: getShowName(streamInfo.numericStreamId),
      sourceAttempts: projectSourceAttempts(entry.sourceAttempts),
      sourceFrameRate: null,
      sourceResolution: null,
      startTime: new Date(streamInfo.startTime).toISOString(),
      streamingMode: identity.mode,
      url
    };

    emitStreamHealthChanged(status);
  }

  /**
   * L2 recovery for native streams: reloads the page to get fresh authentication tokens and re-intercepts the manifest. Delegates to the shared refreshNativeManifest
   * helper in the coordinator module, which handles interceptor installation, navigation, probing, isStopped() guards, and proxy updates.
   *
   * @param entry - The stream registry entry.
   */
  async function executeNativeL2Recovery(entry: StreamRegistryEntry): Promise<void> {

    // The narrow is taken fresh here, not inherited from the caller: this runs as a fire-and-forget continuation, and a stream that has since fallen back to
    // capture has no manifest left to refresh.
    const identity = entry.identity;

    if((identity.mode !== "native") || identity.nativeProxy.isStopped()) {

      return;
    }

    const proxy = identity.nativeProxy;

    /* The refresh probes under the identity the tune established, which the entry holds. It is null only for a pending entry whose setup has not filled it in,
     * and a stream with a running native proxy is past that point - so this answers a window that recovery does not reach rather than papering over one.
     * Declining is the answer either way: an identity assembled here would stamp a binding this frame cannot see, and the stall escalates to L3.
     */
    const probeIdentity = entry.probeIdentity;

    if(!probeIdentity) {

      LOG.debug("native:monitor", "Skipping L2 recovery for %s: the stream has no probe-cache identity yet.", entry.info.storeKey);

      return;
    }

    // The refresh's page-reload strategy re-establishes the channel through the capability the stream's setup built. Every write that produces a native identity
    // supplies it, which the type states, so this frame reads it rather than testing for it.
    const reestablishManifest = identity.reestablishManifest;

    beginDisruption();

    LOG.debug("native:monitor", "Starting L2 recovery (page reload) for %s.", entry.info.storeKey);

    try {

      const success = await refreshNativeManifest({

        channelName: entry.info.storeKey,
        clock: deps.clock,
        onFeedApplied: (metadata) => {

          // The registry write belongs to this layer, not to the native one: recovery already holds the entry, so a refresh that binds a different rung of the
          // service's ladder is recorded here as the stream's current quality.
          applyNativeQualityRefresh(entry, metadata);
        },
        page: currentPage,
        probeIdentity,
        proxy,
        reestablishManifest,
        streamIdStr: streamId,
        url
      });

      if(success) {

        // Reset staleness tracking so the monitor gives the refreshed stream time to produce segments.
        nativeHealthState.lastSegmentAdvanceTime = deps.clock.now();
      }
    } finally {

      recoveryState.inProgress = false;
    }
  }

  /**
   * L3 recovery for native streams: falls back to capture mode via tab replacement. Stops the native proxy, creates a fresh page with capture pipeline, and switches
   * the stream to capture mode. The existing tab replacement infrastructure handles page creation, capture initialization, segmenter creation, and registry updates.
   *
   * The relay keeps producing throughout the attempt and is stopped only on the exits that hand the stream to something else. On a stream whose replacement
   * builds before its swap, a fallback that cannot establish its capture leaves the stream as it found it rather than stranded between the relay and a
   * capture. On a service that holds one stream the replacement closes the stream's page before its tune, so a fallback that fails there ends the stream through
   * the monitor's failed-replacement net.
   *
   * If the proxy's onError fires concurrently (from the poll loop hitting its failure threshold), terminateStream runs before this async function gets a chance to
   * execute. By the time L3 runs, the stream is already terminated and executeTabReplacement reports the stop.
   *
   * @param entry - The stream registry entry.
   */
  async function executeNativeL3Fallback(entry: StreamRegistryEntry): Promise<void> {

    // The whole identity this fallback is leaving, held in one local. The narrow is taken fresh here because a narrowing does not cross a call, and the failed
    // arm restores this same object rather than reconstructing it member by member.
    const previousIdentity = entry.identity;

    if(previousIdentity.mode !== "native") {

      return;
    }

    if(!canReplaceTab()) {

      LOG.warn("Capture fallback not available for %s: %s.", entry.info.storeKey, tabReplacementUnavailableReason());
      onSourceFailed("fallbackUnavailable");

      return;
    }

    LOG.debug("native:monitor", "Starting L3 fallback (capture mode) for %s.", entry.info.storeKey);

    /* Declare capture mode before the replacement rather than after it, so for the whole attempt the entry reads as the capture being acquired. Every outcome
     * below either keeps this or reverts it, so the entry never rests on a mode it is not in.
     *
     * The proxy is deliberately left running behind that declaration. A replacement that builds before its swap tunes its capture on a new page and leaves the old
     * one untouched until the swap, so there is nothing for a polling proxy to trip over. The proxy's token-refresh timer keeps running too: a refresh landing
     * mid-window is ordinary native operation, and the registry's quality write skips it because the entry is holding a capture identity for the duration.
     */
    entry.identity = makePendingCaptureIdentity();

    // The relay's last segment is when this stream's delivery stopped. A relay that has delivered none holds no instant, so the fallback times from its own attempt.
    const lastSegmentTime = previousIdentity.nativeProxy.getLastSegmentTime();

    recordFailureStart(metrics, (lastSegmentTime > 0) ? lastSegmentTime : null);

    // Use the existing tab replacement infrastructure. It begins a disruption through beginDisruption(), which raises the in-progress flag, and lowers the flag in
    // finalizeTabReplacement. It creates a new page with capture, navigates, sets up playback, creates a segmenter, and swaps the registry entry over to the new
    // page and capture session.
    const outcome = await executeTabReplacement("native fallback to capture", { kind: "nativeFallback" });

    /* An exhaustive switch rather than a chain, so a future outcome cannot be absorbed silently into a catch-all. No rejection handling wraps the await above:
     * executeTabReplacement's attempt helper answers a handler's throw as a failed attempt, or as the round's limit when the throw is a limit the handler learned,
     * so every answer a handler gives arrives here as an outcome, through the one success path, the limit's end or the exhaustion, and only a throw from the
     * bookkeeping itself would reject. The success helper is in-memory bookkeeping, and the limit's end and the exhaustion add only reads of the monitor's own
     * collaborators and the ending each may hand through the owner's onSourceFailed: the limit's, a tripped breaker's, a round's that left nothing to serve, or
     * a stuck tab's last round's. The void dispatch from the native health check holds no catch, so a throw from any of them would reach the process's
     * unhandled-rejection handler, which logs it.
     */
    switch(outcome.outcome) {

      case "success": {

        // The handler set the page and the new capture session (with its segmenter attached) on the entry, and capture mode was declared before the replacement,
        // so what remains is the state the native path left behind.
        releaseRelayState(entry);

        LOG.info("Switched to capture mode for %s: native streaming failed.", entry.info.storeKey);

        // The monitor's next tick sees a capture identity and runs the normal video element monitoring path. The state reset from applyTabReplacementSuccess
        // (called by executeTabReplacement) already initialized all capture-mode monitor variables.
        break;
      }

      case "failed": {

        /* The replacement did not take, but the stream continues un-terminated - and because nothing was disposed before the swap, what it continues on is the
         * native relay it has been running all along. Restoring the held identity whole hands back the same live proxy. The replacement's exhaustion already
         * settled the presentation the attempt's fullscreen sequence may have restored.
         *
         * The restore is correct in both entry conditions. A proxy that is still healthy simply resumes. A proxy that had already stopped itself on its error
         * threshold re-triggers this fallback on a later tick - deliberately: the grace window throttles each cycle and the circuit breaker bounds the count, so a
         * native stream whose relay died and whose capture fallback keeps failing escalates to termination rather than resting in a silent limbo.
         */
        entry.identity = previousIdentity;

        LOG.warn("Capture fallback failed for %s: tab replacement unsuccessful.", entry.info.storeKey);

        break;
      }

      case "deferred": {

        /* The replacement was declined before it started because the previous recovery's window is still open. Nothing was attempted, so the revert is the same one
         * the failed arm performs and the narration is a breadcrumb rather than a warning.
         *
         * No live native path reaches this arm: every native trigger holds its fallback at the decision site while the window is open, and nothing runs between
         * that read and the primitive's own that could open a window. The arm stays because the outcome union is shared with the capture triggers and the switch
         * is exhaustive by design.
         */
        entry.identity = previousIdentity;

        void deps.syncWindowVisibility();

        LOG.debug("native:monitor", "Capture fallback for %s deferred inside the recovery grace window.", entry.info.storeKey);

        break;
      }

      case "stopped": {

        // The monitor stopped while the replacement was in flight, which means the stream terminated. Termination disposed what the registry held - the pending
        // capture identity, which holds nothing - so the proxy is this frame's to release.
        break;
      }

      case "terminated": {

        // The replacement's round gave up on the source synchronously, through the service's stream limit, the circuit breaker tripping or the failed-replacement
        // net, handing the stream's owner its ending while the registry held the pending identity, so the owner's next source or the stream's end takes the stream
        // and nothing else can reach the proxy.
        LOG.warn("Capture fallback failed for %s, so the stream leaves this source.", entry.info.storeKey);

        break;
      }
    }

    /* One stop site owns the whole leak matrix. The two arms that put the held identity back are the two that hand the proxy on to a stream that is still using
     * it; every other exit is the end of this proxy's life - the capture pipeline has taken over, or the stream is gone and took nothing with it - and an
     * unstopped proxy would go on polling and refreshing forever.
     */
    if((outcome.outcome !== "failed") && (outcome.outcome !== "deferred")) {

      previousIdentity.nativeProxy.stop();
    }
  }

  // Helper to mark a discontinuity in the HLS playlist after recovery events that disrupt the video source. The segmenter flushes its current fragment buffer and sets
  // a pending discontinuity flag so the next segment boundary includes an #EXT-X-DISCONTINUITY tag. This tells HLS clients to flush their decoder state.
  const markStreamDiscontinuity = (): void => {

    getStreamSegmenter(getStream(streamInfo.numericStreamId))?.markDiscontinuity();
  };

  /**
   * Computes the health status classification based on current monitor state.
   * @returns The health status classification.
   */
  function computeHealthStatus(): StreamHealthStatus {

    // The health precedence ladder is the pure deriveStreamHealth core in recovery.ts; the monitor only supplies its current recovery and playback state.
    return deriveStreamHealth({

      escalationLevel: recoveryState.escalationLevel,
      hasError: lastVideoState?.error ?? false,
      isBuffering: bufferingStartTime !== null,
      stallCount: recoveryState.stallCount,
      stuckRounds: stuckRounds.count
    });
  }

  /**
   * Emits a status update for this stream.
   */
  function emitStatusUpdate(): void {

    // Do not emit after the monitor has been stopped. An in-flight async tick can resume from an await after terminateStream() has disposed the monitor handle
    // (clearing this interval) and called emitStreamRemoved(). Without this guard, the emitStreamHealthChanged() call below would re-add the dead stream to the
    // streamStatuses Map, creating a zombie entry that persists in SSE snapshots indefinitely.
    if(intervalCleared) {

      return;
    }

    const now = deps.clock.now();

    // Get current memory usage from the stream's HLS segment buffers.
    const entry = getStream(streamInfo.numericStreamId);
    const memoryBytes = entry ? getStreamMemoryUsage(entry).total : 0;

    // Get the channel key from the registry entry for logo lookup.
    const channelKey = entry?.info.storeKey ?? "";

    // Get current client counts and type breakdown for this stream.
    const clientSummary = getClientSummary(streamInfo.numericStreamId, now);

    // An entry that is gone projects as the capture defaults, which is the same shape the flat wire carries for a stream whose setup has not filled it in yet.
    const identity = entry?.identity;
    const nativeIdentity = (identity?.mode === "native") ? identity : null;

    // The capture-only readings are null for a native entry: the entry's mode is the contract, not the builder. The capture surface is the one the entry carries,
    // the size every capture of the stream encodes at, reported with the reason it has that size; an entry that is gone has no surface to report. The video
    // bitrate is the one the stream's settings carry, reported beside the mode its capture's encoder resolved, which a pending pipeline has not answered yet.
    // The frame rates are the rate the capture encoder last reported settling on and the page's rate that decided it, which a capture whose measurement has not
    // settled has not reported.
    const captureStream = identity?.mode !== "native";
    const sourceResolution = (captureStream && lastVideoState && (lastVideoState.videoWidth > 0) && (lastVideoState.videoHeight > 0)) ?
      formatResolution(lastVideoState.videoWidth, lastVideoState.videoHeight) : null;
    const captureSurface = entry ? getCaptureSurface(entry) : null;
    const videoRate = entry ? getCaptureVideoRate(entry) : null;

    const status: StreamStatus = {

      bufferingDuration: bufferingStartTime ? Math.round((now - bufferingStartTime) / 1000) : null,
      captureBitrate: (entry && captureStream) ? entry.settings.videoBitsPerSecond : null,
      captureBitrateMode: entry ? getCaptureBitrateMode(entry) : null,
      captureCodec: identity?.captureCodec ?? null,
      captureFrameRate: videoRate?.configuredFps ?? null,
      captureResolution: captureSurface ? formatResolution(captureSurface.width, captureSurface.height) : null,
      captureSurfaceReason: captureSurface?.reason ?? null,
      channel: streamInfo.channelName,
      clientCount: clientSummary.total,
      clients: clientSummary.clients,
      currentTime: lastVideoState?.time ?? 0,
      duration: Math.round((now - streamInfo.startTime) / 1000),
      escalationLevel: recoveryState.escalationLevel,
      hardwareAccelerated: entry ? isHardwareAccelerated(entry) : false,
      health: computeHealthStatus(),
      id: streamInfo.numericStreamId,
      lastIssueTime,
      lastIssueType,
      lastRecoveryTime: recoveryState.lastRecoveryTime > 0 ? recoveryState.lastRecoveryTime : null,
      logoUrl: channelKey ? (getChannelLogo(channelKey) ?? "") : "",
      memoryBytes,
      nativeBandwidth: nativeIdentity?.nativeBandwidth ?? 0,
      nativeResolution: nativeIdentity?.nativeResolution ?? null,
      networkState: lastVideoState?.networkState ?? 0,
      pageReloadsInWindow: pageReloadTimestamps.length,
      readyState: lastVideoState?.readyState ?? 0,
      recoveryAttempts: recoveryState.totalAttempts,
      serviceName: streamInfo.serviceName,
      showName: getShowName(streamInfo.numericStreamId),
      sourceAttempts: projectSourceAttempts(entry?.sourceAttempts ?? []),
      sourceFrameRate: videoRate?.deliveredFps ?? null,
      sourceResolution,
      startTime: new Date(streamInfo.startTime).toISOString(),
      streamingMode: identity?.mode ?? "capture",
      url
    };

    emitStreamHealthChanged(status);
  }

  /**
   * Finalizes tab replacement by clearing the recovery flag and emitting status. This helper ensures consistent cleanup across all tab replacement exit paths (success,
   * failure, and error). The flag must be reset before emitting status to prevent the monitor from getting stuck if emitStatusUpdate() throws.
   */
  function finalizeTabReplacement(): void {

    recoveryState.inProgress = false;

    emitStatusUpdate();
  }

  /**
   * Resets all segment monitoring state variables. Called after successful recovery or sustained healthy playback to clear tracking for both post-recovery index
   * monitoring and continuous staleness monitoring. The segmenter it reads counts as seen, so the staleness clock it starts here is the one the next tick reads,
   * and a swap's fresh segmenter has the whole timeout from the swap.
   */
  function resetSegmentMonitoringState(): void {

    segmentState.preRecoveryIndex = null;
    segmentState.waitStartTime = null;
    segmentState.productionStalled = false;
    segmentState.seenSegmenter = readSegmenter();
    segmentState.lastCheckedIndex = segmentState.seenSegmenter?.getSegmentIndex() ?? 0;
    segmentState.lastSegmentAdvanceTime = deps.clock.now();
  }

  /**
   * Reads the segmenter the registry holds for the stream at this instant.
   * @returns The stream's segmenter, or null when the registry holds none for the stream.
   */
  function readSegmenter(): Nullable<FMP4SegmenterResult> {

    return getStreamSegmenter(getStream(streamInfo.numericStreamId));
  }

  /**
   * Reads the segment index the stream's segmenter has reached at this instant, the reading a swap's delivery and a failed stuck round are measured from.
   * @returns The segmenter's index, or 0 when the registry holds no segmenter for the stream.
   */
  function readSegmentIndex(): number {

    return readSegmenter()?.getSegmentIndex() ?? 0;
  }

  /**
   * Resets the failure and retry counters to zero, clears the buffering timer and the failure's start, and makes a trying fullscreen episode's retry due, so a fresh
   * page or document is corrected at its first steady tick and times any buffering or failure from its own first tick rather than from one the page before it saw.
   * Called by a tab replacement's success, by each page navigation's success, and by the sustained-healthy reset, to give the stream a fresh start. It leaves the
   * reinforcement's stuck-warning stamp, so a problem that lasts across a recovery still warns only on its repeat, and a holding episode's minute, so a hold carries
   * across the recovery and the fresh page's steady ticks finish it; the episode itself carries across in every phase.
   */
  function resetRecoveryCounters(): void {

    bufferingStartTime = null;
    metrics.currentFailureStartTime = null;
    consecutiveTimeouts = 0;
    consecutiveNavigationFailures = 0;
    fullscreenReapplyCount = 0;
    recoveryState.pauseCount = 0;
    recoveryState.stallCount = 0;
    videoNotFoundCount = 0;

    if(fullscreenEpisode?.phase === "trying") {

      fullscreenEpisode = { ...fullscreenEpisode, retryAtTick: reaffirmTickCounter };
    }
  }

  /**
   * Resets the resolution monitoring a recovery action makes stale: the degraded-reading count, the grace window, and the ladder step. Deliberately not the peak
   * record - the source's rendition ladder does not change with a reload or a tab replacement, and the record's accepted flag is what keeps an unrelated recovery
   * from re-running the resolution ladder inside one degraded episode.
   */
  function resetResolutionState(): void {

    resolutionState.consecutiveDegradedReadings = 0;
    resolutionState.graceEnd = deps.clock.now() + RESOLUTION_GRACE_PERIOD;
    resolutionState.recoveryAttempt = 0;
  }

  /**
   * Checks the page reload rate limit. Prunes expired timestamps, checks if the limit has been reached, and records the current timestamp if allowed. Callers are
   * responsible for logging and handling the rate-limited case - consequences differ by context (circuit break, deferral, fallback to L2).
   * @returns True if a page reload is allowed and the timestamp has been recorded, false if the rate limit has been reached.
   */
  function isPageReloadAllowed(): boolean {

    const reloadWindow = deps.clock.now() - CONFIG.playback.pageReloadWindow;

    pageReloadTimestamps = pageReloadTimestamps.filter((ts) => ts > reloadWindow);

    if(pageReloadTimestamps.length >= CONFIG.playback.maxPageReloads) {

      return false;
    }

    pageReloadTimestamps.push(deps.clock.now());

    return true;
  }

  /**
   * Resets escalation level and related flags. Called after successful recovery to allow the stream to start from level 0 on future issues.
   */
  function resetEscalationState(): void {

    recoveryState.escalationLevel = 0;
    recoveryState.sourceReloadAttempted = false;
  }

  /**
   * Sets the recovery grace period after a recovery action. The grace period prevents the monitor from immediately detecting new issues while the recovery action
   * takes effect.
   * @param level - The recovery level (1-3) to determine grace period duration.
   */
  function setRecoveryGracePeriod(level: number): void {

    recoveryState.graceUntil = deps.clock.now() + (recoveryGracePeriods[level] ?? 0);
  }

  /**
   * Begins a disruption: raises the in-progress flag that holds the tick off while a recovery runs, and stamps the instant it began. Every recovery action the
   * monitor takes - each rung of the ladder, a page navigation, a reload, a tab replacement - begins here, synchronously before its first await, so the stamp is
   * written in one place and no recovery path can leave none. The flag and the stamp are written in one statement because they describe one event: the flag is
   * lowered when the recovery settles, and the stamp stays behind for the first-minute observation to read.
   */
  function beginDisruption(): void {

    Object.assign(recoveryState, { inProgress: true, lastDisruptionAt: deps.clock.now() });
  }

  /**
   * Reports whether the monitor is inside the post-recovery grace window. One state, read here by every consumer that has to honour it: the tick computes the
   * value it threads into the health checks from this, which the staleness gate reads, and the triggers that sit outside that thread - the
   * unresponsive-tab gate, the native fallback triggers through deferFallbackInsideGrace, and the replacement primitive's own entry gate - call it directly. A
   * second way of asking the same question is how a trigger ends up escalating inside a window every other trigger is respecting.
   * @returns True while the grace window from the last recovery action is still open.
   */
  function isWithinRecoveryGrace(): boolean {

    return deps.clock.now() < recoveryState.graceUntil;
  }

  /**
   * Reports whether the stream's entry holds a page other than the one this monitor watches: a tab the stream's owner holds beside the stream, whose monitor
   * reports and recovers nothing and whose crash writes nothing to the stream's recovery figures until the stream moves to it. A stream whose setup has not filled
   * its entry holds no page, and its monitor acts.
   * @returns True while the entry holds another page.
   */
  function isHeldBesideStream(): boolean {

    const entryPage = getStream(streamInfo.numericStreamId)?.page ?? null;

    return (entryPage !== null) && (entryPage !== currentPage);
  }

  /**
   * Reports whether the stream is inside its setup's window: the registry holds a capture identity whose session no segmenter has attached to yet. The setup
   * installs its capture session on the entry and attaches the first segmenter only once the native attempt that runs in between has declined, so a replacement
   * committed in that window would dispose the session the setup is about to attach to. One state, read by the replacement primitive's entry gate and by the
   * unresponsive-tab gate's replacement arm, the trigger that reads no segmenter. The native fallback's pending identity holds no session, so a fallback is never
   * inside the window.
   * @returns True while the stream's capture session waits for its first segmenter.
   */
  function isWithinSetupWindow(): boolean {

    const entry = getStream(streamInfo.numericStreamId);

    return (entry !== undefined) && isCaptureIdentity(entry) && (entry.identity.captureSession !== null) && (entry.identity.captureSession.segmenter === null);
  }

  /**
   * Stops the monitoring interval. Pairs the operations that must always happen together: setting intervalCleared so any in-flight async tick short-circuits at
   * its next stop check, clearing the interval so no further ticks fire, removing the monitor's enrollment in its page's fullscreen watch so a fullscreen
   * change on the page dispatches nothing for a stopped monitor, and disarming the held tab's freeze check, so a resuming reading moves no stream. Every path that
   * stops the monitor - the tick's own guards, each ending that gives up on the source, and dispose() - routes through here, so a stopped monitor can never look
   * un-stopped to a resuming await, which would go on to act on a stream that has already been terminated.
   */
  function stopMonitoring(): void {

    intervalCleared = true;
    interval[Symbol.dispose]();
    removeFullscreenWatch?.();
    removeFullscreenWatch = null;
    heldTabFreeze = null;
  }

  /**
   * Reports whether the monitor stopped while a recovery action was awaiting, and releases the recovery flag when it did. A recovery await can resume after
   * terminateStream has already disposed this monitor; the resumption must then apply nothing at all - no grace window, no discontinuity mark, no context
   * adoption, no counter reset, no navigation-failure tally, no status emission - because each of those would describe a stream that is already gone.
   *
   * Releasing recoveryState.inProgress is this helper's own job for exactly that reason: every caller raises the flag before its await and lowers it on the
   * way out, and the resumption they skip is where that lowering would otherwise have happened. executeTabReplacement is not one of them - its finally already
   * owns the release.
   * @returns True if the monitor stopped and the caller must apply nothing.
   */
  const abandonRecoveryIfStopped = (): boolean => {

    if(!intervalCleared) {

      return false;
    }

    recoveryState.inProgress = false;

    return true;
  };

  /**
   * Tab replacement result type. Indicates whether the replacement swapped in a fresh capture (success, which recovers the stream once that capture keeps
   * delivering for a full window), failed (but stream continues), terminated (the stream ended: the failed-replacement net fired, this round met the service's
   * stream limit, or this round, or the last replacement's undelivered round as it was settled before this one began, tripped the circuit breaker or was a stuck
   * tab's last round), was abandoned because the monitor stopped while the replacement was in flight (stopped - nothing was applied and the caller must not act on
   * it), or was declined before it started because the previous attempt's grace window is still open or the stream's setup has not yet attached its first
   * segmenter (deferred - nothing was attempted, no attempt was counted, and the trigger will be back).
   *
   * Deferred is its own arm rather than a shade of failed because the difference matters to every consumer's narration: a failure is evidence about the stream and
   * warrants a warning and a breaker count, while a deferral is a gate working as designed and warrants neither.
   */
  type TabReplacementOutcome = { outcome: "success" } | { outcome: "failed" } | { outcome: "terminated" } | { outcome: "stopped" } | { outcome: "deferred" };

  /**
   * What a tab replacement round is, as its trigger reads it. A round is stuck when its trigger says the tab itself stopped serving: a dead recording, segment
   * staleness, a stalled capture pipeline or an unresponsive tab. A resolution round answers a degraded resolution, its stream playing throughout, and a native
   * fallback round answers a relay that errored or stalled, which may still recover on its own, so neither counts toward the stream's end, and a stream playing
   * at a low resolution never ends on its rounds. The kind decides the answer to a stream limit screen as well: a resolution round's stream plays on, and every
   * other round gives up on the source.
   */
  interface TabReplacementRound {

    // The round's kind, the one field the stuck-round tally and the answer to a limit screen read.
    readonly kind: "nativeFallback" | "resolution" | "stuck";
  }

  /**
   * Handles tab replacement failure by checking the circuit breaker. If the breaker trips, gives up on the source, handing the stream's owner the breaker's ending.
   * Returns the appropriate outcome for the caller.
   * @param context - Description of the failure for logging.
   * @returns The tab replacement outcome (failed or terminated).
   */
  function handleTabReplacementFailure(context: string): TabReplacementOutcome {

    // Entry stop check, mirroring the tick's intervalCleared-first ordering (see the main interval's check-order note): a settlement that resumed after the monitor
    // stopped must return the stopped outcome and trip nothing, because the breaker accounting, the logs, and the ending would all describe a stream that has
    // already ended.
    if(intervalCleared) {

      return { outcome: "stopped" };
    }

    const cbResult = checkCircuitBreaker(circuitBreaker, deps.clock.now());

    if(cbResult.shouldTrip) {

      LOG.error("Recovery exhausted (%s) - giving up on this source.", context);

      stopMonitoring();
      onSourceFailed("breakerTripped");

      return { outcome: "terminated" };
    }

    return { outcome: "failed" };
  }

  /**
   * Applies successful tab replacement state. Updates page and context references, clears the retired page's crash and arms the crash answer on the fresh page,
   * moves the fullscreen watch's enrollment to the fresh page, resets all failure/escalation state for the fresh tab, and records the replacement as awaiting its
   * capture's delivery window, whose holding confirms the recovery. Consolidated here so executeTabReplacement's success path is one, whichever attempt produced
   * the result: its attempt helper answers a handler's throw as a failed attempt, so a result reaches this one path alone.
   * @param result - The successful tab replacement result containing the new page and context.
   * @param round - The round the replacement's trigger began, which fails if the fresh capture's window has not held before the next replacement or its death.
   */
  function applyTabReplacementSuccess(result: TabReplacementResult, round: TabReplacementRound): void {

    currentPage = result.page;
    currentContext = result.context;
    rendererCrashed = false;

    watchPageCrash();

    // The fresh page's fullscreen changes report here from now on, and the retired page's no longer do. Nothing runs at the move: the replacement still holds
    // the recovery flag, and the fresh page's first steady tick reads its chain.
    if(profile.useRequestFullscreen) {

      watchPageFullscreen();
    }

    const settledAt = deps.clock.now();

    /* Reset the fresh tab's state, every tally but the circuit breaker's and the stuck-round tally. The breaker keeps counting across the swap, because a fault
     * that recurs on every fresh capture would otherwise be cleared by each swap and re-tune the stream without bound; the sustained-healthy reset in the tick is
     * the breaker's one reset, reached once the replaced stream plays a clean stretch. The recovery instant is written at the swap rather than left at the
     * attempt's start, so that stretch is measured from the swap: a tune longer than the sustained window would otherwise clear the count on the first healthy
     * tick after it. The swap is not yet the recovery: the fresh capture's delivery window holding confirms it, writing the recovery line and clearing the
     * stuck-round tally, and a capture whose window has not held when the next replacement begins or the capture dies fails this round. The staleness clock
     * restarts here, so the fresh capture has the whole staleness timeout to deliver.
     */
    lastPageNavigationTime = settledAt;
    recoveryState.lastRecoveryTime = settledAt;
    resetRecoveryCounters();
    resetEscalationState();
    resetSegmentMonitoringState();
    resetResolutionState();
    setRecoveryGracePeriod(3);

    undeliveredReplacement = { round, window: { phase: "waiting", startIndex: readSegmentIndex() } };
  }

  /**
   * Takes one reading of a delivery window, the one rule every check that clears the stuck-round tally reads. A waiting window opens at the first reading of an
   * index past the one it started at, that reading's instant the first delivery, and an open window holds at a reading at or after the first delivery plus
   * SEGMENT_STALENESS_TIMEOUT that finds the index risen since the reading before it, which says the capture kept delivering for a whole staleness window. A
   * capture that cuts segments inside its window and then freezes never holds, however few gaps its delivery left before the freeze, because no reading past
   * the window's close finds its index rising. An open window keeps the instant of its latest rise, which a held tab's freeze check reads.
   * @param options - The reading.
   * @param options.index - The segment index the reading finds.
   * @param options.now - The reading's instant.
   * @param options.window - The window as the reading before this one left it.
   * @returns The window as this reading leaves it.
   */
  function readDeliveryWindow({ index, now, window }: { index: number; now: number; window: DeliveryWindow }): DeliveryWindow {

    switch(window.phase) {

      case "waiting": {

        return (index > window.startIndex) ? { firstDeliveryAt: now, lastIndex: index, lastRiseAt: now, phase: "open" } : window;
      }

      case "open": {

        if((now >= (window.firstDeliveryAt + SEGMENT_STALENESS_TIMEOUT)) && (index > window.lastIndex)) {

          return { firstDeliveryAt: window.firstDeliveryAt, phase: "held" };
        }

        return { ...window, lastIndex: index, lastRiseAt: (index > window.lastIndex) ? now : window.lastRiseAt };
      }

      case "held": {

        return window;
      }
    }
  }

  /**
   * The held tab's freeze check, read after each reading of a delivery window: while the owner holds a ready tab beside the stream, an open window whose latest
   * segment is older than HELD_TAB_FREEZE_MS reads as the source's freeze, and the check disarms and answers it once. The open window says the capture delivered,
   * so the check reads inside the recovery grace as well. The answer can move the stream off this monitor's source, which stops the monitor, so every caller
   * reads the stop after it.
   * @param window - The window as the reading just left it.
   * @param now - The reading's instant.
   */
  function readHeldTabFreeze(window: DeliveryWindow, now: number): void {

    if((heldTabFreeze === null) || (window.phase !== "open") || ((now - window.lastRiseAt) <= HELD_TAB_FREEZE_MS)) {

      return;
    }

    const { answer } = heldTabFreeze;

    heldTabFreeze = null;
    answer();
  }

  /**
   * Clears the stuck-round tally once a delivery window holds, and tells the stream's owner the source recovered when a tally stood, so the owner can drop the
   * next source it tunes or holds for a source that came free on its own.
   */
  function clearStuckRounds(): void {

    if(stuckRounds.count === 0) {

      return;
    }

    stuckRounds.count = 0;
    onSourceRecovered?.();
  }

  /**
   * Whether a delivery window that clears the stuck-round tally is open: a replacement's capture, or the stream's own capture resuming past the index a stuck round
   * ended at, has delivered and its window has not yet held.
   * @returns True while a window that clears the tally is open.
   */
  function isDeliveryWindowOpen(): boolean {

    return (undeliveredReplacement?.window.phase === "open") || ((stuckRounds.count > 0) && (stuckRounds.window.phase === "open"));
  }

  /**
   * Whether the held tab's freeze check is armed: the owner holds a ready tab beside the stream and a delivery window is open, which the check reads.
   * @returns True while a tab is held and a window is open.
   */
  function isHeldTabArmed(): boolean {

    return (heldTabFreeze !== null) && isDeliveryWindowOpen();
  }

  /**
   * Reads the last tab replacement's delivery window, and confirms the replacement once that window holds. The recovery line and the success are written then,
   * timed to the window's first delivery while the replacement is still the pending recovery, so the line reads how long the stream was out, and the
   * stuck-round tally clears, because the tab came free. A reading before then confirms nothing, and the held tab's freeze check reads it. A recovery the fresh
   * page needed after the swap took the pending recovery over and is confirmed on its own evidence, so the window's holding closes the record with no line of its
   * own.
   */
  function confirmReplacementDelivery(): void {

    if(undeliveredReplacement === null) {

      return;
    }

    const now = deps.clock.now();
    const window = readDeliveryWindow({ index: readSegmentIndex(), now, window: undeliveredReplacement.window });

    if(window.phase !== "held") {

      undeliveredReplacement = { ...undeliveredReplacement, window };
      readHeldTabFreeze(window, now);

      return;
    }

    undeliveredReplacement = null;
    clearStuckRounds();

    if(metrics.currentRecoveryMethod !== RECOVERY_METHODS.tabReplacement) {

      return;
    }

    const deliveredAt = window.firstDeliveryAt;

    LOG.info("Recovered in %s via %s.", formatRecoveryDuration(metrics.currentRecoveryStartTime ?? deliveredAt, deliveredAt), RECOVERY_METHODS.tabReplacement);

    recordRecoverySuccess(metrics, RECOVERY_METHODS.tabReplacement, deliveredAt);
  }

  /**
   * Settles the last tab replacement's round as the next replacement begins, which is the stall the last one's capture did not get ahead of. The reading taken
   * here confirms a capture whose window holds at this instant. Any other capture, one that delivered nothing or one whose delivery stopped inside its window,
   * brought no delivery that lasted, so its round is charged as failed.
   * @returns The terminated outcome when the count ended the stream, the stopped outcome when the monitor has stopped, or null when the next replacement may begin.
   */
  function failUndeliveredReplacement(): Nullable<TabReplacementOutcome> {

    // Entry stop check, mirroring the tick's intervalCleared-first ordering (see the main interval's check-order note): a settle that resumed after the monitor
    // stopped must return the stopped outcome and confirm or count nothing, because the recovery line, the warning and the breaker accounting would all describe a
    // stream that has already ended.
    if(intervalCleared) {

      return { outcome: "stopped" };
    }

    confirmReplacementDelivery();

    // A held tab's freeze the reading answered may have moved the stream off this source, which stopped the monitor, and the stream then has no round to settle.
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the reading's hand-off can stop the monitor; TS can't track closure mutations.
    if(intervalCleared) {

      return { outcome: "stopped" };
    }

    return chargeUndeliveredReplacement();
  }

  /**
   * Charges the last tab replacement's open record as a failed round, the way an exhausted round counts: through the circuit breaker, and toward the stuck-round
   * tally when its round was stuck. A stream whose every replacement swaps in a capture that never keeps delivering then ends through whichever count
   * reaches its bound first, where each swap would otherwise read as a success and re-tune the stream without bound. It takes no reading, so a death answered
   * with the record open charges it whatever the dying capture's last flush cut. Its callers run after a stop check of their own: the replacement's settle
   * above, and the dead recording's answer, which the tick dispatches synchronously after its own.
   * @returns The terminated outcome when the count ended the stream, the stopped outcome when the monitor has stopped, or null when no record stood or the
   *          stream continues.
   */
  function chargeUndeliveredReplacement(): Nullable<TabReplacementOutcome> {

    if(undeliveredReplacement === null) {

      return null;
    }

    const { round } = undeliveredReplacement;

    undeliveredReplacement = null;

    LOG.warn("The last tab replacement's capture did not keep delivering, so that replacement counts as failed.");

    const failureOutcome = handleTabReplacementFailure("tab replacement did not keep delivering");

    if(failureOutcome.outcome !== "failed") {

      return failureOutcome;
    }

    return ((round.kind === "stuck") && countStuckRound()) ? { outcome: "terminated" } : null;
  }

  /**
   * Counts a failed round a stuck tab triggered toward giving up on the source: raises the stuck-round tally, starts the tally's delivery window at the
   * segmenter's index as the round ends, and gives up on the source at STUCK_ROUNDS_TO_END, because the replacements the tally counts left the tab as stuck as
   * they found it. A round short of that end tells the stream's owner the source struggles, so the owner can tune the channel's next source while the next round
   * runs.
   * @returns True when the round gave up on the source.
   */
  function countStuckRound(): boolean {

    stuckRounds.count++;
    stuckRounds.window = { phase: "waiting", startIndex: readSegmentIndex() };

    if(stuckRounds.count < STUCK_ROUNDS_TO_END) {

      onSourceStruggling?.();

      return false;
    }

    LOG.error("The tab is still stuck after two failed tab replacements - giving up on this source.");

    stopMonitoring();
    onSourceFailed("tabStayedStuck");

    return true;
  }

  /**
   * Handles tab replacement failure after all retry attempts are exhausted. Clears stale recovery metrics (preventing ghost "Recovered" logs from the
   * deferred-success check), arms the grace window that throttles the next attempt while one can still start, runs the circuit breaker, and catches the one state
   * that still strands a stream, then counts a round a stuck tab triggered toward the stream's end.
   * @param context - Description of the failure for circuit breaker logging.
   * @param round - The round, whose kind says whether it counts as a stuck round.
   * @returns The tab replacement outcome (failed or terminated).
   */
  function handleExhaustedTabReplacement(context: string, round: TabReplacementRound): TabReplacementOutcome {

    // Entry stop check, mirroring the tick's intervalCleared-first ordering (see the main interval's check-order note): a settlement that resumed after the monitor
    // stopped must return the stopped outcome without clearing metrics or tripping the breaker, because both would be bookkeeping for a stream that has already
    // ended.
    if(intervalCleared) {

      return { outcome: "stopped" };
    }

    // Clear stale recovery metrics so the deferred-success check does not falsely log "Recovered" from leftover state set by recordRecoveryAttempt.
    clearPendingRecovery(metrics);

    /* Arm the grace window on the way out, the same window a success arms. A failed replacement on a page still open leaves the stream running on its old pipeline,
     * still exhibiting whatever condition triggered the attempt - so without this the very next tick re-satisfies that condition and fires again, and a persistently
     * degraded stream spends its life in a replacement loop. With it, the cadence is one real attempt per window (ten seconds at this level, from the monitor's grace
     * table), each true failure counted by the circuit breaker, ending in termination when the breaker's threshold trips. Bounded escalation rather than a tight
     * loop, and no log line per suppressed tick.
     *
     * The arming reads whether a replacement can still start, because on a browser that can start none there is no replacement loop here to throttle: every
     * trigger reaches its no-replacement arm rather than the handler. Holding the arms that terminate for a window holds every other recording's re-tune behind
     * this stream, because the relaunch that cures the browser waits on the last stream's end. A failure that itself marked the browser lands the mark before the
     * exhaustion settles, so the read here sees it.
     */
    if(canReplaceTab()) {

      setRecoveryGracePeriod(3);
    }

    const failureOutcome = handleTabReplacementFailure(context);

    /* The safety net for the states that still strand a stream: the page is gone, because termination raced the exhaustion and took it while this settled, or
     * because a renderer crash's close or a closed tab took it ahead of the fresh capture, or the stream's replacement closes the tab first, on a service holding
     * one stream, whose release disposed the stream's capture before every tune, so its failed round leaves nothing to continue on whether or not the tab closed.
     * A build-before-swap replacement that simply failed leaves the old page open and serving, so this does not fire for it - that stream continues on its
     * existing capture with the breaker counting, which is the designed outcome. When nothing is left to serve, waiting on a later tick helps nothing: a capture
     * stream's would spend another attempt on a tab with no capture once the window lapses, and a native stream's, after a failed capture fallback, would
     * silently clear the interval via currentPage.isClosed() with no termination log, no status emission, and no cleanup, leaving a zombie entry in the
     * registry. Give up on the source explicitly instead, so the stream's owner moves it to another source or ends it.
     */
    if((failureOutcome.outcome === "failed") && (replacementClosesFirst || currentPage.isClosed())) {

      LOG.error("Tab replacement failed and the original page is no longer available - giving up on this source.");

      stopMonitoring();
      onSourceFailed("replacementFailed");

      return { outcome: "terminated" };
    }

    /* A counted round, one a stuck tab triggered, that failed on a page still open raises the stuck-round tally, read after the breaker and the net so that each of
     * their endings stands ahead of it, and starts the tally's delivery window at the segmenter's index as the round ends, which a later check reads a resumed
     * capture against. The index is read here rather than taken from the last segment check, because the tick skips its checks while a replacement runs and a
     * dead recording's segmenter cuts its final segment as the recording ends, so a segment cut during the round, or that final flush, lands past the last check's
     * reading, and a window started there would read it as the capture delivering again. Only a window opened after the round and held clears the tally. The
     * round that brings the tally to STUCK_ROUNDS_TO_END ends the stream, because the replacements it has spent left the tab as stuck as they found it, and an
     * earlier round leaves the stream continuing below, its health reporting the error until the tally clears.
     */
    if((failureOutcome.outcome === "failed") && (round.kind === "stuck") && countStuckRound()) {

      return { outcome: "terminated" };
    }

    /* A replacement that failed can still have run a fullscreen sequence in the shared window, which restores a minimized window, and its stream continues, so no
     * termination pass follows. Every trigger's failure, the native fallback's included, passes through here, which makes this the one place that settles the window
     * after a failed replacement. A terminated stream is settled by its termination instead. The warning that the stream continues lives here too, because this is
     * the one outcome that leaves it continuing: the breaker's trip, the net and the stuck-round end above each end it.
     */
    if(failureOutcome.outcome === "failed") {

      LOG.warn("Tab replacement was unsuccessful. The stream continues on its existing capture.");

      void deps.syncWindowVisibility();
    }

    return failureOutcome;
  }

  /**
   * Ends a round whose replacement met a stream limit screen the handler learned, which takes no retry, since the service shows the same screen until one of
   * the account's streams ends. A resolution round's stream has played throughout, so its round fails as an exhausted round fails and the stream continues on its
   * capture. Every other round answers a source that stopped serving, a stuck tab or a relay that errored or stalled, so the limit leaves the stream nothing to
   * recover on, and the monitor gives up on the source with the limit's ending, which a source on another service answers.
   * @param round - The round that met the limit.
   * @returns The tab replacement outcome (failed, terminated or stopped).
   */
  function endRoundAtStreamLimit(round: TabReplacementRound): TabReplacementOutcome {

    if(round.kind === "resolution") {

      return handleExhaustedTabReplacement("tab replacement unsuccessful", round);
    }

    // Entry stop check, mirroring the tick's intervalCleared-first ordering (see the main interval's check-order note): a round that resumed after the monitor
    // stopped hands no ending, because the stream it would end has already ended.
    if(intervalCleared) {

      return { outcome: "stopped" };
    }

    LOG.error("The tab replacement met the service's stream limit - giving up on this source.");

    stopMonitoring();
    onSourceFailed("streamLimit");

    return { outcome: "terminated" };
  }

  /**
   * Executes tab replacement recovery with full error handling. This unified helper handles all tab replacement triggers (segment staleness, stalled capture, a
   * dead recording, unresponsive tab, resolution degradation, native fallback) consistently, including metrics recording, success/failure logging, circuit breaker
   * checks, and state resets.
   *
   * The handler builds the replacement capture before disposing anything: it creates a fresh page, acquires its capture, and tunes it while the existing pipeline keeps
   * producing, and only then swaps in one synchronous frame. So a failed attempt on a page still open costs the stream nothing - the old capture is still running and
   * still serving the recording - and the single retry below is a second chance rather than the last one. A handler that closes the tab first, on a service holding one
   * stream, releases the outgoing capture before each tune instead, so its retry tunes on a stream already released, and a round whose attempts each fail ends the stream
   * through handleExhaustedTabReplacement's net. The retry runs only while the monitor still runs and the browser can still start a capture, because a stopped monitor
   * has no stream left to retry for and a marked browser refuses a second capture start as surely as it refused the first. The retry re-reads continuity from the
   * outgoing segmenter, which only the swap disposes, and its own fresh resources are discarded on failure the same way the first attempt's were. The attempt helper
   * answers a handler's throw as a failed attempt, except a stream limit screen the handler learned and threw, which ends the round with no retry through
   * endRoundAtStreamLimit, while a throw from the bookkeeping around the attempts rejects the call, which the tick's backstop catches.
   *
   * Every entry runs through the grace check below, which is what keeps a persistently degraded stream from spending its life re-attempting, and then through the
   * setup check, which holds every replacement until the stream's setup has attached its first segmenter, so no replacement swaps a pipeline the setup is still
   * building. Past those gates, the last replacement's round is settled, so a capture whose window has not held before this stall counts as failed whichever
   * trigger read the stall, and that count can end the stream before this replacement begins.
   * @param issueType - Description of what triggered the replacement (for logging and UI display).
   * @param round - The round's kind, which its trigger decides.
   * @returns The tab replacement outcome.
   */
  async function executeTabReplacement(issueType: string, round: TabReplacementRound): Promise<TabReplacementOutcome> {

    // Guard: the caller has already consulted canReplaceTab, but TypeScript needs the explicit narrowing for the awaited calls below.
    if(!onTabReplacement || !canReplaceTab()) {

      return { outcome: "failed" };
    }

    /* The throttle, enforced at the one place every trigger passes through. Individual triggers consult the grace window in their own gates so their warnings and
     * side effects stay quiet too, but a gate can be forgotten and a new trigger can be added, whereas this cannot be bypassed by construction. It sits ahead of
     * every piece of bookkeeping - before the attempt metric, before the recovery flags, before the handler runs - so a deferral costs nothing and is
     * indistinguishable from the attempt never having been asked for.
     */
    if(isWithinRecoveryGrace()) {

      LOG.debug("recovery:tab", "Deferring the %s tab replacement: the previous recovery's grace window is still open.", issueType);

      return { outcome: "deferred" };
    }

    /* The setup's window, held at the same gate and at the same cost. While the stream's setup holds a capture session no segmenter has attached to, a replacement
     * would dispose the session the setup is about to attach to, and the setup would answer null with the stream left on the replacement, so the replacement waits
     * for the attach and the trigger that asked comes back on a later tick.
     */
    if(isWithinSetupWindow()) {

      LOG.debug("recovery:tab", "Deferring the %s tab replacement: the stream's setup has not attached its segmenter.", issueType);

      return { outcome: "deferred" };
    }

    const undeliveredOutcome = failUndeliveredReplacement();

    if(undeliveredOutcome !== null) {

      return undeliveredOutcome;
    }

    beginDisruption();
    recoveryState.totalAttempts++;
    recoveryState.lastRecoveryTime = deps.clock.now();
    lastIssueType = issueType;
    lastIssueTime = deps.clock.now();

    const tabRecoveryElapsed = startTimer(deps.clock);

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.tabReplacement, deps.clock.now());

    // One attempt of the handler, a throw answered as a failed attempt, so every attempt reaches the one success path and the one exhaustion below, and a limit
    // the handler learned answered as itself, which takes no retry and ends the round as the limit's end below.
    const attempt = async (label: string): Promise<Nullable<StreamLimitError | TabReplacementResult>> => {

      try {

        return await onTabReplacement();
      } catch(error) {

        LOG.debug("recovery:tab", "Tab replacement attempt %s failed: %s.", label, formatError(error));

        return (error instanceof StreamLimitError) ? error : null;
      }
    };

    try {

      let result = await attempt("1/2");

      // First attempt failed - retry once, but only while the monitor still runs and the browser can still start a capture. See the safe-to-retry notes in the
      // JSDoc above.
      if(!result) {

        if(intervalCleared) {

          return { outcome: "stopped" };
        }

        if(!canReplaceTab()) {

          LOG.debug("recovery:tab", "Tab replacement attempt 1/2 failed and the browser can no longer start captures, so no retry is made.");
        } else {

          LOG.debug("recovery:tab", "Retrying the tab replacement once.");

          result = await attempt("2/2");
        }
      }

      if(result instanceof StreamLimitError) {

        return endRoundAtStreamLimit(round);
      }

      if(result) {

        // The stream can terminate during the awaited attempts above; a settlement that resumed after the monitor stopped must not adopt the fresh capture
        // resources or reset recovery state. Report the stop and apply nothing - the fresh page and capture session were already torn down at the source by the
        // hls.ts handler's own post-await re-check, so there is nothing to clean up here.
        if(intervalCleared) {

          return { outcome: "stopped" };
        }

        applyTabReplacementSuccess(result, round);

        return { outcome: "success" };
      }

      return handleExhaustedTabReplacement("tab replacement unsuccessful", round);
    } finally {

      LOG.debug("timing:recovery", "Tab replacement completed. Total: %sms.", tabRecoveryElapsed());

      finalizeTabReplacement();
    }
  }

  /**
   * Logs the circuit breaker's trip where a failure counted ahead of the recovery it starts trips it, in the dead recording's answer and the recovery ladder, so
   * the count and the elapsed window read the same wherever such a trip is reached. A failed tab replacement round, an undelivered one included, trips the breaker
   * inside handleTabReplacementFailure, which writes the exhausted arm's own "Recovery exhausted (%s) - giving up on this source." form, naming what failed.
   * @param totalCount - The failure count the trip was reached at.
   * @param now - The instant of the failure that tripped it.
   */
  function logCircuitBreakerTrip(totalCount: number, now: number): void {

    const elapsedSeconds = circuitBreaker.firstFailureTime ? Math.round((now - circuitBreaker.firstFailureTime) / 1000) : 0;

    LOG.error("Recovery failed after %s attempts in %ss - giving up on this source.", totalCount, elapsedSeconds);
  }

  /**
   * Reports whether the registry still holds this monitor's stream as a capture stream. The tick's closed-page stops read it: a stream the registry no longer
   * holds was terminated or lost its browser, and a native stream has no capture to answer, so each of them stops the monitor, while a registered capture stream's
   * closed page is a dead recording that the ladder or the setup answers.
   * @returns True while the registry holds the stream with a capture identity.
   */
  function holdsCaptureStream(): boolean {

    const entry = getStream(streamInfo.numericStreamId);

    return (entry !== undefined) && isCaptureIdentity(entry);
  }

  /**
   * Answers a dead recording on a capture stream whose segmenter is attached, the tick's dead-recording check having read its session ended or its tab closed. The
   * death is counted once before the ladder acts. A death while the last replacement's delivery window has not held is that swap's failed round, settled here
   * through the charge the next replacement would make: one count on the circuit breaker, and a stuck round when the swap's round was stuck. Any other
   * death is counted through the circuit breaker. So a fault that recurs on every fresh capture faster than the breaker's rate ends through the breaker, and one
   * that recurs on every fresh capture before its window holds ends through whichever bound it reaches first, the stuck-round tally or the breaker. Otherwise the
   * stall path runs: the in-page ladder cannot revive a capture whose recording is gone, so a replacement is the one cure, and a stream no replacement can start
   * for gives up on its source at once, handing the stream's owner the death as its ending.
   * @param cause - What the check read: the renderer crashed, the recording ended, or the tab closed ahead of its recording's socket.
   */
  async function answerDeadRecording(cause: DeadRecordingCause): Promise<void> {

    const lines = DEAD_RECORDING_LINES[cause];

    if(lines.warning !== null) {

      LOG.warn(lines.warning);
    }

    /* The swap's round is settled at the death, ahead of the replacement and its gates, so the dying capture counts once whether or not a replacement follows: a
     * death counted on the breaker here and its swap's round settled again inside the replacement would count one capture twice. A death confirms nothing,
     * because a dying recording flushes its buffered frames as a last segment, which would read as delivery, so a record still open is charged as it stands. A
     * capture whose window held closed its record then, and its death counts as any other death does.
     */
    if(undeliveredReplacement !== null) {

      if(chargeUndeliveredReplacement() !== null) {

        return;
      }
    } else {

      const now = deps.clock.now();
      const cbResult = checkCircuitBreaker(circuitBreaker, now);

      if(cbResult.shouldTrip) {

        logCircuitBreakerTrip(cbResult.totalCount, now);

        stopMonitoring();
        onSourceFailed("breakerTripped");

        return;
      }
    }

    if(canReplaceTab()) {

      // The recording last delivered when the segment index last moved. A static capture's ticks never track the index, so its instant says nothing there, and a crash
      // already holds an instant of its own.
      if((cause !== "rendererCrashed") && !profile.staticCapture) {

        recordFailureStart(metrics, segmentState.lastSegmentAdvanceTime);
      }

      // The death the check read names the replacement's context.
      await executeTabReplacement(STREAM_END_REASONS[cause], { kind: "stuck" });

      return;
    }

    LOG.error(lines.givingUp, tabReplacementUnavailableReason());

    stopMonitoring();
    onSourceFailed(cause);
  }

  /**
   * Performs page navigation recovery with validation. This is the single recovery function used by both the "video not found" and "escalation level 3" (page
   * navigation) code paths, ensuring consistent behavior. The function:
   * 1. Calls tuneToChannel to reinitialize playback
   * 2. Checks for unexpected new tabs
   * 3. Validates the page URL
   * 4. Validates the video element exists and is accessible
   * 5. Only returns success if all validations pass
   *
   * Every exit settles the shared window afterwards, because the tune after the navigation can run a fullscreen sequence, which restores a minimized window, and a
   * recovery that failed may have run one too.
   *
   * A stream limit screen the tune meets fails the navigation, and the stream's owner answers whether it also ends the source. When it does, the monitor stops and
   * gives up on the source with the limit's ending, writing no line of its own beyond the failed tune's warning, and every caller's stop check after its await
   * applies nothing.
   * @returns Recovery result with the new context if successful.
   */
  async function performPageNavigationRecovery(): Promise<PageNavigationRecoveryResult> {

    const navRecoveryElapsed = startTimer(deps.clock);

    // The page this recovery navigates, taken once. A recovery holds the in-progress flag for its whole span, so no replacement moves the stream off it meanwhile.
    const page = currentPage;
    const browser = page.browser();

    try {

      /* Track page count before navigation to detect unexpected new tabs (popups, ads). Each page listing waits under the evaluate bound on the monitor's clock,
       * which also carries this stream's abort, so a listing that stalls ends at its bound and one the stream's end overtakes ends with the stream. Each sits
       * inside the try, so a listing ended by its bound or by the stream fails this recovery the way any of its steps failing does, and every caller lowers
       * its recovery flag on the way out.
       */
      const pageCountBefore = (await withEvaluateBound(() => browser.pages(), { clock: deps.clock })).length;

      // Use tuneToChannel to reinitialize playback. It is the tune this recovery path owns, and it runs the phases stream setup ran - navigation, channel
      // selection, video detection, click-to-play, playback - so a recovered stream comes up the way a fresh one did.
      const { context: newContext } = await tuneToChannel(page, url, profile, deps.clock);

      // Check for unexpected new tabs created during tuning.
      const pageCountAfter = (await withEvaluateBound(() => browser.pages(), { clock: deps.clock })).length;

      if(pageCountAfter > pageCountBefore) {

        LOG.debug("recovery:nav", "Detected %s new tab(s) created during navigation.", pageCountAfter - pageCountBefore);
      }

      // Validate that we're on the expected page.
      const currentUrl = page.url();
      const expectedHostname = new URL(url).hostname;

      if(!currentUrl.includes(expectedHostname)) {

        LOG.debug("recovery:nav", "Page URL after navigation (%s) does not match expected hostname.", currentUrl);
      }

      // Validate that the video element is accessible and has reasonable state.
      const validationState = await validateVideoElement(newContext, selectorType);

      if(validationState.found) {

        LOG.debug("timing:recovery", "Page navigation recovery succeeded. Total: %sms.", navRecoveryElapsed());

        return { newContext, success: true };
      }

      LOG.warn("Page navigation completed but video element not found in new context.");

      LOG.debug("timing:recovery", "Page navigation recovery failed (no video). Total: %sms.", navRecoveryElapsed());

      return { success: false };
    } catch(error) {

      LOG.warn("Failed to reinitialize video after page navigation: %s.", formatError(error));

      // The warning names the limit through the error's message. A navigation that resumed after the monitor stopped asks nothing of the owner, whose answer
      // would learn a limit for a stream already gone.
      if(!intervalCleared && (error instanceof StreamLimitError) && (onStreamLimit?.() === true)) {

        stopMonitoring();
        onSourceFailed("streamLimit");
      }

      LOG.debug("timing:recovery", "Page navigation recovery failed (error). Total: %sms.", navRecoveryElapsed());

      return { success: false };
    } finally {

      // Not awaited, so the recovery's outcome is not held behind the minimize's settle. The executor runs the pass outside this stream's context and coalesces
      // it with any pass already pending, so one landing after the stream stopped mid-navigation only settles the window the stop's own pass settles.
      void deps.syncWindowVisibility();
    }
  }

  // Tick phase functions. Each implements one phase of the monitoring interval, closing over monitor state and taking per-tick computed values as parameters. Functions
  // that can exit the tick return a boolean: true means the caller should return immediately, false means continue.

  /**
   * Adopts the context a re-search validated a video in, from the not-found ladder's re-search or the one after a detached frame. A validated video is one the
   * profile's selection finds, so on a profile that selects a ready video it ends any episode with no video ready to play. It also means the tab answered the
   * re-search's evaluates, and the timeout streak both drives the tab-replacement threshold and arms the short confirmation probe, so it must not outlive that
   * evidence.
   * @param newContext - The frame or page the re-search validated a video in.
   */
  function adoptValidatedContext(newContext: Frame | Page): void {

    bufferingStartTime = null;
    currentContext = newContext;
    videoNotFoundCount = 0;
    consecutiveTimeouts = 0;
  }

  /**
   * Handles the case where no video element was found in the current context. Applies a grace period before triggering recovery: first failure waits, second failure
   * attempts frame re-search, third failure escalates to full page navigation. Distinguishes "no video element" from "video exists but not ready" (buffering): a
   * video that exists but is not ready to play is timed as a buffering episode instead, and an episode that outlasts the gentle ladder's wait takes the same page
   * navigation, because the gentle rungs act on the selected video and the selection finds none.
   *
   * Always exits the tick - no path falls through to subsequent health checks.
   * @param now - Current timestamp for timing calculations.
   */
  async function handleVideoNotFound(now: number): Promise<void> {

    // A tick that finds no ready video is not a progressing one, so it ends the run of progressing ticks a pending recovery's confirmation judges...a recovery
    // whose playback then holds is timed from the progress that follows rather than from progress this tick interrupted.
    recordRecoveryProgress(metrics, false, now);

    // Determine context type for diagnostic logging.
    const contextType = currentContext === currentPage ? "main page" : "iframe";
    const frameCount = currentPage.frames().length;

    // Check video presence to distinguish between "no video" and "video exists but not ready".
    let presence: Nullable<Awaited<ReturnType<typeof checkVideoPresence>>> = null;

    try {

      presence = await checkVideoPresence(currentContext, selectorType);
    } catch(_error) {

    // If presence check fails (context destroyed), treat as no video.
    }

    if(presence?.anyVideoExists && !presence.readyVideoFound) {

      // Video element exists but doesn't meet readyState criteria. This is a buffering condition, not a missing video condition, so it is timed as a buffering
      // episode rather than counted toward the not-found ladder's re-search and navigation.
      LOG.debug("recovery:general", "Video is buffering (highest readyState=%s across %s elements).", presence.maxReadyState, presence.videoCount);

      // Reset video not found counter since video actually exists.
      videoNotFoundCount = 0;

      // The presence check answering is direct evidence the tab runs evaluates, and the timeout streak both drives the tab-replacement threshold and arms the
      // short confirmation probe, so it must not outlive that evidence.
      consecutiveTimeouts = 0;

      /* The episode runs from its first tick on which the selection finds no video. The gentle rungs act on the selected video, and the selection answers none
       * while no video reads ready or while the video it keeps reads below ready, even beside another ready video, so a play or a source reload would act on
       * nothing. The stream waits what the gentle ladder would have - the buffering grace, then the play and source-reload rungs' graces - read from the
       * settings at this tick so a change to the grace applies to an episode already under way, and then navigates the page as the not-found ladder does, outside
       * any recovery's grace so a recovery that just ran is given its settling time first.
       */
      bufferingStartTime ??= now;

      const notReadyFor = now - bufferingStartTime;
      const gentleLadderWait = CONFIG.playback.bufferingGracePeriod + recoveryGracePeriods[1] + recoveryGracePeriods[2];

      if((notReadyFor < gentleLadderWait) || isWithinRecoveryGrace()) {

        emitStatusUpdate();

        return;
      }

      await navigateForUnplayableVideo({

        announce: (): void => {

          LOG.warn("No video has been ready to play for %s, so recovery will be attempted by %s.", formatProseDuration(notReadyFor), RECOVERY_METHODS.pageNavigation);
        },
        ending: VIDEO_NAVIGATION_ENDINGS.neverReady,
        now
      });

      return;
    }

    videoNotFoundCount++;

    LOG.warn("Video element not found (attempt %s/3). Context: %s, frames: %s, videoCount: %s.",
      videoNotFoundCount, contextType, frameCount, presence?.videoCount ?? 0);

    // Grace period: Wait for 2 consecutive failures before attempting context re-search, 3 before full navigation.
    if(videoNotFoundCount < 2) {

      emitStatusUpdate();

      return;
    }

    // After 2+ failures, try re-searching frames to see if video moved to a different context.
    if(videoNotFoundCount === 2) {

      LOG.debug("recovery:context", "Re-searching frames for video element.");

      try {

        const newContext = await findVideoContext(currentPage, profile, deps.clock);
        const validationState = await validateVideoElement(newContext, selectorType);

        if(validationState.found) {

          LOG.info("Video found in different context after re-search. readyState=%s.", validationState.readyState);

          adoptValidatedContext(newContext);
          emitStatusUpdate();

          return;
        }

        LOG.warn("Re-search did not find video in any frame.");
      } catch(error) {

        LOG.warn("Frame re-search failed: %s.", formatError(error));
      }

      emitStatusUpdate();

      return;
    }

    // After 3+ consecutive failures, escalate to full page navigation recovery.
    LOG.warn("Video element not found - recovering via %s.", RECOVERY_METHODS.pageNavigation);

    await navigateForUnplayableVideo({ ending: VIDEO_NAVIGATION_ENDINGS.notFound, now });
  }

  /**
   * Recovers a stream whose video the monitor cannot play by page navigation, the last rung of handleVideoNotFound for a page that shows no video and for one whose
   * video never becomes ready to play. The navigation runs as the main ladder's level-3 rung does - the breaker read before it, the page-reload limit, the
   * discontinuity and the grace window after it, and on success the fresh context with every tally reset - and the ending the caller hands it decides what it
   * names: the issue the status reports, the clause the page-reload limit's line ends on, and the ending handed to the stream's owner at that limit. The
   * buffering timer is cleared once the stop check has passed, so an episode the navigation does not cure is timed again from the next tick that finds no video
   * ready.
   * @param options - The navigation's ending, the tick's instant, and the caller's warning.
   * @param options.announce - Logs the caller's warning once the stop check has passed. Defaults to none, for a caller that warns before the check.
   * @param options.ending - What the navigation names.
   * @param options.now - The tick's instant, which the breaker and the recovery instant read.
   */
  async function navigateForUnplayableVideo({ announce, ending, now }: { announce?: () => void; ending: VideoNavigationEnding; now: number }): Promise<void> {

    // Post-await stop check guarding both breaker branches below. The only await on the path to here is the caller's presence check; a tick that resumed after the
    // monitor stopped must neither trip the breaker nor navigate, because the stream both would act on has already been terminated. No await separates the two
    // breaker branches, so this single check makes both inert.
    if(intervalCleared) {

      return;
    }

    // The caller's warning and the cleared timer follow the stop check, so a tick that resumed after the monitor stopped logs nothing and changes nothing.
    announce?.();

    bufferingStartTime = null;

    // Check circuit breaker for too many failures.
    const cbResult = checkCircuitBreaker(circuitBreaker, now);

    if(cbResult.shouldTrip) {

      LOG.error("Recovery failed after %s attempts - giving up on this source.", cbResult.totalCount);

      stopMonitoring();
      onSourceFailed("breakerTripped");

      return;
    }

    // Set escalation to level 3 to trigger page navigation. We skip lower levels since they act on the selected video, and the selection finds none.
    // Note: Keep state updates in sync with the main recovery path in executeRecoveryAction below.
    recoveryState.escalationLevel = 3;
    recoveryState.lastRecoveryTime = now;
    recoveryState.totalAttempts++;
    lastIssueType = ending.issueType;
    lastIssueTime = now;
    beginDisruption();

    recordRecoveryAttempt(metrics, RECOVERY_METHODS.pageNavigation, deps.clock.now());

    // Check page reload limit before attempting recovery.
    if(!isPageReloadAllowed()) {

      LOG.error("Page navigation rate limit reached (%s in %s minutes) - %s.", CONFIG.playback.maxPageReloads, Math.round(CONFIG.playback.pageReloadWindow / 60000),
        ending.limitClause);

      stopMonitoring();
      onSourceFailed(ending.ending);

      return;
    }

    const recoveryResult = await performPageNavigationRecovery();

    // The stream can terminate while the navigation above runs, and a limit screen its tune met can give up on the source. A resumption that lands after the
    // monitor stopped applies nothing - the discontinuity mark, the grace window, the context adoption, and the failure tally below would all describe a stream
    // that was torn down at the source or has left it.
    if(abandonRecoveryIfStopped()) {

      return;
    }

    // Page navigation disrupted the video stream. Mark a discontinuity regardless of navigation success so HLS clients resynchronize their decoders.
    markStreamDiscontinuity();

    // Open the grace window that gives page navigation time to take effect (L3 = 10 seconds). The helper reads the clock here, so the window is measured from
    // the completed recovery action rather than from the tick that began it.
    setRecoveryGracePeriod(3);

    if(recoveryResult.success && recoveryResult.newContext) {

      currentContext = recoveryResult.newContext;

      const settledAt = deps.clock.now();
      const duration = formatRecoveryDuration(metrics.currentRecoveryStartTime ?? settledAt, settledAt);

      LOG.info("Recovered in %s via %s.", duration, RECOVERY_METHODS.pageNavigation);

      recordRecoverySuccess(metrics, RECOVERY_METHODS.pageNavigation, settledAt);

      lastPageNavigationTime = deps.clock.now();
      resetRecoveryCounters();
      resetEscalationState();
      resetSegmentMonitoringState();
      resetResolutionState();
    } else {

      consecutiveNavigationFailures++;

      LOG.warn("Page navigation did not restore playback.");
    }

    recoveryState.inProgress = false;

    emitStatusUpdate();
  }

  /**
   * Monitors segment production health. Performs two independent checks:
   *
   * 1. Post-recovery verification: After L2/L3 recovery completes and the grace period ends, verifies that segments are actually being produced. This catches the case
   *    where recovery reports success but the capture's encoders have silently died.
   *
   * 2. Continuous staleness monitoring: Watches the segment index on every tick to detect spontaneous capture pipeline death, which stops segment production while
   *    the video element appears healthy. Fires when no new segments have been produced for SEGMENT_STALENESS_TIMEOUT.
   *
   * @param now - Current timestamp for timing calculations.
   * @param withinRecoveryGrace - Whether the monitor is within the post-recovery grace period.
   * @returns True if the tick should exit (after tab replacement trigger), false to continue.
   */
  async function monitorSegmentHealth(now: number, withinRecoveryGrace: boolean): Promise<boolean> {

    // Post-recovery segment verification. After recovery grace period ends, check that segments are flowing.
    if((segmentState.preRecoveryIndex !== null) && !withinRecoveryGrace) {

      // Start the segment wait timer when recovery grace period ends.
      segmentState.waitStartTime ??= now;

      // Check if segments are flowing by comparing current index to pre-recovery index.
      const entry = getStream(streamInfo.numericStreamId);
      const currentIndex = getStreamSegmenter(entry)?.getSegmentIndex() ?? null;

      if((currentIndex !== null) && (currentIndex > segmentState.preRecoveryIndex)) {

        // Segments are flowing - recovery actually succeeded. Clear tracking state.
        segmentState.preRecoveryIndex = null;
        segmentState.waitStartTime = null;
        segmentState.productionStalled = false;
      } else if((now - segmentState.waitStartTime) > SEGMENT_STALL_TIMEOUT) {

        // No new segments for SEGMENT_STALL_TIMEOUT after recovery grace period. The capture pipeline is dead.
        LOG.warn("No segments produced for %ss after recovery - capture pipeline may have stalled.", SEGMENT_STALL_TIMEOUT / 1000);
        logCaptureTrackAges(now);

        segmentState.productionStalled = true;
      }
    }

    // Continuous segment staleness monitoring. Runs on every healthy interval to detect spontaneous capture pipeline death.
    const streamEntry = getStream(streamInfo.numericStreamId);
    const segmenter = getStreamSegmenter(streamEntry);
    const currentSegmentIndex = segmenter?.getSegmentIndex() ?? 0;

    // A capture that keeps delivering past the index the latest stuck round ended at, its window read as a replacement's is, says the tab came free, so the
    // stuck-round tally clears once that window holds, and until then the held tab's freeze check reads the window.
    if(stuckRounds.count > 0) {

      stuckRounds.window = readDeliveryWindow({ index: currentSegmentIndex, now, window: stuckRounds.window });

      if(stuckRounds.window.phase === "held") {

        clearStuckRounds();
      } else {

        readHeldTabFreeze(stuckRounds.window, now);
      }
    }

    // A held tab's freeze the reading answered may have moved the stream to that tab, which stopped this monitor, so the tick ends here.
    if(intervalCleared) {

      return true;
    }

    // A segmenter the check has not seen, one the setup attached after the monitor started or a swap the reset did not read, starts the staleness clock at this
    // tick and from its own index, so the check never times a capture from before it existed and reads a capture that numbers its segments from zero alike.
    if((segmenter !== null) && (segmenter !== segmentState.seenSegmenter)) {

      segmentState.seenSegmenter = segmenter;
      segmentState.lastCheckedIndex = currentSegmentIndex;
      segmentState.lastSegmentAdvanceTime = now;
    }

    const stale = (segmenter !== null) && ((now - segmentState.lastSegmentAdvanceTime) > SEGMENT_STALENESS_TIMEOUT);

    if((currentSegmentIndex > segmentState.lastCheckedIndex) && streamEntry) {

      // A new segment was produced, so the staleness tracker restarts from it.
      segmentState.lastSegmentAdvanceTime = now;
      segmentState.lastCheckedIndex = currentSegmentIndex;
    } else if(streamEntry && !withinRecoveryGrace && stale && !isHeldTabArmed()) {

      /* Segment staleness detection. The segment index has not advanced for longer than SEGMENT_STALENESS_TIMEOUT. This catches the case where the
       * capture's encoders silently stop emitting data - the input Readable stream stays "open" (no end/error events) but no data events fire. The segmenter
       * receives nothing, produces no new segments, and the playlist freezes at the last known sequence number. The video element on the page continues
       * playing normally (currentTime advances, no errors), so all video health checks pass. Without this check, the stale playlist persists indefinitely.
       *
       * A capture whose video stops reaches this branch the same way, whether or not its audio continues. The capture muxer (createSampleMuxer in
       * capture/mux/muxer.ts) emits a fragment only when a video key closes a group of pictures or the recording ends, and every fragment carries video, so a
       * capture whose video stops emits no further fragment, the segmenter cuts no further segment, and the index freezes. A quiet picture keeps its keys and its
       * segments coming however few bytes they hold, which is why a segment's size is no stall signal and the index alone is read.
       *
       * The streamEntry guard prevents firing on a stream that was terminated mid-tick. The check arms on an attached segmenter, its clock started at the first
       * tick that read it, so a stream whose setup has attached no segmenter is never judged stale, and a capture that cuts nothing from its first index, the
       * index zero a stream with no placeholder starts at included, is judged stale a full timeout after the check first read it. The recovery grace guard
       * prevents false triggering during legitimate pauses (e.g., after tab replacement while the new capture pipeline is initializing).
       *
       * While the held tab's freeze check is armed, a ready tab of the channel's next source held beside the stream and a delivery window open, the branch is
       * held off and starts no replacement, because the check answers the freeze by moving the stream to that tab, at HELD_TAB_FREEZE_SEGMENTS of the stream's
       * own segment duration and never later than this bound. Outside a hold the branch reads the staleness timeout as it always does.
       */
      LOG.warn("No new segments produced for %ss - capture pipeline may have stalled.", SEGMENT_STALENESS_TIMEOUT / 1000);
      logCaptureTrackAges(now);

      // Replace the tab when a replacement can start, and otherwise raise the stalled-production flag. The recovery action reads that flag on this same tick and
      // terminates the stream, because no replacement can be started and the in-page ladder cannot revive a dead capture.
      if(canReplaceTab() && !recoveryState.inProgress) {

        recordFailureStart(metrics, segmentState.lastSegmentAdvanceTime);

        await executeTabReplacement("segment staleness", { kind: "stuck" });

        return true;
      } else if(!canReplaceTab()) {

        segmentState.productionStalled = true;
      }
    }

    return false;
  }

  /**
   * Logs how long each of the capture's tracks has gone without a frame, at debug under streaming:capture, right after a segment stall warning, so the stall
   * reads against which track stopped delivering. Nothing is read while the category is off, so nothing ahead of the stall's replacement can fail on it, and a
   * stream holding no capture session writes nothing.
   * @param now - The tick's instant.
   */
  function logCaptureTrackAges(now: number): void {

    if(!isCategoryEnabled("streaming:capture")) {

      return;
    }

    const entry = getStream(streamInfo.numericStreamId);
    const arrivals = ((entry && isCaptureIdentity(entry)) ? entry.identity.captureSession : null)?.lastSampleArrivals();

    if(!arrivals) {

      return;
    }

    const describe = (at: Nullable<number>): string => ((at === null) ? "has delivered no frame" : ("its last frame " + formatProseDuration(now - at) + " ago"));

    LOG.debug("streaming:capture", "Capture tracks at the stall: video %s, audio %s.", describe(arrivals.video), describe(arrivals.audio));
  }

  /**
   * Monitors video resolution against the best resolution the stream has delivered and triggers recovery for sustained ABR degradation. Uses a two-step escalation:
   * page reload (forces ABR restart), then tab replacement (fresh page with new network connections). Acceptance after both attempts is recorded on the peak record
   * and ends with the episode, so the ladder runs at most once per level the source has demonstrated rather than looping on content that is simply low-resolution.
   * Each step and the acceptance wait until the degraded picture has gone RESOLUTION_NO_CLIMB_PERIOD of readings without climbing, a reading larger than every
   * earlier one in the run starting the wait again, and a first step the page navigation limit defers tries again once its hold ends, keeping the wait it served.
   * Also logs how a counted degraded run ends when the picture climbs back: the restoration after a ladder step or an acceptance, and the recovery of a run that
   * healed on its own with no step issued. The ladder's steps, the restores after them and its acceptances are counted on the resolution metrics the stream's
   * end line reads, apart from the stall ladder's.
   *
   * @param now - Current timestamp for timing calculations.
   * @param state - Current video state with intrinsic resolution.
   * @param isProgressing - Whether the video is advancing.
   * @param withinRecoveryGrace - Whether the monitor is within the post-recovery grace period.
   * @returns True if the tick should exit (after recovery action), false to continue.
   */
  async function monitorResolutionDegradation(now: number, state: VideoState, isProgressing: boolean, withinRecoveryGrace: boolean): Promise<boolean> {

    // Only check when playback is healthy, outside recovery grace, and the video has non-zero intrinsic dimensions.
    if(!isGatedResolutionReading({ isProgressing, state, withinRecoveryGrace })) {

      return false;
    }

    const reading = { height: state.videoHeight, width: state.videoWidth };

    // The acceptance is read before the reading is folded in, because a reading larger than an accepted peak replaces the record with one not accepted.
    const acceptedBefore = resolutionState.peak?.accepted === true;
    const peak = updateResolutionPeak({ peak: resolutionState.peak, reading });

    resolutionState.peak = peak;

    const isDegraded = isResolutionDegraded({ peak, reading, threshold: RESOLUTION_RATIO_THRESHOLD });

    /* The picture is back above the degradation threshold: the episode is over, whatever the ladder had reached. Say so once, then clear every trace of the
     * episode - the accepted flag included - so a later drop starts a fresh ladder. The method the restore line names is read from the ladder step, which an
     * unrelated recovery may have zeroed while the acceptance stood, so the sentence stays truthful in every case.
     */
    if(!isDegraded) {

      /* A counted run that ends here, with no ladder step issued and no acceptance standing, healed on its own, and this line is its only trace, because no step
       * fired to leave one. A run cut short by a degraded reading inside the grace window after a recovery logs nothing, because it ended there with the picture
       * still degraded rather than healed. A run the ladder acted on is reported by the restore line below instead.
       */
      if((resolutionState.consecutiveDegradedReadings > 0) && (resolutionState.degradedReading !== null) && !peak.accepted && (resolutionState.recoveryAttempt === 0)) {

        LOG.info("Video resolution recovered on its own to %s after %s at %s (peak %s).", formatResolution(state.videoWidth, state.videoHeight),
          degradedFor(), formatResolution(resolutionState.degradedReading.width, resolutionState.degradedReading.height), formatResolution(peak.width, peak.height));
      }

      // A reading above the degradation threshold ends any run of degraded readings, so the count stays one of consecutive readings and dips that heal on their
      // own between ad breaks never add up to a recovery.
      resolutionState.consecutiveDegradedReadings = 0;

      if(peak.accepted || (resolutionState.recoveryAttempt > 0)) {

        const method = (resolutionState.recoveryAttempt === 1) ? RECOVERY_METHODS.pageNavigation :
          ((resolutionState.recoveryAttempt === 2) ? RECOVERY_METHODS.tabReplacement : "an unrelated recovery");
        const verb = describeResolutionOutcome({ peak, reading });

        LOG.info("Video resolution %s to %s\u00d7%s after %s.", verb, String(state.videoWidth), String(state.videoHeight), method);

        /* The restore counts follow what the line above names: a climb after the ladder's page reload or its tab replacement counts as that step's restore, and a
         * climb after an acceptance counts nothing more, because the ladder had given up there and its acceptance is already counted, the acceptance read before a
         * larger reading replaces the peak record.
         */
        if(!acceptedBefore) {

          if(resolutionState.recoveryAttempt === 1) {

            metrics.resolution.restoredByPageReload++;
          } else if(resolutionState.recoveryAttempt === 2) {

            metrics.resolution.restoredByTabReplacement++;
          }
        }

        resolutionState.graceEnd = 0;
        resolutionState.peak = { ...peak, accepted: false };
        resolutionState.recoveryAttempt = 0;
      }

      return false;
    }

    // A ladder that already ran to acceptance at this peak does not run again inside the same episode: the source has shown nothing better since.
    if(peak.accepted) {

      return false;
    }

    if(now >= resolutionState.graceEnd) {

      // A reading that begins a run starts the wait, and one larger than every earlier reading in the run is a climb that starts it again. Any other reading adds
      // one to the wait.
      if((resolutionState.consecutiveDegradedReadings === 0) || (resolutionState.runBest === null) || largerSize(reading, resolutionState.runBest)) {

        resolutionState.readingsSinceClimb = 1;
        resolutionState.runBest = reading;
      } else {

        resolutionState.readingsSinceClimb++;
      }

      resolutionState.consecutiveDegradedReadings++;
      resolutionState.degradedReading = reading;

      LOG.debug("recovery:resolution", "Video resolution: %s\u00d7%s (peak: %s\u00d7%s, area: %s%%, consecutive: %s, since the last climb: %s/%s).",
        String(state.videoWidth), String(state.videoHeight), String(peak.width), String(peak.height),
        String(Math.round(100 * resolutionAreaRatio({ peak, reading }))),
        String(resolutionState.consecutiveDegradedReadings), String(resolutionState.readingsSinceClimb), String(noClimbReadings));
    } else {

      resolutionState.consecutiveDegradedReadings = 0;
    }

    // Whether the run has gone the whole period without climbing, the one judgment every step below and the acceptance wait on. The count is read with it
    // because the readings since the climb are current only while a run is open.
    const waitServed = (resolutionState.consecutiveDegradedReadings > 0) && (resolutionState.readingsSinceClimb >= noClimbReadings);

    // Escalation step 1: page reload. Forces the service's ABR to restart quality negotiation. Only triggers once the picture has gone RESOLUTION_NO_CLIMB_PERIOD
    // without climbing, so a player still climbing out of a low rendition on its own is left to finish, and not before a deferred step's hold has ended.
    if(waitServed && (resolutionState.recoveryAttempt === 0) && (now >= resolutionState.deferredUntil)) {

      LOG.warn("Video resolution has been degraded to %s from its peak of %s for %s, so recovery will be attempted by %s.",
        formatResolution(state.videoWidth, state.videoHeight), formatResolution(peak.width, peak.height), degradedFor(), RECOVERY_METHODS.pageNavigation);

      beginDisruption();

      if(!isPageReloadAllowed()) {

        LOG.warn("Resolution recovery deferred - page navigation rate limit reached (%s in %s minutes).",
          CONFIG.playback.maxPageReloads, Math.round(CONFIG.playback.pageReloadWindow / 60000));

        // Hold the step for the grace period rather than retrying it on every tick. The hold keeps the run, so the step is tried again once the hold ends as long
        // as the picture has not climbed in the meantime.
        resolutionState.deferredUntil = now + RESOLUTION_GRACE_PERIOD;
        recoveryState.inProgress = false;

        emitStatusUpdate();

        return true;
      }

      // Count the page reload the ladder's first step issues. A reload the deferral above held back was never issued and is not counted, and counting before the
      // await keeps the reload counted for a stream that ends while it runs.
      metrics.resolution.pageReloads++;

      const recoveryResult = await performPageNavigationRecovery();

      // Same post-await stop check as the other navigation sites: a resumption after the monitor stopped applies neither the grace windows nor the ratchet step
      // below, since both would be bookkeeping for a stream that is gone.
      if(abandonRecoveryIfStopped()) {

        return true;
      }

      markStreamDiscontinuity();

      // Arm the shared recovery grace window unconditionally, mirroring the proactive-reload sibling. This is the one navigation path that would otherwise leave it
      // unarmed, letting the post-reload settle-in feed the general stall ladder and fire a colliding second recovery a couple of ticks later. Unconditional because
      // even a failed reload has a settle window that must not read as a fresh stall. This is the shared recoveryState.graceUntil, distinct from the
      // resolutionState.graceEnd cooldown set just below.
      setRecoveryGracePeriod(3);

      resolutionState.consecutiveDegradedReadings = 0;
      resolutionState.recoveryAttempt = 1;
      resolutionState.graceEnd = now + RESOLUTION_GRACE_PERIOD;

      if(recoveryResult.success && recoveryResult.newContext) {

        currentContext = recoveryResult.newContext;
        lastPageNavigationTime = deps.clock.now();

        // Reset the general-recovery state a successful reload made stale, composed for this site. Deliberately NOT resetResolutionState() (which the proactive-reload
        // sibling calls): that zeroes the recoveryAttempt ratchet set to 1 just above, collapsing the two-step resolution ladder into an endless step-1 loop. And
        // deliberately WITH resetEscalationState() (which the sibling omits): the sibling's caller guarantees a zero escalation level, but this path can run mid-cooldown
        // with a stale general-ladder level, and every ungated navigation sibling clears it.
        resetRecoveryCounters();
        resetSegmentMonitoringState();
        resetEscalationState();
      } else {

        LOG.warn("Resolution recovery via page navigation unsuccessful.");
      }

      recoveryState.inProgress = false;

      emitStatusUpdate();

      return true;
    }

    /* Escalation step 2: tab replacement. Creates a fresh page with new capture pipeline and network connections. A stream whose replacement closes its tab first
     * takes no step here: it is playing at the lower resolution, and closing its tab costs a gap when the replacement succeeds and ends the stream when it fails, so
     * it goes to acceptance as a stream no replacement can start for does.
     */
    if(waitServed && (resolutionState.recoveryAttempt === 1)) {

      if(canReplaceTab() && !replacementClosesFirst) {

        LOG.warn("Video resolution is still degraded at %s after %s, so recovery will be attempted again by %s.",
          formatResolution(state.videoWidth, state.videoHeight), degradedFor(), RECOVERY_METHODS.tabReplacement);

        // The picture played throughout, so a no-progress reading ahead of this tick is no part of what this replacement answers, and it times from its own attempt
        // unless a recovery is already pending, whose start stands.
        metrics.currentFailureStartTime = null;

        const attemptsBefore = metrics.tabReplacementAttempts;

        await executeTabReplacement("resolution degraded", { kind: "resolution" });

        // Count the tab replacement the ladder's second step issued, read from the attempt the replacement records as it begins, so one its gates deferred, or whose
        // settle of the last replacement ended the stream, is never counted. The beginning is decided inside the replacement, so the count follows its await, and a
        // stream that ends while its replacement runs writes its end summary without this step.
        if(metrics.tabReplacementAttempts > attemptsBefore) {

          metrics.resolution.tabReplacements++;
        }

        resolutionState.consecutiveDegradedReadings = 0;
        resolutionState.recoveryAttempt = 2;
        resolutionState.graceEnd = now + RESOLUTION_GRACE_PERIOD;

        return true;
      }

      // No replacement for this step - skip directly to acceptance.
      resolutionState.recoveryAttempt = 2;
    }

    /* Acceptance: still degraded after both recovery attempts. Log once and record the acceptance on the peak record, which is what holds the ladder for the rest
     * of this episode. The ladder step stays at 2 so the eventual restoration names the tab replacement, and the reading count is zeroed so no further step fires.
     */
    if(waitServed && (resolutionState.recoveryAttempt === 2)) {

      LOG.warn("Video resolution remains degraded (%s\u00d7%s against a %s\u00d7%s peak) after recovery attempts. The stream will continue at reduced quality.",
        String(state.videoWidth), String(state.videoHeight), String(peak.width), String(peak.height));

      resolutionState.consecutiveDegradedReadings = 0;
      resolutionState.peak = { ...peak, accepted: true };

      // Count the degraded run the ladder accepts at reduced quality, once for the episode, because the acceptance on the peak record holds the ladder from here.
      metrics.resolution.accepted++;
    }

    return false;
  }

  /**
   * Folds this tick into the first-minute observation and hands any event the fold reports to the stream's delivered-size recorder. A monitor given no recorder
   * observes nothing, and one that stopped while the tick awaited applies nothing, because the stream the event would describe is already gone.
   * @param options - The tick's instant and its reading.
   * @param options.now - The tick's instant.
   * @param options.reading - The tick's intrinsic size when the reading passes the resolution gate, or null when it does not.
   */
  function foldDeliveredSize({ now, reading }: { now: number; reading: Nullable<PixelSize> }): void {

    if(!onDeliveredSize || intervalCleared) {

      return;
    }

    /* A disruption counts against an open observation when it began at or after the instant the window opened. The comparison includes the opening instant
     * itself, because a recovery begun later in the tick that opened the window can stamp that same instant.
     */
    const observation = deliveredSizeObservation;
    const disruptedAt = recoveryState.lastDisruptionAt;
    const disrupted = (observation.phase === "open") && (disruptedAt !== null) && (disruptedAt >= observation.openedAt);
    const result = observeDeliveredSize({ disrupted, now, observation, reading });

    deliveredSizeObservation = result.observation;

    if(result.event) {

      onDeliveredSize(result.event);
    }
  }

  /**
   * Handles proactive page reload for sites with maxContinuousPlayback limits. Some streaming sites enforce a maximum continuous playback duration (e.g., NBC.com cuts
   * streams after 4 hours). This function proactively reloads the page before the site's limit expires to maintain uninterrupted streaming. The reload triggers
   * PROACTIVE_RELOAD_MARGIN_MS (2 minutes) before the configured limit.
   *
   * Only runs when playback is healthy (escalationLevel === 0), not within a recovery grace period, and progressing normally.
   *
   * @param now - Current timestamp for timing calculations.
   * @param state - Current video state.
   * @param isProgressing - Whether the video is advancing.
   * @param withinRecoveryGrace - Whether the monitor is within the post-recovery grace period.
   * @returns True if the tick should exit (after reload attempt or deferral), false to continue.
   */
  async function handleProactiveReload(now: number, state: VideoState, isProgressing: boolean, withinRecoveryGrace: boolean): Promise<boolean> {

    if((profile.maxContinuousPlayback === null) || (recoveryState.escalationLevel !== 0) || withinRecoveryGrace || !isProgressing || state.paused || state.error ||
      state.ended) {

      return false;
    }

    const maxPlaybackMs = profile.maxContinuousPlayback * 3600000;
    const elapsedMs = now - lastPageNavigationTime;

    if(elapsedMs < (maxPlaybackMs - PROACTIVE_RELOAD_MARGIN_MS)) {

      return false;
    }

    const elapsedHours = (elapsedMs / 3600000).toFixed(1);

    LOG.info("Proactive reload after %sh of continuous playback (site limit: %sh). Reloading page to prevent stream cutoff.",
      elapsedHours, String(profile.maxContinuousPlayback));

    beginDisruption();

    // Check page reload rate limit. Proactive reload is best-effort maintenance - if the reload budget is exhausted from recent error recoveries, we gracefully
    // yield. If the site eventually cuts the stream, normal error recovery handles it.
    if(!isPageReloadAllowed()) {

      LOG.warn("Proactive reload deferred - page navigation rate limit reached (%s in %s minutes).",
        CONFIG.playback.maxPageReloads, Math.round(CONFIG.playback.pageReloadWindow / 60000));

      // Set a grace period so this deferral does not re-trigger on every tick while the rate limit remains in effect. Level 3 is the bound a page navigation
      // would have taken, which is the action being deferred.
      setRecoveryGracePeriod(3);

      recoveryState.inProgress = false;

      emitStatusUpdate();

      return true;
    }

    const recoveryResult = await performPageNavigationRecovery();

    // Same post-await stop check as the other navigation sites: a resumption after the monitor stopped applies nothing, and the reload it was maintaining is
    // moot now that the stream is gone.
    if(abandonRecoveryIfStopped()) {

      return true;
    }

    markStreamDiscontinuity();
    setRecoveryGracePeriod(3);

    if(recoveryResult.success && recoveryResult.newContext) {

      currentContext = recoveryResult.newContext;
      lastPageNavigationTime = deps.clock.now();

      LOG.info("Proactive reload completed successfully.");

      resetRecoveryCounters();
      resetSegmentMonitoringState();
      resetResolutionState();
    } else {

      LOG.warn("Proactive reload unsuccessful. Will retry after recovery grace period.");
    }

    recoveryState.inProgress = false;

    emitStatusUpdate();

    return true;
  }

  /**
   * Executes recovery when the monitor has determined that recovery is needed. Handles issue-aware escalation:
   * - Paused issues try L1 (play/unmute) first since it works ~50% of the time for paused state
   * - Buffering issues skip L1 and go directly to L2 (source reload) since L1 never helps buffering
   * - If L2 has already been attempted, skip to L3 (page reload) since a second L2 always fails
   *
   * Also handles segment production stalls (direct escalation to tab replacement) and circuit breaker checks. Levels 1-2 use ensurePlayback() for in-page recovery,
   * level 3 uses performPageNavigationRecovery() for full page navigation.
   *
   * @param now - Current timestamp for timing calculations.
   * @param state - Current video state.
   * @param isProgressing - Whether the video is advancing.
   * @param isBuffering - Whether the video is actively buffering.
   * @returns True if the tick should exit (circuit breaker tripped or tab replacement triggered), false to continue.
   */
  async function executeRecoveryAction(now: number, state: VideoState, isProgressing: boolean, isBuffering: boolean): Promise<boolean> {

    // Post-await stop check, covering every exit below it. The tick awaited getVideoState before calling this; a tick that resumed after the monitor stopped must
    // trip nothing and attempt nothing, because the accounting, the log, the replacement, and the termination would all describe a stream that has already ended.
    // Return terminal so the tick exits without further work.
    if(intervalCleared) {

      return true;
    }

    /* Segment production stall handling. The capture pipeline is dead and the in-page ladder cannot revive a capture, so a replacement is the one cure. When none
     * can start, the stream is unrecoverable: every rung the ladder would run spends an attempt and part of the breaker's window on a stream it cannot save, while
     * holding open the relaunch that would cure a marked browser. So the monitor gives up on the source at once, an ending that ends the stream, which is the
     * judgment the unresponsive-tab branch already makes.
     */
    if(segmentState.productionStalled) {

      if(canReplaceTab()) {

        LOG.warn("Capture pipeline still stalled - escalating to %s.", RECOVERY_METHODS.tabReplacement);

        recordFailureStart(metrics, segmentState.lastSegmentAdvanceTime);

        await executeTabReplacement("capture pipeline stalled", { kind: "stuck" });

        return true;
      }

      LOG.error("Capture pipeline stalled and tab replacement is unavailable (%s) - giving up on this source.", tabReplacementUnavailableReason());

      stopMonitoring();
      onSourceFailed("captureStalled");

      return true;
    }

    // Check circuit breaker for too many failures.
    const cbResult = checkCircuitBreaker(circuitBreaker, now);

    if(cbResult.shouldTrip) {

      logCircuitBreakerTrip(cbResult.totalCount, now);

      stopMonitoring();
      onSourceFailed("breakerTripped");

      return true;
    }

    // Issue-aware escalation. The escalation ladder is the pure computeNextRecoveryLevel core in recovery.ts; the later L3-to-L2 fallback under a navigation rate
    // limit stays here in the executor because it is entangled with the async navigation attempt.
    const issueCategory = getIssueCategory(state, !isProgressing, isBuffering);
    const nextLevel = computeNextRecoveryLevel({

      currentEscalationLevel: recoveryState.escalationLevel,
      issueCategory,
      sourceReloadAttempted: recoveryState.sourceReloadAttempted
    });

    // Note: Keep state updates in sync with the video-not-found recovery path in navigateForUnplayableVideo above.
    recoveryState.escalationLevel = nextLevel;
    recoveryState.lastRecoveryTime = now;
    recoveryState.totalAttempts++;

    // Get recovery method name for logging and metrics.
    const recoveryMethod = getRecoveryMethod(recoveryState.escalationLevel);

    // Store issue type and time for UI display.
    const issueType = formatIssueType(state, !isProgressing, isBuffering);

    lastIssueType = issueType;
    lastIssueTime = now;

    // If a previous recovery was pending (L1 or L2 that didn't result in healthy playback), log that it was unsuccessful before starting the new attempt.
    if(metrics.currentRecoveryMethod !== null) {

      LOG.warn("%s did not resolve the issue - escalating to %s.", capitalize(metrics.currentRecoveryMethod), recoveryMethod);
    } else {

      const issueDesc = getIssueDescription(issueCategory);

      LOG.warn("Playback %s - recovering via %s.", issueDesc, recoveryMethod);
    }

    recordRecoveryAttempt(metrics, recoveryMethod, deps.clock.now());

    // For L2/L3 recovery, record the current segment index so we can verify segments are flowing after recovery completes.
    if(recoveryState.escalationLevel >= 2) {

      const entry = getStream(streamInfo.numericStreamId);

      segmentState.preRecoveryIndex = getStreamSegmenter(entry)?.getSegmentIndex() ?? null;
      segmentState.waitStartTime = null;
    }

    beginDisruption();

    try {

      // Levels 1-2: In-page recovery via ensurePlayback().
      if(recoveryState.escalationLevel <= 2) {

        await ensurePlayback(currentPage, currentContext, profile,
          { clock: deps.clock, recoveryLevel: recoveryState.escalationLevel, skipNativeFullscreen: true });

        // The stream can terminate while ensurePlayback runs. A resumption after the monitor stopped applies none of the settlement below - the source-reload
        // mark, the discontinuity, the grace window, the resolution reset. Returning true is what makes the caller exit the tick immediately.
        if(abandonRecoveryIfStopped()) {

          return true;
        }

        if(recoveryState.escalationLevel === 2) {

          recoveryState.sourceReloadAttempted = true;

          markStreamDiscontinuity();
        }

        setRecoveryGracePeriod(recoveryState.escalationLevel);
        resetResolutionState();
      } else {

        // Level 3: Page navigation recovery.

        // Safety check: If page navigation has failed twice consecutively, fall back to source reload.
        if(consecutiveNavigationFailures >= 2) {

          LOG.warn("Page navigation has failed %s consecutive times - falling back to source reload.",
            consecutiveNavigationFailures);

          recoveryState.escalationLevel = 2;
          consecutiveNavigationFailures = 0;

          recoveryState.sourceReloadAttempted = false;
        } else {

          if(!isPageReloadAllowed()) {

            LOG.warn("Page navigation rate limit reached (%s in %s minutes) - falling back to source reload.",
              CONFIG.playback.maxPageReloads, Math.round(CONFIG.playback.pageReloadWindow / 60000));

            recoveryState.escalationLevel = 2;

            recoveryState.sourceReloadAttempted = false;
          } else {

            const recoveryResult = await performPageNavigationRecovery();

            // Same post-await stop check as the other navigation sites. The exit value here is true, not the false this function returns on normal completion:
            // false means "continue the tick", and a tick running against a terminated stream has nothing left to do.
            if(abandonRecoveryIfStopped()) {

              return true;
            }

            markStreamDiscontinuity();

            setRecoveryGracePeriod(3);

            if(recoveryResult.success && recoveryResult.newContext) {

              currentContext = recoveryResult.newContext;

              const settledAt = deps.clock.now();
              const duration = formatRecoveryDuration(metrics.currentRecoveryStartTime ?? settledAt, settledAt);

              LOG.info("Recovered in %s via %s.", duration, RECOVERY_METHODS.pageNavigation);

              recordRecoverySuccess(metrics, RECOVERY_METHODS.pageNavigation, settledAt);

              lastPageNavigationTime = deps.clock.now();
              resetRecoveryCounters();
              resetEscalationState();
              resetSegmentMonitoringState();
              resetResolutionState();
            } else {

              consecutiveNavigationFailures++;

              LOG.warn("Page navigation did not restore playback (attempt %s/2).", consecutiveNavigationFailures);
            }
          }
        }
      }
    } catch(error) {

      LOG.warn("Recovery via %s failed: %s.", getRecoveryMethod(recoveryState.escalationLevel), formatError(error));
    }

    recoveryState.inProgress = false;

    return false;
  }

  /**
   * Reads the used size of a page's object heap. The command needs no domain enabled, so the session opened for it observes nothing, and at this read's cadence a
   * session per read costs less than one held across a stream's swaps and its stop. The attach and the read each wait under the confirmation probe's bound, and a
   * session that attaches after its bound gave up is detached as it arrives.
   * @param page - The page to read.
   * @returns The heap's used size in bytes.
   */
  async function readPageObjectHeap(page: Page): Promise<number> {

    const bound = { clock: deps.clock, timeoutMs: UNRESPONSIVE_PROBE_TIMEOUT };
    const session = await withDisposingBound(() => page.createCDPSession(), async (late) => late?.detach(), bound);

    try {

      return (await withEvaluateBound(() => session.send("Runtime.getHeapUsage"), bound)).embedderHeapUsedSize;
    } finally {

      // The detach is fired rather than awaited, so no read waits on its round trip, whether it answered, lapsed or was refused, and a detach that rejects changes
      // nothing the caller sees.
      void session.detach().catch(() => { /* The session may already be detached. */ });
    }
  }

  // The fullscreen correction.

  /**
   * Whether a fullscreen correction may run now: not once the monitor has stopped, not while a recovery runs, which can raise the video or reload its page under
   * a correction, not while a login session is on screen, whose view a tab hold would take the shared window from, and not while the registry holds the stream as
   * native, which has no capture to restore. Every trigger reads it, and each correction asks it again right before its tab hold.
   * @returns True when a correction may run.
   */
  function mayCorrect(): boolean {

    return !intervalCleared && !recoveryState.inProgress && !deps.isLoginOnScreen() && (getStream(streamInfo.numericStreamId)?.identity.mode !== "native");
  }

  /**
   * The one rule every stuck warning follows, the correction's and the reinforcement's alike: a warning is due when none stands, or when the one that stands is
   * at least STUCK_WARNING_REPEAT_MS old.
   * @param warnedAt - The clock instant of the last warning, or null when none stands.
   * @returns True when the warning is due.
   */
  function isStuckWarningDue(warnedAt: Nullable<number>): boolean {

    return (warnedAt === null) || ((deps.clock.now() - warnedAt) >= STUCK_WARNING_REPEAT_MS);
  }

  /**
   * Sets an episode back, for a correction that took its tab hold and restored nothing, or for a hold the site undid. Each setback doubles the back-off before the
   * next attempt, up to a minute of ticks, and a setback whose back-off is at that cap warns that the episode is stuck when the warning is due.
   * @param tally - The tallies of the episode the setback lands on, its attempts already counted.
   * @returns The episode, trying, its retry due once the back-off has passed.
   */
  function setBackFullscreenEpisode(tally: FullscreenEpisodeTally): TryingFullscreenEpisode {

    const setbacks = tally.setbacks + 1;
    const backoff = Math.min(2 ** (setbacks - 1), MINUTE_OF_TICKS);

    let stuckWarnedAt = tally.stuckWarnedAt;

    if((backoff === MINUTE_OF_TICKS) && isStuckWarningDue(stuckWarnedAt)) {

      LOG.warn("PrismCast still could not keep the fullscreen on the video after %d attempts.", tally.attempts);

      stuckWarnedAt = deps.clock.now();
    }

    return { attempts: tally.attempts, phase: "trying", relapsed: tally.relapsed, retryAtTick: reaffirmTickCounter + backoff, setbacks, stuckWarnedAt };
  }

  /**
   * Notes a correction's answer on the episode. A correction that declined or was not needed moves nothing, so a trying episode's retry stays due. A fix opens an
   * episode, or ends a trying one's attempts, holding for a minute of ticks; a failure opens an episode, or counts another attempt in a trying one, as a setback.
   * @param restore - The correction's answer.
   */
  function noteFullscreenRestore(restore: FullscreenRestore): void {

    // A correction runs only while no episode holds, so an answer never meets a holding episode, and one that did would leave it as it is.
    if(fullscreenEpisode?.phase === "holding") {

      return;
    }

    const tally: FullscreenEpisodeTally = fullscreenEpisode ?? { attempts: 0, relapsed: false, setbacks: 0, stuckWarnedAt: null };
    const attempts = tally.attempts + 1;

    switch(restore.result) {

      case "declined":
      case "not-needed": {

        return;
      }

      case "restored": {

        if(!fullscreenEpisode) {

          if(restore.cause === "other") {

            LOG.info("The site took over the fullscreen, so PrismCast gave it back to the video.");
          } else {

            LOG.info("The video dropped out of fullscreen, so PrismCast made it fullscreen again.");
          }
        }

        fullscreenEpisode = { attempts, closeAtTick: reaffirmTickCounter + MINUTE_OF_TICKS, origin: "correction", phase: "holding", relapsed: tally.relapsed,
          setbacks: tally.setbacks, stuckWarnedAt: tally.stuckWarnedAt };

        return;
      }

      case "failed": {

        if(!fullscreenEpisode) {

          if(restore.cause === "other") {

            LOG.info("The site took over the fullscreen, and PrismCast could not give it back to the video. It will keep trying.");
          } else {

            LOG.info("The video dropped out of fullscreen, and PrismCast could not make it fullscreen again. It will keep trying.");
          }
        }

        fullscreenEpisode = setBackFullscreenEpisode({ ...tally, attempts });

        return;
      }
    }
  }

  /**
   * Closes a holding episode whose minute has passed on a steady reading of the whole chain. A hold the chain began on its own reports the video's return, a
   * correction's fix after more than one attempt reports the attempts it took, and a first-attempt fix, already reported when it landed, adds nothing; every
   * close then logs at debug, so a watch of the episode ends on an event.
   * @param episode - The holding episode to close.
   */
  function closeFullscreenEpisode(episode: HoldingFullscreenEpisode): void {

    const plural = (episode.attempts === 1) ? "" : "s";

    if(episode.origin === "chain") {

      LOG.info("The video has the fullscreen again after %d attempt%s.", episode.attempts, plural);
    } else if(episode.attempts > 1) {

      LOG.info("PrismCast gave the fullscreen back to the video after %d attempts.", episode.attempts);
    }

    LOG.debug("browser:video", "The video held the fullscreen for a minute, so the episode closed after %d attempt%s.", episode.attempts, plural);

    fullscreenEpisode = null;
  }

  /**
   * Runs a fullscreen correction when the episode allows one: at once for a loss with no episode open, never while an episode holds, since the steady ticks
   * judge its chain, and in a trying episode only from its retryAtTick on. One correction runs at a time; a fullscreen change heard while one runs earns a
   * single re-run once it ends, judged by the episode as it then stands, and any other trigger meanwhile is dropped, the next steady tick reading the chain
   * again. The correction runs in the stream's context and is never awaited, and its answer is noted only while the monitor still runs and the page it
   * corrected is still the monitored one.
   * @param trigger - What asked for the correction: the page's own fullscreen change, the monitor's start, or a steady tick that read the chain broken.
   */
  function correctFullscreen(trigger: "change" | "start" | "tick"): void {

    if(!mayCorrect()) {

      return;
    }

    if(fullscreenDispatch !== "idle") {

      if(trigger === "change") {

        fullscreenDispatch = "rerun";
      }

      return;
    }

    if((fullscreenEpisode?.phase === "holding") || ((fullscreenEpisode?.phase === "trying") && (reaffirmTickCounter < fullscreenEpisode.retryAtTick))) {

      return;
    }

    fullscreenDispatch = "running";

    const targetPage = currentPage;

    void runWithStreamContext(streamContext, async (): Promise<void> => {

      try {

        const restore = await deps.restoreVideoFullscreen(currentPage, currentContext, selectorType, (): boolean => mayCorrect() && (currentPage === targetPage));

        // A correction that took the tab hold requested the video's fullscreen, which restores a minimized window, so the window is settled whether or not the
        // monitor still runs. A correction that declined or had nothing to do raised nothing.
        if((restore.result === "failed") || (restore.result === "restored")) {

          void deps.syncWindowVisibility();
        }

        if(!intervalCleared && (targetPage === currentPage)) {

          noteFullscreenRestore(restore);
        }
      } catch(error) {

        LOG.debug("browser:video", "The fullscreen correction could not run: %s.", formatError(error));
      } finally {

        const rerun = fullscreenDispatch === "rerun";

        fullscreenDispatch = "idle";

        if(rerun) {

          correctFullscreen("change");
        }
      }
    });
  }

  /**
   * Enrolls this monitor for the current page's fullscreen changes, removing its enrollment on the page it watched before.
   */
  function watchPageFullscreen(): void {

    removeFullscreenWatch?.();
    removeFullscreenWatch = deps.watchFullscreenChanges(currentPage, (): void => correctFullscreen("change"));
  }

  /**
   * Arms the crash answer on the current page. Puppeteer raises a page's error event for a renderer crash alone, outside any stream's context, and a crashed renderer
   * never answers a read, so a tick blocked on one would hold every later firing until the evaluate bound lapsed. The close is what ends that wait: it rejects the read,
   * the tick ends, and the next firing outside a recovery and its grace answers through the dead-recording check, the one path every dead recording takes. A close that
   * fails leaves the page open and the crash unrecorded, so the evaluate timeouts replace the hung tab as they would had no crash been reported.
   *
   * A stream with no attached segmenter is left alone. A pending one may still turn native, whose monitor a closed page stops with the stream still running, so its
   * crash takes the timeouts. A native stream has no capture to replace, and no timeouts read its page. A page keeps its listeners until it closes, so this one is
   * never removed, and the handler asks whether its page is still the stream's.
   *
   * The crash's instant is the failure's start, unless an earlier one stands. On a static capture a refused close clears it along with the crash, because no later tick
   * would, and the attempt a much later dead recording draws would otherwise time from a crash the page outlived. On any other stream it stands, because later ticks
   * answer it and an earlier instant must not be lost.
   *
   * A tab held beside the stream closes on its crash as the stream's page does, which ends its capture, so a switch to it finds the capture ended rather than
   * waiting out reads on a dead renderer. It writes nothing to the stream's figures, the crash's instant and a refused close's clear alike: the figures its monitor
   * was handed are the stream's, timing the failures of the source the stream plays for its recovery lines and its end summary.
   */
  function watchPageCrash(): void {

    const watched = currentPage;

    watched.on("error", (): void => {

      if(intervalCleared || (watched !== currentPage) || (getStreamSegmenter(getStream(streamInfo.numericStreamId)) === null)) {

        return;
      }

      const heldBeside = isHeldBesideStream();

      rendererCrashed = true;

      if(!heldBeside) {

        recordFailureStart(metrics, deps.clock.now());
      }

      void runWithStreamContext(streamContext, async (): Promise<void> => {

        try {

          await watched.close();
        } catch(error) {

          rendererCrashed = false;

          if(!heldBeside && profile.staticCapture) {

            metrics.currentFailureStartTime = null;
          }

          LOG.debug("recovery:tab", "Could not close the page whose renderer crashed: %s.", formatError(error));
        }
      });
    });
  }

  /**
   * The backstop: a steady tick's reading of the fullscreen chain, and the move it makes on the episode. The read runs inside the recovery grace too, on the
   * confirmation probe's bound, so a hung ancestor holds a tick no longer than a probe would. A correction that is running when the tick arrives, or that starts
   * while the read is pending, owns the episode, so the tick then reads or applies nothing.
   *
   * A holding episode closes on a reading of the whole chain once its minute has passed, and a loss read while it holds is a relapse that sets it back, unless the
   * loss lands inside the recovery grace, where it is the recovery's doing and is corrected at once with no setback. A trying episode whose chain came back without
   * a correction holds on its own. A loss read with no episode open, or in a trying episode, asks for a correction, which the episode's own rules then judge. A
   * read that answers nothing moves nothing.
   * @param withinRecoveryGrace - Whether the tick is inside the post-recovery grace window.
   * @returns Whether the tick's styling re-apply may run: not while a correction runs or overtook the read, and not on a broken chain a correction can answer,
   *          where a raise over another element restores nothing and a re-apply counted there would double the stuck warning. A chain that dropped out while no
   *          correction can be dispatched, a login on screen holding them off, lets the re-apply run, because nothing else keeps that video filling the viewport
   *          until a correction can run again; a chain another element holds keeps it off even then.
   */
  async function readFullscreenChain(withinRecoveryGrace: boolean): Promise<boolean> {

    // The dispatch is read through a function at each check, because a correction can start while the read below is pending.
    const correctionRunning = (): boolean => fullscreenDispatch !== "idle";

    if(correctionRunning()) {

      return false;
    }

    // Each transition replaces the episode's record, so finding the same record after the read means no correction moved the episode, its attempts included.
    const episode = fullscreenEpisode;
    const owner = await deps.readFullscreenOwner(currentContext, selectorType, { clock: deps.clock, timeoutMs: UNRESPONSIVE_PROBE_TIMEOUT });

    if(correctionRunning() || (fullscreenEpisode !== episode)) {

      return false;
    }

    if(owner === null) {

      return true;
    }

    if(owner === "video") {

      if((episode?.phase === "holding") && (reaffirmTickCounter >= episode.closeAtTick)) {

        closeFullscreenEpisode(episode);
      } else if(episode?.phase === "trying") {

        fullscreenEpisode = { attempts: episode.attempts, closeAtTick: reaffirmTickCounter + MINUTE_OF_TICKS, origin: "chain", phase: "holding",
          relapsed: episode.relapsed, setbacks: episode.setbacks, stuckWarnedAt: episode.stuckWarnedAt };
      }

      return true;
    }

    if(episode?.phase !== "holding") {

      correctFullscreen("tick");

      return (owner === "none") && !mayCorrect();
    }

    if(withinRecoveryGrace) {

      fullscreenEpisode = { attempts: episode.attempts, phase: "trying", relapsed: episode.relapsed, retryAtTick: reaffirmTickCounter, setbacks: episode.setbacks,
        stuckWarnedAt: episode.stuckWarnedAt };

      correctFullscreen("tick");

      return false;
    }

    if(!episode.relapsed) {

      LOG.info("The site keeps taking the fullscreen back, so PrismCast will retry more slowly.");
    }

    fullscreenEpisode = setBackFullscreenEpisode({ ...episode, relapsed: true });

    return false;
  }

  /**
   * Dispatches one tick body and holds the serialization flag for that body's whole lifetime. This is the only writer of tickInProgress: the flag is raised here
   * before the body starts and released when its promise settles, so no other site can leave it stuck raised and starve the monitor.
   *
   * The catch is the backstop for both dispatch branches. The capture branch's body ends in its own escape handler, but the native branch's does not, so a throw
   * out of the native health check would otherwise surface as an unhandled rejection. Both branches hand back the promise of an async call, which is what
   * guarantees the settlement handlers attach at all - a body that could throw synchronously would skip them and wedge the flag.
   * @param body - The tick body to run. Its promise settling is what releases the flag.
   */
  const dispatchSerializedTick = (body: () => Promise<unknown>): void => {

    tickInProgress = true;

    void body().catch((dispatchError: unknown) => {

      LOG.warn("Monitor tick dispatch failed: %s.", formatError(dispatchError));
    }).finally(() => {

      tickInProgress = false;
    });
  };

  /* Main monitoring interval. This runs every MONITOR_INTERVAL milliseconds to check video state and trigger recovery when needed.
   *
   * Every early return must call emitStatusUpdate() before returning (except when the stream is terminating, e.g., page closed or circuit breaker tripped). This
   * ensures SSE clients always have current status data (duration, memory, health) even during recovery, buffering, or video search periods. Without this, the
   * streamStatuses map becomes stale and new SSE connections receive outdated snapshots.
   *
   * Check ordering, in the sequence the callback applies them:
   *
   * 1. intervalCleared, for explicit cleanup.
   * 2. isHeldBesideStream(), for a tab the stream's owner holds beside the stream, whose monitor reports no status and starts no recovery until the stream moves
   *    to its tab.
   * 3. tickInProgress, so a firing that lands while the previous body is still running skips instead of stacking a second body on the same counters.
   * 4. recoveryState.inProgress. On the capture path this covers the window a recovery await holds open inside a tick body; on the native path it is the only
   *    guard there is, since a native recovery is launched fire-and-forget and outlives the tick that started it.
   * 5. The dead-recording check, for a capture stream whose segmenter is attached and whose recording ended or whose tab closed, outside the recovery grace. It
   *    comes before the closed-page and static-capture returns, which a closed tab and a static capture would otherwise leave on unanswered, and after the
   *    recovery check for the reason the closed-page check is: a replacement in flight retires the page this monitor holds.
   * 6. currentPage.isClosed(), for page termination outside of recovery, which stops the monitor only for a stream the registry no longer holds as a capture
   *    stream; a registered capture stream's closed page is the dead-recording check's to answer. It must come after the recovery check: the page reference this
   *    monitor holds is the one a replacement is about to retire, and the swap closes it, so a tick landing between the close and applyTabReplacementSuccess's
   *    re-point would read the closed page and clear the interval mid-recovery, stopping status updates permanently.
   */
  const interval = deps.clock.schedule((): void => {

    // Stop monitoring if cleanup was requested.
    if(intervalCleared) {

      stopMonitoring();

      return;
    }

    /* The tick acts only for the page the stream plays. A tab the owner holds beside the stream has a monitor of its own that watches a page the entry does not hold
     * yet, and that monitor reports no status and starts no recovery, since each would describe the stream's own page, until the stream moves to its tab. A
     * stream whose setup has not filled its entry holds no page, and its monitor acts.
     */
    if(isHeldBesideStream()) {

      heldOff = true;

      return;
    }

    // A held tab's monitor starts its picture's grace on its first tick on the stream's page. It read no picture while held, so the grace its creation set can
    // have run out unread, and the grace is what gives the player time to ramp up before a low rendition counts as degraded.
    if(heldOff) {

      heldOff = false;
      resolutionState.graceEnd = deps.clock.now() + RESOLUTION_GRACE_PERIOD;
    }

    // Skip this firing if the previous tick body has not settled. Emit status so SSE clients keep seeing current duration, memory, and health while a long read
    // is outstanding.
    if(tickInProgress) {

      emitStatusUpdate();

      return;
    }

    // Skip health checks if a recovery operation is in progress. During tab replacement, the old page will be closed but we must keep the interval running until the
    // new page is assigned. Emit status so SSE clients see current state (health, duration, memory) even during recovery.
    if(recoveryState.inProgress) {

      emitStatusUpdate();

      return;
    }

    /* The dead-recording check. A capture stream whose segmenter is attached and whose recording is gone, its session reading ended or its tab closed, is the
     * ladder's to answer, and this is the one place every capture stream's tick passes: it precedes the closed-page return, which a closed tab would otherwise
     * take, and the static-capture return, which a static capture always takes. The page's closed state is read beside the flag because the page closes on the
     * DevTools connection while the recording's socket closes on its own, in either order, so a tick can see the tab gone before the session reads ended. A
     * stream whose segmenter has not attached yet is the setup's, which terminates a stream whose recording ended before the attach.
     *
     * Inside the recovery grace the check falls through to the rest of the tick, so a replacement that just armed the window is given its settling time, and the
     * first tick after the window answers a death that is still there. The death is counted before the ladder acts, so a death whose replacement then fails counts
     * twice, the death here and the failed repair in the exhaustion path, which are distinct failures. A death on a capture that never delivered after its swap
     * counts once, as that swap's failed round, so a fault that recurs on every fresh capture before it delivers ends through whichever bound it reaches first,
     * the stuck-round tally or the breaker.
     *
     * The check leaves these windows unguarded. A tick landing between a recording's socket closing and the browser's disconnect event can start a replacement on a dead
     * browser, which the failed-replacement net in handleExhaustedTabReplacement ends in a termination and the disconnect handler ends for every stream. A tick
     * landing between a lost offscreen document closing a recording's socket and the impairment mark that follows its control socket's close can start a
     * replacement the acquisition's refusal then ends through the same net. Neither buys a guard.
     */
    const tickEntry = getStream(streamInfo.numericStreamId);
    const tickSession = (tickEntry && isCaptureIdentity(tickEntry)) ? tickEntry.identity.captureSession : null;

    if(tickSession && (getStreamSegmenter(tickEntry) !== null) && (tickSession.ended || currentPage.isClosed()) && !isWithinRecoveryGrace()) {

      // The crash reads first, because the close that answers it also ends the recording and closes the tab, each of which would otherwise name the death.
      const sessionCause = tickSession.ended ? "recordingEnded" : "tabClosed";
      const cause = rendererCrashed ? "rendererCrashed" : sessionCause;

      dispatchSerializedTick(() => runWithStreamContext(streamContext, async () => answerDeadRecording(cause)));

      return;
    }

    /* A closed page outside of recovery. The monitor stops when the registry no longer holds the stream as a capture stream: a termination or a browser disconnect
     * already ran, or the stream is native. A registered capture stream's closed page is a dead recording instead, so the monitor keeps reporting status: the
     * check above answers it once the segmenter is attached and the recovery grace has passed, and before the attach the setup ends the stream, whose closed tab
     * ends its recording ahead of the segmenter's attach, terminateStream disposing this monitor with the entry.
     */
    if(currentPage.isClosed()) {

      if(holdsCaptureStream()) {

        emitStatusUpdate();

        return;
      }

      stopMonitoring();

      return;
    }

    /* The catch-all for capture composition, on the one path every live capture stream's tick passes through - static captures included, which is why it precedes
     * the static-capture return below. Chrome composes the capture of a selected tab from the window's fitted presentation, and re-issuing the page's own declared
     * metrics moves the composition back to the emulated surface; firing it on a cadence means any disturbance, from any cause known or unknown, is corrected
     * within about a minute rather than lasting for the recording. The registry is read again here rather than reusing the native check below, which sits on the
     * far side of that return. The command uses currentPage, the reference tab replacement updates, and the stream context is re-established because an interval
     * callback does not inherit it - so a rejection logs under this stream's own prefix.
     */
    reaffirmTickCounter++;

    if(((reaffirmTickCounter % SURFACE_REAFFIRM_TICK_INTERVAL) === 0) && (getStream(streamInfo.numericStreamId)?.identity.mode !== "native")) {

      void runWithStreamContext(streamContext, async (): Promise<void> => {

        try {

          await reaffirmCaptureSurface(currentPage);
        } catch(error) {

          LOG.debug("browser:lifecycle", "Could not re-affirm the capture surface: %s.", formatError(error));
        }
      });
    }

    /* The stream page's memory, read on the same timeline every five minutes at this stream's cadence and never awaited by the tick, so a page whose memory or DOM
     * grows over a long stream shows the trend in the log and a page whose object heap passes its limit warns once. The warning reads the object heap, so that read
     * always runs. The debug line is the metrics read's only reader, so the metrics read runs only while recovery:tab is enabled and costs no round trip to Chrome
     * otherwise. A renderer too busy to answer is what the tick's own reads detect, so each read takes the confirmation probe's short bound rather than the evaluate
     * default. The page is taken as the reads start, and nothing is reported, warned or read further once that page is no longer the stream's page or the monitor has
     * stopped...a read a replacement or a stop overtook describes a page the stream has left.
     */
    if((reaffirmTickCounter % PAGE_METRICS_TICK_INTERVAL) === 0) {

      const metricsPage = currentPage;
      const holdsPage = (): boolean => !intervalCleared && (metricsPage === currentPage);

      void runWithStreamContext(streamContext, async (): Promise<void> => {

        let objectHeap: Nullable<number> = null;

        try {

          objectHeap = await readPageObjectHeap(metricsPage);
        } catch(error) {

          if(holdsPage()) {

            LOG.debug("recovery:tab", "Could not read the stream page's object heap: %s.", formatError(error));
          }
        }

        if(!holdsPage()) {

          return;
        }

        if((objectHeap !== null) && (objectHeap >= PAGE_OBJECT_HEAP_WARNING_BYTES) && (objectHeapWarnedPage !== metricsPage)) {

          objectHeapWarnedPage = metricsPage;

          LOG.warn("The stream page's object heap has reached %s, past the %s a healthy page stays under, and the page may crash.", formatMegabytes(objectHeap),
            formatMegabytes(PAGE_OBJECT_HEAP_WARNING_BYTES));
        }

        if(!isCategoryEnabled("recovery:tab")) {

          return;
        }

        try {

          const metrics = await withEvaluateBound(() => metricsPage.metrics(), { clock: deps.clock, timeoutMs: UNRESPONSIVE_PROBE_TIMEOUT });
          const heap = (metrics.JSHeapUsedSize === undefined) ? "unknown" : formatMegabytes(metrics.JSHeapUsedSize);
          const taskTime = (metrics.TaskDuration === undefined) ? "unknown" : formatProseDuration(metrics.TaskDuration * 1000, { beforeNoun: true });

          LOG.debug("recovery:tab", "Stream page metrics: heap %s, object heap %s, %s DOM nodes, %s listeners, %s task time so far.", heap,
            (objectHeap === null) ? "unknown" : formatMegabytes(objectHeap), metrics.Nodes ?? "unknown", metrics.JSEventListeners ?? "unknown", taskTime);
        } catch(error) {

          if(holdsPage()) {

            LOG.debug("recovery:tab", "Could not read the stream page's metrics: %s.", formatError(error));
          }
        }
      });
    }

    // A replacement awaiting its capture's delivery window takes one reading of it on every tick, and is confirmed on the first that finds it held. This is the one
    // path every live capture tick passes, a static capture's included, and a tick reads the index here only while a replacement awaits it. The reading runs
    // synchronously, and a held tab's freeze it answered may have moved the stream to that tab, which stopped this monitor, so the tick ends there.
    if(undeliveredReplacement !== null) {

      void runWithStreamContext(streamContext, async (): Promise<void> => {

        try {

          confirmReplacementDelivery();
        } catch(error) {

          LOG.debug("recovery:tab", "Could not confirm the last tab replacement's delivery: %s.", formatError(error));
        }
      });

      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the reading's hand-off can stop the monitor; TS can't track closure mutations.
      if(intervalCleared) {

        return;
      }
    }

    // For static capture profiles (e.g., staticPage), there is no video element to monitor. Skip all video health checks and just emit a status update.
    if(profile.staticCapture) {

      emitStatusUpdate();

      return;
    }

    // For native streaming mode, monitor segment delivery health instead of video element state. We check the registry on each tick rather than caching the mode at
    // startup because the streaming mode is set after the monitor starts (native streaming is attempted after setupStream returns).
    const nativeEntry = getStream(streamInfo.numericStreamId);

    if(nativeEntry?.identity.mode === "native") {

      // A native stream has no video for the monitor to read, so an episode its capture ticks timed before it turned native ends here, and the status the
      // monitor emits for it while a recovery runs reports no buffering. The failure and the recovery those ticks left pending end with it, so a capture fallback
      // times from the relay's last segment rather than from a capture tick's reading.
      bufferingStartTime = null;
      metrics.currentFailureStartTime = null;
      clearPendingRecovery(metrics);

      // Re-establish stream context for this interval tick before running the native health check. AsyncLocalStorage context is lost when entering the callback
      // timer, so without this wrapper the native path's non-debug warnings would emit without the stream-ID prefix. This mirrors the capture-mode branch below.
      dispatchSerializedTick(() => runWithStreamContext(streamContext, async () => {

        checkNativeStreamHealth(nativeEntry);
      }));

      return;
    }

    // Re-establish stream context for this interval tick. AsyncLocalStorage context is lost when entering the callback timer.
    dispatchSerializedTick(() => runWithStreamContext(streamContext, async () => {

      // The stream's abort signal, read once as the tick starts. Termination aborts the signal and then unregisters it, so a tick reading it again after a failure
      // would find nothing registered; the signal held from here still reads as aborted for the rest of the tick.
      const abortSignal = getAbortSignal(streamId);

      // Capture current timestamp for all timing calculations in this check cycle. It sits above the try because a read that fails or hangs began at this instant, and
      // the catches below hand it to the failure's start however long the read's bound took to end the tick.
      const now = deps.clock.now();

      try {

        // Early exit if the stream's abort signal has been triggered. This prevents wasted work when the stream is being terminated.
        if(abortSignal?.aborted) {

          stopMonitoring();

          return;
        }

        // Gather current video state for analysis. The getVideoState helper encapsulates video element selection and returns all properties needed for health analysis.
        // We catch frame detachment errors specifically to handle context invalidation differently from normal "video not found" cases.
        let stateInfo = null;
        let contextInvalidated = false;

        try {

          // A read issued while a timeout streak is open is a confirmation probe, so it carries the short bound. With no streak open the read takes the evaluate
          // wrapper's default, which is the bound that detects a hung tab in the first place.
          stateInfo = await getVideoState(currentContext, selectorType,
            { clock: deps.clock, timeoutMs: (consecutiveTimeouts > 0) ? UNRESPONSIVE_PROBE_TIMEOUT : undefined });
        } catch(stateError) {

          // Classify through the shared page-death predicate: the world the read ran in is gone, so the video may simply live in a context we no longer hold. A read
          // the crash's close rejected found the page gone rather than the video moved, so it ends the tick through the session-closed catch below.
          if(isPageDeathError(stateError) && !(rendererCrashed && isSessionClosedError(stateError))) {

            LOG.debug("recovery:context", "Video context was invalidated (frame detached). Will re-search for video.");
            contextInvalidated = true;
          } else {

            // Other errors should be propagated.
            throw stateError;
          }
        }

        // Map to the VideoState type used by the monitor (includes 'time' alias for currentTime).
        const state: Nullable<VideoState> = stateInfo ? { ...stateInfo, time: stateInfo.currentTime } : null;

        // If context was invalidated (frame detached), immediately try to find the video in a new context.
        if(contextInvalidated) {

          LOG.debug("recovery:context", "Re-searching for video after context invalidation.");

          try {

            const newContext = await findVideoContext(currentPage, profile, deps.clock);
            const validationState = await validateVideoElement(newContext, selectorType);

            if(validationState.found) {

              LOG.info("Video found in new context after detachment. readyState=%s.", validationState.readyState);

              adoptValidatedContext(newContext);

              // The re-search found the video but read none of its playback, so this tick is not a progressing one and ends the run of progressing ticks a
              // pending recovery's confirmation judges, as a tick that finds no video does.
              recordRecoveryProgress(metrics, false, now);

              // Emit status so SSE clients stay current even when returning early after context re-search.
              emitStatusUpdate();

              return;
            }
          } catch(searchError) {

            LOG.warn("Context re-search after detachment failed: %s.", formatError(searchError));
          }

        // If re-search failed, let the normal "video not found" logic handle it.
        }

        // Video not found: apply grace period, attempt frame re-search, and escalate to page navigation recovery. Always exits the tick.
        if(!state) {

          await handleVideoNotFound(now);

          return;
        }

        // Video was found - reset the not found counter, timeout counter, and save state for status reporting.
        videoNotFoundCount = 0;
        consecutiveTimeouts = 0;
        lastVideoState = state;

        /* Volume enforcement. Some sites aggressively mute videos (e.g., France24 mutes on page visibility change, some sites mute for ads). We restore volume on
         * every check to ensure audio is captured.
         */
        if(state.muted || (state.volume < 1)) {

          await enforceVideoVolume(currentContext, selectorType);
        }

        /* Stall detection. We compare currentTime to the previous check to determine if the video is progressing. The STALL_THRESHOLD (0.1 seconds) allows for minor
         * timing variations while still detecting genuinely stalled videos.
         */

        // Video is progressing if: this is the first check (no previous time), OR currentTime has advanced by at least STALL_THRESHOLD since last check.
        const isProgressing = (lastTime === null) || (Math.abs(state.time - lastTime) >= CONFIG.playback.stallThreshold);

        /* Buffering detection. True buffering occurs when the player needs more data (readyState < 3) AND is actively fetching it (networkState === 2). We use AND
         * rather than OR because networkState === 2 is normal for live streams - data continuously arrives. Only when combined with insufficient data does it indicate
         * actual buffering.
         */
        const isBuffering = (state.readyState < 3) && (state.networkState === 2);

        /* Buffering grace period tracking. When buffering starts, we record the timestamp. We only trigger recovery if buffering exceeds BUFFERING_GRACE_PERIOD. This
         * allows normal network buffering to resolve without intervention.
         */
        if(isBuffering && !bufferingStartTime) {

          bufferingStartTime = now;
        } else if(!isBuffering) {

          bufferingStartTime = null;
        }

        // Check if we're within the buffering grace period (recently started buffering and haven't exceeded the threshold).
        const withinBufferingGrace = isBuffering && bufferingStartTime && ((now - bufferingStartTime) < CONFIG.playback.bufferingGracePeriod);

        // Check if we're within the recovery grace period (recently performed a recovery action and waiting for it to take effect).
        const withinRecoveryGrace = isWithinRecoveryGrace();

        // Segment production monitoring: post-recovery verification and continuous staleness checks.
        if(await monitorSegmentHealth(now, withinRecoveryGrace)) {

          return;
        }

        /* A steady tick: playback progressing and ready, neither paused, errored nor ended. The readyState guard prevents false positives during momentary
         * readyState dips where the reads below cannot find a ready video even though the video layout has not changed. On a profile whose sequence requests the
         * video's fullscreen, a steady tick reads the fullscreen chain that sequence set up, inside the recovery grace too, and moves the fullscreen episode on
         * what it reads; a tick that finds a correction running, or a chain read broken, leaves the styling below alone, unless the chain dropped out while no
         * correction can be dispatched.
         */
        const isSteady = isProgressing && !state.paused && !state.error && !state.ended && (state.readyState >= 3);
        const chainAllowsStyling = (isSteady && profile.useRequestFullscreen) ? await readFullscreenChain(withinRecoveryGrace) : true;

        /* Fullscreen reinforcement. Some streaming sites (notably Hulu) revert the video to a mini-player or PiP layout in response to browser state changes such as
         * window minimization or visibility events. Because the video continues playing normally in the smaller frame, no existing recovery condition is triggered - the
         * health monitor sees healthy, progressing playback while the captured frame shows a small video in the corner of the viewport. We verify that the video fills
         * the viewport on every steady tick outside the recovery grace and re-apply CSS fullscreen styling when it shrinks. The response is graduated: basic CSS
         * first (sufficient for well-behaved sites like Hulu), escalating to !important priority only if basic styles don't hold by the next tick, and warning
         * once the attempts reach the stuck onset, a minute of ticks, and again only on the stuck warning's repeat while the problem lasts. A null return from
         * verifyFullscreen() indicates the check was inconclusive (e.g. context destroyed) and is ignored.
         */
        if(isSteady && !withinRecoveryGrace && chainAllowsStyling) {

          const isFullscreen = await verifyFullscreen(currentContext, selectorType);

          if(isFullscreen === false) {

            fullscreenReapplyCount++;

            // Graduated escalation: first attempt uses basic CSS (sufficient for well-behaved sites like Hulu that only need a nudge). If the basic styles
            // didn't hold by the next tick, escalate to !important priority to override sites that actively fight style changes.
            const useImportant = fullscreenReapplyCount > 1;

            if(fullscreenReapplyCount === 1) {

              LOG.info("Video no longer fills viewport. Re-applying fullscreen styling.");
            } else if(fullscreenReapplyCount === 2) {

              LOG.info("Basic fullscreen styling did not hold. Escalating to !important priority.");
            }

            if((fullscreenReapplyCount >= MINUTE_OF_TICKS) && isStuckWarningDue(fullscreenReapplyWarnedAt)) {

              LOG.warn("Video still does not fill viewport after %d styling attempts.", fullscreenReapplyCount);

              fullscreenReapplyWarnedAt = deps.clock.now();
            }

            await applyVideoStyles(currentContext, selectorType, useImportant);
          } else if(isFullscreen) {

            fullscreenReapplyWarnedAt = null;

            if(fullscreenReapplyCount > 0) {

              LOG.info("Video fullscreen restored after %d styling attempt%s.", fullscreenReapplyCount, (fullscreenReapplyCount === 1) ? "" : "s");

              fullscreenReapplyCount = 0;
            }
          }
        }

        // Resolution degradation detection: two-step recovery (page reload, tab replacement) for sustained ABR degradation.
        if(await monitorResolutionDegradation(now, state, isProgressing, withinRecoveryGrace)) {

          return;
        }

        // The first-minute observation takes the tick's reading through the same gate the resolution check applies, so the fold and the check judge the same sizes.
        const gatedReading = isGatedResolutionReading({ isProgressing, state, withinRecoveryGrace });

        foldDeliveredSize({ now, reading: gatedReading ? { height: state.videoHeight, width: state.videoWidth } : null });

        /* Stall counter management. We increment recoveryState.stallCount when the video is not progressing and not within buffering grace. We reset to 0 when
         * progression resumes. This hysteresis prevents reacting to single-frame hiccups.
         */
        if(!isProgressing && !withinBufferingGrace) {

          recoveryState.stallCount++;
        } else if(isProgressing) {

          recoveryState.stallCount = 0;
        }

        /* Pause counter management. We increment recoveryState.pauseCount when video.paused is true and reset when it clears. This provides the same hysteresis as
         * stall detection, filtering out transient rebuffer pauses (where the player briefly pauses to refill its buffer) while still catching genuine persistent
         * pauses.
         */
        if(state.paused) {

          recoveryState.pauseCount++;
        } else {

          recoveryState.pauseCount = 0;
        }

        /* Recovery decision. We trigger recovery when any of these conditions are met AND we're not within the recovery grace period:
         * - Video has an error state
         * - Video ended (live streams shouldn't end)
         * - Video is paused persistently (pauseCount exceeds threshold and not just buffering)
         * - Video is stalled for too long (stallCount exceeds threshold and not in buffering grace)
         * - Segment production has stalled after recovery (capture pipeline dead)
         */
        const needsRecovery = shouldTriggerRecovery({

          hasEnded: state.ended,
          hasError: state.error,
          isPaused: state.paused,
          isProgressing,
          pauseCount: recoveryState.pauseCount,
          productionStalled: segmentState.productionStalled,
          stallCount: recoveryState.stallCount,
          stallCountThreshold: CONFIG.playback.stallCountThreshold,
          withinBufferingGrace: Boolean(withinBufferingGrace),
          withinRecoveryGrace
        });

        /* Escalation reset. After sustained healthy playback (SUSTAINED_PLAYBACK_REQUIRED, default 60 seconds), we reset the escalation level and circuit breaker.
         * This allows a stream that recovered to start fresh, rather than immediately escalating to aggressive recovery on the next issue.
         */
        const isPlaying = isProgressing && !state.paused && !state.ended && !state.error;

        recordRecoveryProgress(metrics, isPlaying, now);

        if(isPlaying) {

          /* A recovery pending confirmation - a play/unmute or a source reload, or a page navigation that failed and whose playback later came back - is confirmed
           * only once its grace has passed with playback still progressing, because a player that moves for a tick and stalls again inside the grace has not
           * recovered, and the next recovery then reads it as one that did not resolve. The line and the success are timed to the first progressing tick of the
           * run that held, so the duration says how long playback was out rather than how long the grace lasted. A tab replacement is confirmed by its capture's
           * delivery window instead, because a fresh page plays whether or not its capture delivers.
           */
          if(!withinRecoveryGrace && (metrics.currentRecoveryStartTime !== null) && (metrics.currentRecoveryMethod !== null) &&
            (metrics.currentRecoveryMethod !== RECOVERY_METHODS.tabReplacement) && (metrics.currentRecoveryProgressTime !== null)) {

            const recoveredAt = metrics.currentRecoveryProgressTime;
            const duration = formatRecoveryDuration(metrics.currentRecoveryStartTime, recoveredAt);

            LOG.info("Recovered in %s via %s.", duration, metrics.currentRecoveryMethod);

            recordRecoverySuccess(metrics, metrics.currentRecoveryMethod, recoveredAt);
          }

          const healthyDuration = now - recoveryState.lastRecoveryTime;

          // The gate reads the breaker's count beside the escalation level, because a tab replacement's success zeroes the level and leaves the count, so a
          // replaced stream reaches the breaker's one reset only through this term.
          if(((recoveryState.escalationLevel > 0) || (circuitBreaker.totalFailureCount > 0)) && (healthyDuration > CONFIG.playback.sustainedPlaybackRequired)) {

            // Reset escalation, failure counters, the buffering timer, segment tracking, and circuit breaker. Sustained healthy playback confirms the stream works,
            // so we clear every failure tally for a true fresh start. Without resetting the counters here, a stale consecutiveNavigationFailures count could carry
            // across the healthy window and prematurely escalate a future L3 episode, defeating the purpose of the 60-second reset.
            resetEscalationState();
            resetRecoveryCounters();
            resetSegmentMonitoringState();
            resetCircuitBreaker(circuitBreaker);
          }
        }

        // Proactive page reload for sites with maxContinuousPlayback limits.
        if(await handleProactiveReload(now, state, isProgressing, withinRecoveryGrace)) {

          return;
        }

        // Recovery execution: issue-aware escalation (L1 play/unmute, L2 source reload, L3 page navigation) with circuit breaker.
        if(needsRecovery) {

          if(await executeRecoveryAction(now, state, isProgressing, isBuffering)) {

            return;
          }
        }

        // Update lastTime for the next stall check.
        lastTime = state.time;

        // Emit status update for SSE subscribers.
        emitStatusUpdate();
      } catch(error) {

        recoveryState.inProgress = false;

        /* A closed session or page stops the monitor for a stream the registry no longer holds as a capture stream, the cases the closed-page return above
         * stops for. A registered capture stream's monitor keeps ticking instead: a closed page is the dead-recording check's to answer, and a detached frame on
         * a page still open, which the session-closed patterns also match, leaves a page the next tick reads again.
         */
        if(isSessionClosedError(error) || currentPage.isClosed()) {

          if(holdsCaptureStream()) {

            // A closed session ended this tick, and it can do so after the video's state was read, from a later call such as the volume write, so the tick
            // counts as no progress whatever it read. On a monitor that keeps ticking it ends the run of progressing ticks a pending recovery's confirmation
            // judges, as a tick that timed out does.
            recordRecoveryProgress(metrics, false, now);

            emitStatusUpdate();

            return;
          }

          stopMonitoring();

          return;
        }

        // Check for evaluate timeout errors, which indicate the browser tab may be unresponsive.
        if(error instanceof EvaluateTimeoutError) {

          consecutiveTimeouts++;

          LOG.warn("Monitor check timed out (%s consecutive). Tab may be unresponsive.", consecutiveTimeouts);

          // Update issue state so SSE clients can show the degraded state.
          lastIssueType = "tab timing out";
          lastIssueTime = deps.clock.now();

          // A timeout ended this tick, and it can come after the video's state was read, from a later call such as the volume write under the evaluate wrapper's
          // default bound, so the tick counts as no progress whatever it read and ends the run of progressing ticks a pending recovery's confirmation judges, as
          // a tick that finds no video does.
          recordRecoveryProgress(metrics, false, now);

          /* After 3 consecutive timeouts the tab has stopped answering and only a replacement can save the stream. When one cannot be started, the stream is
           * unrecoverable: the ladder has nothing left to try, and leaving it in the registry would hold open the very relaunch that would cure a marked browser.
           * So the monitor gives up on the source, an ending that ends the stream, as the zombie case in handleExhaustedTabReplacement gives up on it.
           *
           * None of that runs inside the post-recovery grace window. A tab that has just been replaced is entitled to its settling time, and evaluate calls
           * against a page mid-establishment time out for reasons that are not a wedged tab - so escalating here would spend an attempt, or terminate a stream,
           * on evidence the window exists to discount. The timeout tally keeps climbing, so a genuinely wedged tab is acted on the moment the window closes.
           *
           * Nor does a replacement run while the stream's setup has not yet attached its first segmenter, because it would dispose the session the setup is about
           * to attach to. The replacement arm alone waits, quietly, the tally climbing on, so the first timeout after the attach replaces the tab. The termination
           * on a browser that can start no replacement does not wait for the attach: waiting cannot recover the stream, and holding it would hold open the relaunch
           * the marked browser needs.
           */
          if((consecutiveTimeouts >= 3) && !isWithinRecoveryGrace()) {

            if(!canReplaceTab()) {

              LOG.error("Tab unresponsive and tab replacement is unavailable (%s) - giving up on this source.", tabReplacementUnavailableReason());

              stopMonitoring();
              onSourceFailed("tabUnresponsive");

              return;
            }

            if(!isWithinSetupWindow()) {

              LOG.warn("Tab unresponsive - recovering via %s.", RECOVERY_METHODS.tabReplacement);

              await executeTabReplacement("tab unresponsive", { kind: "stuck" });

              return;
            }
          }

          // Emit status so SSE clients see current duration/memory even during timeout degradation, before the tally reaches a replacement or while the setup's
          // window holds one back.
          emitStatusUpdate();

          return;
        }

        /* A check that failed because its stream was stopped is expected during termination, so it is logged at debug level, and a check that failed on a stream
         * still live is logged at error level whatever its failure says. The stream's own signal is what tells the two apart rather than the failure's wording.
         * Only a live stream's failure emits a status, so SSE clients stay current, because a stopped stream's termination, already in progress, disposes the
         * monitor.
         */
        if(abortSignal?.aborted) {

          LOG.debug("recovery:general", "Monitor check aborted: %s.", formatError(error));

          return;
        }

        LOG.error("Monitor check failed: %s.", formatError(error));

        // A failure ended this live stream's check, and it can come after the video's state was read, from a later call such as the volume write, so the tick
        // counts as no progress whatever it read and ends the run of progressing ticks as a tick that timed out does.
        recordRecoveryProgress(metrics, false, now);

        emitStatusUpdate();
      }
    }).catch((outerError: unknown) => {

      // Log errors that escape the inner try/catch. In normal operation we should not reach here - if we do, there's a bug to investigate.
      LOG.warn("Monitor tick error escaped inner try/catch: %s.", formatError(outerError));
    }));
  }, streamInfo.settings.monitorInterval, { repeat: true });

  /* On a profile whose sequence requests the video's fullscreen, the page's own fullscreen changes reach the correction from here on, and one correction runs at
   * once for a loss that landed during the tune. They come after the interval, so every declaration a change's handler reads exists by the time it can run.
   */
  if(profile.useRequestFullscreen) {

    watchPageFullscreen();
    correctFullscreen("start");
  }

  watchPageCrash();

  /* The monitor's teardown: mark the interval cleared (so any in-flight async tick short-circuits), clear it, and remove the fullscreen watch's enrollment, all
   * through stopMonitoring. Self-contained - it owns the interval and that enrollment, and nothing else. Defined as a const so it is exposed as dispose() and as
   * [Symbol.dispose].
   */
  const dispose = (): void => {

    stopMonitoring();
  };

  /* The hold the owner arms for a ready tab of the channel's next source: each hold is its own record, so disposing a hold that a later hold followed disarms
   * nothing of the later one.
   */
  const holdReadyTab = (onFreeze: () => void): Disposable => {

    const hold = { answer: onFreeze };

    heldTabFreeze = hold;

    return {

      [Symbol.dispose]: (): void => {

        if(heldTabFreeze === hold) {

          heldTabFreeze = null;
        }
      }
    };
  };

  /* Return the monitor handle. getMetrics() exposes the live recovery metrics (read in the termination prologue for the summary log); deliveryWindowOpen() and
   * holdReadyTab() serve the owner racing the channel's next source against this source's recovery; dispose() / [Symbol.dispose] stops the monitor. The metrics
   * object remains valid after disposal because it is a retained counter snapshot, not derived at stop time.
   */
  return {

    deliveryWindowOpen: isDeliveryWindowOpen,
    dispose,
    getMetrics: (): RecoveryMetrics => metrics,
    holdReadyTab,
    [Symbol.dispose]: dispose
  };
}
