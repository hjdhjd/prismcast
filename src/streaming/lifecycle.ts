/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * lifecycle.ts: Stream lifecycle management for PrismCast.
 */

import type { KeyframeStats, SessionStats } from "./packaging/fmp4Segmenter.ts";
import { LOG, extractDomain, formatDuration, formatError, getAbortController, isGracefulShutdown, unregisterAbortController } from "../utils/index.ts";
import { cancelPrerollTimer, getCaptureVideoRate, getStream, isEstablishedStream, unregisterStream } from "./registry.ts";
import { formatKeyframeStatsSummary, formatSessionStatsSummary } from "./packaging/fmp4Segmenter.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import type { RecoveryMetrics } from "./recovery/recovery.ts";
import type { StreamRegistryEntry } from "./registry.ts";
import { clearClients } from "./clients.ts";
import { clearPretuneSafetyTimer } from "./dvr/pretuneTimers.ts";
import { clearShowName } from "./dvr/showInfo.ts";
import { drainPrerollEncodes } from "./packaging/preroll.ts";
import { emitStreamRemoved } from "./statusEmitter.ts";
import { format } from "node:util";
import { formatRecoveryMetricsSummary } from "./recovery/recovery.ts";
import { noteStreamEnded } from "../config/services/demotion.ts";
import { restartBrowserIfImpairedAndIdle } from "../browser/chrome/browserAccess.ts";
import { syncWindowVisibility } from "../browser/window/sharedWindow.ts";
import { systemClock } from "homebridge-plugin-utils";
import { unregisterManagedPage } from "../browser/window/managedPages.ts";

/* This module provides the authoritative stream termination logic. All code paths that need to terminate a stream should call terminateStream() from this module. This
 * ensures consistent cleanup behavior including:
 *
 * - Stopping the segmenter
 * - Removing channel-to-stream mapping
 * - Stopping the health monitor
 * - Closing the browser page
 * - Unregistering from the stream registry
 * - Clearing client tracking data
 * - Emitting SSE events
 *
 * Callers own the SSE system status emission that follows a termination, calling emitCurrentSystemStatus() themselves when they need one. Leaving it to the
 * caller is what lets a teardown that terminates a batch of streams emit once for the whole batch rather than once per stream, and what lets a caller whose
 * clients are already gone - graceful shutdown - skip the emission entirely.
 */

// State.

/**
 * Map of channel names to their active HLS stream IDs. Used to share streams between multiple clients requesting the same channel. This is kept separate from the
 * stream registry because it's a lookup index for deduplication, not stream state.
 */
const channelToStreamId = new Map<string, number>();

/**
 * Set of stream IDs whose termination is in flight. Serves as the guard that makes redundant terminateStream() calls a no-op (callers may issue them
 * freely), and lets in-flight segmenter and monitor callbacks suppress spurious warnings during cleanup.
 */
const terminationInitiated = new Set<number>();

// Channel Mapping Functions.

/**
 * Gets the stream ID for a channel, if one exists.
 * @param channelName - The channel name to look up.
 * @returns The stream ID if found, undefined otherwise.
 */
export function getChannelStreamId(channelName: string): number | undefined {

  return channelToStreamId.get(channelName);
}

/**
 * Associates a channel name with a stream ID.
 * @param channelName - The channel name.
 * @param streamId - The stream ID to associate.
 */
export function setChannelStreamId(channelName: string, streamId: number): void {

  channelToStreamId.set(channelName, streamId);
}

/**
 * Removes the channel-to-stream mapping for a channel.
 * @param channelName - The channel name to remove.
 */
export function deleteChannelStreamId(channelName: string): void {

  channelToStreamId.delete(channelName);
}

// Termination State Functions.

/**
 * Checks if termination has been initiated for a stream.
 * @param streamId - The stream ID to check.
 * @returns True if termination has been initiated, false otherwise.
 */
export function isTerminationInitiated(streamId: number): boolean {

  return terminationInitiated.has(streamId);
}

// Stream Termination.

/**
 * Disposes a stream's owned resources in the correct teardown order. The stream is the root of an ownership tree whose leaves are self-disposing nodes - the health
 * monitor, the native proxy, and the capture session - and this function composes them, inlining the simple owned operations (aborting the per-stream
 * AbortController, cancelling the deferred preroll timer, closing the page).
 *
 * It lives here, in the lifecycle owner, rather than as a [Symbol.dispose] on the registry entry, because the stream's teardown is not self-contained: it reads the
 * per-stream AbortController from a side registry and the graceful-shutdown flag from the browser module. (The entry's index/membership cleanup - registry, client
 * tracking, show-name cache, SSE - stays in terminateStream for the same reason: those cross-module registries reference the stream, and the orchestrator removes
 * them rather than the entry disposing itself from its own containers.) The genuinely self-contained resources are the nodes this composes; the stream composes them.
 *
 * The order matters: abort first so pending page.evaluate() calls reject immediately instead of hanging until PROTOCOL_TIMEOUT_MS, the launch's limit on every
 * command, while teardown proceeds; stop the monitor so it no longer reacts to the stream; cancel the preroll timer; dispose the active pipeline (capture and
 * native modes are mutually exclusive - the capture session destroys its capture stream first, sending the recording's stop while the browser is still
 * connected, then stops the segmenter); and close the page last, after that destroy.
 * @param entry - The registry entry whose owned resources to dispose.
 */
function disposeStreamResources(entry: StreamRegistryEntry): void {

  // Abort any pending page.evaluate() calls so they reject immediately rather than hanging on Puppeteer's protocolTimeout, then unregister the controller.
  getAbortController(entry.streamIdStr)?.abort();
  unregisterAbortController(entry.streamIdStr);

  // End what the stream's failover is doing through the entry as well, so the termination reaches the background tune and the tab held beside the stream: a
  // walk's tune is aborted, the walk releasing its candidate as the candidate's setup unwinds, and a held tab's page, capture and monitor are released.
  if(entry.failover && (entry.failover.phase.kind !== "idle")) {

    entry.failover.phase[Symbol.dispose]();
  }

  // Stop the health monitor; it no longer needs to react to the stream. Its metrics were already read in the termination prologue.
  entry.monitor?.dispose();

  // Cancel the deferred preroll timer so it cannot fire after teardown and write to the soon-to-be-unregistered HLS state.
  cancelPrerollTimer(entry.hls);

  // Dispose the active pipeline. The CaptureSession destroys its capture stream, then stops its segmenter; the native proxy stops its polling loop and
  // token-refresh timer. The identity's shape is what makes only one of them present: a stream holds either a capture pipeline or a proxy,
  // never both, so the branch here is the type's own structure rather than a convention this function has to trust.
  if(entry.identity.mode === "native") {

    entry.identity.nativeProxy.stop();
  } else {

    entry.identity.captureSession?.dispose();
  }

  // Release the page from managed tracking ahead of the close, the unregister-then-close order every other teardown site follows. This is bookkeeping against an
  // in-process set with no Puppeteer call behind it, so it runs whenever there is a page at all - including the cases below where the close itself is skipped,
  // which would otherwise leave the id tracked for a page nobody owns.
  if(entry.page) {

    unregisterManagedPage(entry.page);
  }

  // Close the browser page last - after the capture stream's destroy sent the recording's stop while the browser was still connected. Skip during graceful
  // shutdown: closeBrowser() closes Chrome and its pages die with it, so a close sent page by page meanwhile yields "Target closed" errors. The page is null for a
  // pending entry whose async setup never created one.
  if(entry.page && !isGracefulShutdown() && !entry.page.isClosed()) {

    entry.page.close().catch((error: unknown) => {

      LOG.debug("streaming:hls", "Error closing page for stream %s: %s.", entry.id, formatError(error));
    });
  }
}

/**
 * Terminates a stream, cleaning up all resources. This is the authoritative termination function that all code paths should use for consistent cleanup. It collapses
 * to three readable phases: a prologue that snapshots the summary statistics while the resources are still live, disposeStreamResources() to tear down the stream's
 * owned resources, and the index/membership cleanup plus the termination log.
 *
 * Note: this function does not emit SSE system status. Callers call emitCurrentSystemStatus() themselves when they need one, which lets a caller terminating a
 * batch of streams emit once for the whole batch, and lets one whose clients are already gone, such as graceful shutdown, skip the emission.
 * @param streamId - The numeric stream ID.
 * @param channelName - The channel name for channel mapping cleanup.
 * @param reason - The reason for termination (e.g., "no active clients", "recovery kept failing").
 * @param clock - The clock whose monotonic reading the termination summary's duration counts to from the entry's monotonic start; defaults to the system clock.
 */
export function terminateStream(streamId: number, channelName: string, reason: string, clock: Clock = systemClock): void {

  // The guard makes redundant terminate calls a no-op (callers can issue them freely) and suppresses spurious warnings from in-flight segmenter/monitor callbacks.
  if(terminationInitiated.has(streamId)) {

    return;
  }

  terminationInitiated.add(streamId);

  const streamInfo = getStream(streamId);
  const durationMs = streamInfo ? (clock.monotonic() - streamInfo.startMonotonic) : 0;

  // Prologue: snapshot every statistic the termination summary needs while the resources are still live. Each capture-mode resource is a node exposing a read
  // alongside its dispose - the segmenter (via the capture session), the native proxy, and the health monitor - read here, disposed below. The counters remain valid
  // after disposal, but reading up front keeps the disposal purely side-effecting. Capture and native modes are mutually exclusive, so at most one set is present.
  const identity = streamInfo?.identity;
  const segmenter = (identity?.mode === "capture") ? identity.captureSession?.segmenter : undefined;
  const keyframeStats: Nullable<KeyframeStats> = segmenter?.getKeyframeStats() ?? null;
  const segmentCount = segmenter?.getSegmentIndex() ?? 0;
  const sessionStats: Nullable<SessionStats> = segmenter?.getSessionStats() ?? null;
  const nativeProxyStats = (identity?.mode === "native") ? identity.nativeProxy.getStats() : undefined;
  const recoveryMetrics: Nullable<RecoveryMetrics> = streamInfo?.monitor?.getMetrics() ?? null;

  // The rate the capture encoder last reported settling on and the frame rate the stream's own settings asked for. The report is read off the newest capture
  // session, so a stream that took a tab replacement reports the capture it ended on.
  const videoRate = streamInfo ? getCaptureVideoRate(streamInfo) : null;
  const requestedFrameRate = streamInfo?.settings.frameRate ?? null;

  // The service the stream holds a slot on, read with the rest of the snapshot while the entry is whole. A stream still setting up holds no page and so no slot.
  const heldDomain = (streamInfo && isEstablishedStream(streamInfo)) ? extractDomain(streamInfo.url) : null;

  // Dispose the stream's owned resources (abort, monitor, preroll timer, pipeline, page) in teardown order.
  if(streamInfo) {

    disposeStreamResources(streamInfo);
  }

  // Index/membership cleanup. The channel mapping, registry entry, client tracking, show-name cache, and SSE consumers are owned by other modules and reference this
  // stream; the orchestrator removes them here. The "terminated" event must fire before unregisterStream() destroys the HLS state, and removing all listeners
  // prevents orphaned-handler leaks.
  if(channelToStreamId.get(channelName) === streamId) {

    channelToStreamId.delete(channelName);
  }

  if(streamInfo) {

    streamInfo.hls.segmentEmitter.emit("terminated");
    streamInfo.hls.segmentEmitter.removeAllListeners();
  }

  unregisterStream(streamId);

  // With the entry gone the stream's service counts one stream fewer, so the demotion memory reads that service's streams again and a service the stream held at its
  // limit reads below it for every channel's next tune. The note follows the unregister because a count that still holds the ending stream would never move.
  if(heldDomain !== null) {

    noteStreamEnded(heldDomain);
  }

  /* With the stream's resources gone, the window settles against the visibility policy, which reads only whether a login is on screen. It lives here rather
   * than at each caller for the same reason the rest of this cleanup does: every termination path arrives here, and a policy trigger any one of them could forget
   * is a window left on screen for the rest of the session. Fire-and-forget, because the executor serializes and no caller of terminateStream waits on presentation.
   *
   * This differs from the SSE emission the notes above keep caller-owned: a caller batches that emission across a multi-stream teardown or suppresses it when
   * nobody is listening, while the window policy has to settle on every termination, so it belongs here.
   */
  void syncWindowVisibility();

  // With the entry gone, a browser that can no longer start captures may have nothing left to wait for, and this is the one line every termination path passes -
  // the same reason the window sync above lives here. The call reads the mark and the registry itself and returns at once when either says the moment has not
  // arrived, so an ordinary stream end pays nothing beyond those reads. Fire-and-forget, because a termination has no use for the fresh browser the relaunch
  // produces and nothing here waits on one.
  void restartBrowserIfImpairedAndIdle();

  // With the entry gone, the preroll scheduler's settle gate may have opened, so a preroll encode it held back for this stream starts at once rather than at its
  // timer.
  drainPrerollEncodes();

  clearClients(streamId);
  clearPretuneSafetyTimer(streamId);
  clearShowName(streamId);
  emitStreamRemoved(streamId);
  terminationInitiated.delete(streamId);

  // Epilogue: compose and emit the termination summary from the prologue snapshot. Logged with the stream-ID prefix since we are outside the stream context.
  const streamIdStr = streamInfo?.streamIdStr ?? ("s" + String(streamId).padStart(4, "0"));

  // "No active clients" is the routine, expected way a stream ends and is omitted from the summary; every other reason is exceptional and worth calling out.
  const reasonSuffix = (reason === "no active clients") ? "" : " (" + reason + ")";
  const streamLog = LOG.withStreamId(streamIdStr);

  // Build termination log message from optional summary components. Each component is appended only when it has meaningful content, avoiding combinatorial branching.
  const summaryParts = ["Stream ended after " + formatDuration(durationMs) + reasonSuffix + "."];
  const recoverySummary = recoveryMetrics ? formatRecoveryMetricsSummary(recoveryMetrics) : null;

  if(recoverySummary !== null) {

    summaryParts.push(recoverySummary);
  }

  // A capture whose encoder last reported a frame rate other than the one the stream asked for names the rate it encoded at, the page's, and the rate the
  // stream asked for. A rate that settled on the requested one adds nothing to the line.
  if((videoRate !== null) && (requestedFrameRate !== null) && (videoRate.configuredFps !== requestedFrameRate)) {

    summaryParts.push(format("Video encoded at %d fps for a page delivering %d fps, with %d fps requested.", videoRate.configuredFps, videoRate.deliveredFps,
      requestedFrameRate));
  }

  streamLog.info(summaryParts.join(" "));

  // Log native proxy statistics at debug level when in native mode. This provides segment delivery and token refresh metrics.
  if(nativeProxyStats) {

    streamLog.debug("native:proxy", "Native proxy stopped for %s. Segments served: %s, fetch errors: %s, token refreshes: %s.",
      channelName, nativeProxyStats.segmentsFetched, nativeProxyStats.fetchErrors, nativeProxyStats.tokenRefreshes);
  }

  // Log session-level segmenter statistics at debug level. This provides A-V sync, tab replacement, and data integrity metrics for diagnosing timestamp issues.
  if(sessionStats) {

    const sessionSummary = formatSessionStatsSummary(sessionStats, segmentCount);

    if(sessionSummary) {

      streamLog.debug("streaming:segmenter", "%s", sessionSummary);
    }
  }

  // Log the keyframe statistics at debug level beside the session summary. The segmenter gathers them only while the streaming:segmenter category is on, so a
  // stream that ran without it has none to log.
  const keyframeSummary = keyframeStats ? formatKeyframeStatsSummary(keyframeStats) : "";

  if(keyframeSummary) {

    streamLog.debug("streaming:segmenter", "%s", keyframeSummary);
  }
}
