/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * completion.ts: The completion of a stream's setup, and the capture pipeline label its Streaming line names.
 */

import { LOG, extractDomain, formatCaptureRate, formatResolution, formatResolutionLabel, getAbortSignal, runWithStreamContext } from "../../utils/index.ts";
import { createInitialStreamStatus, emitStreamAdded, projectSourceAttempts, streamDurationAt } from "../statusEmitter.ts";
import { getStream, isCaptureIdentity, makePendingCaptureIdentity, updateLastAccess } from "../registry.ts";
import { recordEstablishedDelivery, recordSourcePlay } from "../sources/results.ts";
import { releaseOrphanedSetup, settleAttemptRecord } from "../sources/attempt.ts";
import { CAPTURE_SURFACE_REASON_LABELS } from "../../config/captureSurface.shared.ts";
import type { CaptureCodec } from "../codec.ts";
import type { CaptureSurface } from "../../config/captureSurface.ts";
import type { InitializeStreamDeps } from "./streamDeps.ts";
import type { InitializeStreamOptions } from "./registration.ts";
import type { Nullable } from "../../types/index.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import type { StreamSetupResult } from "./setup.ts";
import type { TuneSource } from "../requests/hls.ts";
import type { VideoBitrateMode } from "../../capture/index.ts";
import { captureCodecName } from "../codec.ts";
import { createCaptureSegmenter } from "./captureSegmenter.ts";
import { defaultInitializeStreamDeps } from "./streamDeps.ts";
import { emitCurrentSystemStatus } from "../systemStatus.ts";
import { formatCaptureCodecLabel } from "../codec.shared.ts";
import { noteStreamEstablished } from "../../config/services/demotion.ts";
import { readTuneLink } from "../../browser/signIn/linkReading.ts";
import { resolveChannelLogo } from "../../config/channels/logos.ts";
import { startNativeProxy } from "./nativeUpgrade.ts";
import { triggerShowNameUpdate } from "../dvr/showInfo.ts";
import { walkTuneSources } from "../sources/walk.ts";

/**
 * Formats the capture pipeline label for the "Streaming..." log line. The codec reads by its name, behind the hardware-acceleration glyph when the GPU encodes it
 * in hardware, composed by the codec module as the status page composes it. Beside it the bracket names the stream's video bitrate and the bitrate mode the
 * capture's encoder resolved, CBR for constant and VBR for variable, composed by formatCaptureRate as the status page's stream detail composes them. The label
 * names the surface the stream encodes at by the label the native quality suffix and the status page give a resolution, its raw dimensions where no standard
 * label fits, and puts the reason it has that size in the words the status page uses, so the log and the page read alike.
 *
 * Exported for unit-test coverage of the label, which completeStreamSetup() composes for a capture stream only behind a real browser.
 * @param options - The stream's capture decisions.
 * @param options.bitrate - The stream's video bitrate in bits a second.
 * @param options.bitrateMode - The bitrate mode the capture's encoder resolved.
 * @param options.codec - The capture codec the stream encodes in.
 * @param options.hardwareAccelerated - Whether the GPU encodes that codec in hardware.
 * @param options.surface - The capture surface the stream encodes at, with the reason it has that size.
 * @returns The label, such as "Capture [HEVC, 12 Mbps CBR] at 1080p (matched to the channel)".
 */
export function formatCapturePipelineLabel({ bitrate, bitrateMode, codec, hardwareAccelerated, surface }: { bitrate: number; bitrateMode: VideoBitrateMode;
  codec: CaptureCodec; hardwareAccelerated: boolean; surface: CaptureSurface; }): string {

  const codecLabel = formatCaptureCodecLabel(captureCodecName(codec), hardwareAccelerated);
  const rateLabel = formatCaptureRate(bitrate, bitrateMode);
  const sizeLabel = formatResolutionLabel(formatResolution(surface.width, surface.height));

  return "Capture [" + codecLabel + ", " + rateLabel + "] at " + sizeLabel + " (" + CAPTURE_SURFACE_REASON_LABELS[surface.reason] + ")";
}

/**
 * Options for completing stream setup.
 */
export type CompleteStreamSetupOptions = InitializeStreamOptions & {

  // The pending entry, registered before setup began. It carries the stream's ids, its settings, and its start instant.
  entry: StreamRegistryEntry;
};

/**
 * Options for filling a pending entry with what its setup produced.
 */
export interface FillPendingEntryOptions {

  // The monotonic reading at the instant setup completed, which starts the stream's idle window.
  now: number;

  // What setup produced for the entry: the capture session, the health monitor, the page, the probe-cache identity and the URL.
  setup: Pick<StreamSetupResult, "captureSession" | "monitor" | "page" | "probeIdentity" | "url">;

  // The pending entry, still registered when setup completed.
  stream: StreamRegistryEntry;
}

/**
 * Fills a pending registry entry with what its setup produced and starts its idle window at the completion instant. The page and the stamp are written in one
 * synchronous step, so no idle sweep reads the entry as established while its last access still holds an instant from before the setup completed.
 * @param options - The entry, what its setup produced, and the completion instant's monotonic reading.
 */
export function fillPendingEntry({ now, setup, stream }: FillPendingEntryOptions): void {

  // Setup produced the capture pipeline the entry was registered without. The identity is still the pending capture shape at this point - the native upgrade runs
  // later in completeStreamSetup - so the write installs the pipeline and leaves the encoder facts to the completion write there.
  stream.identity = { ...makePendingCaptureIdentity(), captureSession: setup.captureSession };
  stream.monitor = setup.monitor;
  stream.page = setup.page;
  stream.probeIdentity = setup.probeIdentity;
  stream.url = setup.url;

  // The idle window starts at completion. The entry's last access may still hold its registration instant, and nothing refreshes it until a playlist is served,
  // which a native stream's first proxy poll can hold off for seconds, so a setup that ran past the idle timeout would otherwise be reaped as it became
  // established.
  updateLastAccess(stream.id, now);
}

/**
 * Completes the async portion of stream initialization. Walks the stream's sources until one plays, each attempt creating the browser page, emulating the capture
 * surface, acquiring the capture and its session, then navigating to its URL and initializing playback, then creates the segmenter and fills in the pending
 * registry entry with the attempt that played. If the pending entry was terminated during setup (e.g., idle timeout) before this function reaches it, it releases
 * the orphaned setup resources via setup.cleanup() and returns null. On a thrown error, it does not clean up the pending entry itself - callers reach
 * handleSetupFailure(), which terminates the pending entry via terminateStream().
 *
 * This covers Phases 2 and 3 (browser setup and the streaming pipeline) of the stream initialization hls.ts's module header describes. For the non-blocking HLS path,
 * it runs as fire-and-forget via `void`. For the blocking path (initializeStream), it is awaited directly.
 *
 * Exported for unit-test coverage of the walk on the preroll path, which registerPendingStream registers and no exported setup path drives past registration, and for its
 * only production callers, ensureChannelStream() in hls.ts and initializeStream() in registration.ts.
 * @param options - Stream setup options including the pending entry.
 * @param deps - The injected setup collaborators and clock; defaults to defaultInitializeStreamDeps.
 * @returns The stream ID on success, or null if the stream was terminated during setup.
 * @throws StreamSetupError if setup fails, or Error for unexpected failures.
 */
export async function completeStreamSetup(options: CompleteStreamSetupOptions, deps: InitializeStreamDeps = defaultInitializeStreamDeps): Promise<Nullable<number>> {

  const { channelName, mpegTsClient } = options;
  const { bitrateMode, codec, id: numericStreamId, settings, streamIdStr, surface } = options.entry;

  // The stream's termination signal, whose controller the entry's registration registered for the life of the stream and its termination releases, so a stream
  // without one has ended before its setup began and has nothing to set up.
  const signal = getAbortSignal(streamIdStr);

  if(!signal) {

    return null;
  }

  const { attempt, order, setup, source, tried } = await walkTuneSources(options, signal, deps);
  const { channel, url } = attempt;

  // The tune-complete instant's two readings, back to back from the walk's clock. The time of day is the instant the attempt that played settles at and the one
  // the resume data's TTL is measured against, since the resume file carries a time of day. The monotonic reading ends the attempt's duration, starts the
  // stream's idle window and ends the tune-time line's figure, each read against a monotonic start.
  const now = deps.clock.now();
  const nowMonotonic = deps.clock.monotonic();

  if(attempt.record) {

    settleAttemptRecord(attempt.record, { now, nowMonotonic, outcome: { kind: "played" } });
  }

  // Fill in the pending registry entry with the real browser state. The entry was registered in Phase 1 (registerPendingStream or initializeStream).
  const stream = getStream(numericStreamId);

  if(!stream) {

    // Stream was terminated during setup. Clean up setupStream resources.
    releaseOrphanedSetup(setup);

    return null;
  }

  fillPendingEntry({ now: nowMonotonic, setup, stream });

  // The stream holds a slot on its service from here, so the demotion memory reads that service's streams again: a count past a learned limit drops it, a held-none
  // mark clears, and a service this stream brings to its limit reads so for every channel's next tune.
  noteStreamEstablished(extractDomain(stream.url));

  // Continue within stream context for consistent logging.
  return runWithStreamContext(
    { channelName: channel?.name, streamId: setup.streamId, url: setup.url },
    async () => {

      // The deferred preroll timer is not cancelled here. It runs until the first real playlist arrives (cancelled in updatePlaylist() in hlsSegments.ts), because
      // setup can complete inside PREROLL_DELAY_MS with live content's first segment still to come after it: a native attempt's manifest probe and its relay's
      // first poll, or a capture segmenter's first segment. Cancelling it here would leave a client of such a tune with no playlist through that gap. A relay that
      // follows no placeholder seeded after it starts, one with separate audio or of MPEG-TS segments, disarms it in startNativeProxy() instead.

      // Attempt native streaming if a manifest interception handle is available. If native is viable, the capture pipeline is stopped and the proxy takes over.
      let nativeCodec: Nullable<string> = null;
      let nativeQuality = "";
      let streamingMode: "capture" | "native" = "capture";

      const nativeStreamResult = await startNativeProxy({ entry: options.entry, mpegTsClient, setup, url }, deps);

      // A stream ended while its relay started, across the page's audio suppression above all, is one whose termination already emitted its removal, so a status
      // added here would outlive the stream, and a Streaming line or a success mark would describe a stream that is gone. The setup answers as one whose stream
      // ended during its walk does. A capture stream ended here is read where its segmenter attaches below, the capture path's one home for that ending.
      if(nativeStreamResult && !getStream(numericStreamId)) {

        return null;
      }

      if(nativeStreamResult) {

        streamingMode = "native";
        nativeCodec = nativeStreamResult.codec;
        nativeQuality = nativeStreamResult.quality;
      }

      // If native streaming was not viable or not attempted, create the fMP4 segmenter for capture mode.
      if(streamingMode === "capture") {

        if(!createCaptureSegmenter({ entry: options.entry, now, setup })) {

          return null;
        }
      }

      /* The hardware mark, and the Streaming line's glyph and bitrate mode, read the encoder of the capture session the entry holds at this point. On the capture
       * path that session is the setup's, the one the segmenter above attached to, because a tab replacement waits for a stream's first attach before it can swap
       * the session, and nothing is awaited between the attach and these reads. An entry holding no capture session has no resolved encoder, so the label names
       * the mode the stream asks for there, the one its entry carries.
       */
      const currentEntry = getStream(numericStreamId);
      const resolvedEncoder = ((currentEntry !== undefined) && isCaptureIdentity(currentEntry)) ? (currentEntry.identity.captureSession?.encoder ?? null) : null;
      const captureHwAccel = (streamingMode === "capture") && (resolvedEncoder?.hardware ?? false);
      const pipelineLabel = (streamingMode === "native") ? ("native HLS" + nativeQuality) : formatCapturePipelineLabel({ bitrate: settings.videoBitsPerSecond,
        bitrateMode: resolvedEncoder?.bitrateMode ?? bitrateMode, codec, hardwareAccelerated: captureHwAccel, surface });
      const displayName = channel?.name ?? url;

      const tuneTime = ((nowMonotonic - options.entry.startMonotonic) / 1000).toFixed(1);

      LOG.info("Streaming %s: %s, %s, %s. Tuned in %ss%s.", displayName, setup.serviceName, setup.profileName, pipelineLabel,
        tuneTime, setup.directTune ? " (direct)" : "");

      // Record the play in the source's health and clear its recent failure, under the binding it played on, so a play under an override leaves the stored
      // binding's failure standing, and how the establishment delivers, read off the identity the settled mode left on the entry. Ad-hoc URL streams have no
      // persistent channel identity and record nothing.
      recordSourcePlay({ attempt, link: readTuneLink(setup.page), options });

      if(currentEntry) {

        recordEstablishedDelivery({ attempt, identity: currentEntry.identity, options });
      }

      // Record the codec this stream settled on and the hardware mark read above off the capture session the entry holds, with no await between that read and
      // this write, then emit the stream added event for the dashboard. The registry write is capture-only: a native upgrade already wrote its manifest-derived
      // codec into the native identity, and hardware acceleration is a capture fact, so the mark already reads false on a native stream. The DTO carries the codec
      // and the mark whatever the mode, because the wire shape stays flat, and beside them a capture's video bitrate, the stream's own setting, and the mode its
      // encoder resolved, read off the same session, each null on a native stream, which encodes nothing locally.
      const streamCodec = (streamingMode === "native") ? nativeCodec : captureCodecName(codec);

      if(currentEntry && isCaptureIdentity(currentEntry)) {

        currentEntry.identity = { ...currentEntry.identity, captureCodec: streamCodec, hardwareAccelerated: captureHwAccel };
      }

      /* The stream's failover is frozen here, once nothing of its setup is left to run, so a source that stops playing before then ends the stream as a setup's
       * failure would, and none moves the stream while its setup still writes the entry: the sources the walk never tried, in its order, beside the source that
       * played. A stream with none of them, an ad-hoc stream, a single source and a tune with fallback off or a profile override among them, holds no failover.
       */
      const later = order.filter((entry): entry is TuneSource => (entry !== null) && !tried.has(entry));

      options.entry.failover = (source && (later.length > 0)) ? { order: later, phase: { kind: "idle" }, playing: { attempt, source,
        staticCapture: setup.profile.staticCapture } } : null;

      emitStreamAdded(createInitialStreamStatus({

        captureBitrate: (streamingMode === "capture") ? settings.videoBitsPerSecond : null,
        captureBitrateMode: (streamingMode === "capture") ? (resolvedEncoder?.bitrateMode ?? null) : null,
        captureCodec: streamCodec,
        channelName: channel?.name ?? null,
        duration: streamDurationAt(options.entry.startMonotonic, deps.clock.monotonic()),
        hardwareAccelerated: captureHwAccel,
        logoUrl: resolveChannelLogo(channelName) ?? "",
        numericStreamId,
        serviceName: setup.serviceName,
        sourceAttempts: projectSourceAttempts(options.entry.sourceAttempts),
        startTime: options.entry.startTime,
        streamingMode,
        url: setup.url
      }));
      void emitCurrentSystemStatus();

      // Trigger show name lookup for the new stream.
      triggerShowNameUpdate();

      return numericStreamId;
    }
  );
}
