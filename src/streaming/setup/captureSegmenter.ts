/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSegmenter.ts: The capture segmenter a stream's capture feeds, with its end handlers and the resume and switch to live it is built from.
 */

import type { FMP4SegmenterOptions, SegmenterContinuity } from "../packaging/fmp4Segmenter.ts";
import type { ResumeData, ResumePosition } from "../packaging/hlsResume.ts";
import { deleteResumeData, logStreamResume, peekResumeData } from "../packaging/hlsResume.ts";
import { isTerminationInitiated, terminateStream } from "../lifecycle.ts";
import type { CaptureSession } from "./captureSession.ts";
import { LOG } from "../../utils/index.ts";
import type { Nullable } from "../../types/index.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import type { StreamSetupResult } from "./setup.ts";
import { commitPrerollBoundary } from "../packaging/preroll.ts";
import { createFMP4Segmenter } from "../packaging/fmp4Segmenter.ts";
import { emitCurrentSystemStatus } from "../systemStatus.ts";
import { getStreamClock } from "../streamClock.ts";

/**
 * Builds the onError/onStop callbacks for createFMP4Segmenter. The handlers observe a recording's end and decide nothing: the stop notes that the segmenter
 * stopped, and the error faults the capture session, which ends the stream with it so the session reads ended. The playback monitor's ladder answers a dead
 * recording once the segmenter is attached, with a tab replacement where the browser can start one and the circuit breaker where it cannot, and the setup answers
 * one that died before the attach. A termination the host started is already tearing the pipeline down, so the handlers stay silent through it. Every capture
 * segmenter is built with these, so no site's handlers can drift from another's.
 * @param streamId - The numeric stream id.
 * @param channelName - The channel name for log messages.
 * @param session - The capture session the segmenter is attached to, which a segmenter's error faults.
 * @param options - Optional logSuffix appended to the stop's log message, marking the post-tab-replacement scenario. Defaults to no suffix.
 * @returns onError and onStop callbacks ready to spread into createFMP4Segmenter options.
 */
export function buildSegmenterEndHandlers(streamId: number, channelName: string, session: CaptureSession,
  options: { logSuffix?: string } = {}): { onError: (error: Error) => void; onStop: () => void } {

  const logSfx = options.logSuffix ? " " + options.logSuffix : "";

  return {

    onError: (error: Error): void => {

      if(isTerminationInitiated(streamId)) {

        return;
      }

      session.fault(error);
    },
    onStop: (): void => {

      if(isTerminationInitiated(streamId)) {

        return;
      }

      LOG.debug("streaming:segmenter", "The capture's segmenter stopped" + logSfx + " for %s, and the playback monitor answers the recording's end.", channelName);
    }
  };
}

/**
 * What a resuming segmenter is told to continue from.
 */
export interface BuildResumeContinuityOptions {

  // How many preroll segments precede the real ones, or zero when no preroll window is in play.
  readonly prerollSegmentCount: number;

  // The position the registration read, which a preroll playlist has served from, or null when no resume entry was inside the TTL at registration.
  readonly registeredPosition: Nullable<ResumePosition>;

  // The prior session's state read back from disk at the segmenter's creation, or null when no resume entry is inside the TTL then.
  readonly resumeData: Nullable<ResumeData>;
}

/**
 * Derives what a segmenter continues from, which on a fresh stream is nothing at all. The position it continues from is the registration's when a preroll
 * precedes it, because the preroll playlist served from that position, and the creation's own peek otherwise, there being no preroll playlist to agree with. A
 * resume carries the prior session's timestamps and init version, and its init segment only when no preroll window precedes it - the preroll init differs from
 * the real one, so a byte match there would suppress a discontinuity the boundary genuinely needs. Session statistics are deliberately absent: a resume from disk
 * has none, and inventing an empty set would tell the segmenter a live prior session is continuing and count a tab replacement that never happened. The
 * starting index accounts for both the resume position and the preroll segment range whenever either contributes one.
 *
 * A resume also carries a segment history that lists no segment and holds the persisted discontinuity count as pruned, because every earlier marker is already
 * off the front of a window that starts empty. Behind a preroll the history also holds the marker the preroll playlist put on the preroll's first index, which is
 * the persisted index, because the preroll opens a new timeline there whether or not its playlist was served. A resume with neither a preroll nor a count above
 * zero carries no history.
 *
 * Each member is present only when this resume genuinely carries it, because the segmenter reads presence rather than value: an absent member and a member set
 * to an empty or zero stand-in mean different things to it.
 *
 * @param options - The resume record, the registered position, and the preroll accounting to derive from.
 * @returns The continuity the segmenter is constructed with.
 */
export function buildResumeContinuity(options: BuildResumeContinuityOptions): SegmenterContinuity {

  const { prerollSegmentCount, registeredPosition, resumeData } = options;

  // With a preroll, the position is the registration's, which the preroll playlist served, so the segmenter continues that playlist's sequences even when the entry
  // expired after the registration read it. Without one, it is the creation's own peek, there being no preroll playlist to agree with.
  const position = (prerollSegmentCount > 0) ? registeredPosition : resumeData;

  return {

    ...(resumeData ? {

      initialTrackTimestamps: resumeData.trackTimestamps,
      ...((prerollSegmentCount === 0) ? { previousInitSegment: resumeData.initSegment } : {}),
      startingInitVersion: resumeData.initVersion
    } : {}),

    // A resume carries the persisted count as pruned, every earlier marker already off the front of a window that starts empty. Behind a preroll it also lists the
    // marker its preroll playlist put on the preroll's first index, the preroll occupying the indices from the persisted index up to the starting index whether or
    // not its playlist was served. A resume with neither carries nothing a fresh segmenter's state lacks, so the member is absent then.
    ...((position && ((prerollSegmentCount > 0) || (position.discontinuityCount > 0))) ? {

      priorSegmentHistory: {

        discontinuityIndices: new Set<number>((prerollSegmentCount > 0) ? [position.segmentIndex] : []),
        prunedDiscontinuityCount: position.discontinuityCount,
        segmentDurations: new Map<number, number>(),
        segmentTimestamps: new Map<number, number>()
      }
    } : {}),

    ...(((position !== null) || (prerollSegmentCount > 0)) ? { startingSegmentIndex: (position?.segmentIndex ?? 0) + prerollSegmentCount } : {})
  };
}

/**
 * The members a capture segmenter takes from its stream's placeholder: the continuity it numbers from, the preroll its composite playlist lists, and whether its
 * first segment opens a new timeline.
 */
type CaptureSwitch = Pick<FMP4SegmenterOptions, "continuity" | "pendingDiscontinuity" | "prerollBaseUrl" | "prerollSegmentCount" | "prerollVariant">;

/**
 * Decides a stream's switch to live as a capture segmenter is created for it, and answers the members that segmenter is built with. The capture's first segment
 * is ready then, or within one keyframe interval of it, because the recording runs from before the tune's navigation and the capture stream holds its fragments
 * until the segmenter reads them, so a looping placeholder switches here, on the clock the reveal reads, before any reader of the boundary. The instant is read
 * fresh, because a native attempt can run between a tune's completion and its capture while the placeholder goes on revealing, and a boundary behind the reveal
 * would rewind what a client was already shown. A stream that armed no placeholder, or whose switch is decided, keeps the boundary it holds. A capture follows
 * the placeholder the same way wherever its segmenter is created: the setup's, and a native fallback's whose relay stored no segment, build through here.
 * @param entry - The stream's registry entry, read for its preroll state and its registered resume position.
 * @param resumeData - The prior session's state the segmenter's creation peeked, or null when none was inside the TTL or the stream consumed it.
 * @returns The segmenter's continuity, preroll and discontinuity members.
 */
export function decideCaptureSwitch(entry: StreamRegistryEntry, resumeData: Nullable<ResumeData>): CaptureSwitch {

  const prerollSegmentCount = commitPrerollBoundary(entry.hls, getStreamClock().monotonic());

  return {

    continuity: buildResumeContinuity({ prerollSegmentCount, registeredPosition: entry.hls.resumePosition, resumeData }),

    // A preroll in the segmenter's window, and the pending discontinuity at its boundary, which a resume needs too.
    ...((prerollSegmentCount > 0) ? { prerollBaseUrl: entry.hls.prerollBaseUrl, prerollSegmentCount, prerollVariant: entry.hls.prerollVariant } :
      { prerollVariant: null }),
    ...((resumeData || (prerollSegmentCount > 0)) ? { pendingDiscontinuity: true } : {})
  };
}

/**
 * Options for creating a capture stream's segmenter.
 */
export interface CaptureSegmenterOptions {

  // The stream's registry entry, read for its key, its id, its preroll state, its registered resume position, and its settings.
  readonly entry: StreamRegistryEntry;

  // The instant the resume data's TTL is measured against.
  readonly now: number;

  // The stream setup result from setupStream().
  readonly setup: StreamSetupResult;
}

/**
 * Creates the fMP4 segmenter for capture mode streams. Reads resume data, creates the segmenter with preroll and resume configuration, and attaches it to the
 * capture session (which pipes the session's capture output into it). Resume data is consumed only after the segmenter is successfully attached to a non-disposed
 * session, ensuring it survives if the stream was terminated during setup or its recording ended before the attach.
 *
 * Exported for unit-test coverage of the end handlers it attaches and of the setup's answer to a recording that ended before the attach, and for its one production
 * caller, completeStreamSetup() in completion.ts.
 * @param options - The stream's entry, its setup result, and the instant the resume data's TTL is measured against.
 * @returns True if the segmenter was attached, false if the stream was terminated during setup (the session was already disposed) or is terminated here because
 *          its recording ended before the attach.
 */
export function createCaptureSegmenter(options: CaptureSegmenterOptions): boolean {

  const { entry, now, setup } = options;
  const { id: numericStreamId, info: { storeKey: channelName } } = entry;

  /* A recording that ended before its segmenter attached is the setup's to answer, because the monitor's ladder answers a dead recording only once the segmenter
   * is attached: a replacement started now would meet this setup's own attach on a session the swap disposed. So the stream terminates here, before the resume
   * peek, leaving the resume data for the channel's next stream. Nothing yields between this read and the attach below, so a recording that dies after it is
   * the monitor's, read on its next tick with the segmenter in place.
   */
  if(setup.captureSession.ended) {

    LOG.warn("The tab's recording ended before the stream could use it, so the stream cannot start.");

    terminateStream(numericStreamId, channelName, "recording ended during setup");
    void emitCurrentSystemStatus();

    return false;
  }

  // Peek at resume data from a previous shutdown without consuming it. The data is consumed (deleted) only after the segmenter is successfully created and
  // stored in the registry. This ensures resume data survives if segmenter creation fails - the next stream start retries with the same resume state instead
  // of losing it and causing an HLS sequence reset.
  const resumeData = peekResumeData(channelName, now);

  // Announce the resume once per resumed capture stream, before the segmenter is built, so a stream terminated mid-setup still reports the session it resumed.
  if(resumeData) {

    logStreamResume({ displayName: entry.channelName ?? entry.info.storeKey, resumeData });
  }

  // Create the fMP4 segmenter on the stream's switch to live, decided as it is created. When preroll is active, it includes preroll entries in its sliding window
  // via the compositor, and the pending discontinuity at the preroll-to-real boundary is always needed.
  const segmenter = createFMP4Segmenter({

    ...decideCaptureSwitch(entry, resumeData),
    ...buildSegmenterEndHandlers(numericStreamId, channelName, setup.captureSession),
    segmentDuration: entry.settings.segmentDuration,
    streamId: numericStreamId
  });

  // Attach the segmenter to the capture session. attachSegmenter pipes the session's capture output into the segmenter. If the stream was terminated mid-setup, the
  // session is already disposed and attachSegmenter stops the orphan segmenter instead of wiring it - the single home for that rare-race cleanup.
  setup.captureSession.attachSegmenter(segmenter);

  if(setup.captureSession.disposed) {

    // The stream was terminated during setup (rare race). attachSegmenter already stopped the orphan; leave the resume data intact so the next stream start for this
    // channel can retry with it rather than losing it to an HLS sequence reset.
    return false;
  }

  // The segmenter is created, piped, and owned by the session. Consume the resume data so it is not reused on a subsequent stream start for the same channel.
  if(resumeData) {

    deleteResumeData(channelName);
  }

  return true;
}
