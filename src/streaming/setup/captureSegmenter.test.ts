/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSegmenter.test.ts: Unit tests for the capture segmenter in captureSegmenter.ts: the resume continuity a segmenter is built with (buildResumeContinuity),
 * including a row over a live segmenter, and the end handlers createCaptureSegmenter attaches, with the setup's answer to a recording that ended before the attach.
 */

import { LOG, getStreamId, runWithStreamContext } from "../../utils/index.ts";
import type { ResumeData, ResumePosition } from "../packaging/hlsResume.ts";
import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { buildResumeContinuity, createCaptureSegmenter } from "./captureSegmenter.ts";
import { capturingLog, makeBox, makeCaptureStreamDouble } from "../../testing.helpers.ts";
import { deleteResumeData, loadResumeState, peekResumeData, saveResumeState } from "../packaging/hlsResume.ts";
import { getStream, makePendingCaptureIdentity, registerStream, unregisterStream } from "../registry.ts";
import { mkdtemp, rm } from "node:fs/promises";
import type { CaptureStreamDouble } from "../../testing.helpers.ts";
import { PassThrough } from "node:stream";
import type { StreamSetupResult } from "./setup.ts";
import assert from "node:assert/strict";
import { createCaptureSession } from "./captureSession.ts";
import { createFMP4Segmenter } from "../packaging/fmp4Segmenter.ts";
import { getPlaylist } from "../hlsSegments.ts";
import { initializeDataDir } from "../../config/paths.ts";
import { makeRegistryEntry } from "../registry.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import os from "node:os";
import path from "node:path";
import { resetSourceDemotion } from "../../config/services/demotion.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

describe("buildResumeContinuity", () => {

  /* The derivation reads as a set of conditional arms and the rows walk every one of them, because the segmenter reads this object by key presence rather than
   * by value: a member that is absent and a member set to a zero or empty stand-in mean different things to it. So every row reads the returned object's own keys
   * with the "in" operator rather than comparing values, which is the only way to tell an absent member from one present and undefined.
   */

  // The prior session a resume carries back from disk. One literal, reused by the rows that resume, so a shape change lands in one place.
  const resumed: ResumeData = {

    discontinuityCount: 3,
    initSegment: Buffer.from([ 1, 2, 3 ]),
    initVersion: 7,
    segmentIndex: 42,
    trackTimestamps: new Map([[ 1, 90000n ]])
  };

  /* The positions the choice rows tell apart: the registration's read and the creation's own peek, which the preroll count and each other never equal, so a
   * swapped or inverted choice, a dropped base, or a marker placed at the starting index each reads a figure no correct derivation gives.
   */
  const registered: ResumePosition = { discontinuityCount: 3, segmentIndex: 40 };
  const peeked: ResumeData = { ...resumed, discontinuityCount: 6, segmentIndex: 70 };

  test("a resume with no preroll ahead of it carries the whole prior session, and no session statistics", () => {

    /* The both-spreads arm, and the row the absence assertion is really for. A resume from disk has no session statistics at all, so the object must not carry
     * the member: present-but-empty would tell the segmenter a live prior session is continuing and mint a tab replacement that never happened into the resumed
     * stream's summary.
     */
    const result = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: { discontinuityCount: 3, segmentIndex: 42 }, resumeData: resumed });

    assert.equal(result.initialTrackTimestamps, resumed.trackTimestamps, "the prior session's timestamps, by reference");
    assert.equal(result.previousInitSegment, resumed.initSegment, "and its init segment, because no preroll window precedes this one");
    assert.equal(result.startingInitVersion, 7, "and its init version");
    assert.equal(result.startingSegmentIndex, 42, "starting where the resume left off, with no preroll range to add");
    assert.equal("priorSessionStats" in result, false, "and no session statistics member at all, not an empty one");
  });

  test("a resume behind a preroll window drops the init segment and offsets the index by the preroll range", () => {

    /* The inner-conditional arm. The preroll init differs from the real one, so handing the prior init segment across a preroll boundary would let a byte match
     * suppress a discontinuity the boundary genuinely needs - the member is withheld rather than nulled.
     */
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: { discontinuityCount: 3, segmentIndex: 42 }, resumeData: resumed });

    assert.equal("previousInitSegment" in result, false, "the init segment is withheld across a preroll boundary");
    assert.equal(result.startingSegmentIndex, 47, "and the index accounts for the resume offset and the preroll range together");
    assert.equal(result.initialTrackTimestamps, resumed.trackTimestamps, "the timestamps still continue");
    assert.equal(result.startingInitVersion, 7, "and so does the init version");
    assert.equal("priorSessionStats" in result, false, "with no session statistics here either");
  });

  test("a fresh stream behind a preroll window carries the preroll offset and nothing else", () => {

    // The index-only arm: there is no prior session to continue, but the preroll segments still occupy the range the real ones start after.
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: null, resumeData: null });

    assert.deepEqual(Object.keys(result), ["startingSegmentIndex"], "exactly one member, and it is the index");
    assert.equal(result.startingSegmentIndex, 5, "which is the preroll range the real segments follow");
  });

  test("a fresh stream with no preroll continues from nothing at all", () => {

    // The empty arm. A stream that starts from nothing must hand the segmenter an object with no members, so every default the segmenter owns stays in force.
    const result = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: null, resumeData: null });

    assert.equal(Object.keys(result).length, 0, "nothing to continue from, so nothing is carried");
  });

  test("behind a preroll the registered position starts the segmenter and places the preroll's marker, the counters still coming from the peek", () => {

    // The preroll playlist served from the registered position, so the segmenter continues it: the starting index is the registered index past the preroll range,
    // and the history holds the registered count as pruned and the marker the preroll playlist put on its first entry, at the registered index.
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: registered, resumeData: peeked });

    assert.equal(result.startingSegmentIndex, 45, "the registered index plus the preroll range");
    assert.deepEqual(result.priorSegmentHistory, { discontinuityIndices: new Set([40]), prunedDiscontinuityCount: 3, segmentDurations: new Map(),
      segmentTimestamps: new Map() }, "the marker at the registered index, no listed segment, and the registered count as pruned");
    assert.equal(result.initialTrackTimestamps, peeked.trackTimestamps, "the counters come from the creation's peek");
    assert.equal(result.startingInitVersion, peeked.initVersion, "and so does the init version");
  });

  test("without a preroll the creation's own peek is the position, its count carried with no marker", () => {

    // No preroll playlist was served, so there is nothing to agree with but the entry the creation reads: its index and count, and its init segment.
    const result = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: registered, resumeData: peeked });

    assert.equal(result.startingSegmentIndex, 70, "the peeked index, with no preroll range to add");
    assert.deepEqual(result.priorSegmentHistory, { discontinuityIndices: new Set(), prunedDiscontinuityCount: 6, segmentDurations: new Map(),
      segmentTimestamps: new Map() }, "no listed marker, and the peeked count as pruned");
    assert.equal(result.previousInitSegment, peeked.initSegment, "and the peeked init segment, no preroll window preceding it");
  });

  test("behind a preroll whose entry expired after the registration read it, the registered position still seeds the segmenter", () => {

    // The peek at the segmenter's creation finds nothing, but the preroll playlist has served from the registered position, so the index, the marker and the
    // count come from it while the counters, which only the persisted entry holds, are absent.
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: registered, resumeData: null });

    assert.equal(result.startingSegmentIndex, 45, "the registered index plus the preroll range");
    assert.deepEqual(result.priorSegmentHistory, { discontinuityIndices: new Set([40]), prunedDiscontinuityCount: 3, segmentDurations: new Map(),
      segmentTimestamps: new Map() }, "the marker at the registered index and the registered count as pruned");
    assert.equal("initialTrackTimestamps" in result, false, "and no counters, the peek having found no entry");
  });

  test("a registered position at a count of zero behind a preroll still places the preroll's marker", () => {

    // A resume at count 0 is still a resume: its preroll opens a new timeline, so the marker is seeded and the count it holds is 0.
    const result = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: { discontinuityCount: 0, segmentIndex: 40 }, resumeData: null });

    assert.deepEqual(result.priorSegmentHistory, { discontinuityIndices: new Set([40]), prunedDiscontinuityCount: 0, segmentDurations: new Map(),
      segmentTimestamps: new Map() }, "the marker at the registered index, with nothing pruned");
  });

  test("carries no segment history where a fresh segmenter's state already holds everything it would", () => {

    // A fresh stream, a preroll-only stream with no registered position, and a resume with no preroll at a count of 0 each continue no marker and no count.
    const fresh = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: null, resumeData: null });
    const prerollOnly = buildResumeContinuity({ prerollSegmentCount: 5, registeredPosition: null, resumeData: null });
    const uncounted = buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: null, resumeData: { ...peeked, discontinuityCount: 0 } });

    assert.equal("priorSegmentHistory" in fresh, false, "a fresh stream carries none");
    assert.equal("priorSegmentHistory" in prerollOnly, false, "nor does a preroll-only stream with no registered position");
    assert.equal("priorSegmentHistory" in uncounted, false, "nor a resume with no preroll at a count of 0");
  });

  test("a segmenter resumed without a preroll continues the persisted discontinuity sequence", () => {

    /* The resume persisted a count of 3 and its init segment matches the new capture's byte for byte, so the resume's own marker is suppressed and the sequence
     * the first playlist reports comes from the carried count alone. A continuity that dropped the count would leave the segmenter no discontinuity history, and
     * its playlist would omit the tag.
     */
    const entry = makeRegistryEntry();
    const init = Buffer.concat([ makeBox("ftyp", Buffer.from("isom")), makeBox("moov") ]);

    registerStream(entry);

    try {

      const segmenter = createFMP4Segmenter({

        continuity: buildResumeContinuity({ prerollSegmentCount: 0, registeredPosition: null, resumeData: { ...resumed, initSegment: init } }),
        onError: mock.fn(),
        onStop: mock.fn(),
        pendingDiscontinuity: true,
        prerollVariant: null,
        segmentDuration: makeStreamSettings().segmentDuration,
        streamId: entry.id
      });
      const readable = new PassThrough();

      segmenter.pipe(readable);
      readable.write(init);
      readable.write(makeBox("moof"));
      readable.write(makeBox("mdat", Buffer.from("m42")));
      readable.write(makeBox("moof"));

      assert.equal(segmenter.getSegmentIndex(), resumed.segmentIndex + 1, "precondition: the resumed segmenter produced its first segment");
      assert.match(getPlaylist(entry.id) ?? "", /^#EXT-X-DISCONTINUITY-SEQUENCE:3$/m, "the first playlist continues the persisted discontinuity sequence");
      segmenter.stop();
    } finally {

      unregisterStream(entry.id);
    }
  });
});

describe("createCaptureSegmenter: the end handlers observe, and the setup answers a recording that ended before the attach", () => {

  /* The handlers a capture segmenter is built with decide nothing about a recording's end: the monitor's ladder reads the session's ended flag once the segmenter
   * is attached, and the setup terminates a stream whose recording ended before it. Every row runs the real segmenter over a real capture session, whose stream
   * double is a PassThrough, so the stream's own end and error events are what reach the handlers.
   */

  /**
   * Builds a capture stream double whose recording completes only on the row's word.
   * @returns The stream and a handle that completes its recording, the way the recording's socket closing would.
   */
  function makeRecording(): { complete: () => void; stream: CaptureStreamDouble } {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const stopped = Promise.withResolvers<void>();

    return { complete: (): void => { stopped.resolve(); }, stream: makeCaptureStreamDouble({ stopped: stopped.promise }) };
  }

  /**
   * Registers an entry whose capture session is the real one over a fresh recording double, under a store key of the row's own, and builds the setup result the
   * segmenter's creation reads that session from.
   * @param storeKey - The key the entry is registered and terminated under.
   * @returns The entry, its recording, its session, and the setup result.
   */
  function registerRecordingEntry(storeKey: string): { entry: ReturnType<typeof makeRegistryEntry>; recording: ReturnType<typeof makeRecording>;
    session: ReturnType<typeof createCaptureSession>; setup: StreamSetupResult; } {

    const recording = makeRecording();
    const session = createCaptureSession({ rawCaptureStream: recording.stream });
    const entry = makeRegistryEntry({ identity: { ...makePendingCaptureIdentity(), captureSession: session }, info: { lastPlaylistRequest: 0, storeKey } });

    registerStream(entry);

    return { entry, recording, session, setup: { captureSession: session } as unknown as StreamSetupResult };
  }

  // Lets every promise continuation and stream event queued so far run, so an ended or failed stream has reached the segmenter and the session.
  async function settleEvents(): Promise<void> {

    await new Promise<void>((resolve) => { setImmediate(resolve); });
  }

  test("the segmenter's stop on a live stream is noted at debug in the stream's context and leaves the stream registered for the monitor to answer",
    async (t) => {

      // A recording's end reaches the segmenter's stop, and the stop decides nothing: the monitor's ladder reads the session on its next tick and replaces the tab
      // or terminates through the breaker, so the handler leaves the entry exactly where the ladder will find it. The segmenter is piped inside the stream's
      // context and the recording's end arrives outside it, so the line's stream ID is the one the bound end listener carried.
      const stopLines: { args: unknown[]; streamId: string | undefined }[] = [];
      const warn = t.mock.method(LOG, "warn", () => undefined);

      t.mock.method(LOG, "debug", (...args: unknown[]) => {

        if((args[0] === "streaming:segmenter") && String(args[1]).startsWith("The capture's segmenter stopped")) {

          stopLines.push({ args, streamId: getStreamId() });
        }
      });

      const log = capturingLog();
      const { entry, recording, session, setup } = registerRecordingEntry("lifecycle-stop");

      t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

      try {

        assert.equal(await runWithStreamContext({ streamId: "nbc-stop" }, async () => Promise.resolve(createCaptureSegmenter({ entry, now: Date.now(), setup }))),
          true, "precondition: the segmenter attached");

        recording.stream.push(null);
        await settleEvents();

        assert.equal(stopLines.length, 1, "the segmenter's stop was noted once");
        assert.equal(stopLines[0]?.streamId, "nbc-stop", "in the context the segmenter was piped under");
        assert.equal(warn.mock.calls.filter((call) => String(call.arguments[0]).startsWith("The capture's segmenter stopped")).length, 0, "and not at warn level");
        assert.equal(getStream(entry.id), entry, "and the stream is still registered, its end left to the monitor's ladder");
        assert.equal(log.lines().filter(({ level }) => level === "info").length, 0, "with no termination");
      } finally {

        session.dispose();
        unregisterStream(entry.id);
      }
    });

  test("the segmenter's error on a live stream faults the session, which reads ended, and leaves the stream registered", async (t) => {

    // A failed stream reaches the segmenter's error, which hands it to the session's fault rather than terminating. With a segmenter attached the session's own
    // listener reports nothing, so the one line is fault's, and the ended flag it leaves is what the monitor's ladder answers.
    const error = t.mock.method(LOG, "error", () => undefined);
    const log = capturingLog();
    const { entry, recording, session, setup } = registerRecordingEntry("lifecycle-error");

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    try {

      assert.equal(createCaptureSegmenter({ entry, now: Date.now(), setup }), true, "precondition: the segmenter attached");

      recording.stream.destroy(new Error("The capture muxer refused a sample out of order."));
      await settleEvents();

      const faultLines = error.mock.calls.filter((call) => String(call.arguments[0]).startsWith("The capture stream failed"));

      assert.equal(faultLines.length, 1, "the fault was reported once, through the session");
      assert.equal(session.ended, true, "and the session reads the recording's death");
      assert.equal(getStream(entry.id), entry, "the stream is still registered, its end left to the monitor's ladder");
      assert.equal(log.lines().filter(({ level }) => level === "info").length, 0, "with no termination");
    } finally {

      session.dispose();
      unregisterStream(entry.id);
    }
  });

  test("a recording that ended before the attach terminates the stream during setup and leaves the resume data for the channel's next stream", async (t) => {

    /* The setup's half of a dead recording's ownership. The monitor answers a dead recording only once the segmenter is attached, so the setup terminates a stream
     * whose recording ended before it, with the reason that says so, and consumes nothing: the channel carries resume data from a previous shutdown, and the next
     * stream for the channel must still find it.
     */
    const storeKey = "lifecycle-ended";
    const tempDir = await mkdtemp(path.join(os.tmpdir(), "prismcast-hls-resume-"));
    const now = Date.now();

    initializeDataDir(tempDir);
    saveResumeState([{ channelName: storeKey, discontinuityCount: 0, initSegment: null, initVersion: 1, segmentIndex: 40, trackTimestamps: new Map() }], now);
    loadResumeState(now);

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const log = capturingLog();
    const { entry, recording, session, setup } = registerRecordingEntry(storeKey);

    t.mock.method(LOG, "withStreamId", log.logger.withStreamId);

    try {

      recording.complete();
      await settleEvents();

      assert.equal(session.ended, true, "precondition: the recording ended before the segmenter attached");
      assert.equal(createCaptureSegmenter({ entry, now, setup }), false, "the setup reports that no segmenter attached");

      const endedLines = warn.mock.calls.filter((call) => call.arguments[0] === "The tab's recording ended before the stream could use it, so the stream cannot " +
        "start.");

      assert.equal(endedLines.length, 1, "the death was named once");
      const summaries = log.lines().filter(({ level }) => level === "info");

      assert.equal(getStream(entry.id), undefined, "the stream was terminated");
      assert.equal(summaries.length, 1, "once");
      assert.match(summaries[0]?.message ?? "", /\(recording ended during setup\)\.$/, "with the reason that says the recording ended during setup");
      assert.equal(peekResumeData(storeKey, now)?.segmentIndex, 40, "and the channel's resume data is still there for its next stream");
    } finally {

      deleteResumeData(storeKey);
      session.dispose();
      unregisterStream(entry.id);
      await rm(tempDir, { force: true, recursive: true });
    }
  });
});
