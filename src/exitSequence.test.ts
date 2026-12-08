/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * exitSequence.test.ts: Unit tests for the exit sequence module. runExitSequence is driven on a recording rig: every port writes one ordered call log with the
 * arguments it received, a LOG.info mock writes the message into the same log, the clock is a TestClock and the latch is the rig's own, so no row closes a real
 * browser, ends the runner or arms production's latch. The rows read every step in the sequence's order with its arguments over one capture stream, a restart's
 * exit over several capture streams saving every resume entry ahead of the terminations, a second call that returns at the latch, and a browser close held open
 * while no later step runs. The relaunch rows read the relaunch step running once, after the graceful-shutdown flag and before the HDHomeRun stop, when an
 * exit asks for it, never when an exit does not, never for a second call refused at the latch, and logged through the guard when it throws while the sequence
 * still reaches its exit. The rows for the step runner and the synchronous guard read each bounded step that never finishes lapsing at the step bound with
 * its warning, each step that throws logged while the sequence still reaches its exit, and the browser close and the file logger drain, which carry bounds of
 * their own, holding the sequence past the step bound with no exit. collectResumeEntries is read over capture streams with and without a store key or a
 * segmenter and over a native stream. The default ports are read by identity against the functions their modules export, except the exit and the latch, which
 * no identity row can read. The background-services stack is disposed through the module's own handoff, the main server's close step is driven through
 * setMainServer, alone and through the sequence's runner on its test clock, and beginExit, the latch's one test-and-set, is read on a fresh latch literal.
 */

import type { CaptureStreamIdentity, StreamRegistryEntry } from "./streaming/registry.ts";
import { EXIT_STEP_BOUND_MS, beginExit, closeMainServer, collectResumeEntries, defaultExitSequenceDeps, disposeBackgroundServices, runExitSequence,
  setBackgroundServices, setMainServer } from "./exitSequence.ts";
import { LOG, formatProseDuration, setGracefulShutdown } from "./utils/index.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { describe, test } from "node:test";
import { makeNativeIdentity, makeRegistryEntry } from "./streaming/registry.helpers.ts";
import type { ExitSequenceDeps } from "./exitSequence.ts";
import type { FMP4SegmenterResult } from "./streaming/packaging/fmp4Segmenter.ts";
import type { ResolvedEncoder } from "./capture/index.ts";
import type { ResumeStreamData } from "./streaming/packaging/hlsResume.ts";
import type { Server } from "node:http";
import assert from "node:assert/strict";
import { closeBrowser } from "./browser/chrome/browserAccess.ts";
import { createServer } from "node:http";
import { flushHealthStateNow } from "./config/services/health/healthFile.ts";
import { getAllStreams } from "./streaming/registry.ts";
import { makeCaptureSessionDouble } from "./testing.helpers.ts";
import { releaseInstanceSlot } from "./instanceSlot.ts";
import { saveResumeState } from "./streaming/packaging/hlsResume.ts";
import { scheduleRelaunch } from "./service/relaunch.ts";
import { shutdownFileLogger } from "./utils/logging/fileLogger.ts";
import { stopAutomaticLogin } from "./browser/background/automaticLogin/automaticLogin.ts";
import { stopHdhrServer } from "./hdhr/emulation.ts";
import { stopPrecaching } from "./browser/background/precaching.ts";
import { stopSessionRenewal } from "./browser/background/sessionRenewal.ts";
import { stopTvEverywhereLogin } from "./browser/background/tvEverywhereLogin.ts";
import { systemClock } from "homebridge-plugin-utils";
import { terminateStream } from "./streaming/lifecycle.ts";

// The message a row hands the sequence, and the instant the rig's clock starts at, so the stamp the resume save receives reads as the clock's own.
const MESSAGE = "Exiting for a unit test.";
const CLOCK_START = 1700000000000;

// The values every fake segmenter reports, apart from its segment index, which a row varies.
const DISCONTINUITY_COUNT = 2;
const INIT_SEGMENT = Buffer.from("init-segment");
const INIT_VERSION = 3;

// The ports that return a promise, which a row can hold open on a promise of its own.
type AsyncPort = "closeBrowser" | "closeMainServer" | "disposeBackgroundServices" | "flushHealthStateNow" | "shutdownFileLogger" | "stopHdhrServer";

// The ports whose steps the sequence catches, through the step runner or the synchronous guard, any of which a row can make throw.
type CaughtPort = AsyncPort | "releaseInstanceSlot" | "saveResumeState" | "scheduleRelaunch" | "stopAutomaticLogin" | "stopPrecaching" |
  "stopSessionRenewal" | "stopTvEverywhereLogin" | "terminateStream";

// The line the runner and the guard each log for a step that throws, and the line the runner logs for a bounded step that lapses.
const FAILURE_LINE = "The %s failed during shutdown: %s. Shutdown continues.";
const LAPSE_LINE = "The %s did not finish within %s, so shutdown continues.";

// Every step the sequence catches, by the name its lines carry and the port it calls.
const CAUGHT_STEPS: readonly { readonly name: string; readonly port: CaughtPort }[] = [
  { name: "HDHomeRun stop", port: "stopHdhrServer" },
  { name: "background services disposal", port: "disposeBackgroundServices" },
  { name: "precache stop", port: "stopPrecaching" },
  { name: "session renewal stop", port: "stopSessionRenewal" },
  { name: "automatic login stop", port: "stopAutomaticLogin" },
  { name: "TV Everywhere login stop", port: "stopTvEverywhereLogin" },
  { name: "resume state save", port: "saveResumeState" },
  { name: "stream termination", port: "terminateStream" },
  { name: "health flush", port: "flushHealthStateNow" },
  { name: "browser close", port: "closeBrowser" },
  { name: "instance slot release", port: "releaseInstanceSlot" },
  { name: "HTTP server close", port: "closeMainServer" },
  { name: "file logger drain", port: "shutdownFileLogger" }
];

// The steps the runner bounds, and the steps that carry a bound of their own and run unbounded.
const BOUNDED_STEPS: readonly { readonly name: string; readonly port: AsyncPort }[] = [
  { name: "HDHomeRun stop", port: "stopHdhrServer" },
  { name: "background services disposal", port: "disposeBackgroundServices" },
  { name: "health flush", port: "flushHealthStateNow" },
  { name: "HTTP server close", port: "closeMainServer" }
];

const SELF_BOUNDED_STEPS: readonly { readonly name: string; readonly port: AsyncPort }[] = [
  { name: "browser close", port: "closeBrowser" },
  { name: "file logger drain", port: "shutdownFileLogger" }
];

/**
 * One entry in the rig's call log: the port that ran, or "log" for the INFO line, and the arguments it received.
 */
interface RecordedCall {

  readonly name: string;
  readonly received: readonly unknown[];
}

/**
 * What a row hands the sequence and reads back: the call log, the virtual clock, and the ports built over them.
 */
interface SequenceRig {

  // Each port call and each logged line, in the order they ran.
  readonly calls: RecordedCall[];

  // The virtual clock the rig's ports carry.
  readonly clock: TestClock;

  // The ports the row passes to the sequence.
  readonly deps: ExitSequenceDeps;
}

/**
 * Builds a fresh clock, a fresh latch and a port for every step, each port recording its name and its arguments on one call log. The stream read returns the
 * streams the row hands in, and the termination stub leaves them registered, so the resume save and the terminations read the same streams whichever runs first
 * and only their order tells them apart.
 * @param options - The rig's options.
 * @param options.held - The promise each named port returns once it has recorded itself, so the row decides when that step finishes; an absent port finishes at
 * once.
 * @param options.overrides - Ports that replace the recording ones, such as the real server close a row drives through the runner.
 * @param options.streams - The streams the stream read returns.
 * @param options.throwing - The port that throws once it has recorded itself: an asynchronous port rejects and a synchronous one throws outright.
 * @returns The rig a row drives the sequence through.
 */
function makeSequenceRig({ held = {}, overrides = {}, streams = [], throwing }: { held?: Partial<Record<AsyncPort, Promise<void>>>;
  overrides?: Partial<ExitSequenceDeps>; streams?: StreamRegistryEntry[]; throwing?: CaughtPort; } = {}): SequenceRig {

  const calls: RecordedCall[] = [];
  const clock = new TestClock(CLOCK_START);

  const record = (name: CaughtPort | "exit" | "getAllStreams" | "setGracefulShutdown", ...received: unknown[]): void => {

    calls.push({ name, received });

    if(name === throwing) {

      throw new Error("The " + name + " port failed.");
    }
  };

  const asyncPort = (name: AsyncPort): (() => Promise<void>) => async (): Promise<void> => {

    record(name);
    await held[name];
  };

  return {

    calls,
    clock,
    deps: {

      clock,
      closeBrowser: asyncPort("closeBrowser"),
      closeMainServer: asyncPort("closeMainServer"),
      disposeBackgroundServices: asyncPort("disposeBackgroundServices"),
      exit: (): void => {

        record("exit");
      },

      // The health flush answers whether it wrote, which the sequence does not read, so the stand-in records and holds as every async port does and answers true.
      flushHealthStateNow: async (): Promise<boolean> => {

        await asyncPort("flushHealthStateNow")();

        return true;
      },
      getAllStreams: (): StreamRegistryEntry[] => {

        record("getAllStreams");

        return streams;
      },

      // A fresh latch per rig is what keeps rows apart: a row that runs its exit arms its own latch, never the next row's or production's.
      latch: { armed: false },
      releaseInstanceSlot: (): void => {

        record("releaseInstanceSlot");
      },
      saveResumeState: (entries: ResumeStreamData[], now: number): void => {

        record("saveResumeState", entries, now);
      },
      scheduleRelaunch: (): void => {

        record("scheduleRelaunch");
      },
      setGracefulShutdown: (value: boolean): void => {

        record("setGracefulShutdown", value);
      },
      shutdownFileLogger: asyncPort("shutdownFileLogger"),
      stopAutomaticLogin: (): void => {

        record("stopAutomaticLogin");
      },
      stopHdhrServer: asyncPort("stopHdhrServer"),
      stopPrecaching: (): void => {

        record("stopPrecaching");
      },
      stopSessionRenewal: (): void => {

        record("stopSessionRenewal");
      },
      stopTvEverywhereLogin: (): void => {

        record("stopTvEverywhereLogin");
      },
      terminateStream: (streamId: number, channelName: string, reason: string): void => {

        record("terminateStream", streamId, channelName, reason);
      },
      ...overrides
    }
  };
}

// A promise that never settles, the stand-in for a step that never reports.
// eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
const neverSettles = (): Promise<void> => Promise.withResolvers<void>().promise;

// The names of the calls a row's rig recorded, in order.
const callNames = (rig: SequenceRig): string[] => rig.calls.map((call) => call.name);

/**
 * Builds a capture stream whose segmenter reports fixed values and the segment index the row asks for, or a capture stream with no segmenter at all.
 * @param options - The stream's options.
 * @param options.segmentIndex - The segment index the segmenter reports.
 * @param options.segmenter - Whether the capture session carries a segmenter.
 * @param options.storeKey - The stream's store key.
 * @returns The stream's registry entry.
 */
function makeCaptureStream({ segmentIndex = 5, segmenter = true, storeKey = "alpha" }: { segmentIndex?: number; segmenter?: boolean; storeKey?: string } = {}):
StreamRegistryEntry {

  const fake = {

    getDiscontinuityCount: (): number => DISCONTINUITY_COUNT,
    getInitSegment: (): Buffer => INIT_SEGMENT,
    getInitVersion: (): number => INIT_VERSION,
    getSegmentIndex: (): number => segmentIndex,
    getTrackTimestamps: (): Map<number, bigint> => new Map([[ 1, 90000n ]])
  } as unknown as FMP4SegmenterResult;

  const identity: CaptureStreamIdentity = {

    captureCodec: null,
    captureSession: makeCaptureSessionDouble({ encoder: Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 128000, encoder: "chrome" }, bitrateMode: "variable",
      hardware: false }), segmenter: segmenter ? fake : null }),
    hardwareAccelerated: false,
    mode: "capture"
  };

  return makeRegistryEntry({ identity, info: { lastPlaylistRequest: 0, storeKey } });
}

/**
 * The resume entry a fake segmenter's stream yields under the given store key, with the segment index the collector should write.
 * @param channelName - The stream's store key.
 * @param segmentIndex - The segment index the entry carries.
 * @returns The expected entry.
 */
function expectedEntry(channelName: string, segmentIndex: number): ResumeStreamData {

  return {

    channelName,
    discontinuityCount: DISCONTINUITY_COUNT,
    initSegment: INIT_SEGMENT,
    initVersion: INIT_VERSION,
    segmentIndex,
    trackTimestamps: new Map([[ 1, 90000n ]])
  };
}

describe("runExitSequence", () => {

  test("one capture stream: every step runs once, in order, each with its arguments, and the exit runs last", async (t) => {

    const stream = makeCaptureStream();
    const rig = makeSequenceRig({ streams: [stream] });

    // The mock writes into the rig's call log, so the line's position reads against every port's.
    t.mock.method(LOG, "info", (...received: unknown[]): void => {

      rig.calls.push({ name: "log", received });
    });

    await runExitSequence({ message: MESSAGE }, rig.deps);

    assert.deepEqual(rig.calls, [
      { name: "log", received: [MESSAGE] },
      { name: "setGracefulShutdown", received: [true] },
      { name: "stopHdhrServer", received: [] },
      { name: "disposeBackgroundServices", received: [] },
      { name: "stopPrecaching", received: [] },
      { name: "stopSessionRenewal", received: [] },
      { name: "stopAutomaticLogin", received: [] },
      { name: "stopTvEverywhereLogin", received: [] },
      { name: "getAllStreams", received: [] },
      { name: "saveResumeState", received: [ [expectedEntry("alpha", 4)], CLOCK_START ] },
      { name: "terminateStream", received: [ stream.id, "alpha", "server shutdown" ] },
      { name: "flushHealthStateNow", received: [] },
      { name: "closeBrowser", received: [] },
      { name: "releaseInstanceSlot", received: [] },
      { name: "closeMainServer", received: [] },
      { name: "shutdownFileLogger", received: [] },
      { name: "exit", received: [] }
    ], "the message logged once, the flag set, the stream's resume entry saved with the clock's instant, the stream terminated, and the exit last");

    // The termination stub leaves the stream registered, so the save would receive the same entry after the termination as before it, and only the position
    // reads that the save ran first.
    assert.ok(callNames(rig).indexOf("saveResumeState") < callNames(rig).indexOf("terminateStream"), "the resume state was saved ahead of every termination");
  });

  test("a restart's exit over several capture streams saves every resume entry ahead of every termination and before the browser close", async (t) => {

    const message = "Exiting to restart after a forced restart request.";
    const first = makeCaptureStream({ segmentIndex: 7, storeKey: "first" });
    const second = makeCaptureStream({ segmentIndex: 2, storeKey: "second" });
    const rig = makeSequenceRig({ streams: [ first, second ] });
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    await runExitSequence({ message }, rig.deps);

    const names = callNames(rig);
    const save = names.indexOf("saveResumeState");

    assert.deepEqual(info.mock.calls.map((call) => call.arguments[0]), [message], "the restart's message is the exit's one INFO line");
    assert.deepEqual(rig.calls[save]?.received, [ [ expectedEntry("first", 6), expectedEntry("second", 1) ], CLOCK_START ],
      "one resume entry for each capture stream, saved with the clock's instant");
    assert.deepEqual(rig.calls.filter((call) => call.name === "terminateStream").map((call) => call.received),
      [ [ first.id, "first", "server shutdown" ], [ second.id, "second", "server shutdown" ] ], "each stream was terminated once, as a server shutdown");
    assert.ok((save < names.indexOf("terminateStream")) && (save < names.lastIndexOf("terminateStream")), "the resume state was saved ahead of every termination");
    assert.ok(save < names.indexOf("closeBrowser"), "the resume state was saved before the browser close");
    assert.equal(names.at(-1), "exit", "the exit ran last");
  });

  test("a second call on the same ports returns at the latch before it logs or runs a step", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const rig = makeSequenceRig();

    await runExitSequence({ message: MESSAGE }, rig.deps);

    const ran = rig.calls.length;

    await runExitSequence({ message: "Exiting again for a unit test." }, rig.deps);

    assert.equal(rig.calls.length, ran, "the second call ran no step and no second exit");
    assert.deepEqual(info.mock.calls.map((call) => call.arguments[0]), [MESSAGE], "one INFO line, the first call's message");
    assert.equal(rig.deps.latch.armed, true, "the latch stays armed");
  });

  /* These rows hold the relaunch step. It runs once when an exit asks for it, after the graceful-shutdown flag and before the HDHomeRun stop, so the helper it
   * spawns is waiting on the process before any drain step begins; it never runs for an exit that does not ask; a second call the latch refuses spawns no
   * second helper; and a relaunch that throws is caught by the guard, so the restart loses its return and never its exit.
   */
  test("an exit that asks for the relaunch runs the relaunch step once, after the graceful-shutdown flag and before the HDHomeRun stop", async (t) => {

    const stream = makeCaptureStream();
    const rig = makeSequenceRig({ streams: [stream] });

    t.mock.method(LOG, "info", (...received: unknown[]): void => {

      rig.calls.push({ name: "log", received });
    });

    await runExitSequence({ message: MESSAGE, relaunch: true }, rig.deps);

    assert.deepEqual(rig.calls, [
      { name: "log", received: [MESSAGE] },
      { name: "setGracefulShutdown", received: [true] },
      { name: "scheduleRelaunch", received: [] },
      { name: "stopHdhrServer", received: [] },
      { name: "disposeBackgroundServices", received: [] },
      { name: "stopPrecaching", received: [] },
      { name: "stopSessionRenewal", received: [] },
      { name: "stopAutomaticLogin", received: [] },
      { name: "stopTvEverywhereLogin", received: [] },
      { name: "getAllStreams", received: [] },
      { name: "saveResumeState", received: [ [expectedEntry("alpha", 4)], CLOCK_START ] },
      { name: "terminateStream", received: [ stream.id, "alpha", "server shutdown" ] },
      { name: "flushHealthStateNow", received: [] },
      { name: "closeBrowser", received: [] },
      { name: "releaseInstanceSlot", received: [] },
      { name: "closeMainServer", received: [] },
      { name: "shutdownFileLogger", received: [] },
      { name: "exit", received: [] }
    ], "the relaunch step ran once, between the flag and the HDHomeRun stop, and every other step ran as it does for any exit");
  });

  test("an exit that does not ask for the relaunch, or asks for none, never runs the relaunch step", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const absent = makeSequenceRig();
    const declined = makeSequenceRig();

    await runExitSequence({ message: MESSAGE }, absent.deps);
    await runExitSequence({ message: MESSAGE, relaunch: false }, declined.deps);

    assert.equal(callNames(absent).includes("scheduleRelaunch"), false, "an exit with no relaunch option runs no relaunch step");
    assert.equal(callNames(declined).includes("scheduleRelaunch"), false, "an exit that declines the relaunch runs no relaunch step");
    assert.equal(callNames(absent).at(-1), "exit", "the exit still ran");
  });

  test("a second call that asks for the relaunch, refused at the latch, runs no relaunch step", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    // A double click: each exit asks for the relaunch, and only the one that armed the latch spawns a helper.
    const twice = makeSequenceRig();

    await runExitSequence({ message: MESSAGE, relaunch: true }, twice.deps);
    await runExitSequence({ message: MESSAGE, relaunch: true }, twice.deps);

    assert.equal(callNames(twice).filter((name) => name === "scheduleRelaunch").length, 1, "one relaunch step across the calls");

    // An exit already under way that did not ask, met by a restart that does: the restart is refused and spawns nothing.
    const afterStop = makeSequenceRig();

    await runExitSequence({ message: MESSAGE }, afterStop.deps);
    await runExitSequence({ message: MESSAGE, relaunch: true }, afterStop.deps);

    assert.equal(callNames(afterStop).includes("scheduleRelaunch"), false, "the refused restart ran no relaunch step");
  });

  test("the relaunch step, when it throws, is logged with its error, and the sequence still runs every later step and reaches the exit", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const rig = makeSequenceRig({ streams: [makeCaptureStream()], throwing: "scheduleRelaunch" });

    await assert.doesNotReject(runExitSequence({ message: MESSAGE, relaunch: true }, rig.deps), "the sequence never rejects for a relaunch that throws");

    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ FAILURE_LINE, "relaunch helper", "The scheduleRelaunch port failed" ]],
      "the guard's failure line, with the step's name and the error");
    assert.deepEqual(callNames(rig), [ "setGracefulShutdown", "scheduleRelaunch", "stopHdhrServer", "disposeBackgroundServices", "stopPrecaching", "stopSessionRenewal",
      "stopAutomaticLogin", "stopTvEverywhereLogin", "getAllStreams", "saveResumeState", "terminateStream", "flushHealthStateNow", "closeBrowser", "releaseInstanceSlot",
      "closeMainServer", "shutdownFileLogger", "exit" ], "every later step ran once and the exit ran last");
  });

  test("the browser close finishes before any later step or the exit runs", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    // The close is held open on a promise the row settles itself, so the steps after it are read while the close has started and not yet finished.
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise, resolve } = Promise.withResolvers<void>();
    const rig = makeSequenceRig({ held: { closeBrowser: promise } });
    const running = runExitSequence({ message: MESSAGE }, rig.deps);

    await settle();

    assert.equal(callNames(rig).at(-1), "closeBrowser", "nothing after the browser close has run while the close is pending");
    assert.equal(callNames(rig).includes("exit"), false, "the exit waits while the close is pending");

    resolve();
    await running;

    assert.deepEqual(callNames(rig).slice(callNames(rig).indexOf("closeBrowser")), [ "closeBrowser", "releaseInstanceSlot", "closeMainServer", "shutdownFileLogger",
      "exit" ], "the rest of the sequence runs once the close has finished");
  });

  /* These rows hold the sequence's timing. The stream read, the resume save and every termination run in one synchronous block, so a turn the read queues runs
   * only after the last termination and no stream can register or change between them. The log line and the graceful-shutdown flag land before the first
   * await, which the boot's shutdown check relies on.
   */
  test("the stream read, the resume save and every termination run in one synchronous block, with no turn between them", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const rig = makeSequenceRig();
    const streams = [ makeCaptureStream({ storeKey: "first" }), makeCaptureStream({ storeKey: "second" }) ];
    const seen: { readonly name: string; readonly turned: boolean }[] = [];

    let turned = false;

    // The read queues a turn that sets the marker, and the save and each termination record the marker as they are called, so a turn between any of them reads
    // as a save or a termination that saw the marker set.
    const deps: ExitSequenceDeps = {

      ...rig.deps,
      getAllStreams: (): StreamRegistryEntry[] => {

        queueMicrotask(() => {

          turned = true;
        });

        return streams;
      },
      saveResumeState: (): void => {

        seen.push({ name: "saveResumeState", turned });
      },
      terminateStream: (): void => {

        seen.push({ name: "terminateStream", turned });
      }
    };

    await runExitSequence({ message: MESSAGE }, deps);

    assert.deepEqual(seen, [ { name: "saveResumeState", turned: false }, { name: "terminateStream", turned: false }, { name: "terminateStream", turned: false } ],
      "the save and every termination ran before the turn the read queued");
    assert.equal(turned, true, "the queued turn ran once the block had ended");
  });

  test("the message is logged and the graceful-shutdown flag set before the sequence's first await", async (t) => {

    const rig = makeSequenceRig();

    // The mock writes into the rig's call log, so the line's place reads against the flag's.
    t.mock.method(LOG, "info", (...received: unknown[]): void => {

      rig.calls.push({ name: "log", received });
    });

    const running = runExitSequence({ message: MESSAGE }, rig.deps);

    assert.deepEqual(rig.calls.slice(0, 2), [ { name: "log", received: [MESSAGE] }, { name: "setGracefulShutdown", received: [true] } ],
      "the line and the flag were in place when the call returned to its caller, before any await");

    await running;
  });

  /* A bounded step that never finishes. The row reads the sequence waiting on the step one millisecond short of the bound, and then the lapse's warning and the
   * exit once the bound has passed, so a step the runner did not bound would hold the sequence and a step it did not await would let the exit through early.
   */
  for(const { name, port } of BOUNDED_STEPS) {

    test("the " + name + ", when it never finishes, lapses at the step bound with a warning, and the sequence reaches the exit", async (t) => {

      t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const held: Partial<Record<AsyncPort, Promise<void>>> = {};

      held[port] = neverSettles();

      const rig = makeSequenceRig({ held });

      void runExitSequence({ message: MESSAGE }, rig.deps);
      await settle();

      rig.clock.advance(EXIT_STEP_BOUND_MS - 1);
      await settle();

      assert.equal(callNames(rig).at(-1), port, "one millisecond short of the bound, the sequence still waits on the step");
      assert.equal(warn.mock.callCount(), 0, "no lapse is logged before the bound");

      rig.clock.advance(1);
      await settle();

      assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ LAPSE_LINE, name, formatProseDuration(EXIT_STEP_BOUND_MS) ]],
        "the lapse was logged once with the step's name");
      assert.equal(callNames(rig).at(-1), "exit", "the sequence ran every later step and reached the exit");
    });
  }

  /* A step that throws. The row runs several capture streams, so each stream's termination is a step of its own: a throwing termination is logged for each
   * stream and every later stream is still terminated. Every step is still called, the throwing one included, and the sequence reaches the exit, whichever step
   * threw.
   */
  for(const { name, port } of CAUGHT_STEPS) {

    test("the " + name + ", when it throws, is logged with its error, and the sequence still runs every later step and reaches the exit", async (t) => {

      t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const rig = makeSequenceRig({ streams: [ makeCaptureStream({ storeKey: "first" }), makeCaptureStream({ storeKey: "second" }) ], throwing: port });

      await assert.doesNotReject(runExitSequence({ message: MESSAGE }, rig.deps), "the sequence never rejects for a step that throws");

      const failure = [ FAILURE_LINE, name, "The " + port + " port failed" ];

      assert.deepEqual(warn.mock.calls.map((call) => call.arguments), (port === "terminateStream") ? [ failure, failure ] : [failure],
        "the failure was logged with the step's name and the error, once for each call of the step");
      assert.deepEqual(callNames(rig), [ "setGracefulShutdown", "stopHdhrServer", "disposeBackgroundServices", "stopPrecaching", "stopSessionRenewal",
        "stopAutomaticLogin", "stopTvEverywhereLogin", "getAllStreams", "saveResumeState", "terminateStream", "terminateStream", "flushHealthStateNow", "closeBrowser",
        "releaseInstanceSlot", "closeMainServer", "shutdownFileLogger", "exit" ], "every step ran once for the sequence and once for each stream, and the exit ran last");
    });
  }

  /* A step that carries a bound of its own, held open well past the step bound. The row reads no lapse and no exit there, so a bound the runner added would end
   * the step early, and then reads the rest of the sequence once the step finishes, so a step the runner did not await would let the exit through first.
   */
  for(const { name, port } of SELF_BOUNDED_STEPS) {

    test("the " + name + ", held open past the step bound, holds the sequence with no exit until it finishes", async (t) => {

      t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const { promise, resolve } = Promise.withResolvers<void>();
      const held: Partial<Record<AsyncPort, Promise<void>>> = {};

      held[port] = promise;

      const rig = makeSequenceRig({ held });
      const running = runExitSequence({ message: MESSAGE }, rig.deps);

      await settle();

      rig.clock.advance(EXIT_STEP_BOUND_MS * 2);
      await settle();

      assert.equal(callNames(rig).at(-1), port, "past the step bound, the sequence still waits on the step");
      assert.equal(warn.mock.callCount(), 0, "no lapse is logged for a step the runner does not bound");

      resolve();
      await running;

      assert.equal(callNames(rig).at(-1), "exit", "the exit runs once the step has finished");
    });
  }
});

// The step bound's value, which the exit's worst-case drain time is reckoned from, so a change to it reddens a row of its own.
describe("EXIT_STEP_BOUND_MS", () => {

  test("the bound the sequence's bounded steps take is 5000ms", () => {

    assert.equal(EXIT_STEP_BOUND_MS, 5000, "the step bound is 5000ms");
  });
});

describe("collectResumeEntries", () => {

  test("one entry per capture stream with a store key and a segmenter, its segment index one behind the segmenter's and never below 0", () => {

    const entries = collectResumeEntries([ makeCaptureStream({ segmentIndex: 0, storeKey: "first" }), makeCaptureStream({ segmentIndex: 5, storeKey: "second" }) ]);

    assert.deepEqual(entries, [ expectedEntry("first", 0), expectedEntry("second", 4) ], "a segment index of 0 reads 0 and of 5 reads 4");
  });

  test("a capture stream with an empty store key, a capture stream with no segmenter, a pending capture stream and a native stream each yield no entry", () => {

    const entries = collectResumeEntries([
      makeCaptureStream({ storeKey: "" }),
      makeCaptureStream({ segmenter: false }),
      makeRegistryEntry({ info: { lastPlaylistRequest: 0, storeKey: "pending" } }),
      makeRegistryEntry({ identity: makeNativeIdentity(), info: { lastPlaylistRequest: 0, storeKey: "native" } })
    ]);

    assert.deepEqual(entries, [], "no stream yielded an entry");
  });
});

describe("defaultExitSequenceDeps", () => {

  // The exit is an arrow over process.exit and the latch is the module's private one, so neither can be read by identity here.
  test("every default port but the exit and the latch is the function its own module exports", () => {

    assert.equal(defaultExitSequenceDeps.clock, systemClock, "the clock is the system clock");
    assert.equal(defaultExitSequenceDeps.closeBrowser, closeBrowser, "the browser close is the browser module's own");
    assert.equal(defaultExitSequenceDeps.closeMainServer, closeMainServer, "the server close is this module's own");
    assert.equal(defaultExitSequenceDeps.disposeBackgroundServices, disposeBackgroundServices, "the background disposal is this module's own");
    assert.equal(defaultExitSequenceDeps.flushHealthStateNow, flushHealthStateNow, "the health flush is the health module's own");
    assert.equal(defaultExitSequenceDeps.getAllStreams, getAllStreams, "the stream read is the registry's own");
    assert.equal(defaultExitSequenceDeps.releaseInstanceSlot, releaseInstanceSlot, "the slot release is the instance slot module's own");
    assert.equal(defaultExitSequenceDeps.saveResumeState, saveResumeState, "the resume save is the resume module's own");
    assert.equal(defaultExitSequenceDeps.scheduleRelaunch, scheduleRelaunch, "the relaunch step is the relaunch module's own");
    assert.equal(defaultExitSequenceDeps.setGracefulShutdown, setGracefulShutdown, "the flag setter is the browser module's own");
    assert.equal(defaultExitSequenceDeps.shutdownFileLogger, shutdownFileLogger, "the logger drain is the file logger's own");
    assert.equal(defaultExitSequenceDeps.stopAutomaticLogin, stopAutomaticLogin, "the automatic login stop is the automatic login module's own");
    assert.equal(defaultExitSequenceDeps.stopHdhrServer, stopHdhrServer, "the HDHomeRun stop is the HDHomeRun module's own");
    assert.equal(defaultExitSequenceDeps.stopPrecaching, stopPrecaching, "the precache stop is the precaching module's own");
    assert.equal(defaultExitSequenceDeps.stopSessionRenewal, stopSessionRenewal, "the session renewal stop is the session renewal module's own");
    assert.equal(defaultExitSequenceDeps.stopTvEverywhereLogin, stopTvEverywhereLogin, "the TV Everywhere login stop is the TV Everywhere login module's own");
    assert.equal(defaultExitSequenceDeps.terminateStream, terminateStream, "the stream termination is the lifecycle module's own");
  });
});

describe("disposeBackgroundServices", () => {

  test("disposes the stack the boot handed over, running each stop registered on it", async () => {

    const stack = new AsyncDisposableStack();

    let stops = 0;

    stack.defer(() => {

      stops++;
    });

    setBackgroundServices(stack);
    await disposeBackgroundServices();

    assert.equal(stops, 1, "the registered stop ran once");
    assert.equal(stack.disposed, true, "the stack the boot handed over is disposed");
  });
});

/* The main server's close step. Each row hands the module an http.Server that never listens through setMainServer and mocks that server's close with the outcome
 * the row reads: a reported error, a close that never reports, a close that throws. The step runner carries the close's bound and its catch, so the rows that
 * read those run the real close step through the sequence on the rig's clock. The close step clears the server before it closes it, so every row leaves no
 * server behind for the next one.
 */
describe("closeMainServer", () => {

  test("the close step logs the error a close reports, and resolves", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const error = t.mock.method(LOG, "error", () => { /* Captured via the mock. */ });
    const httpServer = createServer();

    t.mock.method(httpServer, "close", (callback?: (failure?: Error) => void): Server => {

      callback?.(new Error("The close failed."));

      return httpServer;
    });

    setMainServer(httpServer);
    await closeMainServer();

    assert.deepEqual(error.mock.calls.map((call) => call.arguments),
      [[ "The HTTP server reported an error while closing during shutdown: %s.", "The close failed" ]],
      "the close's error was logged at error level with the error in the sentence");
  });

  test("a close that never reports lets the exit continue once the step bound lapses on the sequence's clock", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const httpServer = createServer();
    const rig = makeSequenceRig({ overrides: { closeMainServer } });

    t.mock.method(httpServer, "close", (): Server => httpServer);

    setMainServer(httpServer);

    void runExitSequence({ message: MESSAGE }, rig.deps);
    await settle();

    assert.equal(callNames(rig).includes("exit"), false, "precondition: the sequence waits while the close has not reported");
    assert.equal(rig.clock.advanceToNext(), true, "the step runner armed its bound on the sequence's clock");

    await settle();

    assert.equal(callNames(rig).at(-1), "exit", "the sequence reached the exit once the bound lapsed, with no real time spent");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ LAPSE_LINE, "HTTP server close", formatProseDuration(EXIT_STEP_BOUND_MS) ]],
      "the runner's lapse was logged once at warn level");
  });

  test("a close step with no server bound closes nothing and logs nothing, so a repeated shutdown close is a no-op", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const httpServer = createServer();
    const close = t.mock.method(httpServer, "close", (callback?: (failure?: Error) => void): Server => {

      callback?.();

      return httpServer;
    });

    setMainServer(httpServer);
    await closeMainServer();

    assert.equal(close.mock.callCount(), 1, "precondition: the first close step closed the server");

    const logged = info.mock.callCount();
    const error = t.mock.method(LOG, "error", () => { /* Captured via the mock. */ });
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await closeMainServer();

    assert.equal(close.mock.callCount(), 1, "the second close step found no server and closed nothing");
    assert.equal(info.mock.callCount() + error.mock.callCount() + warn.mock.callCount(), logged, "the second close step logged nothing");
  });

  test("the close step destroys the open connections once, before the step runner starts its bound", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const httpServer = createServer();
    const rig = makeSequenceRig({ overrides: { closeMainServer } });
    const pendingAtDestroy: number[] = [];

    t.mock.method(httpServer, "close", (callback?: (failure?: Error) => void): Server => {

      callback?.();

      return httpServer;
    });

    const closeAll = t.mock.method(httpServer, "closeAllConnections", (): void => {

      pendingAtDestroy.push(rig.clock.pending);
    });

    setMainServer(httpServer);
    await runExitSequence({ message: MESSAGE }, rig.deps);

    assert.equal(closeAll.mock.callCount(), 1, "every open connection was destroyed once, so the close waits on no heartbeat stream");
    assert.deepEqual(pendingAtDestroy, [0], "the connections were destroyed before the bound was armed");
  });

  test("a close that throws is caught and logged by the step runner, and the sequence still reaches the exit", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const httpServer = createServer();
    const rig = makeSequenceRig({ overrides: { closeMainServer } });

    t.mock.method(httpServer, "close", (): Server => {

      throw new Error("The close threw.");
    });

    setMainServer(httpServer);
    await assert.doesNotReject(runExitSequence({ message: MESSAGE }, rig.deps), "a throwing close never rejects the sequence");

    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ FAILURE_LINE, "HTTP server close", "The close threw" ]],
      "the runner's failure line was logged at warn level with the error in the sentence");
    assert.equal(callNames(rig).at(-1), "exit", "the sequence reached the exit");
  });
});

describe("beginExit", () => {

  test("beginExit arms a fresh latch once and refuses every later call", () => {

    const latch = { armed: false };

    assert.equal(beginExit(latch), true, "the first call owns the exit");
    assert.equal(latch.armed, true, "the first call sets the latch");
    assert.equal(beginExit(latch), false, "the second call meets an exit already begun");
    assert.equal(latch.armed, true, "the refused call leaves the latch set");
    assert.equal(beginExit(latch), false, "the third call is refused as the second was");
    assert.equal(latch.armed, true, "the latch stays set after every refused call");
  });
});
