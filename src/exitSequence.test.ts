/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * exitSequence.test.ts: Unit tests for the exit sequence module. runExitSequence is driven on a recording rig: every port writes one ordered call log with the
 * arguments it received, a LOG.info mock writes the message into the same log, the clock is a TestClock and the latch is the rig's own, so no row closes a real
 * browser, ends the runner or arms production's latch. The rows read every step in the sequence's order with its arguments over one capture stream, a second
 * call that returns at the latch, and a browser close held open while no later step runs. collectResumeEntries is read over capture streams with and without a
 * store key or a segmenter and over a native stream. The default ports are read by identity against the functions their modules export, except the exit and
 * the latch, which no identity row can read. The background-services stack is disposed through the module's own handoff, the main server's close step is driven
 * through setMainServer with its bound crossed on a test clock, and beginExit, the latch's one test-and-set, is read on a fresh latch literal.
 */
import type { CaptureStreamIdentity, StreamRegistryEntry } from "./streaming/registry.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { beginExit, closeMainServer, collectResumeEntries, defaultExitSequenceDeps, disposeBackgroundServices, runExitSequence, setBackgroundServices,
  setMainServer } from "./exitSequence.ts";
import { closeBrowser, setGracefulShutdown } from "./browser/index.ts";
import { describe, test } from "node:test";
import { makeNativeIdentity, makeRegistryEntry } from "./streaming/registry.helpers.ts";
import type { CaptureSession } from "./streaming/captureSession.ts";
import type { ExitSequenceDeps } from "./exitSequence.ts";
import type { FMP4SegmenterResult } from "./streaming/fmp4Segmenter.ts";
import { LOG } from "./utils/index.ts";
import type { ResumeStreamData } from "./streaming/hlsResume.ts";
import type { Server } from "node:http";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { flushHealthStateNow } from "./config/health.ts";
import { getAllStreams } from "./streaming/registry.ts";
import { releaseInstanceSlot } from "./instanceSlot.ts";
import { saveResumeState } from "./streaming/hlsResume.ts";
import { shutdownFileLogger } from "./utils/fileLogger.ts";
import { stopHdhrServer } from "./hdhr/index.ts";
import { stopPrecaching } from "./browser/precaching.ts";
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
 * @param options.streams - The streams the stream read returns.
 * @returns The rig a row drives the sequence through.
 */
function makeSequenceRig({ held = {}, streams = [] }: { held?: Partial<Record<AsyncPort, Promise<void>>>; streams?: StreamRegistryEntry[] } = {}): SequenceRig {

  const calls: RecordedCall[] = [];
  const clock = new TestClock(CLOCK_START);

  const record = (name: string, ...received: unknown[]): void => {

    calls.push({ name, received });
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
      flushHealthStateNow: asyncPort("flushHealthStateNow"),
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
      setGracefulShutdown: (value: boolean): void => {

        record("setGracefulShutdown", value);
      },
      shutdownFileLogger: asyncPort("shutdownFileLogger"),
      stopHdhrServer: asyncPort("stopHdhrServer"),
      stopPrecaching: (): void => {

        record("stopPrecaching");
      },
      terminateStream: (streamId: number, channelName: string, reason: string): void => {

        record("terminateStream", streamId, channelName, reason);
      }
    }
  };
}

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
    captureSession: { segmenter: segmenter ? fake : null } as unknown as CaptureSession,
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
    assert.equal(defaultExitSequenceDeps.setGracefulShutdown, setGracefulShutdown, "the flag setter is the browser module's own");
    assert.equal(defaultExitSequenceDeps.shutdownFileLogger, shutdownFileLogger, "the logger drain is the file logger's own");
    assert.equal(defaultExitSequenceDeps.stopHdhrServer, stopHdhrServer, "the HDHomeRun stop is the HDHomeRun module's own");
    assert.equal(defaultExitSequenceDeps.stopPrecaching, stopPrecaching, "the precache stop is the precaching module's own");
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
 * the row reads: a reported error, a close that never reports, a close that throws. The close step clears the server before it closes it, so every row leaves no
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

  test("a close that never reports lets the shutdown continue once its bound lapses on the clock the close step is handed", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const httpServer = createServer();
    const clock = new TestClock();

    let closed = false;

    t.mock.method(httpServer, "close", (): Server => httpServer);

    setMainServer(httpServer);

    const closing = closeMainServer(clock).then(() => {

      closed = true;
    });

    await settle();

    assert.equal(closed, false, "precondition: the close step waits while the close has not reported");
    assert.equal(clock.advanceToNext(), true, "the close step armed its bound on the clock it was handed");

    await settle();

    assert.equal(closed, true, "the close step resolved once its bound lapsed, with no real time spent");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments[0]), ["The HTTP server did not close within %dms, so the shutdown continues."],
      "the lapse was logged once at warn level");

    await closing;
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

  test("the close step destroys the open connections once, before it starts its bound", async (t) => {

    t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    const httpServer = createServer();
    const clock = new TestClock();
    const pendingAtDestroy: number[] = [];

    t.mock.method(httpServer, "close", (callback?: (failure?: Error) => void): Server => {

      callback?.();

      return httpServer;
    });

    const closeAll = t.mock.method(httpServer, "closeAllConnections", (): void => {

      pendingAtDestroy.push(clock.pending);
    });

    setMainServer(httpServer);
    await closeMainServer(clock);

    assert.equal(closeAll.mock.callCount(), 1, "every open connection was destroyed once, so the close waits on no heartbeat stream");
    assert.deepEqual(pendingAtDestroy, [0], "the connections were destroyed before the bound was armed");
  });

  test("a close that throws is caught and logged, and the close step still resolves", async (t) => {

    const error = t.mock.method(LOG, "error", () => { /* Captured via the mock. */ });
    const httpServer = createServer();

    t.mock.method(httpServer, "close", (): Server => {

      throw new Error("The close threw.");
    });

    setMainServer(httpServer);
    await assert.doesNotReject(closeMainServer(), "a throwing close never rejects the close step, so the shutdown reaches its exit");

    assert.deepEqual(error.mock.calls.map((call) => call.arguments), [[ "The HTTP server could not be closed during shutdown: %s.", "The close threw" ]],
      "the throw was logged at error level with the error in the sentence");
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
