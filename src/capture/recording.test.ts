/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * recording.test.ts: Unit tests for one recording's host side: a route registered on the launch's server before the worker is asked to start, the host's clock
 * reading carried in the settings the worker is asked with, a start that resolves only once both the worker's answer and the recording's socket are in hand,
 * the sample frames delivered in order to the muxer whose fragmented MP4 the stream yields, a muxer refusal that rejects a start still waiting and is never
 * unhandled after it, uncompressed audio handed to the host's encoder and never to the muxer, a message that is no byte buffer still meeting the muxer's
 * refusal, the host encoder's failure destroying the stream, the start skew and the video clock settling on the stream, the encoder the worker's start
 * answered carried on the stream, a stop that goes out once and completes when the recording worker closes its socket, the host encoder drained on that close
 * ahead of the muxer's end and the completion, and the stream's close killing the encoder's child.
 *
 * Every double but one target wait and the audio encoder's child is built in this file: a server that records the routes registered on it and hands a socket double to
 * one on demand, a socket double over an emitter, an extension whose worker evaluate dispatches on the source text of the callback it is handed, a spawn function that
 * hands back the shared child double at once, and a browser that reports whether it is connected. The row that reads a worker Chrome stopped between a start and its stop
 * runs the launcher's own extension handle instead, over a browser double whose service-worker targets the row replaces and whose target wait is the testing layer's
 * target-wait double, and worker doubles that answer the start and the stop, so the lookup it reads is the handle's rather than a double's.
 */

import type { Browser, Extension, Target, WebWorker } from "puppeteer-core";
import { CAPTURE_EXTENSION_ID, CAPTURE_WORKER_URL } from "./launch/extension.ts";
import { CAPTURE_STREAM_HIGH_WATER_MARK, startTabCapture } from "./recording.ts";
import type { CaptureBrowser, CaptureExtension, CaptureServer, CaptureStream, HostAudioChild, HostAudioSpawn, HostAudioSpawnOptions } from "./index.ts";
import { FRAME_KIND, audioFrame, descriptionFrames, makeSampleFrame, pcmFrame, videoFrame, walkBoxes } from "./mux/mux.helpers.ts";
import type { RawData, WebSocket } from "ws";
import type { RecordingSettings, ResolvedEncoder } from "./protocol.ts";
import { describe, test } from "node:test";
import type { AudioChildDouble } from "./hostAudio.helpers.ts";
import { EventEmitter } from "node:events";
import { TestClock } from "homebridge-plugin-utils/testing";
import { Transform } from "node:stream";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { launchWithCaptureExtension } from "./index.ts";
import { makeAudioChildDouble } from "./hostAudio.helpers.ts";
import { makeTargetWait } from "../testing.helpers.ts";

// The settings every row starts with, less the host's clock reading and the index the recording takes itself. The numbers are incidental - what matters is that
// they arrive unchanged.
const SETTINGS: Omit<RecordingSettings, "hostClock" | "index"> = {

  audioBitsPerSecond: 128000,
  bitrateMode: "variable",
  codec: "avc1.64002A",
  frameRate: 60,
  keyFrameIntervalUs: 2000000,
  minFrameRate: 30,
  shedBoundFrames: 30,
  tabId: 42,
  videoBitsPerSecond: 8000000,
  videoConstraints: { mandatory: { maxFrameRate: 60, maxHeight: 1080, maxWidth: 1920, minFrameRate: 60, minHeight: 1080, minWidth: 1920 } }
};

// The encoder a worker double's start answers unless a row states its own.
const ENCODER: ResolvedEncoder = Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 128000, encoder: "chrome" }, bitrateMode: "variable", hardware: true });

// A frame the muxer refuses: a kind outside the frame table.
const REFUSED_FRAME = makeSampleFrame({ kind: 255 });

// The signal a row hands a start whose bound is not what the row reads. Nothing aborts it.
const NEVER_ABORTS = new AbortController().signal;

// The clock a row's start reads its wall clock through when the reading is not what the row reads.
const CLOCK = new TestClock();

// A socket double: the emitter the row drives, and how often the recording closed it.
interface FakeSocket {

  closes: number;
  emitClose: () => void;
  emitMessage: (data: RawData) => void;
  socket: WebSocket;
}

// The world a recording runs in, and the record of what it did there.
interface World {

  browser: Browser;

  // The child double each spawn of the recording's audio encoder delivered, and the options it was asked with, in order.
  children: AudioChildDouble[];
  connect: (index: number) => FakeSocket;
  disconnect: () => void;
  extension: CaptureExtension;

  // The lifetime the extension double carries, which the recording's stop request runs under.
  lifetime: AbortSignal;
  routes: Map<number, (socket: WebSocket) => void>;
  server: CaptureServer;

  // The spawn function the recording starts its audio's encoder through, which delivers a child double at once.
  spawnAudioEncoder: HostAudioSpawn;
  spawns: HostAudioSpawnOptions[];
  starts: RecordingSettings[];

  // The signal each stop request was issued under, in order.
  stopSignals: AbortSignal[];
  stops: number[];
  timeline: string[];
}

/**
 * Builds a socket double.
 * @returns The double.
 */
function makeSocket(): FakeSocket {

  const emitter = new EventEmitter();

  const double: FakeSocket = {

    closes: 0,
    emitClose: (): void => { emitter.emit("close"); },
    emitMessage: (data: RawData): void => { emitter.emit("message", data); },
    socket: {

      close: (): void => { double.closes++; },
      on: (event: string, listener: (...args: unknown[]) => void): unknown => emitter.on(event, listener)
    } as unknown as WebSocket
  };

  return double;
}

/**
 * Builds the world a recording runs in.
 * @param options - The worker's scripted answers.
 * @param options.encoder - The encoder the worker's start answers once onStart settles. ENCODER by default.
 * @param options.onStart - What the worker's start does. Resolves by default.
 * @param options.onStop - What the worker's stop does. Resolves by default.
 * @returns The world.
 */
function makeWorld(options: { encoder?: ResolvedEncoder; onStart?: () => Promise<void>; onStop?: () => Promise<void> } = {}): World {

  let connected = true;

  const lifetime = new AbortController().signal;

  const world: World = {

    browser: { get connected(): boolean { return connected; } } as unknown as Browser,
    children: [],
    connect: (index: number): FakeSocket => {

      const socket = makeSocket();
      const route = world.routes.get(index);

      // The server claims a route with the first socket for its index and refuses any other, which is what the double does too.
      world.routes.delete(index);
      route?.(socket.socket);

      return socket;
    },
    disconnect: (): void => { connected = false; },
    extension: {

      evaluate: async (signal: AbortSignal, func: unknown, arg?: unknown): Promise<unknown> => {

        const source = String(func);

        if(source.includes("startCapture")) {

          world.starts.push(arg as RecordingSettings);
          world.timeline.push("start");

          await options.onStart?.();

          return options.encoder ?? ENCODER;
        }

        if(source.includes("stopCapture")) {

          world.stops.push(arg as number);
          world.stopSignals.push(signal);
          world.timeline.push("stop");

          return options.onStop?.();
        }

        throw new Error("Unserved evaluate shape: " + source.slice(0, 160));
      },
      lifetime
    } as unknown as CaptureExtension,
    lifetime,
    routes: new Map(),
    server: {

      routeRecording: (index: number, onSocket: (socket: WebSocket) => void): (() => void) => {

        world.routes.set(index, onSocket);
        world.timeline.push("route");

        return (): void => {

          world.routes.delete(index);
          world.timeline.push("withdraw");
        };
      }
    } as unknown as CaptureServer,
    spawnAudioEncoder: async (spawnOptions: HostAudioSpawnOptions): Promise<HostAudioChild> => {

      const double = makeAudioChildDouble();

      world.spawns.push(spawnOptions);
      world.children.push(double);

      return double.child;
    },
    spawns: [],
    starts: [],
    stopSignals: [],
    stops: [],
    timeline: []
  };

  return world;
}

/**
 * Starts a recording in a world and delivers its socket once the worker was asked, the way the recording worker's socket arrives in the ordinary case.
 * @param world - The world.
 * @param clock - The clock the start reads its wall clock through. CLOCK by default.
 * @returns The recording and the socket it holds.
 */
async function startWithSocket(world: World, clock: TestClock = CLOCK): Promise<{ socket: FakeSocket; stream: CaptureStream }> {

  const starting = startTabCapture({ browser: world.browser, clock, extension: world.extension, server: world.server, settings: SETTINGS,
    signal: NEVER_ABORTS, spawnAudioEncoder: world.spawnAudioEncoder });

  await immediate();

  const socket = world.connect(world.starts.at(-1)!.index);

  return { socket, stream: await starting };
}

// A worker double: the indexes it was asked to start and stop, and the session a worker Chrome stopped leaves detached.
interface WorkerDouble {

  client: { detached: boolean };
  starts: number[];
  stops: number[];
  worker: WebWorker;
}

/**
 * Builds a worker double that answers a recording's start and stop.
 * @param onStop - What the stop does once it is recorded. Resolves by default.
 * @returns The double.
 */
function makeWorker(onStop?: (double: WorkerDouble) => void): WorkerDouble {

  const double: WorkerDouble = { client: { detached: false }, starts: [], stops: [], worker: null as unknown as WebWorker };

  double.worker = {

    client: double.client,
    evaluate: async (func: unknown, arg: unknown): Promise<ResolvedEncoder | undefined> => {

      if(String(func).includes("startCapture")) {

        double.starts.push((arg as RecordingSettings).index);

        return ENCODER;
      }

      double.stops.push(arg as number);
      onStop?.(double);

      return undefined;
    }
  } as unknown as WebWorker;

  return double;
}

/**
 * Builds the capture extension's service-worker target, answering a worker double.
 * @param worker - The worker the target answers.
 * @returns The target.
 */
function workerTarget(worker: WorkerDouble): Target {

  return { type: (): string => "service_worker", url: (): string => CAPTURE_WORKER_URL, worker: async (): Promise<WebWorker> => worker.worker } as unknown as Target;
}

/**
 * Launches the launcher's own extension handle over a browser double, so a recording's evaluates run through the handle's worker lookup. The launch starts the
 * real server, which the double's disconnect closes.
 * @param targets - The service-worker targets a lookup finds, read afresh on every lookup so a row can change what a later one finds.
 * @returns The launch, the double's disconnect, and how many worker lookups the handle has made.
 */
async function launchOverWorkers(targets: () => Target[]): Promise<{ capture: CaptureBrowser; disconnect: () => void; lookups: () => number }> {

  const emitter = new EventEmitter();

  let lookups = 0;

  const browser = {

    connected: true,
    installExtension: async (): Promise<Pick<Extension, "id">> => ({ id: CAPTURE_EXTENSION_ID }),
    once: (event: string, listener: () => void): unknown => emitter.once(event, listener),
    uninstallExtension: async (): Promise<void> => { /* The launch's uninstall has nothing to drop on a double. */ },

    // Each lookup is counted as it is entered, whether it finds its worker listed at once or holds for one.
    waitForTarget: makeTargetWait({ emitter, event: "targetcreated", onEntered: (): void => { lookups++; }, targets })
  } as unknown as Browser;

  const capture = await launchWithCaptureExtension(async (): Promise<Browser> => browser, {});

  return { capture, disconnect: (): void => { emitter.emit("disconnected"); }, lookups: (): number => lookups };
}

describe("startTabCapture", () => {

  test("registers its route before asking the worker to start, and asks with the caller's settings, the host's clock reading and an index of its own",
    async (t) => {

      /* The order is the protocol, not a preference: the recording worker's socket can reach the server before the worker's answer reaches the host, so a route
       * registered afterwards would miss it. The boot clock reads some 6.25 days and 509 microseconds, a reading whose product with a thousand lands a hair below
       * its whole microseconds, so a conversion that truncated it or left it unrounded reads another value. The injected clock answers each reading, its own
       * epoch wall and a boot reading held apart from it, so a reading taken anywhere but through the port reads another value too.
       */
      const clock = new TestClock(1760788800000);
      const world = makeWorld();

      t.mock.method(clock, "monotonic", (): number => 539963812.509);

      await startWithSocket(world, clock);

      assert.deepEqual(world.timeline, [ "route", "start" ], "the route is on the server before the worker is asked");

      const [start] = world.starts;

      assert.deepEqual(start, { ...SETTINGS, hostClock: { monotonicUs: 539963812509, wallMs: 1760788800000 }, index: start?.index },
        "the worker receives the caller's settings unchanged, with the host's clock reading and the recording's index");
    });

  test("resolves only once both the worker's answer and the recording's socket are in hand, whichever arrives first", async () => {

    // The two travel on different channels, so either can come first, and a started recording has to hold its socket: its stop waits on that socket's close.
    const answered = Promise.withResolvers<undefined>();
    const world = makeWorld({ onStart: async (): Promise<void> => { await answered.promise; } });

    let started = false;

    const starting = startTabCapture({ browser: world.browser, clock: CLOCK, extension: world.extension, server: world.server, settings: SETTINGS,
      signal: NEVER_ABORTS, spawnAudioEncoder: world.spawnAudioEncoder });

    void starting.then(() => { started = true; });

    await immediate();
    world.connect(world.starts[0]!.index);
    await immediate();

    assert.equal(started, false, "a socket alone does not start the recording");

    answered.resolve(undefined);
    await starting;

    const answerFirst = makeWorld();
    const pending = startTabCapture({ browser: answerFirst.browser, clock: CLOCK, extension: answerFirst.extension, server: answerFirst.server, settings: SETTINGS,
      signal: NEVER_ABORTS, spawnAudioEncoder: answerFirst.spawnAudioEncoder });

    let answeredFirst = false;

    void pending.then(() => { answeredFirst = true; });

    await immediate();
    await immediate();

    assert.equal(answeredFirst, false, "nor does the worker's answer alone");

    answerFirst.connect(answerFirst.starts[0]!.index);
    await pending;
  });

  test("delivers the socket's sample frames in order to the muxer, yields its fragmented MP4 in a stream sized for a fragment, and ends when the socket closes",
    async () => {

      const world = makeWorld();
      const { socket, stream } = await startWithSocket(world);
      const chunks: Buffer[] = [];

      stream.on("data", (chunk: Buffer) => { chunks.push(chunk); });

      assert.equal(stream.readableHighWaterMark, CAPTURE_STREAM_HIGH_WATER_MARK, "the stream is sized to hold a whole group of pictures");

      for(const frame of [ ...descriptionFrames(), videoFrame(1000000, true, 20000), audioFrame(5000000, 20000), videoFrame(1020000, false, 20000),
        audioFrame(5020000, 20000) ]) {

        socket.emitMessage(frame);
      }

      await immediate();

      assert.deepEqual(walkBoxes(Buffer.concat(chunks)).map((box) => box.type), [ "ftyp", "moov" ], "the init is out once both descriptions arrived");

      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const ended = Promise.withResolvers<void>();

      stream.once("end", () => { ended.resolve(); });
      socket.emitClose();

      await Promise.all([ ended.promise, stream.stopped ]);

      const boxes = walkBoxes(Buffer.concat(chunks));

      assert.deepEqual(boxes.map((box) => box.type), [ "ftyp", "moov", "moof", "mdat" ], "the socket's close wrote the fragment the muxer held");
      assert.equal(boxes[3]?.body.toString(), "v1000000v1020000a5000000a5020000", "with every sample in the order it was sent");
      assert.equal(stream.readableEnded, true, "and ended the stream");
    });

  test("a muxer refusal of a frame that arrives during the start rejects the start and leaves nothing behind", async () => {

    // The recording worker sends its first frames before the worker's answer reaches the host, so a refusal can land while the start still waits on that answer.
    const answered = Promise.withResolvers<undefined>();
    const world = makeWorld({ onStart: async (): Promise<void> => { await answered.promise; } });
    const starting = startTabCapture({ browser: world.browser, clock: CLOCK, extension: world.extension, server: world.server, settings: SETTINGS,
      signal: NEVER_ABORTS, spawnAudioEncoder: world.spawnAudioEncoder });

    await immediate();

    const socket = world.connect(world.starts[0]!.index);

    socket.emitMessage(REFUSED_FRAME);

    await assert.rejects(starting, /kind 255, outside the frame table/, "the muxer's refusal is the start's rejection");
    await immediate();

    assert.equal(socket.closes, 1, "the socket that arrived was closed");
    assert.equal(world.timeline.at(-1), "withdraw", "and the route came off the server");

    answered.resolve(undefined);
  });

  test("a muxer refusal after the start destroys the stream with its error and is never an unhandled error", async () => {

    // The owner reports a refusal through its own listener; the recording's silent listener is what keeps an error event the owner has not attached to yet
    // from reaching the process's uncaught-exception handler, which would fail this row.
    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);

    socket.emitMessage(REFUSED_FRAME);

    await immediate();
    await immediate();

    assert.equal(stream.destroyed, true, "the refusal destroyed the stream");
    assert.match(stream.errored?.message ?? "", /kind 255, outside the frame table/, "with the muxer's error");
  });

  test("hands an uncompressed audio frame to the host's encoder, whose child reads its samples, and never to the muxer", async () => {

    // The muxer refuses uncompressed audio by destroying the stream, so a stream still standing is one the frame never reached.
    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);
    const samples = Buffer.alloc(480 * 2 * 4, 7);

    socket.emitMessage(pcmFrame({ channels: 2, sampleRate: 48000, samples, timestampUs: 5000000 }));
    await immediate();

    assert.equal(world.spawns.length, 1, "one child is spawned");
    assert.deepEqual({ ...world.spawns[0], onError: null }, { bitsPerSecond: 128000, channels: 2, onError: null, sampleRate: 48000 },
      "at the settings' rate, for the frame's rate and channel count");
    assert.deepEqual(Buffer.concat(world.children[0]?.written ?? []), samples, "its stdin reads the frame's samples");
    assert.equal(stream.destroyed, false, "and the muxer never saw the frame");
  });

  test("hands a message that is no byte buffer to the muxer, whose refusal destroys the stream, whatever its first byte", async () => {

    // The routing reads only a byte buffer's kind, so an ArrayBuffer opening with the uncompressed kind still meets the muxer's refusal.
    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);
    const raw = new Uint8Array(36).fill(FRAME_KIND.audioPcm, 0, 1);

    socket.emitMessage(raw.buffer);
    await immediate();
    await immediate();

    assert.equal(world.spawns.length, 0, "no child is spawned");
    assert.match(stream.errored?.message ?? "", /not a byte buffer/, "and the muxer refused the message");
  });

  test("a host encoder's failure destroys the stream with its error", async () => {

    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);

    socket.emitMessage(pcmFrame({ channels: 2, sampleRate: 48000, samples: Buffer.alloc(16), timestampUs: 5000000 }));
    await immediate();
    world.children[0]?.stdout.end();
    await immediate();
    await immediate();

    assert.equal(stream.destroyed, true, "the failure destroyed the stream");
    assert.match(stream.errored?.message ?? "", /stopped writing audio before the recording ended/, "with the encoder's error");
  });

  test("on the socket's close drains the host's encoder, then ends the muxer, then resolves stopped", async () => {

    // The stream is the recording's muxer, so its writable side reads whether the muxer was ended at the moment stopped resolved.
    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);
    const muxer = stream as unknown as Transform;

    let endedAtStopped: boolean | null = null;

    void stream.stopped.then(() => { endedAtStopped = muxer.writableEnded; });

    socket.emitMessage(pcmFrame({ channels: 2, sampleRate: 48000, samples: Buffer.alloc(16), timestampUs: 5000000 }));
    await immediate();

    const [child] = world.children;

    assert.ok(child, "precondition: the frame spawned a child");

    socket.emitClose();
    await immediate();

    assert.equal(child.stdin.writableEnded, true, "the close ends the child's stdin");
    assert.equal(muxer.writableEnded, false, "the muxer waits on the drain");
    assert.equal(endedAtStopped, null, "and so does stopped");

    child.stdout.end();
    await stream.stopped;

    assert.equal(endedAtStopped, true, "once the child's output closed, the muxer ended ahead of stopped");
    assert.equal(child.kills, 0, "and the drained child was not killed");
  });

  test("the stream's close kills the host's child", async () => {

    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);

    socket.emitMessage(pcmFrame({ channels: 2, sampleRate: 48000, samples: Buffer.alloc(16), timestampUs: 5000000 }));
    await immediate();
    stream.destroy();
    await immediate();

    assert.equal(world.children.length, 1, "precondition: the frame spawned a child");
    assert.equal(world.children[0]?.kills, 1, "and the stream's close killed it");
  });

  test("settles startSkewMs on the stream with the skew the recording worker measured, for an owner that reads it after the start", async () => {

    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);

    socket.emitMessage(makeSampleFrame({ kind: FRAME_KIND.startSkew, timestampUs: 8250 }));

    assert.equal(await stream.startSkewMs, 8.25, "the skew in milliseconds");
  });

  test("settles videoClock on the stream with the clock the recording worker placed, for an owner that reads it after the start", async () => {

    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);

    socket.emitMessage(makeSampleFrame({ kind: FRAME_KIND.videoClockBridge, timestampUs: 34000 }));

    assert.deepEqual(await stream.videoClock, { latencyMs: 34, method: "bridge" }, "the method the frame's kind names and its latency in milliseconds");
  });

  test("carries the encoder the worker's start answered on the stream, settled by the time the start resolves", async () => {

    // The row's encoder differs from the default answer in every member, so a stream that carried a constant or the default reads another value.
    const encoder: ResolvedEncoder = Object.freeze<ResolvedEncoder>({ audio: { bitsPerSecond: 96000, encoder: "host" }, bitrateMode: "constant", hardware: false });
    const world = makeWorld({ encoder });
    const { stream } = await startWithSocket(world);

    assert.deepEqual(stream.encoder, encoder, "the stream carries the encoder the recording worker resolved");
  });

  test("stop() asks the worker once across repeated calls, hands back the same promise, and completes when the recording worker closes the socket", async () => {

    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);
    const first = stream.stop();
    const second = stream.stop();

    assert.equal(first, second, "every call resolves to the recording's own completion, not to the call's");

    await immediate();

    assert.deepEqual(world.stops, [world.starts[0]?.index], "the stop goes out exactly once, for this recording's index");
    assert.equal(world.stopSignals.length, 1, "precondition: one stop request was read");
    assert.equal(world.stopSignals[0], world.lifetime, "under the extension's own lifetime, the stop's caller bounding the completion rather than the request");

    let completed = false;

    void first.then(() => { completed = true; });
    await immediate();

    assert.equal(completed, false, "the recording is not complete until the recording worker closes its socket");

    socket.emitClose();
    await first;
  });

  test("stop() on a browser that has disconnected skips the worker", async () => {

    // Negative test: the request has to reach a browser that is still listening, and a browser that has gone took the recording with it.
    const world = makeWorld();
    const { socket, stream } = await startWithSocket(world);

    world.disconnect();

    const stopped = stream.stop();

    await immediate();

    assert.deepEqual(world.stops, [], "no stop is sent to a browser that is gone");

    socket.emitClose();
    await stopped;
  });

  test("a stop the worker refuses still completes the way an accepted one does, through the socket's close", async () => {

    const world = makeWorld({ onStop: async (): Promise<void> => { throw new Error("The capture extension's offscreen document did not answer."); } });
    const { socket, stream } = await startWithSocket(world);
    const stopped = stream.stop();

    await immediate();
    socket.emitClose();

    await stopped;

    assert.equal(world.stops.length, 1, "the stop was asked for once");
  });

  test("a stop whose worker Chrome stopped since the start looks the worker up once more, and its request reaches the worker Chrome started again", async () => {

    /* Chrome stops an idle service worker and starts it again on the next event, so the worker that started a recording can be gone when its stop goes out. The
     * stop's first evaluate fails with the detached session a stopped worker leaves, on a browser that is still connected, and the handle looks the worker up
     * once more.
     */
    const restarted = makeWorker();

    let targets: Target[] = [];

    const original = makeWorker((double: WorkerDouble): void => {

      double.client.detached = true;
      targets = [workerTarget(restarted)];

      throw new Error("Session closed. Most likely the worker has been closed.");
    });

    targets = [workerTarget(original)];

    const { capture, disconnect, lookups } = await launchOverWorkers(() => targets);
    const world = makeWorld();

    try {

      const starting = startTabCapture({ browser: capture.browser, clock: CLOCK, extension: capture.extension, server: world.server, settings: SETTINGS,
        signal: NEVER_ABORTS, spawnAudioEncoder: world.spawnAudioEncoder });

      await immediate();

      const [index] = original.starts;
      const socket = world.connect(index!);
      const stream = await starting;

      assert.equal(lookups(), 1, "the start found the worker once");

      const stopped = stream.stop();

      await immediate();

      assert.deepEqual(original.stops, [index], "the stop went first to the worker that started the recording");
      assert.equal(lookups(), 2, "its detached session earned one more lookup");
      assert.deepEqual(restarted.stops, [index], "and the stop's request reached the worker Chrome started again");

      socket.emitClose();
      await stopped;
    } finally {

      disconnect();
      await capture.server.close();
    }
  });

  test("a refused start passes Chrome's refusal on unchanged and leaves nothing behind", async (t) => {

    /* Nothing of a failed start outlives the call: its route comes off the server, so a socket still on its way is refused there, a socket that already
     * arrived is closed, which ends the extension's recording on it, and the recording's stream is destroyed. The start never hands that stream back, so the row
     * reads it through a spy on the stream's destroy that keeps the original behavior.
     */
    const destroy = t.mock.method(Transform.prototype, "destroy");
    const refusal = new Error("Cannot capture a tab with an active stream.");
    const world = makeWorld({ onStart: async (): Promise<void> => { throw refusal; } });
    const starting = startTabCapture({ browser: world.browser, clock: CLOCK, extension: world.extension, server: world.server, settings: SETTINGS,
      signal: NEVER_ABORTS, spawnAudioEncoder: world.spawnAudioEncoder });

    await assert.rejects(starting, (error: unknown) => error === refusal, "Chrome's refusal is the start's own rejection");

    assert.deepEqual(world.timeline, [ "route", "start", "withdraw" ], "the route came off the server");
    assert.equal(world.routes.size, 0, "and no route remains for a late socket to claim");

    const streams = [...new Set(destroy.mock.calls.map((call) => call.this as Transform))];
    const [stream] = streams;

    assert.equal(streams.length, 1, "one stream was destroyed");
    assert.equal(stream?.readableHighWaterMark, CAPTURE_STREAM_HIGH_WATER_MARK, "and it is the recording's own");
    assert.equal(stream.destroyed, true, "the refused start's stream reads destroyed");
  });

  test("a start the caller's signal ends withdraws its route and closes a socket that already arrived", async () => {

    const answered = Promise.withResolvers<undefined>();
    const world = makeWorld({ onStart: async (): Promise<void> => { await answered.promise; } });
    const deadline = new AbortController();
    const lapse = new Error("The capture start's deadline passed.");
    const starting = startTabCapture({ browser: world.browser, clock: CLOCK, extension: world.extension, server: world.server, settings: SETTINGS,
      signal: deadline.signal, spawnAudioEncoder: world.spawnAudioEncoder });

    await immediate();

    const socket = world.connect(world.starts[0]!.index);

    deadline.abort(lapse);

    await assert.rejects(starting, (error: unknown) => error === lapse, "the caller's own reason ends the start");
    await immediate();

    assert.equal(socket.closes, 1, "the socket that arrived was closed");
    assert.equal(world.timeline.at(-1), "withdraw", "and the route came off the server");

    answered.resolve(undefined);
  });

  test("every recording publishes under an index of its own, moving forward", async () => {

    const world = makeWorld();

    await startWithSocket(world);
    await startWithSocket(world);

    const [ first, second ] = world.starts.map((start) => start.index);

    assert.ok((first !== undefined) && (second !== undefined) && (second > first), "a later recording takes a later index");
  });
});
