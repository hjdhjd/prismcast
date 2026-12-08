/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * recording.ts: One recording of one tab, from the host's side: started through the extension's worker, delivered on its own socket, and ended by a stop.
 *
 * A recording has an index of its own, a muxer its sample frames are fed to, and a route on the launch's server registered BEFORE the worker is asked to start,
 * so the socket the recording worker opens is never one nobody was listening for. The start resolves only once both halves are in hand - the worker's answer
 * and the recording's socket - because the two travel on different channels and either can arrive first, and a started recording has to hold its socket: its
 * stop waits on that socket's close, which is the recording worker's signal that its encoders closed and every frame they output was sent.
 * The encoders close without a flush, so a frame still inside one at the stop is dropped. Where the host encodes the recording's audio, an encoder still
 * running at the socket's close drains there, its child's last frames reaching the muxer before the muxer ends, and the stop completes after that drain. A
 * stream destroyed first has already killed the child at the muxer's close.
 *
 * The frames arrive as they are sent, one binary message per sample frame, written in order into the muxer, whose readable side is the stream an owner reads:
 * the init once, then one fragment per group of pictures. A recording whose Chrome has no AAC encoder sends its audio as uncompressed audio frames instead,
 * which go to the host's audio encoder, an FFmpeg child the caller's spawn function starts, and the muxer takes the frames that encoder writes as it takes
 * Chrome's. Nothing pushes back on the socket, which is the encoders' own pace. The module logs nothing, having no logger and no stream to name, but it holds
 * one silent error listener on the muxer from its creation: a muxer refusal during the start rejects the start, which unwinds it like any other failed start,
 * and one after the start is reported by the owner's own listener while this one keeps the event from ever going unhandled.
 *
 * The start carries the host's clock reading: its boot-relative monotonic clock and its wall clock, read back to back as the start goes out. The monotonic
 * value is on the clock Chrome stamps a tab capture's video frames with, which the capture extension has no way to read, and the wall value is the instant the
 * recording worker maps onto its own clock through a pairing of its own, so the worker can place the video's timestamps on the clock its audio reads. It is
 * taken here, in the host, because only the host's process reads that boot clock, and at each start, so the worker's pairing follows it by seconds at most. Each
 * read goes through the caller's Clock port, whose monotonic reading is that boot clock in milliseconds to the microsecond.
 */

import type { CaptureWorker, HostClockReading, RecordingSettings, ResolvedEncoder } from "./protocol.ts";
import type { RawData, WebSocket } from "ws";
import type { TrackArrivals, VideoClock } from "./mux/muxer.ts";
import type { Browser } from "puppeteer-core";
import type { CaptureExtension } from "./launch/launcher.ts";
import type { CaptureServer } from "./launch/server.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { HostAudioSpawn } from "./hostAudio.ts";
import type { Readable } from "node:stream";
import { SAMPLE_FRAME } from "./mux/frames.ts";
import { createHostAudioEncoder } from "./hostAudio.ts";
import { createSampleMuxer } from "./mux/muxer.ts";
import { waitWithSignal } from "homebridge-plugin-utils";

/* The worker publishes these names on its global scope, and they exist only there. Declaring them at module scope keeps them spellable in the one file whose
 * evaluate callbacks run the recording's start and stop inside the worker.
 */
declare const startCapture: CaptureWorker["startCapture"];
declare const stopCapture: CaptureWorker["stopCapture"];

// The recording stream's buffer ceiling. The muxer hands its reader a whole group of pictures at a time, multi-megabyte at the higher bitrates, so the buffer is
// sized to hold a fragment or more before a reader that has not attached yet is behind.
export const CAPTURE_STREAM_HIGH_WATER_MARK = 8 * 1024 * 1024;

// Microseconds in a millisecond, the unit the clock reading carries against the one the Clock port's monotonic reading answers in.
const MICROSECONDS_PER_MILLISECOND = 1000;

/**
 * A live recording: the readable stream of its fragmented MP4, plus the members that let an owner end it, know when the ending is complete, and read the encoder
 * the recording worker resolved, the startup skew it measured, the video clock it placed from the clock the host read and when each track last delivered a
 * frame. Beside the startup skew and the video clock, the stream emits AUDIO_GAP_EVENT with an AudioGap for each gap the recording worker's audio pump met in
 * its buffers' capture timestamps, VIDEO_GAP_EVENT with a VideoGap for each pause its video pump met in its frames' capture timestamps, VIDEO_RATE_EVENT with a
 * VideoRate naming the rate its video encoder settled on for the frame rate the tab delivers, at the measurement's first settlement and on each retune, and
 * SAMPLE_REPEAT_EVENT with a SampleRepeat for each sample the muxer dropped because its timestamp repeated its predecessor's, each of which an owner reads from
 * the moment its listener is attached.
 */
export interface CaptureStream extends Readable {

  // The encoders the recording worker resolved for the recording: the video's bitrate mode and whether it preferred a hardware encoder, and the audio's rate
  // and whether Chrome or the host encodes it. Settled before the stream is returned, because the start waits on the extension's answer.
  readonly encoder: ResolvedEncoder;

  // Answers when each track's last sample frame reached the host, in milliseconds on the clock the recording was started with, or null for a track that has
  // delivered none.
  readonly lastSampleArrivals: () => TrackArrivals;

  // Settles with the startup skew the recording worker measured on its own clock, its first read of the audio stream less its first read of the video stream in
  // milliseconds. A recording that ends before the worker sent it leaves the promise unsettled.
  readonly startSkewMs: Promise<number>;

  // Asks the extension to stop the recording. Safe to call more than once - the request goes out once and every call resolves to the same stopped promise below.
  stop(): Promise<void>;

  // Resolves once the recording has finished: the recording worker closed its socket after the encoders stopped and its sends drained, and a host audio
  // encoder still running at that close drained its child's output, or killed the child at its bound. A stream destroyed first has already killed the child.
  // It never rejects, so a caller bounds it rather than catching it.
  readonly stopped: Promise<void>;

  // Settles with the video clock the recording worker placed from the host's clock reading, the method that placed it and the first video frame's delivery
  // latency the reading implied in milliseconds. A recording that ends before the worker sent it leaves the promise unsettled.
  readonly videoClock: Promise<VideoClock>;
}

/**
 * What a recording is started with: the browser, its extension and its server, the clock the host's monotonic and wall reads go through, the recording's
 * settings less the host's clock reading and the index the recording takes itself, the caller's signal bounding the start, and the spawn function that starts
 * the FFmpeg child encoding the recording's audio where Chrome sends it uncompressed.
 */
export interface StartTabCaptureOptions {

  readonly browser: Browser;
  readonly clock: Clock;
  readonly extension: CaptureExtension;
  readonly server: CaptureServer;
  readonly settings: Omit<RecordingSettings, "hostClock" | "index">;
  readonly signal: AbortSignal;
  readonly spawnAudioEncoder: HostAudioSpawn;
}

// The index each recording publishes under. It only moves forward, so no two recordings in this process - a relaunched browser's included - can be taken for
// one another.
let nextIndex = 0;

/**
 * Starts a recording of a tab and answers it once its socket is in hand.
 * @param options - The browser, clock, extension, server, settings and signal the recording starts with.
 * @returns The started recording.
 * @throws Chrome's own refusal, unchanged, the muxer's refusal of a frame that arrived during the start, or the signal's reason when it aborts first. Nothing of a
 * start that failed outlives the call.
 */
export async function startTabCapture(options: StartTabCaptureOptions): Promise<CaptureStream> {

  const { browser, clock, extension, server, settings, signal, spawnAudioEncoder } = options;
  const index = nextIndex++;
  const { maxHeight: height, maxWidth: width } = settings.videoConstraints.mandatory;
  const muxer = createSampleMuxer({ clock, codec: settings.codec, height, highWaterMark: CAPTURE_STREAM_HIGH_WATER_MARK, width });

  /* The host's encoder of the recording's audio where Chrome sends it uncompressed, idle and spawning nothing for a recording whose Chrome encodes it. The
   * recording worker sends uncompressed audio only where its plan names the host, and that plan's rate is the one asked for, so the host encodes at the
   * settings' rate. Its frames reach the muxer under the guard the socket's do, and its failure destroys the muxer. An FFmpeg failure carries no
   * capture-extension phrase, so recovery reads it as the stream's own failure rather than the capture system's.
   */
  const hostAudio = createHostAudioEncoder({ bitsPerSecond: settings.audioBitsPerSecond, clock, onError: (error: Error): void => { muxer.destroy(error); },
    onFrame: (frame: Buffer): void => {

      if(!muxer.destroyed && !muxer.writableEnded) {

        muxer.write(frame);
      }
    }, spawn: spawnAudioEncoder });

  const arrived = Promise.withResolvers<WebSocket>();
  const refused = Promise.withResolvers<never>();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const stopped = Promise.withResolvers<void>();

  /* The muxer's silent listener, held for the stream's life. The recording worker sends its first frames before the worker's answer reaches the host, so a refusal can
   * land while the start is still waiting, and the start's race below turns it into the start's rejection. Once the start has resolved the race is gone, the
   * refusal's promise is observed here and settles nothing, and the owner's own listener is the one that reports it.
   */
  void refused.promise.catch(() => { /* Observed so a refusal after the start is never an unhandled rejection. */ });
  muxer.on("error", (error: Error) => { refused.reject(error); });

  // The muxer's close, after its end or its destruction, kills a host audio child that still runs, so none outlives the recording's stream.
  muxer.once("close", () => { hostAudio.kill(); });

  const withdraw = server.routeRecording(index, (connected: WebSocket): void => {

    // A buffer opening with a header whose kind is uncompressed audio goes to the host's encoder, and every other message to the muxer, which reads and refuses
    // what it cannot write. Every message is taken under the muxer's guard, so a recording whose stream has gone spawns no child for late audio on its socket.
    connected.on("message", (data: RawData) => {

      if(muxer.destroyed || muxer.writableEnded) {

        return;
      }

      if(Buffer.isBuffer(data) && (data.length >= SAMPLE_FRAME.headerLength) && (data.readUInt8(SAMPLE_FRAME.kindOffset) === SAMPLE_FRAME.kinds.audioPcm)) {

        hostAudio.write(data);

        return;
      }

      muxer.write(data);
    });

    // The recording worker closes its socket only after the encoders stopped and its sends drained, so this close is the completion an owner waits on before it closes
    // the tab out from under the recording. The host's encoder drains first, so the audio FFmpeg still holds reaches the muxer, and ending the muxer's writable
    // side then writes the fragments it still holds.
    connected.on("close", () => {

      void hostAudio.end().then(() => {

        if(!muxer.destroyed && !muxer.writableEnded) {

          muxer.end();
        }

        stopped.resolve();
      });
    });

    arrived.resolve(connected);
  });

  // The host's clock reading, its monotonic and wall clocks read back to back as the start goes out. The monotonic reading is a whole count of microseconds
  // read in milliseconds, and its product with a thousand can land a hair below that count, so rounding recovers it exactly where a truncation reads one low.
  const hostClock: HostClockReading = { monotonicUs: Math.round(clock.monotonic() * MICROSECONDS_PER_MILLISECOND), wallMs: clock.now() };

  let encoder: ResolvedEncoder;

  try {

    const started = Promise.race([ Promise.all([ extension.evaluate(signal, (recording: RecordingSettings) => startCapture(recording),
      { ...settings, hostClock, index }), arrived.promise ]), refused.promise ]);

    [encoder] = await waitWithSignal(started, signal);
  } catch(error) {

    /* A start that failed leaves nothing behind. The route comes off the server, so a socket still on its way is refused there; a socket that already arrived is
     * closed, which ends the extension's recording on it; and the stream is destroyed.
     */
    withdraw();
    void arrived.promise.then((connected: WebSocket) => { connected.close(); });
    muxer.destroy();

    throw error;
  }

  let stopping = false;

  /* The stop's request. Nobody awaits it: what an owner waits on is the socket's close, which stop() hands back, and the owner bounds that wait with its own
   * policy, a ceiling of its own choosing, so the request carries no deadline of its own and runs under the extension's lifetime instead, ending when the
   * browser does rather than outliving it.
   */
  const requestStop = async (): Promise<void> => {

    // The stop has to reach a browser that is still listening. A browser that has gone took the recording with it, so this is the one path where asking is
    // pointless rather than merely best-effort.
    if(!browser.connected) {

      return;
    }

    try {

      await extension.evaluate(extension.lifetime, (target: number) => stopCapture(target), index);
    } catch {

      // A stop the extension did not accept ends the way a stop it did accept does: through the socket's close, when the tab or the browser goes.
    }
  };

  /* stop() is deliberately not async: every call has to hand back the SAME promise object, because the completion an owner waits on is the recording's, not this
   * call's. The request itself goes out once, guarded by the flag, and its own failures are swallowed inside requestStop so this promise never rejects.
   */
  const stop = (): Promise<void> => {

    if(!stopping) {

      stopping = true;

      void requestStop();
    }

    return stopped.promise;
  };

  return Object.assign(muxer, { encoder, stop, stopped: stopped.promise });
}
