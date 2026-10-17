/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * recording.ts: One recording of one tab, from the host's side: started through the extension's worker, delivered on its own socket, and ended by a stop.
 *
 * A recording has an index of its own, a stream its chunks land in, and a route on the launch's server registered BEFORE the worker is asked to start, so the
 * socket the offscreen document opens is never one nobody was listening for. The start resolves only once both halves are in hand - the worker's answer and the
 * recording's socket - because the two travel on different channels and either can arrive first, and a started recording has to hold its socket: its stop
 * waits on that socket's close, which is the document's signal that the recorder stopped, the tracks stopped and every chunk was sent.
 *
 * The chunks arrive as they are sent, one binary message per recorder chunk, written in order into a stream sized for a keyframe's burst. Nothing pushes back on
 * the socket, which is the recorder's own pace and the one the capture pipeline downstream was tuned against.
 */
import type { CaptureWorker, RecordingSettings } from "./protocol.ts";
import type { RawData, WebSocket } from "ws";
import type { Browser } from "puppeteer-core";
import type { CaptureExtension } from "./launch/launcher.ts";
import type { CaptureServer } from "./launch/server.ts";
import { PassThrough } from "node:stream";
import type { Readable } from "node:stream";
import { waitWithSignal } from "homebridge-plugin-utils";

/* The worker publishes these names on its global scope, and they exist only there. Declaring them at module scope keeps them spellable in the one file whose
 * evaluate callbacks run the recording's start and stop inside the worker.
 */
declare const startCapture: CaptureWorker["startCapture"];
declare const stopCapture: CaptureWorker["stopCapture"];

// The recording stream's buffer ceiling. Chrome delivers bursty multi-megabyte chunks on keyframes, so the buffer is sized to absorb a burst without the socket's
// writes backing up into the recorder.
export const CAPTURE_STREAM_HIGH_WATER_MARK = 8 * 1024 * 1024;

/**
 * A live recording: the readable stream of its chunks, plus the two members that let an owner end it and know when the ending is complete.
 */
export interface CaptureStream extends Readable {

  // Asks the extension to stop the recording. Safe to call more than once - the request goes out once and every call resolves to the same stopped promise below.
  stop(): Promise<void>;

  // Resolves once the recording has finished: the document closed its socket after the recorder stopped, its tracks stopped and its sends drained. It never
  // rejects, so a caller bounds it rather than catching it.
  readonly stopped: Promise<void>;
}

/**
 * What a recording is started with: the browser, its extension and its server, the recording's settings less the index the recording assigns itself, and the
 * caller's signal, when it has one, bounding the start.
 */
export interface StartTabCaptureOptions {

  readonly browser: Browser;
  readonly extension: CaptureExtension;
  readonly server: CaptureServer;
  readonly settings: Omit<RecordingSettings, "index">;
  readonly signal?: AbortSignal;
}

// The index each recording publishes under. It only moves forward, so no two recordings in this process - a relaunched browser's included - can be taken for
// one another.
let nextIndex = 0;

/**
 * Starts a recording of a tab and answers it once its socket is in hand.
 * @param options - The browser, extension, server, settings and signal the recording starts with.
 * @returns The started recording.
 * @throws Chrome's own refusal, unchanged, or the signal's reason when it aborts first. Nothing of a start that failed outlives the call.
 */
export async function startTabCapture(options: StartTabCaptureOptions): Promise<CaptureStream> {

  const { browser, extension, server, settings, signal } = options;
  const index = nextIndex++;
  const stream = new PassThrough({ highWaterMark: CAPTURE_STREAM_HIGH_WATER_MARK });
  const arrived = Promise.withResolvers<WebSocket>();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const stopped = Promise.withResolvers<void>();

  const withdraw = server.routeRecording(index, (connected: WebSocket): void => {

    connected.on("message", (data: RawData) => {

      if(!stream.destroyed && !stream.writableEnded) {

        stream.write(data);
      }
    });

    // The document closes its socket only after the recorder stopped and its sends drained, so this close is the completion an owner waits on before it closes
    // the tab out from under the recording.
    connected.on("close", () => {

      if(!stream.destroyed && !stream.writableEnded) {

        stream.end();
      }

      stopped.resolve();
    });

    arrived.resolve(connected);
  });

  try {

    const started = Promise.all([ extension.evaluate((recording: RecordingSettings) => startCapture(recording), { ...settings, index }), arrived.promise ]);

    await (signal ? waitWithSignal(started, signal) : started);
  } catch(error) {

    /* A start that failed leaves nothing behind. The route comes off the server, so a socket still on its way is refused there; a socket that already arrived is
     * closed, which ends the document's recording on it; and the stream is destroyed.
     */
    withdraw();
    void arrived.promise.then((connected: WebSocket) => { connected.close(); });
    stream.destroy();

    throw error;
  }

  let stopping = false;

  const requestStop = async (): Promise<void> => {

    // The stop has to reach a browser that is still listening. A browser that has gone took the recording with it, so this is the one path where asking is
    // pointless rather than merely best-effort.
    if(!browser.connected) {

      return;
    }

    try {

      await extension.evaluate((target: number) => stopCapture(target), index);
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

  return Object.assign(stream, { stop, stopped: stopped.promise });
}
