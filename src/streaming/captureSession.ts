/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSession.ts: The capture-pipeline composite for PrismCast.
 *
 * A capture-mode stream is fed by an ordered pipeline of resources: the capture stream, the fragmented MP4 the capture module muxes from the samples the capture
 * extension's encoders send, and the fMP4 segmenter that consumes it. These resources require a specific teardown order, which is why CaptureSession
 * encapsulates it behind a single Disposable, so every owner that tears a capture pipeline down does so identically and no owner ever has to know the order.
 *
 * Data flow:
 *
 *   rawCaptureStream (fMP4)  --pipe-->  segmenter
 *
 * Teardown order is destroy -> stop:
 *
 *   1. Destroy the capture stream. destroy() schedules the stream's close emission; the capture's own close handler then sends the recording's stop to the
 *      capture extension on a later tick, provided the browser is still connected. That "still connected" guarantee is owned by the CALLER (which must not tear
 *      the browser down before disposing), not by disposal ordering. Without the stop, Chrome's tabCapture state lingers and a later capture acquisition fails with
 *      "Cannot capture a tab with an active stream."
 *   2. Stop the segmenter. Its input, the capture stream, has now been destroyed; stop() detaches its listeners and flushes the parser.
 *
 * Every underlying operation is safe to call more than once (Readable.destroy() guards on destroyed, segmenter.stop() guards on stopped), and the session adds its
 * own disposed flag so a double dispose is a cheap no-op. Every teardown operation is synchronous, so the composite is a synchronous Disposable: the asynchronous
 * aftermath (the recording's stop, the capture settling) is fire-and-forget by design; no caller needs to await it. Keeping disposal synchronous keeps
 * terminateStream() synchronous and the recovery hot path allocation-free.
 *
 * A recording that finishes on its own is a dead recording rather than a teardown, and the session reads it from the recording's own signals, not the stream's end,
 * which a stream nobody reads - a replacement before its swap - never emits. The first is the recording's own completion, CaptureStream.stopped, resolving while
 * the session stands: a lost offscreen document, a closed tab or an encoder failure closes the recording's socket, and disposal is the only other path that
 * completes it. The second is the stream's error, a muxer refusal, which ends the recording whatever the session's state. Either sets ended, and the monitor
 * answers it on its next tick the way it answers a stalled pipeline. A segmenter that cannot parse what it was fed reports the fault through the session, which
 * ends the stream with it, so that death raises the same flag through the stream's own error, and the monitor's ladder answers the flag for every death alike.
 * The session reports each fault once, whichever reaches it first: its own error listener while no segmenter is attached, or the segmenter through fault.
 *
 * Scope: the composite owns ONLY the pipeline's resources. It deliberately does NOT own the browser page or the managed-page registration - those are the stream owner's
 * concern and remain caller-owned steps (unregisterManagedPage, page.close) that must still bracket dispose() at each teardown site. Window presentation is not a
 * teardown step at all: it follows from whether any stream is still capturing, which terminateStream settles once the registry entry is gone. dispose() is the
 * FULL-teardown entry point: tab replacement disposes the old session and constructs a fresh one rather than mutating a live session in place.
 */
import { LOG, formatError } from "../utils/index.ts";
import { AsyncLocalStorage } from "node:async_hooks";
import type { CaptureStream } from "../browser/index.ts";
import type { FMP4SegmenterResult } from "./fmp4Segmenter.ts";
import type { Nullable } from "../types/index.ts";
import type { ResolvedEncoder } from "../capture/index.ts";

// Types.

/**
 * The composite handle owning a capture-mode stream's pipeline resources. Implements the project's dispose() convention and TC39 Symbol.dispose so owners may tear
 * the pipeline down explicitly (terminateStream, tab replacement, the native upgrade) or via a scope-bound "using" declaration during setup. The segmenter is
 * attached after construction because it is created one phase later than the capture stream (see attachSegmenter).
 */
export interface CaptureSession extends Disposable {

  // Attaches the fMP4 segmenter and pipes the pipeline output into it. Called once, after the segmenter is created. If the session was already disposed (the stream
  // was terminated mid-setup), the incoming segmenter is stopped immediately instead of being wired to a torn-down pipeline, so callers never have to detect and
  // stop an orphaned segmenter themselves.
  readonly attachSegmenter: (segmenter: FMP4SegmenterResult) => void;

  // Whether the session has been disposed. Once true, dispose() is a no-op and attachSegmenter() stops its argument rather than wiring it.
  readonly disposed: boolean;

  // Tears the pipeline down in the destroy -> stop order. Safe to call more than once and from any teardown path. Aliased to [Symbol.dispose].
  readonly dispose: () => void;

  // The encoder the capture resolved for its video, read from the capture stream when the session is created. The stream's identity reads its
  // hardware-acceleration mark from it each time the identity is written.
  readonly encoder: ResolvedEncoder;

  // Whether the recording completed while the session stood, or the capture stream failed, either of which means the recording died under the stream. The
  // monitor reads it as a dead pipeline, and a tab replacement discards a replacement that reads it before its swap.
  readonly ended: boolean;

  // Reports a fault in the pipeline the capture stream feeds and ends the stream with it, unless the stream is already destroyed, so ended rises through the
  // stream's own error. The segmenter's error handling calls it for every error it meets. A fault is reported once per session, and a disposed session's fault
  // does nothing, because its teardown already ended the stream.
  readonly fault: (error: Error) => void;

  // The attached fMP4 segmenter, or null before attachSegmenter() has run. Exposed read-only so the registry, monitor, and shutdown resume-state collector can
  // read segment indices, init segments, and session statistics without reaching past the session. The reference is retained after disposal because the segmenter's
  // accumulated statistics remain valid and readable after stop(), even though every current caller reads them before disposing.
  readonly segmenter: Nullable<FMP4SegmenterResult>;

  // TC39 explicit resource management hook. Aliases dispose() so "using session = createCaptureSession(...)" produces deterministic teardown at scope exit,
  // including on a thrown error.
  readonly [Symbol.dispose]: () => void;
}

/**
 * Options for createCaptureSession. The segmenter is intentionally absent: it is created in a later phase and wired via the returned handle's attachSegmenter().
 */
export interface CreateCaptureSessionOptions {

  // The capture stream from the tab capture, the fragmented MP4 the segmenter consumes. Destroyed during disposal to release Chrome's tabCapture state while the
  // browser is still connected.
  readonly rawCaptureStream: CaptureStream;
}

// Factory.

/**
 * Creates a CaptureSession over an already-acquired capture stream, which is the pipeline output the segmenter will consume.
 * @param options - The capture stream to own.
 * @returns A CaptureSession handle.
 */
export function createCaptureSession(options: CreateCaptureSessionOptions): CaptureSession {

  const { rawCaptureStream } = options;

  let disposed = false;
  let ended = false;
  let reported = false;
  let segmenter: Nullable<FMP4SegmenterResult> = null;

  // The recording completing while the session stands is the recording dying under its stream. Disposal completes it too, through the stop the stream's close
  // sends, so the disposed term keeps a teardown from ever reading as a dead recording.
  void rawCaptureStream.stopped.then(() => {

    if(!disposed) {

      ended = true;
    }
  });

  /* The one report of a fault, shared by the stream's error listener and fault, so each fault logs once whichever of them reaches it first. A stream error the
   * listener reported can still reach fault afterwards, and a parse fault that fault reported reaches it a second time through the segmenter's error handling once
   * fault has ended the stream with that error. The report is bound to the context the session was created in, because each reader runs from the socket's
   * callbacks, outside any stream's context, and the line belongs to this stream.
   */
  const report = AsyncLocalStorage.bind((error: Error): void => {

    if(reported) {

      return;
    }

    reported = true;

    LOG.error("The capture stream failed: %s.", formatError(error));
  });

  // A failed stream is a dead recording whatever the session's state. The listener reports the fault only while no segmenter is attached, because an attached
  // segmenter hands every error it meets to fault. The recording's own listener already keeps the event from ever going unhandled, so this one only reads it.
  rawCaptureStream.on("error", (error: Error): void => {

    ended = true;

    if(!segmenter) {

      report(error);
    }
  });

  // The startup skew the capture extension measured, logged once per recording so the gap between the two tracks' first captures stays observable.
  void rawCaptureStream.startSkewMs.then((skewMs: number) => {

    LOG.debug("streaming:setup", "Capture start skew between the audio and video tracks: %d ms.", skewMs);
  });

  const attachSegmenter = (incoming: FMP4SegmenterResult): void => {

    // The stream was terminated before the segmenter could be wired (a rare mid-setup race). Stop the orphan rather than piping it into a pipeline that has already
    // been torn down; the debug breadcrumb keeps this rare race observable. This is the single home for that cleanup, so callers never replicate it.
    if(disposed) {

      LOG.debug("streaming:setup", "Segmenter attached to an already-disposed capture session; stopping the orphan.");
      incoming.stop();

      return;
    }

    segmenter = incoming;

    // Pipe the capture stream into the segmenter. The segmenter attaches its own data/end/error listeners to the stream.
    incoming.pipe(rawCaptureStream);
  };

  const dispose = (): void => {

    if(disposed) {

      return;
    }

    disposed = true;

    // Step 1: destroy the capture stream to send the recording's stop while the browser is still connected.
    if(!rawCaptureStream.destroyed) {

      rawCaptureStream.destroy();
    }

    // Step 2: stop the segmenter, whose input has now been destroyed.
    segmenter?.stop();
  };

  // A fault ends the stream with its error, which the listener above reads as ended, so a fault the stream itself never raised dies the way a refusal does.
  const fault = (error: Error): void => {

    if(disposed) {

      return;
    }

    report(error);

    if(!rawCaptureStream.destroyed) {

      rawCaptureStream.destroy(error);
    }
  };

  return {

    attachSegmenter,
    dispose,
    [Symbol.dispose]: dispose,

    get disposed(): boolean {

      return disposed;
    },

    encoder: rawCaptureStream.encoder,

    get ended(): boolean {

      return ended;
    },

    fault,

    get segmenter(): Nullable<FMP4SegmenterResult> {

      return segmenter;
    }
  };
}
