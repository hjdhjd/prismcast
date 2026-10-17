/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * support.ts: The capability question asked of the capture extension's offscreen document, where WebCodecs runs: whether a video codec can be encoded at a
 * capture, and whether a hardware encoder would do it.
 *
 * The question is the encoder's own, asked of the encoder that would run, because the offscreen document is the secure context WebCodecs needs and a page is
 * not. The worker relays it and hands the document's reply back unchanged, and this module turns that reply into the answer or into the failure it carried, so
 * the worker's global is spelled only inside the capture module, as every other call into the worker is.
 */
import type { CaptureWorker, HardwareSupport, HardwareSupportQuery } from "../protocol.ts";
import type { CaptureExtension } from "./launcher.ts";

/* The worker publishes this name on its global scope, and it exists only there. Declaring it at module scope keeps it spellable in the one file whose evaluate
 * callback runs the question inside the worker.
 */
declare const hardwareSupport: CaptureWorker["hardwareSupport"];

/**
 * What the capability question is asked with: the extension whose document answers it, the codec string and capture it is about, and the caller's signal
 * bounding it.
 */
export interface ReadHardwareSupportOptions extends HardwareSupportQuery {

  readonly extension: CaptureExtension;
  readonly signal: AbortSignal;
}

/**
 * Asks the capture extension's offscreen document whether WebCodecs can encode a video codec at a capture, and whether with a hardware encoder.
 * @param options - The extension, the codec string, the capture's bitrate, frame rate and surface, and the signal bounding the question.
 * @returns The document's answer.
 * @throws The failure the document or the worker reported, its text unchanged, or the signal's reason when it aborts first.
 */
export async function readHardwareSupport(options: ReadHardwareSupportOptions): Promise<HardwareSupport> {

  const { bitrate, codec, extension, frameRate, height, signal, width } = options;
  const reply = await extension.evaluate(signal, (query: HardwareSupportQuery) => hardwareSupport(query), { bitrate, codec, frameRate, height, width });

  if(!reply.ok) {

    throw new Error(reply.error);
  }

  return reply.support;
}
