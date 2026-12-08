/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * contract.ts: What the capture extension's offscreen document and its recording workers share: the messages each sends the other, the builder of the encoders
 * a started reply carries, the loopback address both dial, the texts of a failure between them, and the readers of a failure's text.
 *
 * Both of the extension's programs compile this module, the document's under the DOM library and the recording worker's under the worker library, so it imports
 * nothing but the protocol's types, reads no global of either realm, and names only types both libraries declare. The document creates a recording worker for
 * one recording, or for one capability question, and the two speak only in the messages stated here, each an object tagged by its type.
 */

import type { CaptureHost, HardwareSupport, HardwareSupportQuery, RecordingSettings, ResolvedEncoder, VideoBitrateMode } from "../../protocol.ts";

// The loopback address the host's server binds, held to the protocol's literal. The document dials it for its control connection and each recording worker for
// its recording socket.
export const CAPTURE_HOST: CaptureHost = "127.0.0.1";

/* The texts a failure between the document and a recording worker carries. The document composes the prefix and the silent text for a recording worker's error
 * event: the event's message after the prefix, or the silent text for an event that carries no message, as an event for a worker whose script failed to load
 * carries none. The unreadable texts name a message the receiving realm could not deserialize: the document rejects its waiting start or its capability answer
 * with the reply text, and the recording worker ends its recording with the request text. They live in this shared module because the one suite that reads the
 * extension's texts imports it, and each carries the phrase "capture extension", because the host classifies a capture failure as capture infrastructure by that
 * phrase.
 */
export const RECORDING_WORKER_FAILED_PREFIX = "The capture extension's recording worker failed: ";
export const RECORDING_WORKER_SILENT_MESSAGE = "The capture extension's recording worker failed without a message.";
export const RECORDING_WORKER_UNREADABLE_REPLY_MESSAGE = "The capture extension's recording worker sent a reply the document could not read.";
export const DOCUMENT_UNREADABLE_REQUEST_MESSAGE = "The capture extension's recording worker could not read a request from the document.";

/**
 * A request the document posts to a recording worker. A start brings the recording's settings and the host's address, and the worker answers ready once its
 * socket is open and its encoders are resolved. A feed then brings the two track processors' streams, transferred, which the worker's pumps read
 * from that moment. An end asks the worker to end the recording, which it answers with ended once its socket has closed. A capability question, asked of a worker
 * created for it alone, is answered with support.
 */
export type RecordingRequest = {

  // The host's port, read from the document's URL, which the recording socket dials.
  readonly port: string;

  // The recording's settings, as the service worker relayed them from the host.
  readonly settings: RecordingSettings;

  // The launch's token, which the recording socket carries.
  readonly token: string;
  readonly type: "start";
} | {

  // The audio track processor's stream, transferred to the worker.
  readonly audio: ReadableStream<AudioData>;
  readonly type: "feed";

  // The video track processor's stream, transferred to the worker.
  readonly video: ReadableStream<VideoFrame>;
} | { readonly type: "end" } | {

  // The codec string and the capture the question asks about.
  readonly query: HardwareSupportQuery;
  readonly type: "hardwareSupport";
};

/**
 * A reply a recording worker posts to the document. Ready says the recording socket is open and its encoders are resolved, so the streams can be
 * transferred. Started says the first video key chunk has been handed to the frame writer. Failed carries the worker's own refusal or failure, posted only while
 * the start still waits and before ended. Ended says the recording has ended and its socket has closed, posted once, after which the document terminates the
 * worker. Support answers the capability question.
 */
export type RecordingReply = { readonly type: "ready" } | {

  // The encoders the worker resolved for the recording, as startedEncoder builds them.
  readonly encoder: ResolvedEncoder;
  readonly type: "started";
} | {

  // The text of the refusal or the failure, in Chrome's own words where Chrome raised it.
  readonly error: string;
  readonly type: "failed";
} | { readonly type: "ended" } | {

  // The answer to the capability question.
  readonly support: HardwareSupport;
  readonly type: "support";
};

/**
 * Builds the encoders the started reply carries: for the video, the bitrate mode of the step the platform accepted and whether that step preferred a hardware
 * encoder, and for the audio, the recording's plan as its start resolved it.
 * @param options - The resolved encoders.
 * @param options.audio - The recording's audio plan.
 * @param options.step - The video encoder's accepted step: its acceleration and its bitrate mode.
 * @returns The encoders.
 */
export function startedEncoder({ audio, step }: { audio: ResolvedEncoder["audio"]; step: { acceleration: HardwareAcceleration; bitrateMode: VideoBitrateMode } }):
ResolvedEncoder {

  return { audio, bitrateMode: step.bitrateMode, hardware: step.acceleration === "prefer-hardware" };
}

/**
 * Reads a failure's text, whichever shape it arrives in, so the host receives Chrome's own words.
 * @param failure - The failure.
 * @returns Its text.
 */
export function failureText(failure: unknown): string {

  return (failure instanceof Error) ? failure.message : String(failure);
}

/**
 * Composes the text a recording worker's error event rejects with: the prefix, the event's message and a period, which a message that already ends in one, as
 * Chrome's text for an uncaught exception does, is not given twice, and the silent text for an event that carries no message.
 * @param message - The error event's message, empty or absent when the event carries none.
 * @returns The text.
 */
export function recordingWorkerFailureText(message: string | undefined): string {

  if(!message) {

    return RECORDING_WORKER_SILENT_MESSAGE;
  }

  return RECORDING_WORKER_FAILED_PREFIX + message + (message.endsWith(".") ? "" : ".");
}
