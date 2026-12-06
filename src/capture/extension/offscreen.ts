/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * offscreen.ts: The offscreen document of PrismCast's capture extension, which holds every recording's tab capture and creates the recording worker that does
 * the rest of each recording's work.
 *
 * This extension's recording sequence derives from puppeteer-stream by Samuel Scheit, used under the MIT license.
 *
 * The document is the extension's one long-lived context, living as long as the browser. It reads its host's address from its own URL, opens the control
 * connection and says hello with the launch's token, and then records whichever tabs the worker relays starts for. For each recording it holds what only a
 * window can: the tab capture, the two track processors and the tracks' endings. Everything else - the recording socket, the two WebCodecs encoders, the pumps
 * that read the tracks, the decision of the video clock and the frame writer - runs in a recording worker the document creates for that recording and
 * terminates once the worker has reported its end, or at a bound, so a pause of the document's main thread pauses no recording.
 *
 * A start runs in two phases. The capture comes first, so a refused capture leaves nothing behind, and then the recording worker, which opens the socket and
 * resolves both encoder configurations before it says ready; only then does the document build the track processors, with their explicit queues, and transfer
 * their streams to the worker, so the worker reads each track's first media as it arrives rather than behind its own setup. The start resolves once the worker
 * reports the first video key chunk handed to its frame writer, with the encoder the worker resolved, and rejects on every ending before that, so no start is
 * left waiting: on the worker's own refusal or failure with the worker's text, on the worker's error event with a text the document composes, on a reply the
 * document cannot read with the unreadable-reply text, and on any other ending with the end before the first keyframe.
 *
 * The ending runs through one function whatever ends the recording - the host's stop, the tab closing under the capture, the worker reporting its end, or the
 * worker failing: every track stops, the worker is told to end, and the worker closes its socket behind the last frame its writer sent, which is the host's
 * signal that the recording is complete, and reports the close, after which the document terminates it. The failure texts the document raises itself are the
 * missing track, the end before the first keyframe and the capability question left unanswered; it composes the text for a worker's error event and raises the
 * contract's text for a reply it cannot read. The capability question is answered by a worker of the same kind, created for that question, so the realm that
 * answers it is the realm that configures the encoders.
 */

import { CAPTURE_HOST, RECORDING_WORKER_UNREADABLE_REPLY_MESSAGE, failureText, recordingWorkerFailureText } from "./recordingWorker/contract.ts";
import type { DocumentReply, DocumentRequest, HardwareSupport, HardwareSupportQuery, Hello, RecordingSettings, ResolvedEncoder, StartReply,
  SupportReply } from "../protocol.ts";
import type { RecordingReply, RecordingRequest } from "./recordingWorker/contract.ts";

/* The failures this document raises itself. Each carries the phrase "capture extension", because the host classifies a capture failure as capture infrastructure
 * by that phrase: a recording that ended before its first keyframe was sent, a tab capture that did not carry both tracks, and a capability question its
 * recording worker never answered.
 */
const ENDED_BEFORE_KEYFRAME_MESSAGE = "The capture extension's recording ended before its first keyframe was sent.";
const TRACK_MISSING_MESSAGE = "The capture extension's tab capture did not carry both a video and an audio track.";
const CAPABILITY_UNANSWERED_MESSAGE = "The capture extension's recording worker did not answer the capability question.";

/* The video track processor's queue, in video frames. Chrome discards the oldest frame once the queue is full, and the queue holds the frames the recording
 * worker has not yet read: a pause of the worker's thread shorter than the queue holds loses no picture, each held frame encoded at the capture time it
 * carries, while a stall of whole seconds discards the video's oldest frames rather than holding a backlog of them. A few frames hold a fraction of a second at
 * every capture frame rate.
 */
const VIDEO_QUEUE_FRAMES = 10;

/* The audio track processor's queue, in audio buffers. Chrome discards the oldest buffer once the queue is full, and the queue holds the buffers the recording
 * worker has not yet read. The tab capture delivers its audio in buffers of roughly ten milliseconds, so a queue this deep holds several seconds of it: deep
 * enough for a stall of the worker's thread of a few seconds to lose nothing, while a longer one loses audio the worker's fill replaces with silence.
 */
const AUDIO_QUEUE_BUFFERS = 500;

/* The bound after which a recording worker that has not reported its end, or a capability worker that has not answered, is terminated anyway. A recording
 * worker closes its own socket behind its last frame and reports the close, so the terminate ordinarily follows the socket's close and drops nothing; the
 * bound covers a worker that hangs, whose queued bytes a terminate drops (measured 2026-10-18: a terminated worker's socket delivered 262028 of 67108864
 * queued bytes and no close frame), a cost a hung worker's recording has already paid. It is set past the host's own ceiling on a stop, so a hung worker's
 * stop completes after the host has moved on, where a hung document's stop never completes; for the capability question the host's ceiling fires first and
 * the bound's one job is the terminate.
 */
const WORKER_REPORT_BOUND_MS = 5000;

/* Chrome's legacy constraint form, the one it reads a tab source from: the source and the track's bounds side by side under mandatory. The platform's own
 * constraint types describe only the standard form, which is why the request is built in this shape and handed over as the platform type.
 */
interface TabTrackConstraints {

  readonly mandatory: Readonly<Record<string, number | string>>;
}

// The host this document belongs to, read from the URL the worker created the document at.
const address = new URLSearchParams(location.search);
const port = address.get("port") ?? "";
const token = address.get("token") ?? "";

// The endings of the recordings still running, by index. Each recording leaves the map when it ends, so a document that lives as long as the browser holds
// only the recordings that are live.
const recordings = new Map<number, () => void>();

/* The control connection, opened as the document loads and held for the document's life. Its hello proves to the host that this launch's extension is running
 * and reached this launch's server, which is the whole of what the host's readiness gate waits on.
 */
const control = new WebSocket("ws://" + CAPTURE_HOST + ":" + port + "/");

control.addEventListener("open", () => {

  const hello: Hello = { token, type: "hello" };

  control.send(JSON.stringify(hello));
});

/**
 * Stops every track of a stream, which releases the tab's capture.
 * @param stream - The stream to stop.
 */
function stopTracks(stream: MediaStream): void {

  for(const track of stream.getTracks()) {

    track.stop();
  }
}

/**
 * Creates a recording worker: a dedicated module worker running the recording worker's entry, which the build emits at recordingWorker/recordingWorker.js
 * beside this document.
 * @returns The worker.
 */
function createRecordingWorker(): Worker {

  return new Worker(new URL("recordingWorker/recordingWorker.js", location.href), { type: "module" });
}

/**
 * Starts one recording: the tab's capture, then its recording worker, resolving once the worker reports the first video key chunk handed to its frame writer.
 * @param settings - The recording's settings.
 * @param streamId - The stream id the worker obtained for the recording's tab.
 * @returns The encoder the recording worker resolved for the recording's video.
 * @throws Chrome's own refusal of the capture or of the worker's creation, a missing track, the recording worker's own refusal or failure, its error event, or a
 * recording that ended before its first keyframe was sent, with every track stopped in each case.
 */
async function start(settings: RecordingSettings, streamId: string): Promise<ResolvedEncoder> {

  const source = { chromeMediaSource: "tab", chromeMediaSourceId: streamId };
  const audio: TabTrackConstraints = { mandatory: source };
  const video: TabTrackConstraints = { mandatory: { ...source, ...settings.videoConstraints.mandatory } };
  const stream = await navigator.mediaDevices.getUserMedia({ audio, video } as unknown as MediaStreamConstraints);
  const [videoTrack] = stream.getVideoTracks();
  const [audioTrack] = stream.getAudioTracks();

  let worker: Worker;

  // A capture without both tracks, or a recording worker the platform refuses to create, releases the tab's capture before the failure leaves.
  try {

    if(!videoTrack || !audioTrack) {

      throw new Error(TRACK_MISSING_MESSAGE);
    }

    worker = createRecordingWorker();
  } catch(error) {

    stopTracks(stream);

    throw error;
  }

  const started = Promise.withResolvers<ResolvedEncoder>();

  // The track processors, held for the recording's life once the worker is ready. They are the platform's sinks on the tracks, held by this document whatever
  // the transfer of their streams holds.
  const processors: (MediaStreamTrackProcessor<AudioData> | MediaStreamTrackProcessor<VideoFrame>)[] = [];

  let bound: number | undefined;
  let ended = false;

  // Terminates the recording worker and clears the bound: on the worker's report of its end, or at the bound for a worker that never reports.
  const terminate = (): void => {

    clearTimeout(bound);
    worker.terminate();
  };

  /* The one ending, safe to call twice. A start still waiting is rejected first - a no-op once it settled, so a failure or an error event that rejected it keeps
   * its own text - so a recording that ends before its first keyframe never leaves the host's start waiting on it. Every track stops, which releases the tab's
   * capture, the recording worker is told to end, and the bound is armed: the worker closes its socket behind its last frame and reports the close, and a worker
   * that never reports is terminated at the bound anyway.
   */
  const end = (): void => {

    if(ended) {

      return;
    }

    ended = true;
    recordings.delete(settings.index);
    started.reject(new Error(ENDED_BEFORE_KEYFRAME_MESSAGE));
    stopTracks(stream);
    worker.postMessage({ type: "end" } satisfies RecordingRequest);
    bound = setTimeout(terminate, WORKER_REPORT_BOUND_MS);
  };

  // The recording worker's error event: an exception none of its handlers caught, or a script that failed to load, whose event carries no message.
  worker.addEventListener("error", (event: ErrorEvent) => {

    started.reject(new Error(recordingWorkerFailureText(event.message)));
    end();
  });

  // A reply this document cannot deserialize ends the recording at once with its named text, rather than leaving the host's start waiting on its own deadline
  // for a reply that will never be read.
  worker.addEventListener("messageerror", () => {

    started.reject(new Error(RECORDING_WORKER_UNREADABLE_REPLY_MESSAGE));
    end();
  });

  // The recording worker's replies. A throw while answering one, a track processor's constructor among them, rejects the start with its text and ends the
  // recording, so the start is settled whatever the reply met.
  worker.addEventListener("message", (event: MessageEvent<RecordingReply>) => {

    try {

      const reply = event.data;

      switch(reply.type) {

        case "ready": {

          // An end that ran while the worker was setting up has stopped the tracks, so no processor is built on them, and the worker's ended follows the end
          // posted to it.
          if(ended) {

            break;
          }

          const videoProcessor = new MediaStreamTrackProcessor<VideoFrame>({ maxBufferSize: VIDEO_QUEUE_FRAMES, track: videoTrack });
          const audioProcessor = new MediaStreamTrackProcessor<AudioData>({ maxBufferSize: AUDIO_QUEUE_BUFFERS, track: audioTrack });

          processors.push(videoProcessor, audioProcessor);
          worker.postMessage({ audio: audioProcessor.readable, type: "feed", video: videoProcessor.readable } satisfies RecordingRequest,
            [ audioProcessor.readable, videoProcessor.readable ]);

          break;
        }

        case "started": {

          started.resolve(reply.encoder);

          break;
        }

        case "failed": {

          started.reject(new Error(reply.error));
          end();

          break;
        }

        case "ended": {

          end();
          terminate();

          break;
        }

        default: {

          // A reply a recording does not ask for, the capability question's answer among them, is ignored.
          break;
        }
      }
    } catch(error) {

      started.reject(new Error(failureText(error)));
      end();
    }
  });

  for(const track of stream.getTracks()) {

    track.addEventListener("ended", end);
  }

  worker.postMessage({ port, settings, token, type: "start" } satisfies RecordingRequest);

  let encoder: ResolvedEncoder;

  try {

    encoder = await started.promise;
  } catch(error) {

    end();

    throw error;
  }

  // A recording whose ending ran in the instant between the start's resolution and this line has already torn itself down, so registering it would hold a stale
  // entry whose stop is a no-op...the host's stop of an index this document does not hold already succeeds.
  // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the ending sets this flag from its listeners during the await; TS can't track that.
  if(!ended) {

    recordings.set(settings.index, end);
  }

  return encoder;
}

/**
 * Stops one recording. A recording this document no longer holds has already stopped, which is the answer the host wanted.
 * @param index - The recording to stop.
 */
function stop(index: number): void {

  recordings.get(index)?.();
}

/**
 * Answers the capability question through a recording worker created for it, the realm that configures the encoders: whether VideoEncoder.isConfigSupported
 * accepts the capture with a hardware encoder preferred, and with no preference. Whichever settles the question - the worker's answer, its failure, its error
 * event, a reply the document cannot read or the bound - the bound is cleared and the worker terminated.
 * @param query - The codec string and the capture.
 * @returns The answer.
 */
async function hardwareSupport(query: HardwareSupportQuery): Promise<HardwareSupport> {

  const worker = createRecordingWorker();
  const answer = Promise.withResolvers<HardwareSupport>();
  const bound = setTimeout(() => { answer.reject(new Error(CAPABILITY_UNANSWERED_MESSAGE)); }, WORKER_REPORT_BOUND_MS);

  worker.addEventListener("error", (event: ErrorEvent) => { answer.reject(new Error(recordingWorkerFailureText(event.message))); });
  worker.addEventListener("messageerror", () => { answer.reject(new Error(RECORDING_WORKER_UNREADABLE_REPLY_MESSAGE)); });
  worker.addEventListener("message", (event: MessageEvent<RecordingReply>) => {

    const reply = event.data;

    switch(reply.type) {

      case "failed": {

        answer.reject(new Error(reply.error));

        break;
      }

      case "support": {

        answer.resolve(reply.support);

        break;
      }

      default: {

        // A reply the question does not ask for is ignored.
        break;
      }
    }
  });

  worker.postMessage({ query, type: "hardwareSupport" } satisfies RecordingRequest);

  try {

    return await answer.promise;
  } finally {

    clearTimeout(bound);
    worker.terminate();
  }
}

/**
 * Carries out a start and answers the encoder its recording worker resolved: the bitrate mode of the step the platform accepted, and whether that step preferred
 * a hardware encoder. The reply is built here, typed by the start's own reply, so a start answered without its encoder does not compile.
 * @param request - The start the worker relayed.
 * @returns The reply the worker turns into the start's outcome.
 */
async function replyToStart(request: Extract<DocumentRequest, { type: "start" }>): Promise<StartReply> {

  return { encoder: await start(request.settings, request.streamId), ok: true };
}

/**
 * Carries out one request the worker relayed.
 * @param request - The request.
 * @returns The reply the worker hands back.
 */
async function handle(request: DocumentRequest): Promise<DocumentReply | StartReply | SupportReply> {

  switch(request.type) {

    case "hardwareSupport": {

      return { ok: true, support: await hardwareSupport(request) };
    }

    case "start": {

      return replyToStart(request);
    }

    case "stop": {

      stop(request.index);

      return { ok: true };
    }
  }
}

chrome.runtime.onMessage.addListener((message: DocumentRequest | undefined, _sender: chrome.runtime.MessageSender,
  sendResponse: (reply: DocumentReply | StartReply | SupportReply) => void): boolean => {

  if(message?.target !== "offscreen") {

    return false;
  }

  void handle(message).then(sendResponse, (error: unknown) => { sendResponse({ error: failureText(error), ok: false }); });

  // The answer is sent once the request settles, which Chrome allows only for a listener that says so by returning true.
  return true;
});
