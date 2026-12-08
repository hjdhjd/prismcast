/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * recordingWorker.ts: The recording worker of PrismCast's capture extension, a dedicated worker the offscreen document creates for one recording and terminates once the
 * worker has reported its end, or creates for one capability question.
 *
 * This extension's recording sequence derives from puppeteer-stream by Samuel Scheit, used under the MIT license.
 *
 * One recording's socket, its WebCodecs video encoder and its audio's sink, Chrome's AAC encoder or the uncompressed sink that sends the audio for the host to encode,
 * the pumps that read its tracks, the decision of its video clock and its frame writer run here, on a thread of the worker's own, so nothing the document's main thread
 * does - its message handling, its garbage collection, a stall of whole seconds - pauses them. The track processors stay with the document, the one realm that can build
 * them, and their queues hold the media while this thread is busy. The start runs in two phases: the start message brings the settings and the host's address, and the
 * worker opens the recording socket and resolves the video encoder's configuration and the audio's plan before it posts ready, and the feed message then brings the two
 * transferred streams, which the pumps read from that moment, so each track's first media is read as it arrives rather than behind the worker's setup. The first video
 * key chunk handed to the frame writer posts started, with the encoder the configuration resolved, so a started recording has proved the encoder produces rather than
 * merely accepted its configuration.
 *
 * The ending runs the same way whatever ends the recording - the document's end, the host closing the socket, an encoder or a pump failing, or a request the worker
 * cannot read: both encodings stop, and the socket closes behind the last frame the writer sent, which is the host's signal that the recording is complete. The worker
 * posts ended once the socket has closed, because the document terminates the worker on it and a terminate drops whatever the socket still has queued. The encodings stop
 * without a flush, so a frame still inside an encoder at the end is dropped, and so is any video chunk the writer still holds for a clock never decided. A failure posts
 * failed, with the failure's own text, while the document still waits on the start, so the start rejects with it; a failure after started ends the recording, which
 * reaches the host as the socket's close. The worker never closes itself, because the document's terminate is what ends it.
 *
 * A worker created for the capability question answers it and nothing more, asked in the realm that configures the encoders, so the answer and the
 * configuration come from one place.
 */

import type { AudioEncoding, AudioPlan } from "./encoder/audio.ts";
import { CAPTURE_HOST, DOCUMENT_UNREADABLE_REQUEST_MESSAGE, failureText, startedEncoder } from "./contract.ts";
import type { ClockPair, FirstMedia } from "./clock.ts";
import type { HardwareSupport, HardwareSupportQuery, RecordingSettings } from "../../protocol.ts";
import type { RecordingReply, RecordingRequest } from "./contract.ts";
import type { ResolvedVideoEncoderConfig, VideoEncoding } from "./encoder/video.ts";
import { isVideoCaptureSupported, resolveVideoEncoderConfig, startVideoEncoding } from "./encoder/video.ts";
import { resolveAudioPlan, startAudioEncoding } from "./encoder/audio.ts";
import type { SampleFrameWriter } from "./encoder/frames.ts";
import { createSampleFrameWriter } from "./encoder/frames.ts";
import { decideVideoClock } from "./clock.ts";

// The global scope, read once. The worker library types self as the plain worker scope, and this entry runs only as a dedicated worker, whose scope posts to
// the document that created it.
const scope = self as DedicatedWorkerGlobalScope;

/* The failures this worker raises itself. Each carries the phrase "capture extension", because the host classifies a capture failure as capture infrastructure
 * by that phrase: a socket that would not open, and a video encoder configuration the platform refused at both accelerations.
 */
const SOCKET_REFUSED_MESSAGE = "The capture extension could not open its recording socket.";
const ENCODER_REFUSED_PREFIX = "The capture extension's encoder refused ";

/**
 * The recording's parts as its start prepared them: its audio plan, its settings, the worker's own clock pair, the video encoder's resolved configuration and
 * the frame writer.
 */
interface PreparedRecording {

  readonly audioPlan: AudioPlan;
  readonly pair: ClockPair;
  readonly resolved: ResolvedVideoEncoderConfig;
  readonly settings: RecordingSettings;
  readonly writer: SampleFrameWriter;
}

// The recording this worker runs: its prepared parts, null until the start posts ready; its socket, null until it opens; and its two encodings, null until the
// feed starts them.
let prepared: PreparedRecording | null = null;
let socket: WebSocket | null = null;
let audioEncoding: AudioEncoding | null = null;
let videoEncoding: VideoEncoding | null = null;

// Set once the recording ends, and once started has been posted, so a failure knows whether the document still waits on the start.
let ended = false;
let startedPosted = false;

/**
 * Posts one reply to the document.
 * @param reply - The reply.
 */
function post(reply: RecordingReply): void {

  scope.postMessage(reply);
}

/**
 * Opens one recording's socket to the host and waits for it to open.
 * @param options - The recording the socket carries and the host's address.
 * @param options.index - The recording the socket carries.
 * @param options.port - The host's port.
 * @param options.token - The launch's token, which every connection to the host's server carries.
 * @returns The open socket.
 * @throws When the socket errors or closes before it opens.
 */
async function openSocket({ index, port, token }: { index: number; port: string; token: string }): Promise<WebSocket> {

  const opening = new WebSocket("ws://" + CAPTURE_HOST + ":" + port + "/?" + new URLSearchParams({ index: String(index), token }).toString());
  const { promise, reject, resolve } = Promise.withResolvers<WebSocket>();

  // A settled promise ignores what comes after, so the refusal listeners can stay for the socket's life without turning a later close into a second answer.
  const refuse = (): void => {

    reject(new Error(SOCKET_REFUSED_MESSAGE));
  };

  opening.addEventListener("close", refuse);
  opening.addEventListener("error", refuse);
  opening.addEventListener("open", () => { resolve(opening); });

  return promise;
}

/**
 * Resolves a recording's encoders: the video encoder's configuration with the step of the ladder it was accepted at, and beside it the audio plan, which names
 * Chrome's encoder or the host's and so refuses no recording for its audio.
 * @param settings - The recording's settings.
 * @returns The audio plan, and the video encoder's configuration and its step, the first step of the ladder for the recording's bitrate mode that the platform
 * accepts.
 * @throws When the platform refuses the video encoder's configuration, naming the refused codec.
 */
async function resolveEncoderConfig(settings: RecordingSettings): Promise<{ audioPlan: AudioPlan; resolved: ResolvedVideoEncoderConfig }> {

  const { maxHeight: height, maxWidth: width } = settings.videoConstraints.mandatory;
  const [ resolved, audioPlan ] = await Promise.all([ resolveVideoEncoderConfig({ bitrate: settings.videoBitsPerSecond, codec: settings.codec,
    frameRate: settings.frameRate, height, width }, settings.bitrateMode), resolveAudioPlan(settings.audioBitsPerSecond) ]);

  if(!resolved) {

    throw new Error(ENCODER_REFUSED_PREFIX + settings.codec + ".");
  }

  return { audioPlan, resolved };
}

/* The one ending, safe to call twice. Both encodings stop, and the socket closes behind the last frame the writer sent: every send goes out synchronously, as
 * an encoder outputs a chunk or as the video clock's placement releases the held ones, so the close is queued behind the last frame sent. Ended follows the
 * socket's close, so a socket that never opened or has already closed reports at once and any other reports on its close event, and the close the host started,
 * a failure started or the document started reports exactly once.
 */
function end(): void {

  if(ended) {

    return;
  }

  ended = true;
  videoEncoding?.stop();
  audioEncoding?.stop();

  if(!socket || (socket.readyState === WebSocket.CLOSED)) {

    post({ type: "ended" });

    return;
  }

  socket.addEventListener("close", () => { post({ type: "ended" }); }, { once: true });
  socket.close();
}

/**
 * Answers a failure: failed, with the failure's text, while the document still waits on the start and the recording has not ended, and the ending either way, so
 * failed always precedes ended and a failure after started reaches the host as the socket's close.
 * @param error - The failure.
 */
function fail(error: unknown): void {

  if(!startedPosted && !ended) {

    post({ error: failureText(error), type: "failed" });
  }

  end();
}

/**
 * Carries out a start's first phase: the worker's clock pair, the recording socket, the encoder configuration and the frame writer, answered with ready.
 * @param request - The start the document posted.
 */
async function start(request: Extract<RecordingRequest, { type: "start" }>): Promise<void> {

  try {

    /* The worker's own clocks, read back to back the moment the settings arrive: the pairing the host's clock reading is mapped through to place the video's
     * timestamps on this worker's clock, the realm the transferred audio stream's timestamps are stamped against and the realm the host's wall instant is mapped
     * onto. The host's reading precedes the worker's creation, so the mapped instant is a small negative figure on this clock, and every function of clock.ts is
     * signed. The wall read is the clock bridge's mechanism rather than a time read the host's Clock port could serve, because only a pairing taken here relates
     * this worker's monotonic clock to the wall clock.
     */
    const pair: ClockPair = { monotonicMs: performance.now(), wallMs: Date.now() };
    const opened = await openSocket({ index: request.settings.index, port: request.port, token: request.token });

    // An end that arrived while the socket was opening has already reported, so the socket it would have closed is closed here and the setup goes no further.
    if(ended) {

      opened.close();

      return;
    }

    socket = opened;
    socket.addEventListener("close", end);

    const { audioPlan, resolved } = await resolveEncoderConfig(request.settings);

    // An end that arrived while the encoders were being configured has closed the socket, so the recording starts no encoder and asks for no stream.
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the ending sets this flag from its listeners during the await; TS can't track that.
    if(ended) {

      return;
    }

    prepared = { audioPlan, pair, resolved, settings: request.settings,
      writer: createSampleFrameWriter({ audioBitsPerSecond: audioPlan.bitsPerSecond, socket: opened }) };
    post({ type: "ready" });
  } catch(error) {

    fail(error);
  }
}

/**
 * Carries out a start's second phase: the pumps on the two transferred streams, the startup skew, the video clock's decision, and started at the first key.
 * @param request - The feed the document posted, its streams transferred.
 */
function feed({ audio, video }: Extract<RecordingRequest, { type: "feed" }>): void {

  // A feed after the end starts nothing, and its streams are cancelled, so the document's track processors do not queue media behind a reader that will never
  // read.
  if(ended || !prepared) {

    void audio.cancel().catch(() => { /* A stream that already ended has nothing left to cancel. */ });
    void video.cancel().catch(() => { /* A stream that already ended has nothing left to cancel. */ });

    return;
  }

  try {

    const { audioPlan, pair, resolved, settings, writer } = prepared;
    const first: { audio: FirstMedia | null; video: FirstMedia | null } = { audio: null, video: null };

    let videoClockPlaced = false;

    /* Each track's first media, its arrival measured on this worker's clock as the pump reads it. The startup skew is sent once both are in: the gap between this
     * worker's first reads of the two transferred streams, which the one feed hands over together, so media the processors queued ahead of the feed is read at
     * once when the pumps start and the skew reads compressed toward zero by that hop. The recording's video clock is decided as soon as what has arrived allows
     * and placed once: at the first video frame when the host's clock reading is believed, before any video chunk exists, and otherwise once the audio's first
     * buffer is in too.
     */
    const arrive = (track: "audio" | "video", timestampUs: number): void => {

      first[track] = { arrivalMs: performance.now(), timestampUs };

      if((first.audio !== null) && (first.video !== null)) {

        writer.sendStartSkew(first.audio.arrivalMs, first.video.arrivalMs);
      }

      if(videoClockPlaced) {

        return;
      }

      const decision = decideVideoClock({ audio: first.audio, pair, reading: settings.hostClock, video: first.video });

      if(decision) {

        videoClockPlaced = true;
        writer.placeVideoClock(decision);
      }
    };

    videoEncoding = startVideoEncoding({ config: resolved.config, keyFrameIntervalUs: settings.keyFrameIntervalUs, minFrameRate: settings.minFrameRate,
      onError: fail, onFirstFrame: (timestampUs: number) => { arrive("video", timestampUs); }, readable: video, shedBoundFrames: settings.shedBoundFrames, writer });
    audioEncoding = startAudioEncoding({ onError: fail, onFirstData: (timestampUs: number) => { arrive("audio", timestampUs); }, plan: audioPlan, readable: audio,
      writer });

    // The start's reply: the encoders the start resolved, the video's at the step the platform accepted and the audio's plan.
    void videoEncoding.firstKey.then(() => {

      if(ended) {

        return;
      }

      startedPosted = true;
      post({ encoder: startedEncoder({ audio: audioPlan, step: resolved.step }), type: "started" });
    });
  } catch(error) {

    fail(error);
  }
}

/**
 * Answers the capability question: whether VideoEncoder.isConfigSupported accepts the capture with a hardware encoder preferred, and with no preference.
 * @param query - The codec string and the capture.
 * @returns The answer.
 */
async function hardwareSupport(query: HardwareSupportQuery): Promise<HardwareSupport> {

  // The question is asked in the variable mode, the one every capture can fall back to, so its answer names the GPU's support for the codec whatever bitrate
  // mode a stream asks for.
  return { hardware: await isVideoCaptureSupported(query, { acceleration: "prefer-hardware", bitrateMode: "variable" }),
    supported: await isVideoCaptureSupported(query, { acceleration: "no-preference", bitrateMode: "variable" }) };
}

/**
 * Carries out the capability question and posts its answer, or the failure that answered instead.
 * @param query - The codec string and the capture.
 */
async function answerHardwareSupport(query: HardwareSupportQuery): Promise<void> {

  try {

    post({ support: await hardwareSupport(query), type: "support" });
  } catch(error) {

    post({ error: failureText(error), type: "failed" });
  }
}

// Each request the document posts. A handler that awaits catches its own failures, because a rejection escaping an async handler never reaches the document's
// error listener.
scope.addEventListener("message", (event: MessageEvent<RecordingRequest>) => {

  const request = event.data;

  switch(request.type) {

    case "end": {

      end();

      break;
    }

    case "feed": {

      feed(request);

      break;
    }

    case "hardwareSupport": {

      void answerHardwareSupport(request.query);

      break;
    }

    case "start": {

      void start(request);

      break;
    }
  }
});

// A request the worker cannot deserialize, a feed whose transferred streams failed to arrive above all, ends the recording at once with its named text rather
// than leaving the document's start waiting on the host's own start deadline.
scope.addEventListener("messageerror", () => { fail(new Error(DOCUMENT_UNREADABLE_REQUEST_MESSAGE)); });
