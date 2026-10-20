/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * offscreen.ts: The offscreen document of PrismCast's capture extension, where every recording runs and where the host's capability question is answered.
 *
 * This extension's recording sequence derives from puppeteer-stream by Samuel Scheit, used under the MIT license.
 *
 * The document is the extension's one long-lived context, living as long as the browser, which is why each recording pairs the document's wall and monotonic
 * clocks afresh at its start rather than reading the document's creation-time origin, whose relation to the wall clock drifts over the browser's life. It reads
 * its host's address from its own URL, opens the control connection and says hello with the launch's token, and then records whichever tabs the worker relays
 * starts for. A recording's parts start and end together: the tab's media stream, the socket its sample frames travel on, and the two WebCodecs encoders
 * between them. The start's order is what lets a refused start leave nothing behind - the capture comes first, the socket opens only once there is something to
 * send on it, and the encoders start only once the socket is open. The start resolves only once both encoder configurations passed isConfigSupported, both
 * encoders are configured and the first video key chunk has been handed to the frame writer, which sends it once the recording's video clock is decided, so a
 * resolved start has proved the encoder produces rather than merely accepted its configuration, and a recording that ends or fails before then rejects the
 * start rather than leaving it waiting. The ending runs the same way whatever ends the recording - the host's stop, the tab closing under the capture, the host
 * closing the socket, or an encoder failing: the track processors stop and both encoders close, every track stops, and the socket closes behind the last frame
 * the writer sent, which is the host's signal that the recording is complete. The encoders close without a flush, so a frame still inside one at the end is
 * dropped, and so is any video chunk the writer still holds for a clock never decided. A resolved start answers the step of the video encoder's ladder the
 * platform accepted, which the start's reply carries to the host as the capture's resolved encoder.
 */
import { AUDIO_CODEC, isAudioEncodingSupported, startAudioEncoding } from "./encoder/audio.ts";
import type { CaptureHost, DocumentReply, DocumentRequest, HardwareSupport, HardwareSupportQuery, Hello, RecordingSettings, StartReply,
  SupportReply } from "../protocol.ts";
import type { ClockPair, FirstMedia } from "./clock.ts";
import type { EncoderStep, ResolvedVideoEncoderConfig, VideoEncoding } from "./encoder/video.ts";
import { isVideoCaptureSupported, resolveVideoEncoderConfig, startVideoEncoding } from "./encoder/video.ts";
import type { AudioEncoding } from "./encoder/audio.ts";
import { createSampleFrameWriter } from "./encoder/frames.ts";
import { decideVideoClock } from "./clock.ts";

// The loopback address the host's server binds, held to the protocol's literal.
const CAPTURE_HOST: CaptureHost = "127.0.0.1";

/* The failures this document raises itself. Each carries the phrase "capture extension", because the host classifies a capture failure as capture infrastructure
 * by that phrase: a socket that would not open, an encoder configuration the platform refused at both accelerations, and a recording that ended before its first
 * keyframe was sent.
 */
const SOCKET_REFUSED_MESSAGE = "The capture extension could not open its recording socket.";
const ENCODER_REFUSED_PREFIX = "The capture extension's encoder refused ";
const ENDED_BEFORE_KEYFRAME_MESSAGE = "The capture extension's recording ended before its first keyframe was sent.";
const TRACK_MISSING_MESSAGE = "The capture extension's tab capture did not carry both a video and an audio track.";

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
 * Reads a failure's text, whichever shape it arrives in, so the host receives Chrome's own words.
 * @param failure - The failure.
 * @returns Its text.
 */
function failureText(failure: unknown): string {

  return (failure instanceof Error) ? failure.message : String(failure);
}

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
 * Opens one recording's socket to the host and waits for it to open.
 * @param index - The recording the socket carries.
 * @returns The open socket.
 * @throws When the socket errors or closes before it opens.
 */
async function openSocket(index: number): Promise<WebSocket> {

  const socket = new WebSocket("ws://" + CAPTURE_HOST + ":" + port + "/?" + new URLSearchParams({ index: String(index), token }).toString());
  const { promise, reject, resolve } = Promise.withResolvers<WebSocket>();

  // A settled promise ignores what comes after, so the refusal listeners can stay for the socket's life without turning a later close into a second answer.
  const refuse = (): void => {

    reject(new Error(SOCKET_REFUSED_MESSAGE));
  };

  socket.addEventListener("close", refuse);
  socket.addEventListener("error", refuse);
  socket.addEventListener("open", () => { resolve(socket); });

  return promise;
}

/**
 * Checks that the platform encodes a recording's video and audio, and answers the video encoder's configuration with the step of the ladder it was accepted at.
 * @param settings - The recording's settings.
 * @returns The video encoder's configuration and its step, the first step of the ladder for the recording's bitrate mode that the platform accepts.
 * @throws When the platform refuses either encoder's configuration, naming the refused codec.
 */
async function resolveEncoderConfig(settings: RecordingSettings): Promise<ResolvedVideoEncoderConfig> {

  const { maxHeight: height, maxWidth: width } = settings.videoConstraints.mandatory;
  const [ resolved, audioSupported ] = await Promise.all([ resolveVideoEncoderConfig({ bitrate: settings.videoBitsPerSecond, codec: settings.codec,
    frameRate: settings.frameRate, height, width }, settings.bitrateMode), isAudioEncodingSupported(settings.audioBitsPerSecond) ]);

  if(!resolved) {

    throw new Error(ENCODER_REFUSED_PREFIX + settings.codec + ".");
  }

  if(!audioSupported) {

    throw new Error(ENCODER_REFUSED_PREFIX + AUDIO_CODEC + ".");
  }

  return resolved;
}

/**
 * Starts one recording: the tab's stream, then its socket, then the encoders between them, resolving once the first video key chunk has been handed to the frame
 * writer.
 * @param settings - The recording's settings.
 * @param streamId - The stream id the worker obtained for the recording's tab.
 * @returns The step of the video encoder's ladder the platform accepted, the one the encoder was configured at.
 * @throws Chrome's own refusal of the capture, a refused socket, a refused encoder configuration, an encoder's own failure, or a recording that ended before its
 * first keyframe was sent, with every track stopped and the socket closed in each case.
 */
async function start(settings: RecordingSettings, streamId: string): Promise<EncoderStep> {

  /* The document's own clocks, read back to back the moment the settings arrive: the pairing the host's clock reading is mapped through to place the video's
   * timestamps on this document's clock. The wall read is the one the extension makes, and it is the clock bridge's mechanism rather than a time read the host's
   * Clock port could serve, because the document's monotonic clock is what the mapping lands on and only a pairing taken here relates it to the wall clock.
   */
  const pair: ClockPair = { monotonicMs: performance.now(), wallMs: Date.now() };
  const source = { chromeMediaSource: "tab", chromeMediaSourceId: streamId };
  const audio: TabTrackConstraints = { mandatory: source };
  const video: TabTrackConstraints = { mandatory: { ...source, ...settings.videoConstraints.mandatory } };
  const stream = await navigator.mediaDevices.getUserMedia({ audio, video } as unknown as MediaStreamConstraints);

  let socket: WebSocket;

  try {

    socket = await openSocket(settings.index);
  } catch(error) {

    stopTracks(stream);

    throw error;
  }

  const [videoTrack] = stream.getVideoTracks();
  const [audioTrack] = stream.getAudioTracks();
  const started = Promise.withResolvers<EncoderStep>();

  let audioEncoding: AudioEncoding | null = null;
  let ended = false;
  let videoEncoding: VideoEncoding | null = null;

  /* The one ending. A start still waiting is rejected first - a no-op once it resolved - so a recording that ends before its first keyframe never leaves the
   * host's start waiting on it. Every frame the writer sends goes out synchronously, as its encoder outputs it or as the video clock's placement releases it, so
   * the socket's close is queued behind the last frame sent. A frame still inside an encoder at the end is dropped because the encoders close without a flush,
   * and a video chunk the writer still holds for an undecided clock is dropped unsent.
   */
  const end = (): void => {

    if(ended) {

      return;
    }

    ended = true;
    recordings.delete(settings.index);
    started.reject(new Error(ENDED_BEFORE_KEYFRAME_MESSAGE));
    videoEncoding?.stop();
    audioEncoding?.stop();
    stopTracks(stream);
    socket.close();
  };

  /* The ending listens from the moment the socket is open, so a recording that ends while its encoders are still being configured rejects the start then rather
   * than leaving the host waiting on its own bound. That rejection can land before anything awaits the start, and on a refused configuration nothing ever will,
   * so the start's promise is marked observed here and read where the start waits on it.
   */
  void started.promise.catch(() => undefined);
  socket.addEventListener("close", end);

  for(const track of stream.getTracks()) {

    track.addEventListener("ended", end);
  }

  let resolved: ResolvedVideoEncoderConfig;

  try {

    if(!videoTrack || !audioTrack) {

      throw new Error(TRACK_MISSING_MESSAGE);
    }

    resolved = await resolveEncoderConfig(settings);
  } catch(error) {

    stopTracks(stream);
    socket.close();

    throw error;
  }

  // A recording that ended while its encoders were being configured has already rejected the start, so its encoders never start on its stopped tracks.
  // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the ending sets this flag from its listeners during the await; TS can't track that.
  if(ended) {

    return started.promise;
  }

  const writer = createSampleFrameWriter(socket);
  const first: { audio: FirstMedia | null; video: FirstMedia | null } = { audio: null, video: null };

  let videoClockPlaced = false;

  // An encoder's failure, or its track processor's: before the start resolved it rejects the start with the failure's own text, and either way it ends the
  // recording, so a failure mid-recording reaches the host exactly as a closed tab does, through the socket's close.
  const fail = (error: unknown): void => {

    started.reject(error);
    end();
  };

  /* Each track's first media, its arrival measured on this document's clock as the track processor delivers it. The startup skew is sent once both are in, and
   * the recording's video clock is decided as soon as what has arrived allows and placed once: at the first video frame when the host's clock reading is
   * believed, before any video chunk exists, and otherwise once the audio's first buffer is in too.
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

  videoEncoding = startVideoEncoding({ config: resolved.config, keyFrameIntervalUs: settings.keyFrameIntervalUs, onError: fail,
    onFirstFrame: (timestampUs: number) => { arrive("video", timestampUs); }, shedBoundFrames: settings.shedBoundFrames, track: videoTrack, writer });
  audioEncoding = startAudioEncoding({ bitrate: settings.audioBitsPerSecond, onError: fail, onFirstData: (timestampUs: number) => { arrive("audio", timestampUs); },
    track: audioTrack, writer });

  void videoEncoding.firstKey.then(() => { started.resolve(resolved.step); });

  let accepted: EncoderStep;

  try {

    accepted = await started.promise;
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

  return accepted;
}

/**
 * Stops one recording. A recording this document no longer holds has already stopped, which is the answer the host wanted.
 * @param index - The recording to stop.
 */
function stop(index: number): void {

  recordings.get(index)?.();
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
 * Carries out a start and answers the encoder it resolved: the bitrate mode of the step the platform accepted, and whether that step preferred a hardware
 * encoder. The reply is built here, typed by the start's own reply, so a start answered without its encoder does not compile.
 * @param request - The start the worker relayed.
 * @returns The reply the worker turns into the start's outcome.
 */
async function replyToStart(request: Extract<DocumentRequest, { type: "start" }>): Promise<StartReply> {

  const step = await start(request.settings, request.streamId);

  return { encoder: { bitrateMode: step.bitrateMode, hardware: step.acceleration === "prefer-hardware" }, ok: true };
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
