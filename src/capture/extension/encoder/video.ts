/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.ts: The offscreen document's video encoding: the tab's video track read through a track processor into a WebCodecs VideoEncoder, every output chunk
 * written to the recording's socket.
 *
 * The encoder runs at the configuration the host asked for - the codec string, the surface, the frame rate, the bitrate and the bitrate mode - in realtime
 * latency mode, resolved along a ladder that puts acceleration before the mode: a hardware encoder preferred at the requested mode and then at variable, and only
 * then no preference at each, so a hardware encoder is never given up to keep a constant rate. The keyframe cadence is PrismCast's own, in media time: the first frame
 * is requested as a key, and so is every frame whose timestamp is at least the key interval past the last frame requested as one, which a frame still in flight
 * behind a request can never satisfy twice. A request the encoder did not honor - the requested frame's output arriving as a delta chunk, or a later output
 * arriving with none for it because the encoder dropped the frame - is made again on the next frame, so the cadence holds whatever the encoder drops.
 *
 * A software encoder can fall behind the tab, so a frame arriving while more frames than the host's shed bound already wait in the encoder's queue is closed
 * unencoded, which sheds frames the way a recorder does under load rather than holding the tab's capture back. A static tab needs no frames of PrismCast's own:
 * the track keeps delivering frames over a still picture, so video samples keep flowing. Every frame is closed once it is handed to the encoder or dropped.
 */
import type { SampleFrameWriter } from "./frames.ts";
import type { VideoBitrateMode } from "../../protocol.ts";

/**
 * A video capture as the encoder is asked about it and configured for.
 */
export interface VideoCapture {

  readonly bitrate: number;
  readonly codec: string;
  readonly frameRate: number;
  readonly height: number;
  readonly width: number;
}

/**
 * One attempt of the encoder ladder: the acceleration preference and the bitrate mode a capture is asked about and configured with together, so the ask and the
 * configure read the same step.
 */
export interface EncoderStep {

  readonly acceleration: HardwareAcceleration;
  readonly bitrateMode: VideoBitrateMode;
}

/**
 * The configuration a capture is encoded at, and the step of the ladder the platform accepted it at.
 */
export interface ResolvedVideoEncoderConfig {

  readonly config: VideoEncoderConfig;
  readonly step: EncoderStep;
}

// The accelerations the ladder tries, in order: a hardware encoder preferred, and then no preference, which software encoding satisfies.
const LADDER_ACCELERATIONS: readonly HardwareAcceleration[] = [ "prefer-hardware", "no-preference" ];

/**
 * One running video encoding.
 */
export interface VideoEncoding {

  // Resolves once the first key chunk has been written to the socket.
  readonly firstKey: Promise<void>;

  // Stops the track processor and closes the encoder. Safe to call more than once.
  stop(): void;
}

/**
 * Returns the ladder of encoder attempts for a requested bitrate mode, in the order they are asked: for a hardware encoder preferred and then for no preference,
 * the requested mode and then variable, the mode every capture can fall back to. A step whose mode repeats the one before it under the same acceleration is
 * dropped, so a variable request asks each acceleration once. Acceleration comes first, so a hardware encoder that refuses a constant rate still encodes the
 * capture, at a variable one.
 * @param bitrateMode - The bitrate mode the recording asked for.
 * @returns The steps, in order.
 */
export function encoderAttempts(bitrateMode: VideoBitrateMode): readonly EncoderStep[] {

  const modes = Array.from(new Set<VideoBitrateMode>([ bitrateMode, "variable" ]));

  return LADDER_ACCELERATIONS.flatMap((acceleration) => modes.map((mode): EncoderStep => ({ acceleration, bitrateMode: mode })));
}

/**
 * Builds the encoder configuration for a capture at one step of the ladder: the step's acceleration and bitrate mode, the codec family's bitstream block, so the
 * parameter sets travel in the description the host's init carries rather than in the bitstream, and realtime latency, so the encoder never holds frames back to
 * look ahead. An av01. string, which no capture encodes yet, takes no block. The capability ask and the configure each build their configuration here, so the
 * mode a capture is asked about is the mode it is configured with.
 * @param capture - The capture.
 * @param step - The acceleration preference and the bitrate mode.
 * @returns The configuration.
 */
export function videoEncoderConfig(capture: VideoCapture, step: EncoderStep): VideoEncoderConfig {

  const config: VideoEncoderConfig = { bitrate: capture.bitrate, bitrateMode: step.bitrateMode, codec: capture.codec, framerate: capture.frameRate,
    hardwareAcceleration: step.acceleration, height: capture.height, latencyMode: "realtime", width: capture.width };

  if(capture.codec.startsWith("avc1.")) {

    return { ...config, avc: { format: "avc" } };
  }

  if(capture.codec.startsWith("hvc1.")) {

    return { ...config, hevc: { format: "hevc" } };
  }

  return config;
}

/**
 * Asks whether the platform encodes a capture at one step of the ladder.
 * @param capture - The capture.
 * @param step - The acceleration preference and the bitrate mode.
 * @returns True when VideoEncoder.isConfigSupported accepts the configuration.
 */
export async function isVideoCaptureSupported(capture: VideoCapture, step: EncoderStep): Promise<boolean> {

  return (await VideoEncoder.isConfigSupported(videoEncoderConfig(capture, step))).supported === true;
}

/**
 * Resolves the configuration a capture is encoded at: the first step of the ladder for the requested bitrate mode that the platform accepts.
 * @param capture - The capture.
 * @param bitrateMode - The bitrate mode the recording asked for.
 * @returns The configuration and the step it was accepted at, or null when the platform refuses the capture at every step.
 */
export async function resolveVideoEncoderConfig(capture: VideoCapture, bitrateMode: VideoBitrateMode): Promise<ResolvedVideoEncoderConfig | null> {

  for(const step of encoderAttempts(bitrateMode)) {

    // eslint-disable-next-line no-await-in-loop -- the ladder is asked in order and stops at the first step the platform accepts.
    if(await isVideoCaptureSupported(capture, step)) {

      return { config: videoEncoderConfig(capture, step), step };
    }
  }

  return null;
}

/**
 * What a video encoding runs with.
 */
export interface StartVideoEncodingOptions {

  // The configuration of the step resolveVideoEncoderConfig accepted.
  readonly config: VideoEncoderConfig;

  // The media time between requested keyframes, in microseconds.
  readonly keyFrameIntervalUs: number;

  // Called with the encoder's or the track processor's failure.
  readonly onError: (error: unknown) => void;

  // Called once, when the track processor delivers its first frame.
  readonly onFirstFrame: () => void;

  // The most frames the encoder's queue may hold before an arriving frame is dropped unencoded.
  readonly shedBoundFrames: number;

  // The video track.
  readonly track: MediaStreamTrack;

  // The recording's frame writer.
  readonly writer: SampleFrameWriter;
}

/**
 * Starts encoding a video track.
 * @param options - What the encoding runs with.
 * @returns The running encoding.
 */
export function startVideoEncoding(options: StartVideoEncodingOptions): VideoEncoding {

  const { config, keyFrameIntervalUs, onError, onFirstFrame, shedBoundFrames, track, writer } = options;
  const firstKey = Promise.withResolvers<undefined>();

  // The key request state: the timestamp of the last frame requested as a key, the request whose output has not arrived yet, and whether the next frame must be
  // requested as one because the encoder did not honor the last request.
  let lastRequestedUs: number | null = null;
  let pendingKeyUs: number | null = null;
  let requestAgain = false;
  let seenFirstFrame = false;
  let sentFirstKey = false;
  let stopped = false;

  const encoder = new VideoEncoder({

    error: (error: DOMException): void => {

      onError(error);
    },
    output: (chunk: EncodedVideoChunk, metadata?: EncodedVideoChunkMetadata): void => {

      // An output at or past the requested key's timestamp settles the request: honored when it is that frame's key chunk, and made again otherwise.
      if((pendingKeyUs !== null) && (chunk.timestamp >= pendingKeyUs)) {

        requestAgain = (chunk.timestamp > pendingKeyUs) || (chunk.type !== "key");
        pendingKeyUs = null;
      }

      writer.sendVideo(chunk, metadata);

      if(!sentFirstKey && (chunk.type === "key")) {

        sentFirstKey = true;
        firstKey.resolve(undefined);
      }
    }
  });

  encoder.configure(config);

  const reader = new MediaStreamTrackProcessor<VideoFrame>({ track }).readable.getReader();

  // Encodes one frame, or drops it when the encoder cannot take it, deciding whether it is requested as a key.
  const take = (frame: VideoFrame): void => {

    if(!seenFirstFrame) {

      seenFirstFrame = true;
      onFirstFrame();
    }

    if(stopped || (encoder.state !== "configured") || (encoder.encodeQueueSize > shedBoundFrames)) {

      return;
    }

    const keyFrame = (lastRequestedUs === null) || requestAgain || ((frame.timestamp - lastRequestedUs) >= keyFrameIntervalUs);

    if(keyFrame) {

      lastRequestedUs = frame.timestamp;
      pendingKeyUs = frame.timestamp;
      requestAgain = false;
    }

    encoder.encode(frame, { keyFrame });
  };

  // Reads the track until the processor's stream ends or is cancelled, closing every frame once it is taken.
  const pump = async (): Promise<void> => {

    for(;;) {

      // eslint-disable-next-line no-await-in-loop -- sequential single-reader stream consumption.
      const { done, value } = await reader.read();

      if(done) {

        return;
      }

      try {

        take(value);
      } finally {

        value.close();
      }
    }
  };

  void pump().catch((error: unknown) => {

    if(!stopped) {

      onError(error);
    }
  });

  return {

    firstKey: firstKey.promise,
    stop: (): void => {

      if(stopped) {

        return;
      }

      stopped = true;
      void reader.cancel().catch(() => { /* A reader whose stream already ended has nothing left to cancel. */ });

      if(encoder.state !== "closed") {

        encoder.close();
      }
    }
  };
}
