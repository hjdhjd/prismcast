/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * frames.ts: The recording worker's writer of sample frames, the binary messages a recording's socket carries to the host's muxer.
 *
 * The layout is the protocol's SampleFrameLayout, spelled here for this program and held to the protocol's literals by satisfies, so the writing cannot drift
 * from the host's reading without failing this program's compile. Every encoded chunk goes out as one message, and so does every buffer of uncompressed audio
 * the host encodes, and each track's decoder description goes out once, ahead of the first chunk whose metadata carries it, because the host writes its init
 * from the video and audio descriptions and reads no sample ahead of its track's. The audio description carries the bits per second the recording's audio is
 * encoded at, which the host's init declares.
 *
 * Every sample timestamp that crosses the socket is on the recording worker's clock: an audio chunk's as the encoder stamped it, and a video chunk's shifted by
 * the offset the worker decided for the recording, which placeVideoClock hands the writer once, sending the clock frame ahead of every video chunk. Until then
 * each video chunk is held, in order, so none is ever sent without its offset. The hold is unbounded: under the host's clock reading the clock is placed at the
 * first video frame, before any chunk exists, and under the arrival fallback once the audio's first buffer is in too, which is at the first video frame when the
 * audio arrived first, so only a recording whose audio never arrives holds chunks for long, the same growth the host's muxer carries in its unwritten groups of
 * pictures when audio never arrives. A recording stopped before its clock is placed drops the held chunks unsent. A send is synchronous - the chunk's bytes are
 * copied into the message as it is built - so each track's messages leave in the order its encoder produced them, and a socket that has closed sends nothing.
 */

import type { SampleFrameLayout, VideoClockMethod } from "../../../protocol.ts";
import type { VideoClockDecision } from "../clock.ts";

// The layout the host reads, as this program spells it.
const SAMPLE_FRAME = {

  durationOffset: 12,
  headerLength: 20,
  keyOffset: 1,
  kindOffset: 0,
  kinds: { audioDescription: 4, audioGap: 6, audioPcm: 11, audioSample: 2, startSkew: 5, videoClockArrival: 9, videoClockBridge: 8, videoDescription: 3,
    videoGap: 7, videoRate: 10, videoSample: 1 },
  payloadLengthOffset: 16,
  timestampOffset: 4
} as const satisfies SampleFrameLayout;

// The clock frame's kind for each method that can place a recording's video clock, so the compiler holds every method to a kind.
const VIDEO_CLOCK_KINDS = { arrival: SAMPLE_FRAME.kinds.videoClockArrival, bridge: SAMPLE_FRAME.kinds.videoClockBridge } as const satisfies
  Record<VideoClockMethod, number>;

// Microseconds in a millisecond, the unit the recording worker's clock reads in.
const MICROSECONDS_PER_MILLISECOND = 1000;

/**
 * One buffer of uncompressed audio as the frame writer sends it: its channel count, its sample rate in hertz, its samples interleaved as little-endian 32-bit
 * floats and its capture timestamp in microseconds.
 */
export interface AudioPcm {

  readonly channels: number;
  readonly sampleRate: number;
  readonly samples: Uint8Array;
  readonly timestampUs: number;
}

/**
 * One recording's frame writer.
 */
export interface SampleFrameWriter {

  // Places the recording's video clock, once: sends the clock frame of the decision's method, its timestamp field the first video frame's implied latency, and
  // then every video chunk held while the clock was undecided, in order, each on the recording worker's clock. A second call is ignored.
  placeVideoClock(decision: VideoClockDecision): void;

  // Sends one encoded audio chunk, after the audio description when the chunk's metadata carries the track's first.
  sendAudio(chunk: EncodedAudioChunk, metadata?: EncodedAudioChunkMetadata): void;

  // Sends one audio gap: the signed gap in microseconds, a buffer's capture timestamp less the one expected from its predecessor, carried in the frame's
  // timestamp field, and the microseconds of silence encoded ahead of that buffer, carried in its duration field.
  sendAudioGap(gapUs: number, filledUs: number): void;

  // Sends one buffer of uncompressed audio for the host to encode: its samples as the payload, its capture timestamp in the timestamp field, its sample rate
  // in the duration field and its channel count in the key byte.
  sendAudioPcm(pcm: AudioPcm): void;

  // Sends the start skew once: the recording worker's first read of the audio stream less its first read of the video stream, each on the worker's own clock in
  // milliseconds, carried in the frame's timestamp field in microseconds. The one feed hands both transferred streams over together, so media the processors
  // queued ahead of the feed is read at once when the pumps start, and the skew reads compressed toward zero by that hop.
  sendStartSkew(audioFirstMs: number, videoFirstMs: number): void;

  // Sends one encoded video chunk on the recording worker's clock, after the video description when the chunk's metadata carries the track's first, or holds it
  // while the recording's video clock is undecided.
  sendVideo(chunk: EncodedVideoChunk, metadata?: EncodedVideoChunkMetadata): void;

  // Sends one video gap: the pause in microseconds, a frame's capture timestamp less its predecessor's, carried in the frame's timestamp field.
  sendVideoGap(gapUs: number): void;

  // Sends one video rate report, at the measurement's first settlement and on each retune: the frames a second the encoder settled on, the rate a retune
  // reconfigured it to or the one it kept, carried in the frame's timestamp field, and the rate the tab delivered over the window that decided the report,
  // carried in its duration field.
  sendVideoRate(configuredFps: number, deliveredFps: number): void;
}

/**
 * Reads a decoder description's bytes as a view, whichever buffer form the encoder handed it over in.
 * @param description - The description.
 * @returns A view onto its bytes.
 */
function descriptionBytes(description: AllowSharedBufferSource): Uint8Array {

  return ArrayBuffer.isView(description) ? new Uint8Array(description.buffer, description.byteOffset, description.byteLength) : new Uint8Array(description);
}

/**
 * Creates the frame writer of one recording's socket.
 * @param options - What the writer writes with.
 * @param options.audioBitsPerSecond - The bits per second the recording's audio is encoded at, which the audio description carries.
 * @param options.socket - The recording's socket.
 * @returns The writer.
 */
export function createSampleFrameWriter({ audioBitsPerSecond, socket }: { audioBitsPerSecond: number; socket: WebSocket }): SampleFrameWriter {

  const described = { audio: false, video: false };

  // The video chunks held while the recording's video clock is undecided, in order, and the offset that carries a video timestamp onto the recording worker's
  // clock, null until placeVideoClock decides it.
  const held: { chunk: EncodedVideoChunk; metadata: EncodedVideoChunkMetadata | undefined }[] = [];

  let videoOffsetUs: number | null = null;

  // Builds one message - the header, then the payload - and sends it while the socket is open. The key byte is 1 for a video key chunk, the channel count for
  // an uncompressed audio frame, and 0 otherwise.
  const send = (frame: { durationUs: number; key: number; kind: number; payload: Uint8Array; timestampUs: number }): void => {

    if(socket.readyState !== WebSocket.OPEN) {

      return;
    }

    const message = new Uint8Array(SAMPLE_FRAME.headerLength + frame.payload.byteLength);
    const view = new DataView(message.buffer);

    view.setUint8(SAMPLE_FRAME.kindOffset, frame.kind);
    view.setUint8(SAMPLE_FRAME.keyOffset, frame.key);
    view.setBigInt64(SAMPLE_FRAME.timestampOffset, BigInt(Math.round(frame.timestampUs)));
    view.setUint32(SAMPLE_FRAME.durationOffset, Math.max(0, Math.round(frame.durationUs)));
    view.setUint32(SAMPLE_FRAME.payloadLengthOffset, frame.payload.byteLength);
    message.set(frame.payload, SAMPLE_FRAME.headerLength);
    socket.send(message);
  };

  // Sends a track's decoder description the first time a chunk's metadata carries one, the audio's carrying its bits per second in the duration field.
  const describe = (track: "audio" | "video", timestampUs: number, description: AllowSharedBufferSource | undefined): void => {

    if(described[track] || !description) {

      return;
    }

    described[track] = true;
    send({ durationUs: (track === "video") ? 0 : audioBitsPerSecond, key: 0,
      kind: (track === "video") ? SAMPLE_FRAME.kinds.videoDescription : SAMPLE_FRAME.kinds.audioDescription, payload: descriptionBytes(description), timestampUs });
  };

  // Copies an encoded chunk's bytes out of the encoder.
  const chunkBytes = (chunk: EncodedAudioChunk | EncodedVideoChunk): Uint8Array => {

    const payload = new Uint8Array(chunk.byteLength);

    chunk.copyTo(payload);

    return payload;
  };

  // Sends one video chunk at its timestamp shifted onto the recording worker's clock, its description, when its metadata carries the track's first, stamped the
  // same.
  const writeVideo = (chunk: EncodedVideoChunk, metadata: EncodedVideoChunkMetadata | undefined, offsetUs: number): void => {

    const timestampUs = chunk.timestamp + offsetUs;

    describe("video", timestampUs, metadata?.decoderConfig?.description);
    send({ durationUs: chunk.duration ?? 0, key: (chunk.type === "key") ? 1 : 0, kind: SAMPLE_FRAME.kinds.videoSample, payload: chunkBytes(chunk), timestampUs });
  };

  return {

    placeVideoClock: (decision: VideoClockDecision): void => {

      if(videoOffsetUs !== null) {

        return;
      }

      videoOffsetUs = decision.offsetUs;
      send({ durationUs: 0, key: 0, kind: VIDEO_CLOCK_KINDS[decision.method], payload: new Uint8Array(0), timestampUs: decision.latencyUs });

      for(const { chunk, metadata } of held.splice(0)) {

        writeVideo(chunk, metadata, decision.offsetUs);
      }
    },

    sendAudio: (chunk: EncodedAudioChunk, metadata?: EncodedAudioChunkMetadata): void => {

      describe("audio", chunk.timestamp, metadata?.decoderConfig?.description);
      send({ durationUs: chunk.duration ?? 0, key: 0, kind: SAMPLE_FRAME.kinds.audioSample, payload: chunkBytes(chunk), timestampUs: chunk.timestamp });
    },

    sendAudioGap: (gapUs: number, filledUs: number): void => {

      send({ durationUs: filledUs, key: 0, kind: SAMPLE_FRAME.kinds.audioGap, payload: new Uint8Array(0), timestampUs: gapUs });
    },

    sendAudioPcm: (pcm: AudioPcm): void => {

      send({ durationUs: pcm.sampleRate, key: pcm.channels, kind: SAMPLE_FRAME.kinds.audioPcm, payload: pcm.samples, timestampUs: pcm.timestampUs });
    },

    sendStartSkew: (audioFirstMs: number, videoFirstMs: number): void => {

      send({ durationUs: 0, key: 0, kind: SAMPLE_FRAME.kinds.startSkew, payload: new Uint8Array(0),
        timestampUs: (audioFirstMs - videoFirstMs) * MICROSECONDS_PER_MILLISECOND });
    },

    sendVideo: (chunk: EncodedVideoChunk, metadata?: EncodedVideoChunkMetadata): void => {

      if(videoOffsetUs === null) {

        held.push({ chunk, metadata });

        return;
      }

      writeVideo(chunk, metadata, videoOffsetUs);
    },

    sendVideoGap: (gapUs: number): void => {

      send({ durationUs: 0, key: 0, kind: SAMPLE_FRAME.kinds.videoGap, payload: new Uint8Array(0), timestampUs: gapUs });
    },

    sendVideoRate: (configuredFps: number, deliveredFps: number): void => {

      send({ durationUs: deliveredFps, key: 0, kind: SAMPLE_FRAME.kinds.videoRate, payload: new Uint8Array(0), timestampUs: configuredFps });
    }
  };
}
