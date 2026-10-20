/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * frames.ts: The offscreen document's writer of sample frames, the binary messages a recording's socket carries to the host's muxer.
 *
 * The layout is the protocol's SampleFrameLayout, spelled here for this program and held to the protocol's literals by satisfies, so the writing cannot drift
 * from the host's reading without failing this program's compile. Every encoded chunk goes out as one message, and each track's decoder description goes out
 * once, ahead of the first chunk whose metadata carries it, because the host writes its init from the video and audio descriptions and reads no sample ahead
 * of its track's. A send is synchronous - the chunk's bytes are copied into the message as it is built - so the messages leave in the order the encoders
 * produced them, and a socket that has closed sends nothing.
 */
import type { SampleFrameLayout } from "../../protocol.ts";

// The layout the host reads, as this program spells it.
const SAMPLE_FRAME = {

  durationOffset: 12,
  headerLength: 20,
  keyOffset: 1,
  kindOffset: 0,
  kinds: { audioDescription: 4, audioGap: 6, audioSample: 2, startSkew: 5, videoDescription: 3, videoGap: 7, videoSample: 1 },
  payloadLengthOffset: 16,
  timestampOffset: 4
} as const satisfies SampleFrameLayout;

// Microseconds in a millisecond, the unit the document's clock reads in.
const MICROSECONDS_PER_MILLISECOND = 1000;

/**
 * One recording's frame writer.
 */
export interface SampleFrameWriter {

  // Sends one encoded audio chunk, after the audio description when the chunk's metadata carries the track's first.
  sendAudio(chunk: EncodedAudioChunk, metadata?: EncodedAudioChunkMetadata): void;

  // Sends one audio gap: the signed gap in microseconds, a buffer's capture timestamp less the one expected from its predecessor, carried in the frame's
  // timestamp field, and the microseconds of silence encoded ahead of that buffer, carried in its duration field.
  sendAudioGap(gapUs: number, filledUs: number): void;

  // Sends the start skew once: the audio track processor's first data less the video track processor's first frame, each read on the document's own clock in
  // milliseconds, carried in the frame's timestamp field in microseconds.
  sendStartSkew(audioFirstMs: number, videoFirstMs: number): void;

  // Sends one encoded video chunk, after the video description when the chunk's metadata carries the track's first.
  sendVideo(chunk: EncodedVideoChunk, metadata?: EncodedVideoChunkMetadata): void;

  // Sends one video gap: the pause in microseconds, a frame's capture timestamp less its predecessor's, carried in the frame's timestamp field.
  sendVideoGap(gapUs: number): void;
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
 * @param socket - The recording's socket.
 * @returns The writer.
 */
export function createSampleFrameWriter(socket: WebSocket): SampleFrameWriter {

  const described = { audio: false, video: false };

  // Builds one message - the header, then the payload - and sends it while the socket is open.
  const send = (frame: { durationUs: number; key: boolean; kind: number; payload: Uint8Array; timestampUs: number }): void => {

    if(socket.readyState !== WebSocket.OPEN) {

      return;
    }

    const message = new Uint8Array(SAMPLE_FRAME.headerLength + frame.payload.byteLength);
    const view = new DataView(message.buffer);

    view.setUint8(SAMPLE_FRAME.kindOffset, frame.kind);
    view.setUint8(SAMPLE_FRAME.keyOffset, frame.key ? 1 : 0);
    view.setBigInt64(SAMPLE_FRAME.timestampOffset, BigInt(Math.round(frame.timestampUs)));
    view.setUint32(SAMPLE_FRAME.durationOffset, Math.max(0, Math.round(frame.durationUs)));
    view.setUint32(SAMPLE_FRAME.payloadLengthOffset, frame.payload.byteLength);
    message.set(frame.payload, SAMPLE_FRAME.headerLength);
    socket.send(message);
  };

  // Sends a track's decoder description the first time a chunk's metadata carries one.
  const describe = (track: "audio" | "video", timestampUs: number, description: AllowSharedBufferSource | undefined): void => {

    if(described[track] || !description) {

      return;
    }

    described[track] = true;
    send({ durationUs: 0, key: false, kind: (track === "video") ? SAMPLE_FRAME.kinds.videoDescription : SAMPLE_FRAME.kinds.audioDescription,
      payload: descriptionBytes(description), timestampUs });
  };

  // Copies an encoded chunk's bytes out of the encoder.
  const chunkBytes = (chunk: EncodedAudioChunk | EncodedVideoChunk): Uint8Array => {

    const payload = new Uint8Array(chunk.byteLength);

    chunk.copyTo(payload);

    return payload;
  };

  return {

    sendAudio: (chunk: EncodedAudioChunk, metadata?: EncodedAudioChunkMetadata): void => {

      describe("audio", chunk.timestamp, metadata?.decoderConfig?.description);
      send({ durationUs: chunk.duration ?? 0, key: false, kind: SAMPLE_FRAME.kinds.audioSample, payload: chunkBytes(chunk), timestampUs: chunk.timestamp });
    },

    sendAudioGap: (gapUs: number, filledUs: number): void => {

      send({ durationUs: filledUs, key: false, kind: SAMPLE_FRAME.kinds.audioGap, payload: new Uint8Array(0), timestampUs: gapUs });
    },

    sendStartSkew: (audioFirstMs: number, videoFirstMs: number): void => {

      send({ durationUs: 0, key: false, kind: SAMPLE_FRAME.kinds.startSkew, payload: new Uint8Array(0),
        timestampUs: (audioFirstMs - videoFirstMs) * MICROSECONDS_PER_MILLISECOND });
    },

    sendVideo: (chunk: EncodedVideoChunk, metadata?: EncodedVideoChunkMetadata): void => {

      describe("video", chunk.timestamp, metadata?.decoderConfig?.description);
      send({ durationUs: chunk.duration ?? 0, key: chunk.type === "key", kind: SAMPLE_FRAME.kinds.videoSample, payload: chunkBytes(chunk),
        timestampUs: chunk.timestamp });
    },

    sendVideoGap: (gapUs: number): void => {

      send({ durationUs: 0, key: false, kind: SAMPLE_FRAME.kinds.videoGap, payload: new Uint8Array(0), timestampUs: gapUs });
    }
  };
}
