/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * platform.d.ts: The parts of Chrome's media platform the offscreen document's encoders use that TypeScript's DOM library does not declare.
 *
 * MediaStreamTrackProcessor turns a track into a readable stream of its frames or audio data, which is how the encoders read the tab's media, and the DOM library
 * leaves it out. The encoder configurations' HEVC and AAC members, the bitstream format blocks beside the avc and opus members the library does declare, are
 * merged into the library's own interfaces here. The file is a global declaration, held in the extension's compile by its tsconfig's include, and the encoder
 * suite at the capture module's root brings it into the host's program through its reference directive.
 */

/**
 * A track processor: the track's media as a readable stream, VideoFrame objects for a video track and AudioData objects for an audio track.
 */
declare class MediaStreamTrackProcessor<T extends AudioData | VideoFrame> {

  constructor(init: {

    // The queue, in video frames or audio buffers, past which the processor discards the oldest it holds.
    readonly maxBufferSize?: number;
    readonly track: MediaStreamTrack;
  });

  readonly readable: ReadableStream<T>;
}

/**
 * The HEVC bitstream format of an encoder's output. The hevc format carries the parameter sets in the decoder configuration's description, an hvcC record, rather
 * than in the bitstream.
 */
interface HevcEncoderConfig {

  format?: "annexb" | "hevc";
}

/**
 * The AAC bitstream format of an encoder's output. The aac format carries raw AAC frames with the AudioSpecificConfig in the decoder configuration's description.
 */
interface AacEncoderConfig {

  format?: "aac" | "adts";
}

interface VideoEncoderConfig {

  hevc?: HevcEncoderConfig;
}

interface AudioEncoderConfig {

  aac?: AacEncoderConfig;
}
