/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * processor.d.ts: The track processor of Chrome's media platform, which the offscreen document constructs and TypeScript's DOM library does not declare.
 *
 * MediaStreamTrackProcessor turns a track into a readable stream of its frames or audio data, and the document alone constructs it, handing each stream it builds
 * to the recording worker that reads it. The DOM library leaves the processor out. The file is a global declaration the document's program holds through its
 * tsconfig's include, and no other program compiles it, because the worker library declares a processor of its own, one the platform does not expose to a
 * worker, and a second declaration would collide with it.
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
