/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * muxer.ts: The capture muxer, a Transform from a recording's sample frames to the fragmented MP4 the segmenter reads: the init once the video and audio
 * decoder descriptions have arrived, then one fragment per group of pictures.
 *
 * A fragment spans from its opening video key to the next key. It emits once that closing key has arrived and an audio sample starting at or past the closing
 * key has arrived, so every audio sample of its span is known and the AAC encoder's delay never lands one in the wrong fragment. When the key after the closing
 * key arrives first, the audio track has stalled, and the fragment emits with every held audio sample but the last: that one has no successor yet and so no
 * duration, and it is carried into the next fragment that emits and written first in its audio traf, so every duration stays a gap and the audio decode time
 * stays continuous. The stall bound is what keeps the muxer from ever holding more than one interval of video past the fragment waiting on its audio once the
 * init is out, and the muxer logs nothing about it, the consumer's own silence detection being what reads a stalled audio track. At the recording's end every
 * held fragment emits with every held sample.
 *
 * The muxer refuses what it cannot write truthfully - a frame that does not read as one, a sample ahead of its track's description, a sample whose timestamp
 * does not follow its predecessor's - by destroying the stream with an Error naming the fault, which emits error and no end. A repeated description is ignored
 * and the first is kept, because the init is written once and a second init mid-stream is something the segmenter cannot read. The start-skew frame settles
 * startSkewMs, so an owner that attaches after the recording started still reads it, and the muxer itself stays free of any logger.
 */
import { SAMPLE_FRAME, readSampleFrame } from "./frames.ts";
import type { TimelineSample, Track } from "./fragment.ts";
import { createTrack, writeFragment } from "./fragment.ts";
import { videoSampleEntryOf, writeInit } from "./init.ts";
import type { SampleFrame } from "./frames.ts";
import { Transform } from "node:stream";
import type { TransformCallback } from "node:stream";

// Microseconds in a millisecond, the unit startSkewMs answers in.
const MICROSECONDS_PER_MILLISECOND = 1000;

/**
 * What a muxer is constructed with: the audio bitrate the esds declares, the codec string whose family picks the video sample entry, the capture's surface the
 * video track header and sample entry carry, and the mark the readable side buffers to.
 */
export interface SampleMuxerOptions {

  readonly audioBitsPerSecond: number;
  readonly codec: string;
  readonly height: number;
  readonly highWaterMark: number;
  readonly width: number;
}

/**
 * The muxer: a Transform whose writable side takes one sample frame per write and whose readable side yields the fragmented MP4.
 */
export interface SampleMuxer extends Transform {

  // Settles with the startup skew the offscreen document measured on its own clock - the audio track's first data less the video track's first frame, in
  // milliseconds - once the start-skew frame arrives. A recording that ends before sending it leaves the promise unsettled.
  readonly startSkewMs: Promise<number>;
}

// A group of pictures whose closing key has arrived, waiting on the audio of its span: its video samples and the closing key's rebased start.
interface ClosedFragment {

  readonly closingUs: number;
  readonly samples: readonly TimelineSample[];
}

/**
 * Creates a muxer for one recording.
 * @param options - The audio bitrate, the codec string, the surface and the readable side's mark.
 * @returns The muxer.
 * @throws When the codec string names a family the muxer writes no sample entry for.
 */
export function createSampleMuxer(options: SampleMuxerOptions): SampleMuxer {

  const { audioBitsPerSecond, height, width } = options;
  const sampleEntry = videoSampleEntryOf(options.codec);
  const audio: Track = createTrack("audio");
  const video: Track = createTrack("video");
  const skew = Promise.withResolvers<number>();

  // The audio samples not yet written, in order, and the groups of pictures closed and waiting on their audio, oldest first.
  const heldAudio: TimelineSample[] = [];
  const closed: ClosedFragment[] = [];

  let audioDescription: Buffer | null = null;
  let ended = false;
  let initWritten = false;
  let open: TimelineSample[] | null = null;
  let sequence = 0;
  let videoDescription: Buffer | null = null;

  /* Writes one fragment: its video samples, and the held audio samples whose start falls before the span's end. A held sample that has no successor yet stays
   * held, so it is written once its duration is known, unless the recording has ended and none ever will be. endUs is null for the open fragment at the end,
   * whose span runs without end.
   */
  const emit = (samples: readonly TimelineSample[], endUs: number | null): void => {

    const spanAudio: TimelineSample[] = [];

    for(let next = heldAudio[0]; next && ((endUs === null) || (next.startUs < endUs)) && ((heldAudio.length > 1) || ended); next = heldAudio[0]) {

      spanAudio.push(next);
      heldAudio.shift();
    }

    sequence++;
    muxer.push(writeFragment({ audio: audio.run(spanAudio, heldAudio[0]?.startUs ?? null), sequence, video: video.run(samples, endUs) }));
  };

  // Emits every closed fragment whose audio is complete, oldest first: its span's audio has all arrived, the next key closed the fragment after it, or the
  // recording has ended. Nothing emits ahead of the init.
  const drain = (): void => {

    for(let front = closed[0]; front && initWritten; front = closed[0]) {

      const lastAudio = heldAudio.at(-1);

      if(!ended && (closed.length < 2) && (!lastAudio || (lastAudio.startUs < front.closingUs))) {

        return;
      }

      closed.shift();
      emit(front.samples, front.closingUs);
    }
  };

  // Writes the init the moment the video and audio descriptions are in hand.
  const writeInitWhenReady = (): void => {

    if(initWritten || !audioDescription || !videoDescription) {

      return;
    }

    initWritten = true;
    muxer.push(writeInit({ audioBitsPerSecond, audioDescription, height, sampleEntry, videoDescription, width }));
    drain();
  };

  // Handles one frame by its kind.
  const accept = (frame: SampleFrame): void => {

    switch(frame.kind) {

      case SAMPLE_FRAME.kinds.audioDescription: {

        audioDescription ??= Buffer.from(frame.payload);
        writeInitWhenReady();

        break;
      }

      case SAMPLE_FRAME.kinds.audioSample: {

        if(!audioDescription) {

          throw new Error("The recording sent an audio sample before its description.");
        }

        const placed = audio.place(frame);

        if(placed) {

          heldAudio.push(placed);
          drain();
        }

        break;
      }

      case SAMPLE_FRAME.kinds.startSkew: {

        skew.resolve(frame.timestampUs / MICROSECONDS_PER_MILLISECOND);

        break;
      }

      case SAMPLE_FRAME.kinds.videoDescription: {

        videoDescription ??= Buffer.from(frame.payload);
        writeInitWhenReady();

        break;
      }

      case SAMPLE_FRAME.kinds.videoSample: {

        if(!videoDescription) {

          throw new Error("The recording sent a video sample before its description.");
        }

        const placed = video.place(frame);

        if(!placed) {

          break;
        }

        // A key sample closes the open group of pictures and opens the next, so every fragment opens on a sync sample.
        if(placed.key) {

          if(open) {

            closed.push({ closingUs: placed.startUs, samples: open });
          }

          open = [placed];
          drain();

          break;
        }

        open?.push(placed);

        break;
      }
    }
  };

  const muxer = new Transform({

    flush: (callback: TransformCallback): void => {

      try {

        ended = true;
        drain();

        if(open && initWritten) {

          emit(open, null);
          open = null;
        }

        callback();
      } catch(error) {

        callback(error instanceof Error ? error : new Error(String(error)));
      }
    },
    readableHighWaterMark: options.highWaterMark,
    transform: (chunk: unknown, _encoding: BufferEncoding, callback: TransformCallback): void => {

      try {

        accept(readSampleFrame(chunk));
        callback();
      } catch(error) {

        callback(error instanceof Error ? error : new Error(String(error)));
      }
    },
    writableObjectMode: true
  });

  return Object.assign(muxer, { startSkewMs: skew.promise });
}
