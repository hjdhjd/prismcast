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
 * is earlier than its predecessor's - by destroying the stream with an Error naming the fault, which emits error and no end. A repeated description is ignored
 * and the first is kept, because the init is written once and a second init mid-stream is something the segmenter cannot read, and a sample whose timestamp
 * repeats its predecessor's is dropped and the first kept, because it carries no new time, with its report saying whether its bytes copy the kept predecessor's,
 * which tells a frame the capture delivered twice from a second encode. The start-skew frame settles startSkewMs, so an owner that attaches
 * after the recording started still reads it, and the muxer itself stays free of any logger. An audio gap frame writes nothing to the readable side and is
 * emitted as AUDIO_GAP_EVENT with its AudioGap instead, a video gap frame likewise as VIDEO_GAP_EVENT with its VideoGap, and a dropped repeat as
 * SAMPLE_REPEAT_EVENT with its SampleRepeat, each an event where the skew is a promise because a recording can meet any number of them and has one skew, so an
 * owner reads those that arrive once its listener is attached.
 */
import { SAMPLE_FRAME, readSampleFrame } from "./frames.ts";
import type { TimelineSample, Track } from "./fragment.ts";
import { createTrack, writeFragment } from "./fragment.ts";
import { videoSampleEntryOf, writeInit } from "./init.ts";
import type { SampleFrame } from "./frames.ts";
import { Transform } from "node:stream";
import type { TransformCallback } from "node:stream";

// Microseconds in a millisecond, the unit startSkewMs, each AudioGap and each VideoGap answer in.
const MICROSECONDS_PER_MILLISECOND = 1000;

/**
 * One gap the offscreen document's audio pump met in its buffers' capture timestamps, as an audio gap frame reports it, in milliseconds.
 */
export interface AudioGap {

  // The silence the pump inserted ahead of the buffer that followed the gap, 0 when it inserted none.
  readonly filledMs: number;

  // The signed gap: the arriving buffer's capture timestamp less the one expected from its predecessor, positive when audio went missing between them.
  readonly gapMs: number;
}

// The event a muxer emits with an AudioGap for each audio gap frame, the one spelling of its name for the muxer and every listener.
export const AUDIO_GAP_EVENT = "audioGap";

/**
 * What a dropped repeat's bytes are beside its kept predecessor's: "copy" when they are equal, a frame the capture delivered twice; "encode" when they differ, a
 * second encode the frames after it may have been predicted from until the next key; and "unread" when no predecessor is held to compare, a repeat ahead of the
 * first video key.
 */
export type RepeatBytes = "copy" | "encode" | "unread";

/**
 * One sample a track dropped because its timestamp repeated its predecessor's, as the muxer reports it.
 */
export interface SampleRepeat {

  // Whether the dropped sample's bytes copy its kept predecessor's, differ from them, or went uncompared for want of a held predecessor.
  readonly bytes: RepeatBytes;

  // The dropped sample's timestamp in microseconds on its encoder's clock, which is its kept predecessor's too.
  readonly timestampUs: number;

  // The track the sample arrived on.
  readonly track: "audio" | "video";
}

// The event a muxer emits with a SampleRepeat for each sample a track drops as a repeat, the one spelling of its name for the muxer and every listener.
export const SAMPLE_REPEAT_EVENT = "sampleRepeat";

/**
 * One pause the offscreen document's video pump met in its frames' capture timestamps, as a video gap frame reports it, in milliseconds.
 */
export interface VideoGap {

  // The pause: the arriving frame's capture timestamp less its predecessor's, longer than the bound past which the pump reports one.
  readonly gapMs: number;
}

// The event a muxer emits with a VideoGap for each video gap frame, the one spelling of its name for the muxer and every listener.
export const VIDEO_GAP_EVENT = "videoGap";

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

  /* Reports a sample its track dropped as a repeat of its predecessor's timestamp, for the audio and the video case alike, its bytes compared with kept, the
   * payload of the predecessor the muxer still holds: the last held audio sample, which the emit loop keeps while the recording runs, or the open group's last
   * video sample, the last one placed because a key reopens the group with itself. No group is open ahead of the first video key, so a repeat there goes
   * unread. Buffer.equals reads each payload where it lies and only a repeat reaches it, so every other sample's path copies and compares nothing.
   */
  const reportRepeat = (track: SampleRepeat["track"], frame: SampleFrame, kept: Buffer | undefined): void => {

    let bytes: RepeatBytes = "unread";

    if(kept) {

      bytes = frame.payload.equals(kept) ? "copy" : "encode";
    }

    const repeat: SampleRepeat = { bytes, timestampUs: frame.timestampUs, track };

    muxer.emit(SAMPLE_REPEAT_EVENT, repeat);
  };

  // Handles one frame by its kind.
  const accept = (frame: SampleFrame): void => {

    switch(frame.kind) {

      case SAMPLE_FRAME.kinds.audioDescription: {

        audioDescription ??= Buffer.from(frame.payload);
        writeInitWhenReady();

        break;
      }

      case SAMPLE_FRAME.kinds.audioGap: {

        const gap: AudioGap = { filledMs: frame.durationUs / MICROSECONDS_PER_MILLISECOND, gapMs: frame.timestampUs / MICROSECONDS_PER_MILLISECOND };

        muxer.emit(AUDIO_GAP_EVENT, gap);

        break;
      }

      case SAMPLE_FRAME.kinds.audioSample: {

        if(!audioDescription) {

          throw new Error("The recording sent an audio sample before its description.");
        }

        const placed = audio.place(frame);

        if(placed === "repeat") {

          reportRepeat("audio", frame, heldAudio.at(-1)?.payload);

          break;
        }

        if(placed !== "beforeKey") {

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

      case SAMPLE_FRAME.kinds.videoGap: {

        const gap: VideoGap = { gapMs: frame.timestampUs / MICROSECONDS_PER_MILLISECOND };

        muxer.emit(VIDEO_GAP_EVENT, gap);

        break;
      }

      case SAMPLE_FRAME.kinds.videoSample: {

        if(!videoDescription) {

          throw new Error("The recording sent a video sample before its description.");
        }

        const placed = video.place(frame);

        if(placed === "repeat") {

          reportRepeat("video", frame, open?.at(-1)?.payload);

          break;
        }

        if(placed === "beforeKey") {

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

      // Every kind the table names has its case above, so the compiler holds the table and this switch together: a kind the table gains with no case here fails
      // the compile, and readSampleFrame refuses any other byte before it arrives.
      default: {

        const unhandled: never = frame.kind;

        throw new Error("The recording sent a sample frame of kind " + String(unhandled) + ", which the muxer has no case for.");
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
