/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * muxer.ts: The capture muxer, a Transform from a recording's sample frames to the fragmented MP4 the segmenter reads: the init once the video and audio
 * decoder descriptions have arrived, then one fragment per group of pictures.
 *
 * Every track is written from one origin, the first video key's timestamp, which that key's group takes and every group after it inherits, so a fragment is
 * written with its origin in hand and every run converts from it. The recording worker has already placed the video's timestamps on the clock its audio
 * reads, so the video track opens at zero and the audio track at its distance from the key, and every comparison between the tracks reads their timestamps
 * directly. Audio captured before the first key is not written: under the host's clock reading that is whatever sound the capture delivered ahead of its first
 * picture, and under the arrival fallback up to the arrival skew bound of it, when the audio arrived first.
 *
 * A fragment spans from its opening video key to the next key. It emits once that closing key has arrived and an audio sample starting at or past the closing
 * key has arrived, so every audio sample of its span is known and the AAC encoder's delay never lands one in the wrong fragment. When the key after the closing
 * key arrives first, the audio track has stalled, and the fragment emits with every held audio sample but the last: that one has no successor yet and so no
 * duration, and it is carried into the next fragment that emits and written first in its audio traf, so every duration stays a gap and the audio decode time
 * stays continuous. The stall bound is what keeps the muxer from ever holding more than one interval of video past the fragment waiting on its audio once the
 * init is out, and the muxer logs nothing about it, the consumer's own silence detection being what reads a stalled audio track. At the recording's end every
 * held fragment emits with every held sample.
 *
 * The muxer refuses what it cannot write truthfully - a frame that does not read as one, uncompressed audio, a sample ahead of its track's description, a sample whose
 * timestamp is earlier than its predecessor's - by destroying the stream with an Error naming the fault, which emits error and no end. A repeated description is ignored
 * and the first is kept, because the init is written once and a second init mid-stream is something the segmenter cannot read, and a sample whose timestamp repeats its
 * predecessor's is dropped and the first kept, because it carries no new time, with its report saying whether its bytes copy the kept predecessor's, which tells a frame
 * the capture delivered twice from a second encode. The start-skew frame settles startSkewMs and the video clock frame, whichever its method, settles videoClock, so an
 * owner that attaches after the recording started still reads each, and the muxer itself stays free of any logger. An audio gap frame writes nothing to the readable side
 * and is emitted as AUDIO_GAP_EVENT with its AudioGap instead, a video gap frame likewise as VIDEO_GAP_EVENT with its VideoGap, a video rate frame as VIDEO_RATE_EVENT
 * with its VideoRate, and a dropped repeat as SAMPLE_REPEAT_EVENT with its SampleRepeat, each an event where the skew and the clock are promises because a recording can
 * meet any number of them and has one skew and one clock, so an owner reads those that arrive once its listener is attached. Each track's last sample frame is stamped on
 * the recording's clock where its kind is read, so an owner can tell how long each track has gone without a frame.
 */

import { SAMPLE_FRAME, readSampleFrame } from "./frames.ts";
import type { Sample, Track } from "./fragment.ts";
import { createTrack, writeFragment } from "./fragment.ts";
import { videoSampleEntryOf, writeInit } from "./init.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { SampleFrame } from "./frames.ts";
import { Transform } from "node:stream";
import type { TransformCallback } from "node:stream";
import type { VideoClockMethod } from "../protocol.ts";

// Microseconds in a millisecond, the unit startSkewMs, each AudioGap, each VideoGap and the VideoClock's latency answer in.
const MICROSECONDS_PER_MILLISECOND = 1000;

/**
 * One gap the recording worker's audio pump met in its buffers' capture timestamps, as an audio gap frame reports it, in milliseconds.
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

  // The dropped sample's timestamp in microseconds on the recording's one clock, which is its kept predecessor's too.
  readonly timestampUs: number;

  // The track the sample arrived on.
  readonly track: "audio" | "video";
}

// The event a muxer emits with a SampleRepeat for each sample a track drops as a repeat, the one spelling of its name for the muxer and every listener.
export const SAMPLE_REPEAT_EVENT = "sampleRepeat";

/**
 * One pause the recording worker's video pump met in its frames' capture timestamps, as a video gap frame reports it, in milliseconds.
 */
export interface VideoGap {

  // The pause: the arriving frame's capture timestamp less its predecessor's, longer than the bound past which the pump reports one.
  readonly gapMs: number;
}

// The event a muxer emits with a VideoGap for each video gap frame, the one spelling of its name for the muxer and every listener.
export const VIDEO_GAP_EVENT = "videoGap";

/**
 * The frame rate the recording worker's video encoder settled on for the rate the tab delivers, as a video rate frame reports it at the measurement's first
 * settlement and on each retune, in frames a second.
 */
export interface VideoRate {

  // The frame rate the encoder runs at: the rate it settled on, which a retune reconfigured it to or which it kept.
  readonly configuredFps: number;

  // The frame rate the tab delivered over the window that decided the report.
  readonly deliveredFps: number;
}

// The event a muxer emits with a VideoRate for each video rate frame, the one spelling of its name for the muxer and every listener.
export const VIDEO_RATE_EVENT = "videoRate";

/**
 * How the recording worker placed a recording's video timestamps on its own clock, as the video clock frame reports it, the latency in milliseconds.
 */
export interface VideoClock {

  // The first video frame's delivery latency the host's clock reading implied: its arrival less its capture time as the reading places it. Under the bridge it
  // is the latency the reading was believed by, and under the arrival fallback the implausible one that ruled the reading out.
  readonly latencyMs: number;

  // Whether the host's clock reading placed the video's timestamps or the tracks' arrival skew did.
  readonly method: VideoClockMethod;
}

/**
 * When each track's last sample frame arrived, as the recording clock's monotonic reading in milliseconds, or null for a track that has delivered none. The
 * stream's monitor compares each with its own monotonic reading of the same clock, so a step of the time of day reads no track as stopped or as arriving.
 */
export interface TrackArrivals {

  readonly audio: number | null;
  readonly video: number | null;
}

/**
 * What a muxer is constructed with: the recording's clock each track's sample arrival is stamped on, the codec string whose family picks the video sample entry,
 * the capture's surface the video track header and sample entry carry, and the mark the readable side buffers to. The audio bitrate the esds declares is the
 * audio description frame's, so the init states the rate the audio's encoder made, whichever encoder made it.
 */
export interface SampleMuxerOptions {

  readonly clock: Clock;
  readonly codec: string;
  readonly height: number;
  readonly highWaterMark: number;
  readonly width: number;
}

/**
 * The muxer: a Transform whose writable side takes one sample frame per write and whose readable side yields the fragmented MP4.
 */
export interface SampleMuxer extends Transform {

  // Answers when each track's last sample frame arrived, read at the call. A repeat the track dropped counts, because a frame arrived.
  readonly lastSampleArrivals: () => TrackArrivals;

  // Settles with the startup skew the recording worker measured on its own clock - its first read of the audio stream less its first read of the video stream,
  // in milliseconds - once the start-skew frame arrives. A recording that ends before sending it leaves the promise unsettled.
  readonly startSkewMs: Promise<number>;

  // Settles with the recording's video clock - the method the recording worker placed the video's timestamps on its own clock by, and the first frame's
  // delivery latency the host's clock reading implied, in milliseconds - once the video clock frame arrives. A recording that ends before sending it, one whose
  // first video frame never arrived, leaves the promise unsettled.
  readonly videoClock: Promise<VideoClock>;
}

// A group of pictures as emit reads it, closed or open: its video samples and the recording's origin, the first key's timestamp, which the first group takes
// and every group after it inherits.
interface GroupOfPictures {

  readonly originUs: number;
  readonly samples: readonly Sample[];
}

// A group of pictures whose closing key has arrived, waiting on the audio of its span, with the closing key's timestamp.
interface ClosedFragment extends GroupOfPictures {

  readonly closingUs: number;
}

// The group of pictures still open, whose video samples grow as its deltas arrive.
interface OpenFragment extends GroupOfPictures {

  readonly samples: Sample[];
}

/**
 * Creates a muxer for one recording.
 * @param options - The recording's clock, the codec string, the surface and the readable side's mark.
 * @returns The muxer.
 * @throws When the codec string names a family the muxer writes no sample entry for.
 */
export function createSampleMuxer(options: SampleMuxerOptions): SampleMuxer {

  const { clock, height, width } = options;
  const sampleEntry = videoSampleEntryOf(options.codec);
  const audio: Track = createTrack("audio");
  const video: Track = createTrack("video");
  const skew = Promise.withResolvers<number>();
  const videoClock = Promise.withResolvers<VideoClock>();

  // The audio samples not yet written, in order, and the groups of pictures closed and waiting on their audio, oldest first.
  const heldAudio: Sample[] = [];
  const closed: ClosedFragment[] = [];

  // When each track's last sample frame arrived, written as each one is read.
  const arrivals: { audio: number | null; video: number | null } = { audio: null, video: null };

  // The first audio description, kept with the bits per second its frame carried, and null until it arrives.
  let audioDescription: { bitsPerSecond: number; config: Buffer } | null = null;
  let ended = false;
  let initWritten = false;
  let open: OpenFragment | null = null;
  let sequence = 0;
  let videoDescription: Buffer | null = null;

  /* Writes one fragment from the group of pictures it is handed, closed or open, and the end of its span: the group's video samples, and the held audio samples
   * whose timestamp falls before the span's end, every run converting from the recording's origin the group carries. A held sample that has no successor yet
   * stays held, so it is written once its duration is known, unless the recording has ended and none ever will be. endUs is the closing key's timestamp for a
   * closed group, and null for the open group at the end, whose span runs without end.
   */
  const emit = (fragment: GroupOfPictures, endUs: number | null): void => {

    const { originUs, samples } = fragment;
    const spanAudio: Sample[] = [];

    // Audio captured before the origin is not written, so no audio decode time precedes the first picture. Each such sample is dropped from the front once it
    // has a successor held or the recording has ended, the held-last rule the gather below keeps, so a repeat of the last held sample still finds it to compare.
    for(let next = heldAudio[0]; next && (next.timestampUs < originUs) && ((heldAudio.length > 1) || ended); next = heldAudio[0]) {

      heldAudio.shift();
    }

    for(let next = heldAudio[0]; next && ((endUs === null) || (next.timestampUs < endUs)) && ((heldAudio.length > 1) || ended); next = heldAudio[0]) {

      spanAudio.push(next);
      heldAudio.shift();
    }

    sequence++;
    muxer.push(writeFragment({ audio: audio.run(spanAudio, heldAudio[0]?.timestampUs ?? null, originUs), sequence, video: video.run(samples, endUs, originUs) }));
  };

  // Emits every closed fragment whose audio is complete, oldest first: its span's audio has all arrived, the next key closed the fragment after it, or the
  // recording has ended. Nothing emits ahead of the init.
  const drain = (): void => {

    for(let front = closed[0]; front && initWritten; front = closed[0]) {

      const lastAudio = heldAudio.at(-1);

      if(!ended && (closed.length < 2) && (!lastAudio || (lastAudio.timestampUs < front.closingUs))) {

        return;
      }

      closed.shift();
      emit(front, front.closingUs);
    }
  };

  // Writes the init the moment the video and audio descriptions are in hand.
  const writeInitWhenReady = (): void => {

    if(initWritten || !audioDescription || !videoDescription) {

      return;
    }

    initWritten = true;
    muxer.push(writeInit({ audioBitsPerSecond: audioDescription.bitsPerSecond, audioDescription: audioDescription.config, height, sampleEntry, videoDescription,
      width }));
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

        audioDescription ??= { bitsPerSecond: frame.durationUs, config: Buffer.from(frame.payload) };
        writeInitWhenReady();

        break;
      }

      case SAMPLE_FRAME.kinds.audioGap: {

        const gap: AudioGap = { filledMs: frame.durationUs / MICROSECONDS_PER_MILLISECOND, gapMs: frame.timestampUs / MICROSECONDS_PER_MILLISECOND };

        muxer.emit(AUDIO_GAP_EVENT, gap);

        break;
      }

      // Uncompressed audio is the host's audio encoder's to encode, so a recording routes it there, and one reaching the muxer is a frame it cannot write.
      case SAMPLE_FRAME.kinds.audioPcm: {

        throw new Error("The recording sent uncompressed audio to the muxer, which writes encoded samples alone.");
      }

      case SAMPLE_FRAME.kinds.audioSample: {

        if(!audioDescription) {

          throw new Error("The recording sent an audio sample before its description.");
        }

        arrivals.audio = clock.monotonic();

        const placed = audio.place(frame);

        if(placed === "repeat") {

          reportRepeat("audio", frame, heldAudio.at(-1)?.payload);

          break;
        }

        heldAudio.push(placed);
        drain();

        break;
      }

      case SAMPLE_FRAME.kinds.startSkew: {

        skew.resolve(frame.timestampUs / MICROSECONDS_PER_MILLISECOND);

        break;
      }

      case SAMPLE_FRAME.kinds.videoClockArrival: {

        videoClock.resolve({ latencyMs: frame.timestampUs / MICROSECONDS_PER_MILLISECOND, method: "arrival" });

        break;
      }

      case SAMPLE_FRAME.kinds.videoClockBridge: {

        videoClock.resolve({ latencyMs: frame.timestampUs / MICROSECONDS_PER_MILLISECOND, method: "bridge" });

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

      case SAMPLE_FRAME.kinds.videoRate: {

        const rate: VideoRate = { configuredFps: frame.timestampUs, deliveredFps: frame.durationUs };

        muxer.emit(VIDEO_RATE_EVENT, rate);

        break;
      }

      case SAMPLE_FRAME.kinds.videoSample: {

        if(!videoDescription) {

          throw new Error("The recording sent a video sample before its description.");
        }

        arrivals.video = clock.monotonic();

        const placed = video.place(frame);

        if(placed === "repeat") {

          reportRepeat("video", frame, open?.samples.at(-1)?.payload);

          break;
        }

        // A key sample closes the open group of pictures and opens the next, so every fragment opens on a sync sample. The first key is the recording's origin
        // and every group after it inherits it, so a fragment is never written without one.
        if(placed.key) {

          if(open) {

            closed.push({ closingUs: placed.timestampUs, originUs: open.originUs, samples: open.samples });
          }

          open = { originUs: open ? open.originUs : placed.timestampUs, samples: [placed] };
          drain();

          break;
        }

        // A delta ahead of the first key is not written, because a fragment opens on a sync sample. The open group is the one record of whether that key has
        // arrived, so a delta joins the group when one is open and is dropped when none is.
        if(open) {

          open.samples.push(placed);
        }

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

  return Object.assign(muxer, { lastSampleArrivals: (): TrackArrivals => ({ ...arrivals }), startSkewMs: skew.promise, videoClock: videoClock.promise });
}
