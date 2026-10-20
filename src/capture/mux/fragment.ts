/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fragment.ts: The capture muxer's tracks and fragments: each track's samples placed on a timeline of its own, and one moof with its mdat written per group of
 * pictures.
 *
 * Each track is rebased to its own first sample, so each track's first decode time reads zero. A single origin for the video and audio tracks would not do:
 * the video encoder stamps its chunks on the capture clock and the audio encoder on a clock of the stream's own, so their timestamps share no zero. The video
 * track's origin is its first key sample, and a video sample before it is not written, because a fragment has to open on a sync sample. A timestamp converts
 * from microseconds to the track's timescale by rounding to nearest, and a sample's duration is the difference between its converted start and its
 * successor's, so a fragment's durations sum exactly to the next fragment's decode time with no remainder carried. Only a track's last sample at the end of the
 * recording has no successor; it takes the duration its frame carried, or its predecessor's when the frame carried none.
 *
 * A sample whose timestamp is earlier than its predecessor's on the same track is refused here, where its bytes would be placed, because the segmenter offsets
 * every decode time by a constant and a decode time that went backward would be served as one. A sample whose timestamp repeats its predecessor's is dropped
 * rather than refused, because it carries no new time: its predecessor is kept, and its predecessor's duration is the gap to the next advancing start. A repeat
 * whose bytes copy its predecessor's loses nothing, and one whose bytes differ was a second encode the frames after it may have been predicted from until the
 * next key, a cost the host's log names so the two can be told apart in production.
 *
 * Every fragment carries a video traf and an audio traf, each a tfhd naming its track with the base at the moof, a version 1 tfdt and a trun carrying every
 * sample's duration, size and flags. A fragment whose span holds no audio sample still carries its audio traf, with a run of no samples at the audio track's next
 * decode time, so the consumer's audio counter stays exact and every fragment carries each track.
 */
import { AUDIO_TRACK, VIDEO_TRACK } from "./init.ts";
import { BOX_HEADER_LENGTH, box, fullBox, i32, u32, u64 } from "./boxes.ts";

// The sample flags a trun carries: a key sample depends on no other, and a delta sample depends on others and is no sync sample. Every audio sample is a key
// sample.
const KEY_SAMPLE_FLAGS = 0x02000000;
const DELTA_SAMPLE_FLAGS = 0x01010000;

// The tfhd flags, default-base-is-moof alone, so every data offset counts from the moof's first byte; the tfdt version, whose 64-bit decode time never wraps;
// and the trun flags: data offset, sample duration, sample size and sample flags present.
const TFHD_FLAGS = 0x020000;
const TFDT_VERSION = 1;
const TRUN_FLAGS = 0x000001 | 0x000100 | 0x000200 | 0x000400;

// Microseconds in a second, the unit every frame's times arrive in.
const MICROSECONDS_PER_SECOND = 1000000;

/**
 * One frame's sample as it arrives: its times in microseconds on the encoder's clock, its key flag and its bytes.
 */
export interface ArrivingSample {

  readonly durationUs: number;
  readonly key: boolean;
  readonly payload: Buffer;
  readonly timestampUs: number;
}

/**
 * A sample placed on its track's timeline: its start rebased to the track's origin and the duration its frame carried, each in microseconds, its key flag and
 * its bytes.
 */
export interface TimelineSample {

  readonly durationUs: number;
  readonly key: boolean;
  readonly payload: Buffer;
  readonly startUs: number;
}

/**
 * What a track answers for an arriving sample: the sample placed on its timeline, "beforeKey" for a video sample ahead of the track's first key sample, which is
 * not written, or "repeat" for a sample whose timestamp equals its predecessor's, which is dropped and does not move the predecessor.
 */
export type Placement = TimelineSample | "beforeKey" | "repeat";

/**
 * One traf's contents: the decode time its tfdt carries and its samples' durations, flags and bytes, in the track's timescale.
 */
export interface TrackRun {

  readonly baseTicks: number;
  readonly samples: readonly { readonly durationTicks: number; readonly flags: number; readonly payload: Buffer }[];
}

/**
 * One track of the recording.
 */
export interface Track {

  /**
   * Places an arriving sample on the track's timeline.
   * @param sample - The sample.
   * @returns The sample's placement.
   * @throws When the sample's timestamp is earlier than its predecessor's.
   */
  place(sample: ArrivingSample): Placement;

  /**
   * Converts placed samples into one traf's run and moves the track's decode time past them.
   * @param samples - The samples, in order, empty for a fragment whose span holds none.
   * @param successorUs - The rebased start of the sample that follows the last of them on this track, or null when none ever will.
   * @returns The run.
   */
  run(samples: readonly TimelineSample[], successorUs: number | null): TrackRun;
}

/**
 * Converts a time in microseconds to a timescale's units, rounded to nearest.
 * @param microseconds - The time.
 * @param timescale - The units per second.
 * @returns The time in the timescale's units.
 */
function toTicks(microseconds: number, timescale: number): number {

  return Math.round((microseconds * timescale) / MICROSECONDS_PER_SECOND);
}

/**
 * Creates one track's timeline. The video track's origin is its first key sample and its samples are flagged by their key flags; the audio track's origin is
 * its first sample and every audio sample is a key sample.
 * @param kind - The track, which also names it in a refusal's text.
 * @returns The track.
 */
export function createTrack(kind: "audio" | "video"): Track {

  const video = kind === "video";
  const timescale = video ? VIDEO_TRACK.timescale : AUDIO_TRACK.timescale;

  let lastDurationTicks = 0;
  let lastTimestampUs: number | null = null;
  let nextDecodeTicks = 0;
  let originUs: number | null = null;

  const place = (sample: ArrivingSample): Placement => {

    if((lastTimestampUs !== null) && (sample.timestampUs < lastTimestampUs)) {

      throw new Error("The recording's " + kind + " sample at " + String(sample.timestampUs) + " microseconds does not follow its predecessor at " +
        String(lastTimestampUs) + " microseconds.");
    }

    // A repeat is answered ahead of the origin and the rebase, so it never opens the video track's timeline and the kept predecessor stays the one compared.
    if(sample.timestampUs === lastTimestampUs) {

      return "repeat";
    }

    lastTimestampUs = sample.timestampUs;

    if(originUs === null) {

      if(video && !sample.key) {

        return "beforeKey";
      }

      originUs = sample.timestampUs;
    }

    return { durationUs: sample.durationUs, key: sample.key, payload: sample.payload, startUs: sample.timestampUs - originUs };
  };

  const run = (samples: readonly TimelineSample[], successorUs: number | null): TrackRun => {

    const baseTicks = (samples.length > 0) ? toTicks(samples[0]?.startUs ?? 0, timescale) : nextDecodeTicks;
    const entries: { durationTicks: number; flags: number; payload: Buffer }[] = [];

    for(const [ index, sample ] of samples.entries()) {

      const startTicks = toTicks(sample.startUs, timescale);
      const nextUs = samples[index + 1]?.startUs ?? successorUs;

      // Every duration but the last sample's at the recording's end is the gap to the next start, so a run's durations sum exactly to the next run's decode time.
      let durationTicks = lastDurationTicks;

      if(nextUs !== null) {

        durationTicks = toTicks(nextUs, timescale) - startTicks;
      } else if(sample.durationUs > 0) {

        durationTicks = toTicks(sample.durationUs, timescale);
      }

      lastDurationTicks = durationTicks;
      nextDecodeTicks = startTicks + durationTicks;
      entries.push({ durationTicks, flags: (sample.key || !video) ? KEY_SAMPLE_FLAGS : DELTA_SAMPLE_FLAGS, payload: sample.payload });
    }

    return { baseTicks, samples: entries };
  };

  return { place, run };
}

/**
 * Writes one traf.
 * @param trackId - The track's id.
 * @param run - The track's run.
 * @param dataOffset - The offset from the moof's first byte to the run's first sample in the mdat.
 * @returns The traf.
 */
function traf(trackId: number, run: TrackRun, dataOffset: number): Buffer {

  return box("traf",
    fullBox("tfhd", 0, TFHD_FLAGS, u32(trackId)),
    fullBox("tfdt", TFDT_VERSION, 0, u64(run.baseTicks)),
    fullBox("trun", 0, TRUN_FLAGS, u32(run.samples.length), i32(dataOffset),
      ...run.samples.map((sample) => Buffer.concat([ u32(sample.durationTicks), u32(sample.payload.length), u32(sample.flags) ]))));
}

/**
 * Writes one fragment: a moof holding the video traf and the audio traf, then the mdat holding the video samples' bytes and then the audio samples'.
 * @param fragment - The fragment's sequence number, counted from 1, and its video and audio runs.
 * @param fragment.audio - The audio run.
 * @param fragment.sequence - The mfhd's sequence number.
 * @param fragment.video - The video run.
 * @returns The moof followed by its mdat.
 */
export function writeFragment(fragment: { audio: TrackRun; sequence: number; video: TrackRun }): Buffer {

  const videoBytes = fragment.video.samples.reduce((total, sample) => total + sample.payload.length, 0);

  // The data offsets count from the moof's first byte past the moof and the mdat's header, and the moof's size does not depend on the offsets' values, so one
  // pass measures it and the second writes it with the offsets in place. An empty audio run's offset is the mdat payload's end.
  const moof = (moofLength: number): Buffer => box("moof", fullBox("mfhd", 0, 0, u32(fragment.sequence)),
    traf(VIDEO_TRACK.id, fragment.video, moofLength + BOX_HEADER_LENGTH), traf(AUDIO_TRACK.id, fragment.audio, moofLength + BOX_HEADER_LENGTH + videoBytes));

  return Buffer.concat([ moof(moof(0).length), box("mdat", ...fragment.video.samples.map((sample) => sample.payload),
    ...fragment.audio.samples.map((sample) => sample.payload)) ]);
}
