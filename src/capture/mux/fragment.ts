/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fragment.ts: The capture muxer's tracks and fragments: each track's samples placed on the recording's one timeline, and one moof with its mdat written per
 * group of pictures.
 *
 * The tracks share one origin, the first video key, so the video track's first decode time reads zero and the audio track's first decode time is its distance
 * from that key. The tracks' timestamps can share an origin because they share a clock: the offscreen document places the video's timestamps on its own clock,
 * the clock the audio buffers read, before any crosses the socket. A video sample before the first key is not written, because a fragment has to open on a
 * sync sample, and the muxer writes no audio captured before that key. A timestamp converts from microseconds to the track's timescale by subtracting
 * the origin and then rounding to nearest, and a sample's duration is the difference between its converted start and its successor's, so a fragment's
 * durations sum exactly to the next fragment's decode time with no remainder carried. Only a track's last sample at the end of the recording has no successor;
 * it takes the duration its frame carried, or its predecessor's when the frame carried none.
 *
 * A sample whose timestamp is earlier than its predecessor's on the same track is refused here, where its bytes would be placed, because the segmenter offsets
 * every decode time by a constant and a decode time that went backward would be served as one. A sample whose timestamp repeats its predecessor's is dropped
 * rather than refused, because it carries no new time: its predecessor is kept, and its predecessor's duration is the gap to the next advancing start. A repeat
 * whose bytes copy its predecessor's loses nothing, and one whose bytes differ was a second encode the frames after it may have been predicted from until the
 * next key, a cost the host's log names so the two can be told apart in production.
 *
 * Every fragment carries a video traf and an audio traf, each a tfhd naming its track with the base at the moof, a version 1 tfdt and a trun carrying every
 * sample's duration, size and flags. A fragment whose span holds no audio sample still carries its audio traf, with a run of no samples at the audio track's next
 * decode time, so the consumer's audio counter stays exact and every fragment carries each track. A run of no samples ahead of the audio's first sample sits at
 * zero, and the audio's first sample then opens at its distance from the key, a forward jump with no sample in it.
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
 * One frame's sample: its timestamp on the recording's one clock and the duration its frame carried, each in microseconds, its key flag and its bytes.
 */
export interface Sample {

  readonly durationUs: number;
  readonly key: boolean;
  readonly payload: Buffer;
  readonly timestampUs: number;
}

/**
 * What a track answers for an arriving sample: the sample itself, placed on the track, or "repeat" for a sample whose timestamp equals its predecessor's,
 * which is dropped and does not move the predecessor.
 */
export type Placement = Sample | "repeat";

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
  place(sample: Sample): Placement;

  /**
   * Converts placed samples into one traf's run and moves the track's decode time past them.
   * @param samples - The samples, in order, empty for a fragment whose span holds none.
   * @param successorUs - The timestamp of the sample that follows the last of them on this track, or null when none ever will.
   * @param originUs - The recording's origin, the first video key's timestamp, which every time the run converts is measured from.
   * @returns The run.
   */
  run(samples: readonly Sample[], successorUs: number | null, originUs: number): TrackRun;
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
 * Creates one track. The video track's samples are flagged by their key flags and the muxer opens it on its first key sample, while every audio sample is a key
 * sample. Each run converts its times from the origin the muxer hands it, the recording's one origin for every track.
 * @param kind - The track, which also names it in a refusal's text.
 * @returns The track.
 */
export function createTrack(kind: "audio" | "video"): Track {

  const video = kind === "video";
  const timescale = video ? VIDEO_TRACK.timescale : AUDIO_TRACK.timescale;

  let lastDurationTicks = 0;
  let lastTimestampUs: number | null = null;
  let nextDecodeTicks = 0;

  const place = (sample: Sample): Placement => {

    if((lastTimestampUs !== null) && (sample.timestampUs < lastTimestampUs)) {

      throw new Error("The recording's " + kind + " sample at " + String(sample.timestampUs) + " microseconds does not follow its predecessor at " +
        String(lastTimestampUs) + " microseconds.");
    }

    // A repeat is answered ahead of the muxer's key gate, so it never opens the video track and the kept predecessor stays the one compared.
    if(sample.timestampUs === lastTimestampUs) {

      return "repeat";
    }

    lastTimestampUs = sample.timestampUs;

    return sample;
  };

  const run = (samples: readonly Sample[], successorUs: number | null, originUs: number): TrackRun => {

    const [first] = samples;
    const baseTicks = first ? toTicks(first.timestampUs - originUs, timescale) : nextDecodeTicks;
    const entries: { durationTicks: number; flags: number; payload: Buffer }[] = [];

    for(const [ index, sample ] of samples.entries()) {

      const startTicks = toTicks(sample.timestampUs - originUs, timescale);
      const nextUs = samples[index + 1]?.timestampUs ?? successorUs;

      // Every duration but the last sample's at the recording's end is the gap to the next start, so a run's durations sum exactly to the next run's decode time.
      let durationTicks = lastDurationTicks;

      if(nextUs !== null) {

        durationTicks = toTicks(nextUs - originUs, timescale) - startTicks;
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
