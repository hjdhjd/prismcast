/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * muxer.test.ts: Unit tests for the capture muxer: a recording's sample frames in, the fragmented MP4 the segmenter reads out. The rows feed synthetic frames
 * and read the output with the suites' own box walker, asserting the consumer's contract - the init once and ahead of every fragment, every box at its exact
 * size, each moof followed by its own mdat and opening on a video sync sample with both trafs, each traf's tfhd, version 1 tfdt and trun in that order, decode
 * times monotonic on each track from the shared origin, every duration in the trun and each time rounded to the nearest unit, and the init's bitrate and
 * surface fields - and each streaming choice the muxer makes: the emit trigger waiting for the audio past the closing key, the stall bound and the carried
 * audio sample, the empty audio traf, both tracks written from the first video key with nothing captured ahead of it, nothing ahead of the init, the end's
 * flush, the start skew, the video clock, the audio gap's event, the video gap's event, the video rate's event, the repeated sample's drop and its event, each
 * track's last arrival, and the refusals.
 *
 * Every frame's time but the rounding row's is chosen so its conversion is exact: video every 20 ms is 1800 units of the 90 kHz video timescale, audio every
 * 20 ms is 960 units of the 48 kHz audio timescale, and the 13 ms distance between the tracks is 624 audio units. The tracks' timestamps are on the
 * recording's one clock, as the recording worker sends them: the video's first key sits at FIRST_KEY_US, and the audio's first sample at the key for every
 * row that does not read the distance between the tracks and AUDIO_DISTANCE_US after it for the rows that do.
 */

import { AUDIO_DESCRIPTION, FRAME_KIND, VIDEO_DESCRIPTION, audioFrame, boxAt, childBox, descriptionFrames, makeSampleFrame, readTraf, videoFrame,
  walkBoxes } from "./mux.helpers.ts";
import { AUDIO_GAP_EVENT, SAMPLE_REPEAT_EVENT, VIDEO_GAP_EVENT, VIDEO_RATE_EVENT, createSampleMuxer } from "./muxer.ts";
import type { AudioGap, SampleRepeat, VideoGap, VideoRate } from "./muxer.ts";
import type { WalkedBox, WalkedTraf } from "./mux.helpers.ts";
import { describe, test } from "node:test";
import type { Clock } from "homebridge-plugin-utils";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";

// The video's first key on the recording's one clock, the origin every track is written from, and the distance after it the audio opens at in the rows that
// read the distance between the tracks.
const FIRST_KEY_US = 4531000;
const AUDIO_DISTANCE_US = 13000;

// The spacing of every synthetic frame, and its conversions to each timescale.
const STEP_US = 20000;
const VIDEO_STEP_TICKS = 1800;
const AUDIO_STEP_TICKS = 960;

// The keyframe interval the synthetic recordings run at.
const SECOND_US = 1000000;

// The sample flags the trun carries.
const KEY_FLAGS = 0x02000000;
const DELTA_FLAGS = 0x01010000;

// The audio bitrate the esds row's audio description carries, other than the one every other row's description carries, so the esds reads the frame's rate.
const DESCRIBED_BITS_PER_SECOND = 96000;

/**
 * One fragment as the walker reads it.
 */
interface ReadFragment {

  readonly audio: WalkedTraf;
  readonly mdat: WalkedBox;
  readonly moof: WalkedBox;
  readonly sequence: number;
  readonly video: WalkedTraf;
}

/**
 * A muxer driven a frame batch at a time, with everything it has written so far.
 */
interface Driver {

  readonly errors: Error[];
  readonly muxer: ReturnType<typeof createSampleMuxer>;
  end(): Promise<void>;
  output(): Buffer;
  write(...frames: Buffer[]): Promise<void>;
}

/**
 * Creates a muxer with a recorder of its output and its errors.
 * @param codec - The codec string.
 * @param clock - The recording's clock, each track's arrival stamped on it. Defaults to a virtual clock no row but the stamps' advances.
 * @returns The driver.
 */
function createDriver(codec = "avc1.64002A", clock: Clock = new TestClock()): Driver {

  const muxer = createSampleMuxer({ clock, codec, height: 720, highWaterMark: 8 * 1024 * 1024, width: 1280 });
  const chunks: Buffer[] = [];
  const errors: Error[] = [];
  const finished = Promise.withResolvers<undefined>();

  muxer.on("data", (chunk: Buffer) => { chunks.push(chunk); });
  muxer.on("end", () => { finished.resolve(undefined); });
  muxer.on("error", (error: Error) => {

    errors.push(error);
    finished.resolve(undefined);
  });

  return {

    end: async (): Promise<void> => {

      if(!muxer.destroyed) {

        muxer.end();
      }

      await finished.promise;
    },
    errors,
    muxer,
    output: (): Buffer => Buffer.concat(chunks),
    write: async (...frames: Buffer[]): Promise<void> => {

      for(const frame of frames) {

        if(!muxer.destroyed) {

          muxer.write(frame);
        }
      }

      await immediate();
      await immediate();
    }
  };
}

/**
 * Builds the frames of a recording: the two descriptions, then a video frame and an audio frame every step, time from the first key up to but not including the
 * end, video keys every second.
 * @param options - The recording's span and its tracks' spans.
 * @param options.audioDistanceUs - How far after the first key the audio opens. Defaults to 0, the audio's first sample at the key.
 * @param options.audioUntilUs - The time past the first key the audio stops at. Defaults to the end.
 * @param options.endUs - The time past the first key the recording runs to.
 * @returns The frames, in send order.
 */
function recording({ audioDistanceUs = 0, audioUntilUs, endUs }: { audioDistanceUs?: number; audioUntilUs?: number; endUs: number }): Buffer[] {

  const frames = descriptionFrames();

  for(let at = 0; at < endUs; at += STEP_US) {

    frames.push(videoFrame(FIRST_KEY_US + at, (at % SECOND_US) === 0, STEP_US));

    if(at < (audioUntilUs ?? endUs)) {

      frames.push(audioFrame(FIRST_KEY_US + audioDistanceUs + at, STEP_US));
    }
  }

  return frames;
}

/**
 * Reads the output's fragments, after the init.
 * @param output - The muxer's output.
 * @returns The fragments, in order.
 */
function fragmentsOf(output: Buffer): ReadFragment[] {

  const boxes = walkBoxes(output);
  const fragments: ReadFragment[] = [];

  for(const [ index, moof ] of boxes.entries()) {

    if(moof.type !== "moof") {

      continue;
    }

    const trafs = walkBoxes(moof.body).filter((child) => child.type === "traf").map(readTraf);
    const mdat = boxes[index + 1];

    assert.ok(mdat?.type === "mdat", "every moof is followed at once by its own mdat");
    assert.equal(trafs.length, 2, "every moof carries both trafs");

    const [ video, audio ] = trafs;

    assert.ok(video && audio);
    fragments.push({ audio, mdat, moof, sequence: childBox(moof.body, "mfhd").body.readUInt32BE(4), video });
  }

  return fragments;
}

/**
 * Sums a run's durations.
 * @param traf - The traf.
 * @returns The sum, in the track's units.
 */
function durationOf(traf: WalkedTraf): bigint {

  return traf.samples.reduce((total, sample) => total + BigInt(sample.duration), 0n);
}

describe("createSampleMuxer - the consumer's contract", () => {

  test("writes the init once, ahead of every fragment, every box at its exact size and every moof followed by its own mdat", async () => {

    const driver = createDriver();

    await driver.write(...recording({ endUs: 3 * SECOND_US }));
    await driver.end();

    const output = driver.output();
    const boxes = walkBoxes(output);

    assert.deepEqual(driver.errors, [], "the recording muxes without a refusal");
    assert.equal(boxes.reduce((total, box) => total + box.size, 0), output.length, "the boxes' declared sizes account for every byte");
    assert.deepEqual(boxes.map((box) => box.type), [ "ftyp", "moov", "moof", "mdat", "moof", "mdat", "moof", "mdat" ],
      "one ftyp and one moov, then a moof and its mdat per second-long group of pictures");
  });

  test("opens every fragment on a video sync sample, one fragment per key, with every sample flagged in the trun", async () => {

    const driver = createDriver();

    await driver.write(...recording({ endUs: 3 * SECOND_US }));
    await driver.end();

    const fragments = fragmentsOf(driver.output());

    assert.equal(fragments.length, 3, "one fragment per video key");

    for(const fragment of fragments) {

      assert.equal(fragment.video.samples[0]?.flags, KEY_FLAGS, "the fragment's first video sample is a sync sample");
      assert.ok(fragment.video.samples.slice(1).every((sample) => sample.flags === DELTA_FLAGS), "every other video sample is a delta sample");
      assert.ok(fragment.audio.samples.every((sample) => sample.flags === KEY_FLAGS), "every audio sample is a sync sample");
    }

    assert.deepEqual(fragments.map((fragment) => fragment.sequence), [ 1, 2, 3 ], "the sequence numbers count from 1");
  });

  test("writes each traf as a tfhd based at the moof, a version 1 tfdt and a trun carrying every duration, size and flag, with data offsets into the mdat",
    async () => {

      const driver = createDriver();

      await driver.write(...recording({ endUs: 2 * SECOND_US }));
      await driver.end();

      for(const fragment of fragmentsOf(driver.output())) {

        const videoBytes = fragment.video.samples.reduce((total, sample) => total + sample.size, 0);

        for(const traf of [ fragment.video, fragment.audio ]) {

          assert.deepEqual(traf.order, [ "tfhd", "tfdt", "trun" ], "tfhd, then tfdt, then trun");
          assert.equal(traf.tfhdFlags, 0x020000, "the tfhd's base is the moof");
          assert.equal(traf.tfdtVersion, 1, "the tfdt is version 1");
          assert.equal(traf.trunFlags, 0x000701, "the trun carries the data offset and every sample's duration, size and flags");
        }

        assert.equal(fragment.video.trackId, 1, "the video traf names track 1");
        assert.equal(fragment.audio.trackId, 2, "the audio traf names track 2");
        assert.equal(fragment.video.dataOffset, fragment.moof.size + 8, "the video samples open the mdat's payload");
        assert.equal(fragment.audio.dataOffset, fragment.moof.size + 8 + videoBytes, "the audio samples follow the video samples");
        assert.equal(fragment.mdat.body.length, videoBytes + fragment.audio.samples.reduce((total, sample) => total + sample.size, 0),
          "the mdat holds exactly the samples' bytes");
        assert.equal(fragment.mdat.body.subarray(0, 1).toString(), "v", "and its payload opens on the first video sample");
      }
    });

  test("writes the video's decode times from zero and the audio's from its distance after the first key, each monotonic and the last plus its durations",
    async () => {

      // The audio opens 13 ms after the first key on the recording's one clock, so its first decode time is that distance, 624 units of 48000.
      const driver = createDriver();

      await driver.write(...recording({ audioDistanceUs: AUDIO_DISTANCE_US, endUs: 3 * SECOND_US }));
      await driver.end();

      const fragments = fragmentsOf(driver.output());
      const [first] = fragments;

      assert.deepEqual(driver.errors, [], "the recording muxes without a refusal");
      assert.ok(first);
      assert.equal(first.video.baseTime, 0n, "the video track opens at zero on the first key");
      assert.equal(first.audio.baseTime, 624n, "and the audio track at its 13 ms distance from the key");

      for(const [ index, fragment ] of fragments.entries()) {

        const previous = fragments[index - 1];

        if(previous) {

          assert.equal(fragment.video.baseTime, previous.video.baseTime + durationOf(previous.video), "the video decode time continues from the last fragment");
          assert.equal(fragment.audio.baseTime, previous.audio.baseTime + durationOf(previous.audio), "and so does the audio decode time");
          assert.ok(fragment.video.baseTime > previous.video.baseTime, "the video decode time increases");
        }
      }

      assert.deepEqual(fragments.map((fragment) => fragment.video.baseTime), [ 0n, 90000n, 180000n ], "a second of video is 90000 units");
      assert.deepEqual(fragments.map((fragment) => fragment.audio.baseTime), [ 624n, 48624n, 96624n ], "a second of audio is 48000 units, past the distance");
      assert.ok(fragments.every((fragment) => fragment.video.samples.every((sample) => sample.duration === VIDEO_STEP_TICKS)),
        "every video duration is the gap to its successor");
      assert.ok(fragments.every((fragment) => fragment.audio.samples.every((sample) => sample.duration === AUDIO_STEP_TICKS)),
        "every audio duration is the gap to its successor");
    });

  test("rounds a time that is no whole number of units to the nearest, so each tfdt is a rounded start and each duration the gap between rounded starts",
    async () => {

      /* A 30 fps frame time and an AAC frame of 1024 samples, each to the microsecond, are 2999.97 video units and 1023.984 audio units, so every start but the
       * first falls between two units and lies just under the unit above it. Rounding to nearest lands each start on that unit; rounding down would lower every
       * later tfdt by one and shorten each track's first duration. The video keys fall every third frame, and the audio runs a sample past the last key.
       */
      const videoFrameUs = 33333;
      const audioFrameUs = 21333;
      const driver = createDriver();
      const timed = [ ...Array.from({ length: 7 }, (_, index) => ({ at: index * videoFrameUs, frame: videoFrame(FIRST_KEY_US + (index * videoFrameUs),
        (index % 3) === 0, videoFrameUs) })), ...Array.from({ length: 11 }, (_, index) => ({ at: index * audioFrameUs,
        frame: audioFrame(FIRST_KEY_US + (index * audioFrameUs), audioFrameUs) })) ].sort((left, right) => left.at - right.at);

      await driver.write(...descriptionFrames(), ...timed.map((entry) => entry.frame));
      await driver.end();

      const fragments = fragmentsOf(driver.output());

      assert.deepEqual(driver.errors, [], "the recording muxes without a refusal");
      assert.deepEqual(fragments.map((fragment) => fragment.video.baseTime), [ 0n, 9000n, 18000n ], "each video tfdt is its key's start rounded: 8999.91 to 9000");
      assert.deepEqual(fragments.map((fragment) => fragment.video.samples.map((sample) => sample.duration)), [ [ 3000, 3000, 3000 ], [ 3000, 3000, 3000 ],
        [3000] ], "every video duration is the gap between rounded starts, and the last its frame's duration rounded");
      assert.deepEqual(fragments.map((fragment) => fragment.audio.baseTime), [ 0n, 5120n, 10240n ], "each audio tfdt is its first sample's start rounded");
      assert.deepEqual(fragments.map((fragment) => fragment.audio.samples.map((sample) => sample.duration)), [ [ 1024, 1024, 1024, 1024, 1024 ],
        [ 1024, 1024, 1024, 1024, 1024 ], [1024] ], "every audio duration is the gap between rounded starts, and the last its frame's duration rounded");
    });

  test("writes every track from the first video key, the audio opening at its distance from it and nothing captured ahead of it written on any track",
    async () => {

      /* Video deltas and audio samples are captured ahead of the first key, and the audio after them opens 13 ms past it. The key is the video track's
       * zero and the audio opens at its distance, 624 units of 48000, while neither track's samples ahead of the key reach a traf or the mdat.
       */
      const keyUs = FIRST_KEY_US + (2 * STEP_US);
      const driver = createDriver();

      await driver.write(...descriptionFrames(), videoFrame(FIRST_KEY_US), audioFrame(FIRST_KEY_US, STEP_US), videoFrame(FIRST_KEY_US + STEP_US),
        audioFrame(FIRST_KEY_US + STEP_US, STEP_US), videoFrame(keyUs, true, STEP_US), audioFrame(keyUs + AUDIO_DISTANCE_US, STEP_US),
        videoFrame(keyUs + STEP_US, false, STEP_US), audioFrame(keyUs + AUDIO_DISTANCE_US + STEP_US, STEP_US));
      await driver.end();

      const [fragment] = fragmentsOf(driver.output());

      assert.deepEqual(driver.errors, [], "the recording muxes without a refusal");
      assert.ok(fragment);
      assert.equal(fragment.video.baseTime, 0n, "the first key sample is the video track's zero");
      assert.equal(fragment.video.samples.length, 2, "the delta samples ahead of it are not written");
      assert.equal(fragment.video.samples[0]?.flags, KEY_FLAGS, "the fragment opens on the key sample");
      assert.equal(fragment.mdat.body.subarray(0, String(keyUs).length + 1).toString(), "v" + String(keyUs), "the mdat's payload opens on the key sample's bytes");
      assert.equal(fragment.audio.baseTime, 624n, "the audio track opens at its 13 ms distance from the key");
      assert.equal(fragment.audio.samples.length, 2, "with the samples captured after the key alone");
      assert.ok([ FIRST_KEY_US, FIRST_KEY_US + STEP_US ].every((atUs) => !fragment.mdat.body.includes("a" + String(atUs))),
        "and neither audio sample captured ahead of the key in the mdat");
    });

  test("writes an audio sample at the first key's own timestamp at the audio track's zero", async () => {

    // The sample at the key is the first one captured at or after the origin, so it is written and opens the audio track at zero, while the one ahead of it is
    // not.
    const driver = createDriver();

    await driver.write(...descriptionFrames(), audioFrame(FIRST_KEY_US - STEP_US, STEP_US), audioFrame(FIRST_KEY_US, STEP_US), videoFrame(FIRST_KEY_US, true,
      STEP_US), audioFrame(FIRST_KEY_US + STEP_US, STEP_US), videoFrame(FIRST_KEY_US + STEP_US, false, STEP_US));
    await driver.end();

    const [fragment] = fragmentsOf(driver.output());

    assert.deepEqual(driver.errors, [], "the recording muxes without a refusal");
    assert.ok(fragment);
    assert.equal(fragment.audio.baseTime, 0n, "the audio track opens at zero on the sample at the key");
    assert.equal(fragment.audio.samples.length, 2, "with it and the sample after it");
    assert.ok(fragment.mdat.body.includes("a" + String(FIRST_KEY_US)), "the sample at the key is in the mdat");
    assert.equal(fragment.mdat.body.includes("a" + String(FIRST_KEY_US - STEP_US)), false, "and the sample ahead of it is not");
  });
});

describe("createSampleMuxer - the init", () => {

  test("carries track 1 at a 90 kHz timescale and track 2 at 48 kHz, each handler named, with the descriptions verbatim in their sample entries", async () => {

    const driver = createDriver();

    await driver.write(...recording({ endUs: SECOND_US }));
    await driver.end();

    const traks = walkBoxes(boxAt(driver.output(), ["moov"]).body).filter((box) => box.type === "trak");
    const [ videoTrak, audioTrak ] = traks;

    assert.equal(traks.length, 2, "one video track and one audio track");
    assert.ok(videoTrak && audioTrak);

    for(const [ trak, id, timescale, handler ] of [ [ videoTrak, 1, 90000, "vide" ], [ audioTrak, 2, 48000, "soun" ] ] as const) {

      const mdia = childBox(trak.body, "mdia");

      assert.equal(childBox(trak.body, "tkhd").body.readUInt32BE(12), id, "the tkhd's track id");
      assert.equal(childBox(mdia.body, "mdhd").body.readUInt32BE(12), timescale, "the mdhd's timescale");
      assert.equal(childBox(mdia.body, "hdlr").body.toString("latin1", 8, 12), handler, "the hdlr's handler type");
    }

    const videoStsd = boxAt(childBox(childBox(videoTrak.body, "mdia").body, "minf").body, [ "stbl", "stsd" ]);
    const avc1 = childBox(videoStsd.body, "avc1", 8);

    assert.deepEqual(childBox(avc1.body, "avcC", 78).body, VIDEO_DESCRIPTION, "the avcC holds the video description verbatim");
    assert.equal(avc1.body.readUInt16BE(24), 1280, "the sample entry carries the capture's width");
    assert.equal(avc1.body.readUInt16BE(26), 720, "and its height");

    const audioStsd = boxAt(childBox(childBox(audioTrak.body, "mdia").body, "minf").body, [ "stbl", "stsd" ]);
    const esds = childBox(childBox(audioStsd.body, "mp4a", 8).body, "esds", 28);

    assert.ok(esds.body.includes(AUDIO_DESCRIPTION), "the esds holds the audio description");
  });

  test("declares the audio description frame's bitrate as the esds's maximum and average bitrate", async () => {

    // The muxer takes no bitrate of its own, so the rate the esds declares is the one the description frame carried from its encoder.
    const driver = createDriver();

    await driver.write(...descriptionFrames(DESCRIBED_BITS_PER_SECOND), videoFrame(FIRST_KEY_US, true, STEP_US), audioFrame(FIRST_KEY_US, STEP_US));
    await driver.end();

    const audioTrak = walkBoxes(boxAt(driver.output(), ["moov"]).body).filter((box) => box.type === "trak")[1];

    assert.ok(audioTrak);

    const audioStsd = boxAt(childBox(childBox(audioTrak.body, "mdia").body, "minf").body, [ "stbl", "stsd" ]);
    const esds = childBox(childBox(audioStsd.body, "mp4a", 8).body, "esds", 28);

    // Past the esds's version and flags, the ES_Descriptor's tag, size, ES_ID and flags take five bytes, and its DecoderConfigDescriptor's tag, size, object
    // type, stream type and buffer size take seven more, so the maximum bitrate sits at byte 16 and the average at byte 20.
    assert.equal(esds.body.readUInt8(9), 0x04, "precondition: the DecoderConfigDescriptor opens at byte 9");
    assert.equal(esds.body.readUInt32BE(16), DESCRIBED_BITS_PER_SECOND, "the maximum bitrate is the description frame's rate");
    assert.equal(esds.body.readUInt32BE(20), DESCRIBED_BITS_PER_SECOND, "and so is the average");
  });

  test("carries the capture's surface in the video track header's width and height as 16.16 fixed point", async () => {

    const driver = createDriver();

    await driver.write(...recording({ endUs: SECOND_US }));
    await driver.end();

    const videoTrak = walkBoxes(boxAt(driver.output(), ["moov"]).body).find((box) => box.type === "trak");

    assert.ok(videoTrak);

    const tkhd = childBox(videoTrak.body, "tkhd");

    // A version 0 tkhd's width and height are its last two fields, past the matrix, at bytes 76 and 80 of its body.
    assert.equal(tkhd.body.length, 84, "precondition: a version 0 tkhd");
    assert.equal(tkhd.body.readUInt32BE(76), 1280 * 65536, "the width is the capture's");
    assert.equal(tkhd.body.readUInt32BE(80), 720 * 65536, "and so is the height");
  });

  test("writes an hvc1 sample entry with an hvcC for an HEVC codec string", async () => {

    const driver = createDriver("hvc1.1.6.L123.B0");

    await driver.write(...recording({ endUs: SECOND_US }));
    await driver.end();

    const stsd = boxAt(childBox(walkBoxes(boxAt(driver.output(), ["moov"]).body).find((box) => box.type === "trak")?.body ?? Buffer.alloc(0), "mdia").body,
      [ "minf", "stbl", "stsd" ]);

    assert.deepEqual(childBox(childBox(stsd.body, "hvc1", 8).body, "hvcC", 78).body, VIDEO_DESCRIPTION, "the hvcC holds the description verbatim");
  });

  test("writes byte-identical inits for identical descriptions, surface and bitrate, whatever the samples", async () => {

    // The segmenter compares a tab replacement's init and a resumed stream's stored one byte for byte, so two captures over one configuration must write one init.
    const first = createDriver();
    const second = createDriver();

    await first.write(...recording({ endUs: SECOND_US }));
    await second.write(...recording({ endUs: 2 * SECOND_US }));
    await first.end();
    await second.end();

    // The init is the output's opening ftyp and moov.
    const initOf = (output: Buffer): Buffer => {

      const [ ftyp, moov ] = walkBoxes(output);

      return output.subarray(0, (ftyp?.size ?? 0) + (moov?.size ?? 0));
    };

    assert.deepEqual(initOf(first.output()), initOf(second.output()), "the two inits are equal byte for byte");

    const other = createDriver();

    await other.write(makeSampleFrame({ kind: FRAME_KIND.videoDescription, payload: Buffer.from([ 0x01, 0x64, 0x00, 0x28 ]) }),
      makeSampleFrame({ kind: FRAME_KIND.audioDescription, payload: AUDIO_DESCRIPTION }));
    await other.end();

    assert.notDeepEqual(initOf(other.output()), initOf(first.output()), "a different description writes a different init");
  });
});

describe("createSampleMuxer - the emit trigger", () => {

  test("holds a closed fragment until an audio sample at or past its closing key arrives, so a late audio sample of its span still lands in it", async () => {

    // The span's video, and its audio but the sample just ahead of the closing key, which the AAC encoder's delay can land after the key.
    const driver = createDriver();

    await driver.write(...recording({ audioUntilUs: SECOND_US - STEP_US, endUs: SECOND_US }));
    await driver.write(videoFrame(FIRST_KEY_US + SECOND_US, true, STEP_US));

    assert.equal(fragmentsOf(driver.output()).length, 0, "the closing key alone does not emit the fragment");

    await driver.write(audioFrame(FIRST_KEY_US + SECOND_US - STEP_US, STEP_US));

    assert.equal(fragmentsOf(driver.output()).length, 0, "nor does an audio sample still inside the span");

    await driver.write(audioFrame(FIRST_KEY_US + SECOND_US, STEP_US));

    const [fragment] = fragmentsOf(driver.output());

    assert.ok(fragment, "the audio sample at the closing key emits the fragment");
    assert.equal(fragment.audio.samples.length, 50, "with every audio sample of its span, the late one included");
    assert.equal(fragment.video.samples.length, 50, "and every video sample of its span");
  });

  test("emits a fragment whose audio stalled once the next key arrives, with every held audio sample but the last, which opens the next fragment's audio",
    async () => {

      const driver = createDriver();

      await driver.write(...recording({ audioUntilUs: (SECOND_US / 2) + STEP_US, endUs: 2 * SECOND_US }));

      assert.equal(fragmentsOf(driver.output()).length, 0, "the first fragment waits while the audio may still catch up");

      await driver.write(videoFrame(FIRST_KEY_US + (2 * SECOND_US), true, STEP_US));

      const [stalled] = fragmentsOf(driver.output());

      assert.ok(stalled, "the key after the closing key emits the first fragment, so no more than one interval of video waits behind it");
      assert.equal(stalled.audio.samples.length, 25, "every held audio sample but the last, which has no successor yet");
      assert.ok(stalled.audio.samples.every((sample) => sample.duration === AUDIO_STEP_TICKS), "every written duration is a gap");

      // The audio resumes inside the second fragment's span and reaches its closing key.
      await driver.write(...Array.from({ length: 26 }, (_, step) => audioFrame(FIRST_KEY_US + ((3 * SECOND_US) / 2) + (step * STEP_US), STEP_US)));

      const second = fragmentsOf(driver.output())[1];

      assert.ok(second, "the audio at the second fragment's closing key emits it");
      assert.equal(second.audio.baseTime, stalled.audio.baseTime + durationOf(stalled.audio), "its audio decode time continues from the first fragment's");
      assert.equal(second.audio.baseTime, 24000n, "at the carried sample's own time");
      assert.equal(second.audio.samples[0]?.duration, 48000, "the carried sample opens its audio, its duration the gap to its successor");
      assert.equal(second.audio.samples.length, 26, "followed by the span's own audio samples");
    });

  test("pushes nothing ahead of the init, so a fragment the stall bound made due before the audio description waits and follows the init", async () => {

    // Three keys close two fragments, which is the stall bound's trigger, while the audio description that completes the init has not yet arrived.
    const driver = createDriver();

    await driver.write(makeSampleFrame({ kind: FRAME_KIND.videoDescription, payload: VIDEO_DESCRIPTION }),
      ...[ 0, 1, 2 ].map((second) => videoFrame(FIRST_KEY_US + (second * SECOND_US), true, STEP_US)));

    assert.equal(driver.output().length, 0, "nothing is pushed while the init waits on the audio description");

    await driver.write(makeSampleFrame({ kind: FRAME_KIND.audioDescription, payload: AUDIO_DESCRIPTION }));

    assert.deepEqual(driver.errors, [], "the keys ahead of the audio description are no fault");
    assert.deepEqual(walkBoxes(driver.output()).map((box) => box.type), [ "ftyp", "moov", "moof", "mdat" ],
      "the init comes first, then the fragment that was due");
  });

  test("writes an audio traf of no samples at the audio track's next decode time for a fragment whose span holds no audio", async () => {

    const driver = createDriver();

    await driver.write(...recording({ audioUntilUs: SECOND_US / 2, endUs: 3 * SECOND_US }), videoFrame(FIRST_KEY_US + (3 * SECOND_US), true, STEP_US));
    await driver.end();

    // The audio stops after its 480 ms sample. The first fragment emits at the second key with all of it but that last sample, the second at the third key
    // with none, and the recording's end writes the carried sample into the third fragment, leaving the open fourth with none.
    const [ first, empty, carried, open ] = fragmentsOf(driver.output());

    assert.ok(first && empty && carried && open);
    assert.equal(first.audio.samples.length, 24, "the first fragment's held audio but the carried last sample");
    assert.deepEqual(empty.audio.samples, [], "the second fragment's audio traf carries no sample");
    assert.equal(empty.audio.baseTime, 23040n, "its decode time is the audio track's next one, the carried sample's own");
    assert.equal(empty.audio.dataOffset, empty.moof.size + 8 + empty.mdat.body.length, "and its data offset is the mdat payload's end");
    assert.equal(empty.video.samples.length, 50, "while its video traf carries the span's video");
    assert.equal(carried.audio.baseTime, 23040n, "the recording's end writes the carried sample at its own time");
    assert.equal(carried.audio.samples.length, 1, "with nothing after it");
    assert.equal(open.audio.baseTime, 24000n, "and the open fragment's empty audio traf continues past it");
    assert.deepEqual(open.audio.samples, [], "with no sample of its own");
  });

  test("emits the open fragment at the end, the last sample of each track taking its frame's duration, or its predecessor's when the frame carried none",
    async () => {

      const driver = createDriver();

      await driver.write(...descriptionFrames(), videoFrame(FIRST_KEY_US, true, STEP_US), audioFrame(FIRST_KEY_US, STEP_US),
        videoFrame(FIRST_KEY_US + STEP_US, false, 30000), audioFrame(FIRST_KEY_US + STEP_US, 0));
      await driver.end();

      const [fragment] = fragmentsOf(driver.output());

      assert.ok(fragment, "the end emits the open fragment");
      assert.deepEqual(fragment.video.samples.map((sample) => sample.duration), [ VIDEO_STEP_TICKS, 2700 ], "the last video sample takes its frame's duration");
      assert.deepEqual(fragment.audio.samples.map((sample) => sample.duration), [ AUDIO_STEP_TICKS, AUDIO_STEP_TICKS ],
        "the last audio sample, whose frame carried none, takes its predecessor's");
    });
});

describe("createSampleMuxer - the start skew", () => {

  test("settles startSkewMs with the skew frame's signed microseconds in milliseconds", async () => {

    const driver = createDriver();

    await driver.write(makeSampleFrame({ kind: FRAME_KIND.startSkew, timestampUs: -12500 }));

    assert.equal(await driver.muxer.startSkewMs, -12.5, "the skew is the frame's, in milliseconds");
  });
});

describe("createSampleMuxer - the video clock", () => {

  test("settles videoClock with the bridge method and the frame's microseconds in milliseconds on a videoClockBridge frame, pushing nothing", async () => {

    const driver = createDriver();

    await driver.write(makeSampleFrame({ kind: FRAME_KIND.videoClockBridge, timestampUs: 34000 }));

    assert.deepEqual(await driver.muxer.videoClock, { latencyMs: 34, method: "bridge" }, "the method the kind names and the latency in milliseconds");
    assert.equal(driver.output().length, 0, "nothing pushed to the readable side");
    assert.deepEqual(driver.errors, [], "and no refusal");
  });

  test("settles videoClock with the arrival method and the frame's signed microseconds in milliseconds on a videoClockArrival frame", async () => {

    // The latency that ruled the host's reading out can sit below the window or above it, so the frame's timestamp is read signed.
    const driver = createDriver();

    await driver.write(makeSampleFrame({ kind: FRAME_KIND.videoClockArrival, timestampUs: -2500000 }));

    assert.deepEqual(await driver.muxer.videoClock, { latencyMs: -2500, method: "arrival" }, "the method the kind names and the signed latency in milliseconds");
  });
});

describe("createSampleMuxer - the audio gap", () => {

  // Records every AUDIO_GAP_EVENT a driver's muxer emits.
  const gapsOf = (driver: Driver): AudioGap[] => {

    const gaps: AudioGap[] = [];

    driver.muxer.on(AUDIO_GAP_EVENT, (gap: AudioGap) => { gaps.push(gap); });

    return gaps;
  };

  test("emits one AUDIO_GAP_EVENT with the gap and the silence in milliseconds, written before any description, and pushes nothing to the readable side",
    async () => {

      // A gap frame ahead of the descriptions is neither a sample, which the muxer would refuse there, nor anything the init or a fragment carries.
      const driver = createDriver();
      const gaps = gapsOf(driver);

      await driver.write(makeSampleFrame({ durationUs: 2900000, kind: FRAME_KIND.audioGap, timestampUs: 2900000 }));

      assert.deepEqual(gaps, [{ filledMs: 2900, gapMs: 2900 }], "one event, the frame's gap and silence in milliseconds");
      assert.equal(driver.output().length, 0, "nothing pushed to the readable side");
      assert.deepEqual(driver.errors, [], "and no refusal");
    });

  test("reads the gap from the frame's signed timestamp and the silence from its duration", async () => {

    // The gap and the silence differ here, and the gap is negative, so a muxer that swapped them or read the timestamp unsigned reads another event.
    const driver = createDriver();
    const gaps = gapsOf(driver);

    await driver.write(makeSampleFrame({ durationUs: 0, kind: FRAME_KIND.audioGap, timestampUs: -12000 }));

    assert.deepEqual(gaps, [{ filledMs: 0, gapMs: -12 }], "a negative gap with no silence inserted");
  });
});

describe("createSampleMuxer - the video gap", () => {

  test("emits one VIDEO_GAP_EVENT with the pause in milliseconds, written before any description, and pushes nothing to the readable side", async () => {

    // A gap frame ahead of the descriptions is neither a sample, which the muxer would refuse there, nor anything the init or a fragment carries.
    const driver = createDriver();
    const gaps: VideoGap[] = [];

    driver.muxer.on(VIDEO_GAP_EVENT, (gap: VideoGap) => { gaps.push(gap); });

    await driver.write(makeSampleFrame({ kind: FRAME_KIND.videoGap, timestampUs: 1500000 }));

    assert.deepEqual(gaps, [{ gapMs: 1500 }], "one event, the frame's pause in milliseconds");
    assert.equal(driver.output().length, 0, "nothing pushed to the readable side");
    assert.deepEqual(driver.errors, [], "and no refusal");
  });
});

describe("createSampleMuxer - the video rate", () => {

  test("emits one VIDEO_RATE_EVENT with the configured and the delivered rate, written before any description, and pushes nothing to the readable side",
    async () => {

      // A rate frame ahead of the descriptions is neither a sample, which the muxer would refuse there, nor anything the init or a fragment carries.
      const driver = createDriver();
      const rates: VideoRate[] = [];

      driver.muxer.on(VIDEO_RATE_EVENT, (rate: VideoRate) => { rates.push(rate); });

      await driver.write(makeSampleFrame({ durationUs: 29, kind: FRAME_KIND.videoRate, timestampUs: 30 }));

      assert.deepEqual(rates, [{ configuredFps: 30, deliveredFps: 29 }], "one event, the configured rate from the timestamp and the delivered from the duration");
      assert.equal(driver.output().length, 0, "nothing pushed to the readable side");
      assert.deepEqual(driver.errors, [], "and no refusal");
    });
});

describe("createSampleMuxer - a repeated sample", () => {

  // Records every SAMPLE_REPEAT_EVENT a driver's muxer emits.
  const repeatsOf = (driver: Driver): SampleRepeat[] => {

    const repeats: SampleRepeat[] = [];

    driver.muxer.on(SAMPLE_REPEAT_EVENT, (repeat: SampleRepeat) => { repeats.push(repeat); });

    return repeats;
  };

  test("drops a video sample repeating its predecessor's timestamp and keeps the first, with one SAMPLE_REPEAT_EVENT and no refusal", async () => {

    // A key and then a delta at the key's own timestamp, whose payloads each name it, so the repeat sits at the recording's origin and copies the key's bytes.
    const driver = createDriver();
    const repeats = repeatsOf(driver);
    let ended = false;

    driver.muxer.on("end", () => { ended = true; });

    await driver.write(...descriptionFrames(), videoFrame(FIRST_KEY_US, true), videoFrame(FIRST_KEY_US));
    await driver.end();

    const fragments = fragmentsOf(driver.output());

    assert.deepEqual(driver.errors, [], "the repeat is no fault");
    assert.equal(ended, true, "and the recording runs to its own end");
    assert.equal(fragments.length, 1, "which emits the one open fragment");
    assert.deepEqual(fragments[0]?.video.samples.map((sample) => sample.flags), [KEY_FLAGS], "carrying one video sample, the first, a key");
    assert.deepEqual(repeats, [{ bytes: "copy", timestampUs: FIRST_KEY_US, track: "video" }], "one event, naming the track, the repeated timestamp and the copy");
  });

  test("drops an audio sample repeating its predecessor's timestamp and keeps the first, with one SAMPLE_REPEAT_EVENT and no refusal", async () => {

    // The repeat's payload differs from its predecessor's, so the mdat tells which of them was kept and the event reads a second encode.
    const driver = createDriver();
    const repeats = repeatsOf(driver);

    await driver.write(...descriptionFrames(), videoFrame(FIRST_KEY_US, true, STEP_US), audioFrame(FIRST_KEY_US, STEP_US),
      makeSampleFrame({ durationUs: STEP_US, kind: FRAME_KIND.audioSample, payload: Buffer.from("repeat"), timestampUs: FIRST_KEY_US }),
      audioFrame(FIRST_KEY_US + STEP_US, STEP_US));
    await driver.end();

    const [fragment] = fragmentsOf(driver.output());

    assert.deepEqual(driver.errors, [], "the repeat is no fault");
    assert.ok(fragment);
    assert.deepEqual(fragment.audio.samples.map((sample) => sample.duration), [ AUDIO_STEP_TICKS, AUDIO_STEP_TICKS ],
      "the repeat takes no entry in the trun, and its predecessor's duration is the gap to the next advancing start");
    assert.equal(fragment.mdat.body.includes("repeat"), false, "the repeat's bytes are not written");
    assert.ok(fragment.mdat.body.includes("a" + String(FIRST_KEY_US)), "and its predecessor's are");
    assert.deepEqual(repeats, [{ bytes: "encode", timestampUs: FIRST_KEY_US, track: "audio" }],
      "one event, naming the track, the repeated timestamp and the second encode");
  });

  test("drops a key repeating a delta's timestamp, so the open fragment stays open until the next key", async () => {

    // The audio has reached the repeated key's timestamp before it arrives, so a key that closed the fragment there would emit the fragment at once.
    const driver = createDriver();
    const repeats = repeatsOf(driver);

    await driver.write(...descriptionFrames(), videoFrame(FIRST_KEY_US, true, STEP_US), audioFrame(FIRST_KEY_US, STEP_US),
      videoFrame(FIRST_KEY_US + STEP_US, false, STEP_US), audioFrame(FIRST_KEY_US + STEP_US, STEP_US), videoFrame(FIRST_KEY_US + STEP_US, true, STEP_US),
      audioFrame(FIRST_KEY_US + (2 * STEP_US), STEP_US), audioFrame(FIRST_KEY_US + (3 * STEP_US), STEP_US));

    assert.equal(fragmentsOf(driver.output()).length, 0, "the repeated key closes no fragment");

    await driver.write(videoFrame(FIRST_KEY_US + (2 * STEP_US), false, STEP_US), videoFrame(FIRST_KEY_US + (3 * STEP_US), true, STEP_US));

    const [fragment] = fragmentsOf(driver.output());

    assert.ok(fragment, "the next key closes it");
    assert.deepEqual(fragment.video.samples.map((sample) => sample.flags), [ KEY_FLAGS, DELTA_FLAGS, DELTA_FLAGS ],
      "with the opening key, its delta and the delta after the repeat");
    assert.deepEqual(fragment.video.samples.map((sample) => sample.duration), [ VIDEO_STEP_TICKS, VIDEO_STEP_TICKS, VIDEO_STEP_TICKS ],
      "each duration the gap to the next advancing start");
    assert.deepEqual(repeats, [{ bytes: "copy", timestampUs: FIRST_KEY_US + STEP_US, track: "video" }], "one event for the dropped key, a copy of the delta");
    assert.deepEqual(driver.errors, [], "and no refusal");
  });

  test("reports a repeat whose bytes differ from its predecessor's as a second encode, drops it, and writes what a recording without it writes", async () => {

    // The repeat's payload has its predecessor's length and other bytes, so only the bytes themselves tell it from a copy, and the twin recording that never
    // met it is what the output has to equal byte for byte.
    const repeatedUs = FIRST_KEY_US + STEP_US;
    const encoded = Buffer.from("e" + String(repeatedUs));
    const before = [ ...descriptionFrames(), videoFrame(FIRST_KEY_US, true, STEP_US), audioFrame(FIRST_KEY_US, STEP_US),
      videoFrame(repeatedUs, false, STEP_US) ];
    const after = [ audioFrame(FIRST_KEY_US + STEP_US, STEP_US), videoFrame(FIRST_KEY_US + (2 * STEP_US), false, STEP_US) ];
    const driver = createDriver();
    const twin = createDriver();
    const repeats = repeatsOf(driver);

    await driver.write(...before, makeSampleFrame({ durationUs: STEP_US, kind: FRAME_KIND.videoSample, payload: encoded, timestampUs: repeatedUs }), ...after);
    await twin.write(...before, ...after);
    await driver.end();
    await twin.end();

    assert.equal(encoded.length, ("v" + String(repeatedUs)).length, "precondition: the repeat's payload has its predecessor's length");
    assert.deepEqual(driver.errors, [], "the repeat is no fault");
    assert.deepEqual(repeats, [{ bytes: "encode", timestampUs: repeatedUs, track: "video" }], "one event, naming the second encode");
    assert.equal(driver.output().includes(encoded), false, "the repeat's bytes are not written");
    assert.deepEqual(driver.output(), twin.output(), "and the output is the twin's, byte for byte");
  });

  test("reports a key repeating a delta ahead of the first key as unread, and writes the video from the later key", async () => {

    // The delta ahead of the first key finds no group of pictures open and is not written, so no group of pictures holds a predecessor to compare when the key at
    // its timestamp is dropped, and the delta after that key is still ahead of the recording's origin, the later key.
    const openingUs = FIRST_KEY_US + (2 * STEP_US);
    const driver = createDriver();
    const repeats = repeatsOf(driver);

    await driver.write(...descriptionFrames(), videoFrame(FIRST_KEY_US, false, STEP_US), videoFrame(FIRST_KEY_US, true, STEP_US),
      videoFrame(FIRST_KEY_US + STEP_US, false, STEP_US), videoFrame(openingUs, true, STEP_US));
    await driver.end();

    const fragments = fragmentsOf(driver.output());

    assert.deepEqual(driver.errors, [], "the repeat is no fault");
    assert.equal(fragments.length, 1, "one fragment");
    assert.deepEqual(fragments[0]?.video.samples.map((sample) => sample.flags), [KEY_FLAGS], "written from the later key alone");
    assert.equal(fragments[0].video.baseTime, 0n, "which opens the video track at zero");
    assert.equal(fragments[0].mdat.body.toString(), "v" + String(openingUs), "and whose bytes are the mdat's");
    assert.deepEqual(repeats, [{ bytes: "unread", timestampUs: FIRST_KEY_US, track: "video" }], "one event, with no predecessor held to compare");
  });

  test("compares an audio repeat after a fragment has emitted with the held sample the emit kept, and reads a copy", async () => {

    // The fragment emits once the audio reaches its closing key, and the emit keeps that last audio sample held while the recording runs, so its repeat still
    // has a predecessor to compare.
    const driver = createDriver();
    const repeats = repeatsOf(driver);

    await driver.write(...recording({ endUs: SECOND_US }), videoFrame(FIRST_KEY_US + SECOND_US, true, STEP_US),
      audioFrame(FIRST_KEY_US + SECOND_US, STEP_US));

    assert.equal(fragmentsOf(driver.output()).length, 1, "precondition: a fragment has emitted");

    await driver.write(audioFrame(FIRST_KEY_US + SECOND_US, STEP_US));
    await driver.end();

    assert.deepEqual(driver.errors, [], "the repeat is no fault");
    assert.deepEqual(repeats, [{ bytes: "copy", timestampUs: FIRST_KEY_US + SECOND_US, track: "audio" }], "one event, a copy of the held sample");
  });

  test("keeps a lone pre-origin audio sample through a fragment the stall bound emitted, so its repeat reads a copy", async () => {

    // The one audio sample is captured ahead of the first key and none follows it, so the third key makes the stall bound emit the first fragment with no audio
    // sample. The emit keeps that lone sample held while the recording runs, so its repeat has a predecessor to compare, and the end drops it unwritten.
    const driver = createDriver();
    const repeats = repeatsOf(driver);

    await driver.write(...descriptionFrames(), audioFrame(FIRST_KEY_US - STEP_US),
      ...[ 0, 1, 2 ].map((second) => videoFrame(FIRST_KEY_US + (second * SECOND_US), true, STEP_US)));

    const emitted = fragmentsOf(driver.output());

    assert.equal(emitted.length, 1, "precondition: the stall bound has emitted one fragment");
    assert.deepEqual(emitted[0]?.audio.samples, [], "precondition: whose audio trun carries no sample");

    await driver.write(audioFrame(FIRST_KEY_US - STEP_US));
    await driver.end();

    assert.deepEqual(driver.errors, [], "the repeat is no fault");
    assert.deepEqual(repeats, [{ bytes: "copy", timestampUs: FIRST_KEY_US - STEP_US, track: "audio" }], "one event, a copy of the held pre-origin sample");
    assert.ok(fragmentsOf(driver.output()).every((fragment) => fragment.audio.samples.length === 0), "and no audio sample in any fragment's trun");
  });
});

describe("createSampleMuxer - each track's last arrival", () => {

  test("stamps each track's sample frames on the recording clock's monotonic reading as they arrive, a repeat among them, and null for a track with none", async () => {

    const clock = new TestClock();
    const driver = createDriver(undefined, clock);

    assert.deepEqual(driver.muxer.lastSampleArrivals(), { audio: null, video: null }, "nothing has arrived before the first sample");

    await driver.write(...descriptionFrames());

    assert.deepEqual(driver.muxer.lastSampleArrivals(), { audio: null, video: null }, "and a description is no sample");

    clock.advance(1000);
    await driver.write(videoFrame(FIRST_KEY_US, true));

    const keyAt = clock.monotonic();

    assert.deepEqual(driver.muxer.lastSampleArrivals(), { audio: null, video: keyAt }, "the key stamps the video track alone");

    clock.advance(500);
    await driver.write(audioFrame(FIRST_KEY_US));
    clock.advance(500);
    await driver.write(videoFrame(FIRST_KEY_US + STEP_US));

    assert.deepEqual(driver.muxer.lastSampleArrivals(), { audio: keyAt + 500, video: keyAt + 1000 }, "each track keeps its own last arrival");

    // The same timestamp again, which the video track drops as a repeat: a frame still arrived.
    clock.advance(500);
    await driver.write(videoFrame(FIRST_KEY_US + STEP_US));

    assert.deepEqual(driver.muxer.lastSampleArrivals(), { audio: keyAt + 500, video: keyAt + 1500 }, "a repeat stamps its track too");
    assert.deepEqual(driver.errors, [], "and nothing was refused");
  });

  test("stamps each track's arrival on the monotonic reading when the time of day steps forward an hour and then back an hour", async () => {

    // The stream's monitor compares each arrival with its own monotonic reading, so an arrival stamped on the time of day would read an hour stale or an hour
    // ahead once the wall clock steps.
    const clock = new TestClock();
    const driver = createDriver(undefined, clock);

    await driver.write(...descriptionFrames());

    clock.stepWall(3600000);
    clock.advance(1000);
    await driver.write(videoFrame(FIRST_KEY_US, true));

    const keyAt = clock.monotonic();

    assert.deepEqual(driver.muxer.lastSampleArrivals(), { audio: null, video: keyAt }, "the key after the forward step stamps the monotonic reading");

    clock.stepWall(-3600000);
    clock.advance(500);
    await driver.write(audioFrame(FIRST_KEY_US));

    assert.deepEqual(driver.muxer.lastSampleArrivals(), { audio: keyAt + 500, video: keyAt }, "and the sound after the backward step stamps it too");
    assert.deepEqual(driver.errors, [], "and nothing was refused");
  });
});

describe("createSampleMuxer - refusals", () => {

  // Each row's frames end in the fault, and the muxer has to destroy its stream with an Error naming it, which emits error and no end.
  const refusals: { expected: RegExp; frames: () => Buffer[]; name: string }[] = [

    { expected: /video sample before its description/, frames: () => [videoFrame(FIRST_KEY_US, true)], name: "a video sample ahead of its description" },
    { expected: /audio sample before its description/, frames: () => [ makeSampleFrame({ kind: FRAME_KIND.videoDescription, payload: VIDEO_DESCRIPTION }),
      audioFrame(FIRST_KEY_US) ], name: "an audio sample ahead of its description" },
    { expected: /shorter than its 20-byte header/, frames: () => [Buffer.alloc(12)], name: "a frame shorter than its header" },
    { expected: /declaring a 9-byte payload that carries 3 bytes/, frames: () => [Buffer.concat([ makeSampleFrame({ kind: FRAME_KIND.videoSample,
      payload: Buffer.alloc(9) }).subarray(0, 20), Buffer.alloc(3) ])], name: "a frame whose declared payload length differs from its message's" },
    { expected: /kind 255, outside the frame table/, frames: () => [makeSampleFrame({ kind: 255 })], name: "a kind outside the table" },
    { expected: /sent uncompressed audio to the muxer, which writes encoded samples alone/, frames: () => [ ...descriptionFrames(),
      makeSampleFrame({ durationUs: 48000, kind: FRAME_KIND.audioPcm, payload: Buffer.alloc(16), timestampUs: FIRST_KEY_US }) ], name: "an uncompressed audio frame" },
    { expected: /video sample at 4511000 microseconds does not follow its predecessor at 4531000 microseconds/, frames: () => [
      ...descriptionFrames(), videoFrame(FIRST_KEY_US, true), videoFrame(FIRST_KEY_US - STEP_US) ], name: "a video sample earlier than its predecessor" },
    { expected: /audio sample at 4511000 microseconds does not follow its predecessor at 4531000 microseconds/, frames: () => [ ...descriptionFrames(),
      audioFrame(FIRST_KEY_US), audioFrame(FIRST_KEY_US - STEP_US) ], name: "an audio sample earlier than its predecessor" }
  ];

  for(const refusal of refusals) {

    test("refuses " + refusal.name + " by destroying the stream with an Error naming the fault", async () => {

      const driver = createDriver();
      let ended = false;

      driver.muxer.on("end", () => { ended = true; });

      await driver.write(...refusal.frames());
      await driver.end();

      assert.equal(driver.errors.length, 1, "the stream emits one error");
      assert.match(driver.errors[0]?.message ?? "", refusal.expected, "naming the fault");
      assert.equal(driver.muxer.destroyed, true, "the stream is destroyed");
      assert.equal(ended, false, "and emits no end");
    });
  }

  test("ignores a repeated description and keeps the first", async () => {

    const driver = createDriver();

    await driver.write(...descriptionFrames(), makeSampleFrame({ kind: FRAME_KIND.videoDescription, payload: Buffer.from([ 0x01, 0x42 ]) }),
      videoFrame(FIRST_KEY_US, true, STEP_US), audioFrame(FIRST_KEY_US, STEP_US));
    await driver.end();

    const stsd = boxAt(childBox(walkBoxes(boxAt(driver.output(), ["moov"]).body).find((box) => box.type === "trak")?.body ?? Buffer.alloc(0), "mdia").body,
      [ "minf", "stbl", "stsd" ]);

    assert.deepEqual(driver.errors, [], "a repeated description is no fault");
    assert.deepEqual(childBox(childBox(stsd.body, "avc1", 8).body, "avcC", 78).body, VIDEO_DESCRIPTION, "the init holds the first description");
    assert.equal(walkBoxes(driver.output()).filter((box) => box.type === "moov").length, 1, "and the init is written once");
  });

  test("refuses a codec string whose family it writes no sample entry for", () => {

    assert.throws(() => createSampleMuxer({ clock: new TestClock(), codec: "av01.0.08M.08", height: 720, highWaterMark: 1024, width: 1280 }),
      /no video sample entry for the codec av01\.0\.08M\.08/, "an AV1 codec string has no sample entry");
  });
});
