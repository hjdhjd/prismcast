/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hostAudio.test.ts: Unit tests for the host's encoder of a recording's uncompressed audio: the ADTS stream FFmpeg writes split into frames across any chunk
 * boundary, with the CRC or without it, the audio description sent once ahead of the first sample, each frame stamped from its index alone, every frame
 * reading back through the host's own reader, the buffers queued while the spawn runs, the encoder's one state and its terminal ends, each kill closing the
 * child's stdin, the failures that reach onError once, the drain end() waits for and the bound that kills a child whose output never closes.
 *
 * No FFmpeg runs. The child is a double whose stdin and stdout are PassThrough streams, its stdin recording what the encoder wrote and its stdout carrying synthetic ADTS
 * frames a row writes, its kill counted, and the spawn function a double whose delivery a row holds or releases. The drain's bound runs on a TestClock.
 */

import type { HostAudioChild, HostAudioEncoder, HostAudioSpawnOptions } from "./hostAudio.ts";
import { describe, test } from "node:test";
import type { AudioChildDouble } from "./hostAudio.helpers.ts";
import type { SampleFrame } from "./mux/frames.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { createHostAudioEncoder } from "./hostAudio.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { makeAudioChildDouble } from "./hostAudio.helpers.ts";
import { pcmFrame } from "./mux/mux.helpers.ts";
import { readSampleFrame } from "./mux/frames.ts";

// The rate every encoder in this suite encodes at, which the audio description carries.
const BITS_PER_SECOND = 128000;

// The first buffer's capture timestamp, the origin every frame is stamped from.
const FIRST_US = 5000000;

// The frame kinds the encoder writes, as the protocol's table numbers them.
const AUDIO_DESCRIPTION_KIND = 4;
const AUDIO_SAMPLE_KIND = 2;

/**
 * One encoder under test, with what it did: the frames it emitted, read back through the host's reader, the failures it reported, each spawn it asked for and
 * the child double each delivery handed it.
 */
interface Rig {

  readonly children: AudioChildDouble[];
  readonly clock: TestClock;

  // Delivers the child for the spawn the encoder asked for, in order.
  readonly deliver: () => AudioChildDouble;
  readonly encoder: HostAudioEncoder;
  readonly errors: Error[];
  readonly frames: SampleFrame[];
  readonly spawns: HostAudioSpawnOptions[];
}

/**
 * Builds an encoder whose spawn function holds each delivery until the row calls deliver.
 * @returns The rig.
 */
function makeRig(): Rig {

  const children: AudioChildDouble[] = [];
  const clock = new TestClock();
  const deliveries: ((child: HostAudioChild) => void)[] = [];
  const errors: Error[] = [];
  const frames: SampleFrame[] = [];
  const spawns: HostAudioSpawnOptions[] = [];

  const encoder = createHostAudioEncoder({

    bitsPerSecond: BITS_PER_SECOND,
    clock,
    onError: (error: Error): void => { errors.push(error); },
    onFrame: (frame: Buffer): void => { frames.push(readSampleFrame(frame)); },
    spawn: async (options: HostAudioSpawnOptions): Promise<HostAudioChild> => {

      const delivered = Promise.withResolvers<HostAudioChild>();

      spawns.push(options);
      deliveries.push(delivered.resolve);

      return delivered.promise;
    }
  });

  return {

    children,
    clock,
    deliver: (): AudioChildDouble => {

      const fake = makeAudioChildDouble();

      children.push(fake);
      deliveries.shift()?.(fake.child);

      return fake;
    },
    encoder,
    errors,
    frames,
    spawns
  };
}

/**
 * Writes a buffer of uncompressed audio as the recording worker sends one: ten milliseconds of 48 kHz stereo, its samples marked with a byte so a row can tell
 * one buffer's samples from another's.
 * @param timestampUs - The buffer's capture timestamp.
 * @param mark - The byte every sample carries.
 * @returns The frame.
 */
function buffer(timestampUs: number, mark = 0): Buffer {

  return pcmFrame({ channels: 2, sampleRate: 48000, samples: Buffer.alloc(480 * 2 * 4, mark), timestampUs });
}

/**
 * Writes one ADTS frame as FFmpeg's AAC encoder writes it: the header, then the raw block. AAC-LC at 48 kHz in stereo unless a row states otherwise.
 * @param payload - The raw block.
 * @param options - What the header states.
 * @param options.crc - Whether a CRC follows the header, which makes it nine bytes. False by default.
 * @param options.frequencyIndex - The sampling frequency index. 3, 48 kHz, by default.
 * @returns The frame.
 */
function adts(payload: Buffer, { crc = false, frequencyIndex = 3 }: { crc?: boolean; frequencyIndex?: number } = {}): Buffer {

  const headerLength = crc ? 9 : 7;
  const length = headerLength + payload.length;
  const header = Buffer.from([ 0xff, crc ? 0xf0 : 0xf1, (1 << 6) | (frequencyIndex << 2), (2 << 6) | ((length >> 11) & 0x03), (length >> 3) & 0xff,
    ((length & 0x07) << 5) | 0x1f, 0xfc ]);

  return Buffer.concat([ header, Buffer.alloc(headerLength - 7), payload ]);
}

/**
 * Starts a rig's child: writes the first buffer, delivers the child for the spawn it asked for, and lets the delivery land.
 * @param rig - The rig.
 * @returns The child double.
 */
async function startChild(rig: Rig): Promise<AudioChildDouble> {

  rig.encoder.write(buffer(FIRST_US));

  const child = rig.deliver();

  await immediate();

  return child;
}

/**
 * Reads the samples among a rig's frames as plain values a row compares whole.
 * @param frames - The frames.
 * @returns Each sample's payload as text and its timestamp.
 */
function samplesOf(frames: readonly SampleFrame[]): { payload: string; timestampUs: number }[] {

  return frames.filter((frame) => frame.kind === AUDIO_SAMPLE_KIND).map((frame) => ({ payload: frame.payload.toString(), timestampUs: frame.timestampUs }));
}

describe("createHostAudioEncoder - the ADTS stream", () => {

  test("splits two frames written at every byte offset into the same two samples, the description ahead of them once", async () => {

    const chunk = Buffer.concat([ adts(Buffer.from("first")), adts(Buffer.from("second")) ]);

    for(let offset = 0; offset <= chunk.length; offset++) {

      const rig = makeRig();
      // eslint-disable-next-line no-await-in-loop -- each offset runs on an encoder of its own, one after the other.
      const child = await startChild(rig);

      child.stdout.write(chunk.subarray(0, offset));
      child.stdout.write(chunk.subarray(offset));
      // eslint-disable-next-line no-await-in-loop -- each offset's writes land before its frames are read.
      await immediate();

      assert.deepEqual(rig.frames.map((frame) => frame.kind), [ AUDIO_DESCRIPTION_KIND, AUDIO_SAMPLE_KIND, AUDIO_SAMPLE_KIND ],
        "the description and then two samples, split at byte " + String(offset));
      assert.deepEqual(samplesOf(rig.frames).map((sample) => sample.payload), [ "first", "second" ], "each sample's raw block without its header");
      assert.deepEqual(rig.errors, [], "and nothing failed");
    }
  });

  test("strips a nine-byte header whose protection bit says a CRC follows it", async () => {

    const rig = makeRig();
    const child = await startChild(rig);

    child.stdout.write(Buffer.concat([ adts(Buffer.from("crc"), { crc: true }), adts(Buffer.from("plain")) ]));
    await immediate();

    assert.deepEqual(samplesOf(rig.frames).map((sample) => sample.payload), [ "crc", "plain" ], "the CRC frame's block without its nine bytes, and the next frame");
    assert.deepEqual(rig.errors, [], "and nothing failed");
  });

  test("sends the description once, ahead of the first sample: the AudioSpecificConfig 0x11 0x90 with the bits per second in its duration field", async () => {

    const rig = makeRig();
    const child = await startChild(rig);

    child.stdout.write(adts(Buffer.from("a")));
    child.stdout.write(adts(Buffer.from("b")));
    await immediate();

    const [ description, ...rest ] = rig.frames;

    assert.equal(description?.kind, AUDIO_DESCRIPTION_KIND, "the first frame is the description");
    assert.deepEqual(description.payload, Buffer.from([ 0x11, 0x90 ]), "AAC-LC at 48 kHz in stereo");
    assert.equal(description.durationUs, BITS_PER_SECOND, "carrying the rate the encoder encodes at");
    assert.ok(rest.every((frame) => frame.kind === AUDIO_SAMPLE_KIND), "and every frame after it is a sample");
  });

  test("stamps each sample from its index alone: the first 21333 microseconds before the first buffer and index 3 at +42667", async () => {

    // FFmpeg's encoder delays its output by 1024 samples, so the first frame sits that far ahead of the first buffer. 2048 samples at 48 kHz are 42666.67
    // microseconds, which a stamp rounded once reads as 42667 where one accumulated frame by frame reads 42666.
    const rig = makeRig();
    const child = await startChild(rig);

    child.stdout.write(Buffer.concat([ "a", "b", "c", "d" ].map((payload) => adts(Buffer.from(payload)))));
    await immediate();

    assert.deepEqual(samplesOf(rig.frames).map((sample) => sample.timestampUs - FIRST_US), [ -21333, 0, 21333, 42667 ]);
    assert.deepEqual(rig.frames.filter((frame) => frame.kind === AUDIO_SAMPLE_KIND).map((frame) => frame.durationUs), [ 21333, 21333, 21333, 21333 ],
      "each sample carries one frame's duration");
  });

  test("stamps the frame 1000 seconds on exactly, with no rounding carried from the frames before it", async () => {

    // Frame 46876 starts at sample 46876 x 1024 - 1024 = 48000000, exactly 1000 seconds at 48 kHz.
    const rig = makeRig();
    const child = await startChild(rig);

    child.stdout.write(Buffer.concat(Array.from({ length: 46877 }, () => adts(Buffer.from("x")))));
    await immediate();

    const samples = samplesOf(rig.frames);

    assert.equal(samples.length, 46877, "precondition: every frame was emitted");
    assert.equal(samples[46876]?.timestampUs, FIRST_US + 1000000000, "the frame at 1000 seconds stamps exactly");
  });

  test("reads every frame it emits back through the host's reader as the kind, key and payload it wrote", async () => {

    const rig = makeRig();
    const child = await startChild(rig);

    child.stdout.write(Buffer.concat([ adts(Buffer.from("one")), adts(Buffer.from("two")) ]));
    await immediate();

    // The rig reads each frame through readSampleFrame as it arrives, so a frame that did not read would have thrown into the stream's listener.
    assert.deepEqual(rig.frames.map((frame) => [ frame.kind, frame.key, frame.payload.toString("hex") ]), [

      [ AUDIO_DESCRIPTION_KIND, false, "1190" ],
      [ AUDIO_SAMPLE_KIND, false, Buffer.from("one").toString("hex") ],
      [ AUDIO_SAMPLE_KIND, false, Buffer.from("two").toString("hex") ]
    ]);
  });
});

describe("createHostAudioEncoder - the spawn", () => {

  test("spawns once at the first buffer with its rate and channel count, and writes the buffers that arrived while it started in order", async () => {

    const rig = makeRig();

    rig.encoder.write(buffer(FIRST_US, 1));
    rig.encoder.write(buffer(FIRST_US + 10000, 2));
    rig.encoder.write(buffer(FIRST_US + 20000, 3));

    assert.equal(rig.spawns.length, 1, "one spawn, at the first buffer");
    assert.deepEqual({ ...rig.spawns[0], onError: null }, { bitsPerSecond: BITS_PER_SECOND, channels: 2, onError: null, sampleRate: 48000 },
      "asked for the buffer's rate and channel count at the encoder's bits per second");

    const child = rig.deliver();

    await immediate();
    rig.encoder.write(buffer(FIRST_US + 30000, 4));
    await immediate();

    const written = Buffer.concat(child.written);

    assert.equal(written.length, 4 * 480 * 2 * 4, "every buffer's samples reached stdin, and nothing of their headers");
    assert.deepEqual([ 0, 1, 2, 3 ].map((at) => written.readUInt8(at * 480 * 2 * 4)), [ 1, 2, 3, 4 ], "in the order they arrived");
  });

  test("spawns at a first buffer of 44100 Hz in one channel with that rate and channel count", () => {

    const rig = makeRig();

    // A first buffer at 44.1 kHz in one channel, its samples 32-bit floats.
    rig.encoder.write(pcmFrame({ channels: 1, sampleRate: 44100, samples: Buffer.alloc(441 * 4), timestampUs: FIRST_US }));

    assert.equal(rig.spawns.length, 1, "one spawn, at the first buffer");
    assert.deepEqual({ ...rig.spawns[0], onError: null }, { bitsPerSecond: BITS_PER_SECOND, channels: 1, onError: null, sampleRate: 44100 },
      "asked for the buffer's own rate and channel count");
  });

  test("kills a child delivered after kill() or end() ran while the spawn was starting, and writes it nothing", async () => {

    for(const ending of [ "kill", "end" ] as const) {

      const rig = makeRig();

      rig.encoder.write(buffer(FIRST_US));

      if(ending === "kill") {

        rig.encoder.kill();
      } else {

        // eslint-disable-next-line no-await-in-loop -- each ending runs on an encoder of its own, one after the other.
        await rig.encoder.end();
      }

      const child = rig.deliver();

      // eslint-disable-next-line no-await-in-loop -- the delivery lands before its child is read.
      await immediate();

      assert.equal(child.kills, 1, "the child " + ending + "() left behind is killed at once");
      assert.equal(child.stdin.destroyed, true, "with its stdin destroyed");
      assert.deepEqual(child.written, [], "and its stdin is written nothing");
      assert.deepEqual(rig.errors, [], "and nothing failed");
    }
  });

  test("spawns nothing for a buffer that arrives after end() or kill()", async () => {

    const ended = makeRig();

    await ended.encoder.end();
    ended.encoder.write(buffer(FIRST_US));

    const killed = makeRig();

    killed.encoder.kill();
    killed.encoder.write(buffer(FIRST_US));

    assert.equal(ended.spawns.length + killed.spawns.length, 0, "no spawn once the encoder has ended");
  });
});

describe("createHostAudioEncoder - failures", () => {

  test("reports stdout closing before end() once, as the child ending early", async () => {

    const rig = makeRig();
    const child = await startChild(rig);

    child.stdout.end();
    await immediate();
    await immediate();

    assert.equal(rig.errors.length, 1, "one failure");
    assert.match(rig.errors[0]?.message ?? "", /stopped writing audio before the recording ended/);
  });

  test("reports lost ADTS sync once and kills the child", async () => {

    const rig = makeRig();
    const child = await startChild(rig);

    child.stdout.write(Buffer.from("not an ADTS stream at all"));
    child.stdout.write(adts(Buffer.from("late")));
    child.stdout.end();
    await immediate();
    await immediate();

    assert.equal(rig.errors.length, 1, "one failure, the later close included");
    assert.match(rig.errors[0]?.message ?? "", /lost its ADTS framing/);
    assert.equal(child.kills, 1, "and the child is killed");
    assert.deepEqual(rig.frames, [], "with no frame emitted");
  });

  test("reports a header that does not read AAC-LC at 48 kHz in stereo once", async () => {

    const rig = makeRig();
    const child = await startChild(rig);

    child.stdout.write(adts(Buffer.from("44k"), { frequencyIndex: 4 }));
    await immediate();

    assert.equal(rig.errors.length, 1, "one failure");
    assert.match(rig.errors[0]?.message ?? "", /does not read as one AAC-LC frame at 48 kHz in stereo/);
    assert.deepEqual(rig.frames, [], "and no frame emitted");
  });

  test("reports a frame it cannot read once, and spawns nothing for it", async () => {

    const rig = makeRig();

    rig.encoder.write(Buffer.alloc(5));
    rig.encoder.write(buffer(FIRST_US));

    assert.equal(rig.errors.length, 1, "one failure, for the frame shorter than its header");
    assert.match(rig.errors[0]?.message ?? "", /shorter than its 20-byte header/);
    assert.equal(rig.spawns.length, 0, "and the encoder, ended by it, spawns nothing for the buffer after it");
  });

  test("reports a stdin error once, and a write after it raises nothing", async () => {

    // The child's stdin carries the encoder's listener from the moment the child arrives, so an EPIPE from a child that died reaches onError rather than the
    // process, and the encoder writes nothing more once it has failed.
    const rig = makeRig();
    const child = await startChild(rig);

    child.stdin.destroy(new Error("write EPIPE"));
    await immediate();
    rig.encoder.write(buffer(FIRST_US + 10000));
    await immediate();

    assert.equal(rig.errors.length, 1, "one failure");
    assert.equal(rig.errors[0]?.message, "write EPIPE", "the stdin's own error");
    assert.equal(child.kills, 1, "and the child is killed");
  });

  test("reports a stdout error once, and kills the child", async () => {

    // The child's stdout carries the encoder's error listener from the moment the child arrives, so an error reading FFmpeg's output reaches onError rather
    // than the process, and the close that follows it is no second failure.
    const rig = makeRig();
    const child = await startChild(rig);

    child.stdout.destroy(new Error("read ECONNRESET"));
    await immediate();
    await immediate();

    assert.equal(rig.errors.length, 1, "one failure, the close after it included");
    assert.equal(rig.errors[0]?.message, "read ECONNRESET", "the stdout's own error");
    assert.equal(child.kills, 1, "and the child is killed");
  });
});

describe("createHostAudioEncoder - end() and kill()", () => {

  test("end() resolves at once before any spawn and after the child's exit", async () => {

    const idle = makeRig();

    await idle.encoder.end();

    assert.equal(idle.clock.pending, 0, "no bound was armed before a spawn");

    const exited = makeRig();
    const child = await startChild(exited);

    child.stdout.end();
    await immediate();
    await immediate();
    await exited.encoder.end();

    assert.equal(exited.clock.pending, 0, "and none after the child's exit");
    assert.equal(exited.errors.length, 1, "precondition: the exit was reported");
  });

  test("end() ends stdin, emits the frames written until stdout closes, and resolves then with no failure", async () => {

    const rig = makeRig();
    const child = await startChild(rig);
    const ending = rig.encoder.end();

    await immediate();

    assert.equal(child.stdin.writableEnded, true, "the child's stdin is ended");

    child.stdout.write(adts(Buffer.from("tail")));
    child.stdout.end();
    await ending;

    assert.deepEqual(samplesOf(rig.frames).map((sample) => sample.payload), ["tail"], "the frame written during the drain is emitted");
    assert.deepEqual(rig.errors, [], "and the close it waited for is no failure");
    assert.equal(child.kills, 0, "and the child is not killed");

    await rig.encoder.end();

    assert.equal(rig.clock.pending, 0, "a later call answers at once, its bound disposed and none armed");
  });

  test("the bound kills a child whose stdout never closes, and end() resolves without rejecting", async () => {

    const rig = makeRig();
    const child = await startChild(rig);
    const ending = rig.encoder.end();

    await immediate();
    rig.clock.advance(999);
    await immediate();

    assert.equal(child.kills, 0, "nothing is killed before the bound");

    rig.clock.advance(1);
    await immediate();

    assert.equal(child.kills, 1, "the bound kills the child");

    await ending;

    assert.deepEqual(rig.errors, [], "and the drain reports no failure");
  });

  test("emits nothing for a stdout chunk after the kill", async () => {

    const rig = makeRig();
    const child = await startChild(rig);

    rig.encoder.kill();
    child.stdout.write(adts(Buffer.from("late")));
    await immediate();

    assert.deepEqual(rig.frames, [], "no frame once the encoder has ended");
    assert.deepEqual(rig.errors, [], "and the kill is no failure");
  });

  test("kill() on a running child destroys its stdin and kills it once, with no failure reported", async () => {

    // An FFmpeg blocked reading its input acts on no signal until that input closes, so the kill closes the child's stdin with it.
    const rig = makeRig();
    const child = await startChild(rig);

    rig.encoder.kill();
    await immediate();

    assert.equal(child.stdin.destroyed, true, "the child's stdin is destroyed");
    assert.equal(child.kills, 1, "the child is killed once");
    assert.deepEqual(rig.errors, [], "and the destroy raises no failure");
  });

  test("kill() twice kills the child once", async () => {

    const rig = makeRig();
    const child = await startChild(rig);

    rig.encoder.kill();
    rig.encoder.kill();

    assert.equal(child.kills, 1, "one kill");
  });
});
