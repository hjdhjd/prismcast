/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * encoder.test.ts: Unit tests for the capture extension's video encoder ladder and the one builder its capability ask and its configure share, for the video
 * pump's reading of a pause in its input and of the frame rate the tab delivers, for the audio pump's timeline functions beside them, and for the frame writer's
 * hold of the video until its clock is placed and its report of a frame rate. The ladder puts the acceleration before the bitrate mode, so its order is read
 * step by step for each mode, and the builder is read whole for the step's mode and acceleration beside the codec family's bitstream block. The video pump's
 * pause is read on plain timestamps, on each side of its bound and at it, its delivered rate and the rate a retune configures on plain counts and rates, on each
 * side of the floor, the ceiling and the dead band, and what a measurement window decides on plain readings, each agreement read beside the window that carried
 * its candidate. The encoding's own handling of those decisions is read by running it over a stubbed VideoEncoder global and frames that carry only a
 * timestamp, through the recording's frame writer: what it reports and configures for a steady page, across a pause, and for a page whose reading flips. The
 * audio pump's functions are read on plain timings and layouts, with no AudioData: the expectation each buffer leaves for the next, the gap a buffer reads
 * against it and the tolerance around it, the plan of the silence that fills a gap, and the init of a slice of silence in each sample format. The writer is
 * read over a socket double and chunk-shaped objects, each frame it sends read back through the host's own reader.
 *
 * The suite sits at the capture module's root rather than beside the encoder, because the host's program excludes the extension's directory and the extension's
 * programs include only the sources Chrome runs, so a suite beside the encoder would sit in no typecheck or lint program. The encoder's source reaches this
 * suite through its import, and the reference directive below brings in the declaration file the recording worker's program includes for the encoder members
 * the libraries leave out.
 */

// eslint-disable-next-line @typescript-eslint/triple-slash-reference -- the declaration file is a global script, which no import can bring in.
/// <reference path="./extension/recordingWorker/encoder/codecs.d.ts" />
import type { AudioBufferLayout, AudioBufferTiming } from "./extension/recordingWorker/encoder/audio.ts";
import type { EncoderStep, RateWindowReading, VideoCapture } from "./extension/recordingWorker/encoder/video.ts";
import { RATE_WINDOW_US, deliveredFrameRate, encoderAttempts, rateWindowDecision, retunedFrameRate, startVideoEncoding, videoEncoderConfig,
  videoInputGapUs } from "./extension/recordingWorker/encoder/video.ts";
import { SAMPLE_FRAME, readSampleFrame } from "./mux/frames.ts";
import { audioGapUs, expectedNextUs, silenceInit, silenceSlices } from "./extension/recordingWorker/encoder/audio.ts";
import { describe, test } from "node:test";
import type { SampleFrame } from "./mux/frames.ts";
import assert from "node:assert/strict";
import { createSampleFrameWriter } from "./extension/recordingWorker/encoder/frames.ts";

// The capture every builder row configures, less the codec string the row states. The numbers are incidental - what matters is that they arrive unchanged.
const CAPTURE: Omit<VideoCapture, "codec"> = { bitrate: 8000000, frameRate: 60, height: 1080, width: 1920 };

describe("encoderAttempts", () => {

  test("a constant request asks a hardware encoder at constant and then at variable, and only then no preference at each", () => {

    // Acceleration comes before the mode, so a hardware encoder that refuses a constant rate is asked at a variable one before any software encoder is.
    const expected: EncoderStep[] = [

      { acceleration: "prefer-hardware", bitrateMode: "constant" },
      { acceleration: "prefer-hardware", bitrateMode: "variable" },
      { acceleration: "no-preference", bitrateMode: "constant" },
      { acceleration: "no-preference", bitrateMode: "variable" }
    ];

    assert.deepEqual(encoderAttempts("constant"), expected);
  });

  test("a variable request asks each acceleration once, the step that would repeat variable dropped", () => {

    const expected: EncoderStep[] = [

      { acceleration: "prefer-hardware", bitrateMode: "variable" },
      { acceleration: "no-preference", bitrateMode: "variable" }
    ];

    assert.deepEqual(encoderAttempts("variable"), expected);
  });
});

describe("videoEncoderConfig", () => {

  test("carries the step's mode and acceleration beside the avc block for an avc1. codec string", () => {

    assert.deepEqual(videoEncoderConfig({ ...CAPTURE, codec: "avc1.64002A" }, { acceleration: "prefer-hardware", bitrateMode: "constant" }), {

      avc: { format: "avc" },
      bitrate: 8000000,
      bitrateMode: "constant",
      codec: "avc1.64002A",
      framerate: 60,
      hardwareAcceleration: "prefer-hardware",
      height: 1080,
      latencyMode: "realtime",
      width: 1920
    });
  });

  test("carries the step's mode and acceleration beside the hevc block for an hvc1. codec string", () => {

    assert.deepEqual(videoEncoderConfig({ ...CAPTURE, codec: "hvc1.1.6.L123.B0" }, { acceleration: "no-preference", bitrateMode: "variable" }), {

      bitrate: 8000000,
      bitrateMode: "variable",
      codec: "hvc1.1.6.L123.B0",
      framerate: 60,
      hardwareAcceleration: "no-preference",
      height: 1080,
      hevc: { format: "hevc" },
      latencyMode: "realtime",
      width: 1920
    });
  });

  test("carries the step's mode and acceleration with no bitstream block for another codec string", () => {

    // No capture encodes AV1, so an av01. string takes neither family's block.
    assert.deepEqual(videoEncoderConfig({ ...CAPTURE, codec: "av01.0.08M.08" }, { acceleration: "no-preference", bitrateMode: "constant" }), {

      bitrate: 8000000,
      bitrateMode: "constant",
      codec: "av01.0.08M.08",
      framerate: 60,
      hardwareAcceleration: "no-preference",
      height: 1080,
      latencyMode: "realtime",
      width: 1920
    });
  });
});

describe("videoInputGapUs", () => {

  test("reads no pause for a recording's first frame, which no predecessor precedes", () => {

    assert.equal(videoInputGapUs(null, 7000000), 0);
  });

  test("reads no pause for a frame a frame interval past its predecessor", () => {

    assert.equal(videoInputGapUs(1000000, 1033333), 0, "33 ms on is the next frame at 30 frames a second");
  });

  test("reads no pause for a frame exactly half a second past its predecessor", () => {

    assert.equal(videoInputGapUs(1000000, 1500000), 0, "the bound itself is within it");
  });

  test("reads the difference for a frame past half a second from its predecessor", () => {

    assert.equal(videoInputGapUs(1000000, 1500001), 500001, "a microsecond past the bound reads the pause");
    assert.equal(videoInputGapUs(1000000, 2500000), 1500000, "and so does a pause of a second and a half");
  });
});

describe("deliveredFrameRate", () => {

  test("reads a four-second window of 120 frames as 30 frames a second", () => {

    assert.equal(deliveredFrameRate(120, 4000000), 30);
  });

  test("reads a four-second window of 240 frames as 60 frames a second", () => {

    assert.equal(deliveredFrameRate(240, 4000000), 60);
  });
});

// The floor and the ceiling every retune row reads unless it states its own: the floor half of a 60 fps request, and the request itself.
const RETUNE_BOUNDS = { ceiling: 60, floor: 30 };

describe("retunedFrameRate", () => {

  test("retunes a 60 fps encoder to the 30 fps the page delivers", () => {

    assert.equal(retunedFrameRate({ ...RETUNE_BOUNDS, configured: 60, delivered: 30 }), 30);
  });

  test("holds a 24 fps delivery at the floor", () => {

    assert.equal(retunedFrameRate({ ...RETUNE_BOUNDS, configured: 60, delivered: 24 }), 30, "the floor bounds how far the per-frame budget can inflate");
  });

  test("keeps the rate for a delivery inside the dead band", () => {

    assert.equal(retunedFrameRate({ ...RETUNE_BOUNDS, configured: 60, delivered: 59 }), null, "a frame short of the configured rate retunes nothing");
    assert.equal(retunedFrameRate({ ...RETUNE_BOUNDS, configured: 30, delivered: 31 }), null, "and neither does a frame over it");
  });

  test("retunes a 30 fps encoder back up to a 60 fps delivery", () => {

    assert.equal(retunedFrameRate({ ...RETUNE_BOUNDS, configured: 30, delivered: 60 }), 60);
  });

  test("holds a delivery past the request at the ceiling", () => {

    assert.equal(retunedFrameRate({ ...RETUNE_BOUNDS, configured: 30, delivered: 90 }), 60, "the requested rate is the ceiling");
  });

  test("retunes nothing under a floor equal to the request", () => {

    assert.equal(retunedFrameRate({ ceiling: 60, configured: 60, delivered: 30, floor: 60 }), null, "the host's no-retune floor holds the encoder at its rate");
  });
});

// The reading a decision row starts from, less the rate its window delivered: an encoder still at its request, no candidate carried and no rate reported.
const AT_REQUEST: Omit<RateWindowReading, "delivered"> = { ...RETUNE_BOUNDS, configured: 60, pending: null, settled: false };

describe("rateWindowDecision", () => {

  test("carries a first window's reading of the configured rate forward and reports nothing", () => {

    assert.deepEqual(rateWindowDecision({ ...AT_REQUEST, delivered: 60 }), { pending: 60, report: null });
  });

  test("reports the settlement when a second window agrees on the configured rate", () => {

    const first = rateWindowDecision({ ...AT_REQUEST, delivered: 60 });

    assert.deepEqual(rateWindowDecision({ ...AT_REQUEST, delivered: 59, pending: first.pending }), { pending: null, report: "settled" },
      "a delivery inside the dead band agrees on the configured rate");
  });

  test("reports nothing when a window agrees with the last on the configured rate after the settlement", () => {

    const settled = { ...AT_REQUEST, settled: true };
    const first = rateWindowDecision({ ...settled, delivered: 60 });

    assert.deepEqual(first, { pending: 60, report: null }, "the first window carries the configured rate");
    assert.deepEqual(rateWindowDecision({ ...settled, delivered: 60, pending: first.pending }), { pending: null, report: null }, "and the agreement reports nothing");
  });

  test("carries a lower target forward and reports the retune when the next window agrees on it", () => {

    const first = rateWindowDecision({ ...AT_REQUEST, delivered: 30 });

    assert.deepEqual(first, { pending: 30, report: null }, "the first window carries its target");
    assert.deepEqual(rateWindowDecision({ ...AT_REQUEST, delivered: 30, pending: first.pending }), { pending: null, rate: 30, report: "retune" },
      "and the next window's agreement is a retune");
  });

  test("carries the newer target and reports nothing when a window reads a target other than the one the last carried", () => {

    assert.deepEqual(rateWindowDecision({ ...AT_REQUEST, delivered: 40, pending: 30 }), { pending: 40, report: null });
  });

  test("retunes back up to the ceiling once consecutive windows read it after a retune", () => {

    // The encoder retuned below the request and reported that rate, so a delivery back at the request is a retune whatever the settlement reads.
    const retuned = { ...AT_REQUEST, configured: 30, settled: true };
    const first = rateWindowDecision({ ...retuned, delivered: 60 });

    assert.deepEqual(first, { pending: 60, report: null }, "the first window at the request carries it");
    assert.deepEqual(rateWindowDecision({ ...retuned, delivered: 60, pending: first.pending }), { pending: null, rate: 60, report: "retune" },
      "and the second retunes back up");
  });
});

/**
 * Lays the capture timestamps of a page delivering a steady rate over a span of capture time, as the tab's track stamps its frames.
 * @param fps - The rate the page delivers.
 * @param fromUs - The first frame's capture timestamp in microseconds.
 * @param spanUs - The capture time the frames span, in microseconds.
 * @returns The timestamps, in order.
 */
function steadyDelivery(fps: number, fromUs: number, spanUs: number): number[] {

  return Array.from({ length: Math.round((fps * spanUs) / 1000000) }, (_, index) => fromUs + Math.round((index * 1000000) / fps));
}

/**
 * Runs the real video encoding over frames at the capture timestamps given, its configuration's frame rate and its floor the retune rows' ceiling and floor.
 * The VideoEncoder global is a stub for the run's length that records each configure's frame rate and encodes nothing, each frame carries only its timestamp
 * and the close the pump calls once it has taken it, and the writer is the recording's own over a socket double, each frame it sends read back through the
 * host's reader. The pump takes the frames in order, so the last frame's close ends the run once every frame has been measured.
 * @param timestamps - The capture timestamps of the frames the track delivers, in order.
 * @returns Each rate report as its configured and delivered rates, each pause the writer reported in microseconds, and the frame rate of each configure, the
 * encoding's own start first.
 */
async function encodeDelivery(timestamps: readonly number[]): Promise<{ configures: (number | undefined)[]; gaps: number[]; rates: number[][] }> {

  const configures: (number | undefined)[] = [];
  const drained = Promise.withResolvers<undefined>();
  const frames: SampleFrame[] = [];
  const last = timestamps.length - 1;
  const realVideoEncoder = globalThis.VideoEncoder;
  const socket = { readyState: WebSocket.OPEN, send: (message: Uint8Array): void => { frames.push(readSampleFrame(Buffer.from(message))); } };

  // The stub carries the state and the queue size the encoding reads before it encodes or retunes. It never calls the output callback, because no row reads an
  // encoded chunk.
  globalThis.VideoEncoder = class {

    encodeQueueSize = 0;

    state: CodecState = "unconfigured";

    close(): void {

      this.state = "closed";
    }

    configure(config: VideoEncoderConfig): void {

      this.state = "configured";
      configures.push(config.framerate);
    }

    encode(): void {

      // A stub encodes nothing.
    }
  } as unknown as typeof VideoEncoder;

  const readable = new ReadableStream<VideoFrame>({

    start: (controller): void => {

      for(const [ index, timestamp ] of timestamps.entries()) {

        const close = (index === last) ? (): void => { drained.resolve(undefined); } : (): void => undefined;

        controller.enqueue({ close, timestamp } as unknown as VideoFrame);
      }

      controller.close();
    }
  });

  const encoding = startVideoEncoding({

    config: { codec: "avc1.640028", framerate: RETUNE_BOUNDS.ceiling, height: 720, width: 1280 },
    keyFrameIntervalUs: 2000000,
    minFrameRate: RETUNE_BOUNDS.floor,
    onError: (error: unknown): void => { drained.reject(error); },
    onFirstFrame: (): void => undefined,
    readable,
    shedBoundFrames: 30,
    writer: createSampleFrameWriter(socket as unknown as WebSocket)
  });

  try {

    await drained.promise;
  } finally {

    encoding.stop();
    globalThis.VideoEncoder = realVideoEncoder;
  }

  return {

    configures,
    gaps: frames.filter((frame) => frame.kind === SAMPLE_FRAME.kinds.videoGap).map((frame) => frame.timestampUs),
    rates: frames.filter((frame) => frame.kind === SAMPLE_FRAME.kinds.videoRate).map((frame) => [ frame.timestampUs, frame.durationUs ])
  };
}

describe("startVideoEncoding - the rate window", () => {

  test("reports a steady 60 fps page's rate once under a 60 fps configuration", async () => {

    const { configures, rates } = await encodeDelivery(steadyDelivery(60, 0, 20000000));

    assert.deepEqual(rates, [[ 60, 60 ]], "the settlement is reported once, however many windows agree after it");
    assert.deepEqual(configures, [60], "and nothing is configured past the start");
  });

  test("reports nothing more after a two-second pause followed by the same steady delivery", async () => {

    // The host already holds the rate reported before the pause, so the windows that agree on it after the pause report nothing.
    const { gaps, rates } = await encodeDelivery([ ...steadyDelivery(60, 0, 10000000), ...steadyDelivery(60, 12000000, 10000000) ]);

    assert.equal(gaps.length, 1, "the freeze reads as one pause");
    assert.deepEqual(rates, [[ 60, 60 ]], "the settlement before the pause is the recording's one report");
  });

  test("reports a retune for a 30 fps delivery after the pause and configures the encoder at 30", async () => {

    // A delivery that moved past the dead band during the pause is a retune, whatever was reported before the pause.
    const { configures, rates } = await encodeDelivery([ ...steadyDelivery(60, 0, 10000000), ...steadyDelivery(30, 12000000, 10000000) ]);

    assert.deepEqual(rates, [ [ 60, 60 ], [ 30, 30 ] ], "the settlement before the pause, then the retune after it");
    assert.deepEqual(configures, [ 60, 30 ], "and the retune configures the encoder at the rate it reports");
  });

  test("reports nothing for a page whose reading flips every window", async () => {

    // Each window reads the other rate from the window before it, so no window reads the candidate the last one carried and the candidate is only ever carried
    // forward.
    const flipping = [ 60, 30, 60, 30, 60, 30 ].flatMap((fps, index) => steadyDelivery(fps, index * RATE_WINDOW_US, RATE_WINDOW_US));
    const { configures, rates } = await encodeDelivery(flipping);

    assert.deepEqual(rates, [], "no window reports");
    assert.deepEqual(configures, [60], "and nothing is configured past the start");
  });
});

// A buffer of 480 frames at 48 kHz, ten milliseconds of audio, stamped at a capture timestamp. Half of it, the gap tolerance, is 5000 microseconds.
function tenMillisecondBuffer(timestamp: number): AudioBufferTiming {

  return { numberOfFrames: 480, sampleRate: 48000, timestamp };
}

describe("expectedNextUs", () => {

  test("advances a buffer's timestamp by its frames at its sample rate", () => {

    assert.equal(expectedNextUs(tenMillisecondBuffer(5000000)), 5010000);
  });

  test("rounds to the nearest microsecond the duration of the buffer the tab capture delivers, which is no whole number of them", () => {

    // 441 frames at 48 kHz last 9187.5 microseconds, so a truncation reads a microsecond short of the rounding.
    assert.equal(expectedNextUs({ numberOfFrames: 441, sampleRate: 48000, timestamp: 5000000 }), 5009188);
  });
});

describe("audioGapUs", () => {

  test("reads no gap for a recording's first buffer, which no expectation precedes", () => {

    assert.equal(audioGapUs(null, tenMillisecondBuffer(7000000)), 0);
  });

  test("reads no gap for a timestamp within half a buffer of the expectation, on either side", () => {

    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(1004000)), 0, "four milliseconds late is the platform's rounding");
    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(996000)), 0, "and so is four milliseconds early");
  });

  test("reads no gap for a timestamp exactly half a buffer from the expectation, on either side", () => {

    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(1005000)), 0, "half a buffer late is still the platform's rounding");
    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(995000)), 0, "and so is half a buffer early");
  });

  test("reads the signed difference for a timestamp a microsecond past half a buffer from the expectation, on either side", () => {

    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(1005001)), 5001, "a microsecond past half a buffer late reads a positive gap");
    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(994999)), -5001, "and a microsecond past it early a negative gap");
  });

  test("reads the signed difference for a timestamp past half a buffer from the expectation, on either side", () => {

    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(1006000)), 6000, "a buffer past the expectation reads a positive gap");
    assert.equal(audioGapUs(1000000, tenMillisecondBuffer(994000)), -6000, "and one ahead of it a negative gap");
  });
});

describe("silenceSlices", () => {

  // A gap of nearly three seconds read against an expectation of five seconds, the buffer that follows it arriving at the expectation plus the gap.
  const EXPECTED_US = 5000000;
  const GAP_US = 2912412;

  test("plans a gap's frames at the buffer's sample rate in slices of at most a second, each stamped onward from the expectation", () => {

    assert.deepEqual(silenceSlices(GAP_US, { numberOfFrames: 441, sampleRate: 48000, timestamp: EXPECTED_US + GAP_US }), [

      { frames: 48000, timestampUs: 5000000 },
      { frames: 48000, timestampUs: 6000000 },
      { frames: 43796, timestampUs: 7000000 }
    ]);
  });

  test("plans the same gap at the rate of a buffer at another sample rate", () => {

    // The frames are the buffer's own, so a 44.1 kHz buffer's gap is planned at 44.1 kHz rather than at the encoder's rate.
    assert.deepEqual(silenceSlices(GAP_US, { numberOfFrames: 441, sampleRate: 44100, timestamp: EXPECTED_US + GAP_US }), [

      { frames: 44100, timestampUs: 5000000 },
      { frames: 44100, timestampUs: 6000000 },
      { frames: 40237, timestampUs: 7000000 }
    ]);
  });

  test("plans nothing for a gap that is not positive", () => {

    assert.deepEqual(silenceSlices(-6000, tenMillisecondBuffer(994000)), [], "a negative gap has nothing to fill");
    assert.deepEqual(silenceSlices(0, tenMillisecondBuffer(1000000)), [], "and neither has no gap");
  });
});

describe("silenceInit", () => {

  test("carries the frames, the layout's format, channels and rate, and the timestamp as given", () => {

    const layout: AudioBufferLayout = { format: "f32-planar", numberOfChannels: 2, sampleRate: 48000 };
    const { format, numberOfChannels, numberOfFrames, sampleRate, timestamp } = silenceInit(layout, 480, 5000000);

    assert.deepEqual({ format, numberOfChannels, numberOfFrames, sampleRate, timestamp },
      { format: "f32-planar", numberOfChannels: 2, numberOfFrames: 480, sampleRate: 48000, timestamp: 5000000 });
  });

  test("sizes its data at the frames' samples in every channel at each format's width, planar and interleaved alike", () => {

    // Ten frames in two channels, at one, two or four bytes a sample.
    const expectedBytes: Readonly<Record<AudioSampleFormat, number>> = { f32: 80, "f32-planar": 80, s16: 40, "s16-planar": 40, s32: 80, "s32-planar": 80,
      u8: 20, "u8-planar": 20 };

    for(const [ format, bytes ] of Object.entries(expectedBytes) as [ AudioSampleFormat, number ][]) {

      assert.equal(silenceInit({ format, numberOfChannels: 2, sampleRate: 48000 }, 10, 0).data.byteLength, bytes, format + " silence takes its width");
    }
  });

  test("fills the unsigned 8-bit formats at the midpoint of their range and every other format at zero", () => {

    for(const format of [ "u8", "u8-planar" ] as const) {

      const unsigned = silenceInit({ format, numberOfChannels: 2, sampleRate: 48000 }, 10, 0).data;

      assert.ok(unsigned instanceof Uint8Array, "the data is a byte array");
      assert.ok(unsigned.every((byte) => byte === 0x80), format + " silence sits at 0x80");
    }

    const float = silenceInit({ format: "f32", numberOfChannels: 2, sampleRate: 48000 }, 10, 0).data;

    assert.ok(float instanceof Uint8Array, "the data is a byte array");
    assert.ok(float.every((byte) => byte === 0), "f32 silence is zero");
  });
});

/**
 * Builds a chunk-shaped object: the members the frame writer reads of an encoded chunk, its bytes the payload's text so a frame names the chunk it carries.
 * @param timestamp - The chunk's timestamp in microseconds.
 * @param type - Whether it is a key chunk or a delta chunk.
 * @param payload - The text its bytes carry.
 * @returns The chunk.
 */
function chunkOf(timestamp: number, type: EncodedVideoChunkType, payload: string): EncodedAudioChunk & EncodedVideoChunk {

  const bytes = Buffer.from(payload);

  return { byteLength: bytes.length, copyTo: (destination: Uint8Array): void => { destination.set(bytes); }, duration: 20000, timestamp, type };
}

/**
 * Reads a sent frame as plain values a row compares whole, its payload as text.
 * @param frame - The frame, as the host's reader read it.
 * @returns Its fields.
 */
function plainFrame(frame: SampleFrame): { durationUs: number; key: boolean; kind: number; payload: string; timestampUs: number } {

  return { durationUs: frame.durationUs, key: frame.key, kind: frame.kind, payload: frame.payload.toString(), timestampUs: frame.timestampUs };
}

describe("createSampleFrameWriter", () => {

  test("holds video chunks until the video clock is placed, then sends the clock frame and the held chunks in order on the recording worker's clock, audio unshifted",
    () => {

      /* Video chunks are handed over before the clock is decided, the first carrying the track's description, and an audio chunk between them goes out at
       * once. Placing the clock sends its frame first and then the held chunks in order, each and the description shifted by the offset onto the recording
       * worker's clock; a second placement is ignored, the next video chunk takes the first offset at once, and audio is never shifted.
       */
      const frames: SampleFrame[] = [];
      const socket = { readyState: WebSocket.OPEN, send: (message: Uint8Array): void => { frames.push(readSampleFrame(Buffer.from(message))); } };
      const writer = createSampleFrameWriter(socket as unknown as WebSocket);
      const sent = (): ReturnType<typeof plainFrame>[] => frames.splice(0).map(plainFrame);

      writer.sendVideo(chunkOf(1423152997900, "key", "k0"), { decoderConfig: { codec: "avc1.64002A", description: Buffer.from("avcC") } });
      writer.sendAudio(chunkOf(1563000, "key", "a0"));
      writer.sendVideo(chunkOf(1423153017900, "delta", "d1"));

      assert.deepEqual(sent(), [{ durationUs: 20000, key: false, kind: SAMPLE_FRAME.kinds.audioSample, payload: "a0", timestampUs: 1563000 }],
        "only the audio goes out while the clock is undecided");

      writer.placeVideoClock({ latencyUs: 34000, method: "bridge", offsetUs: -1423151438400 });

      assert.deepEqual(sent(), [

        { durationUs: 0, key: false, kind: SAMPLE_FRAME.kinds.videoClockBridge, payload: "", timestampUs: 34000 },
        { durationUs: 0, key: false, kind: SAMPLE_FRAME.kinds.videoDescription, payload: "avcC", timestampUs: 1559500 },
        { durationUs: 20000, key: true, kind: SAMPLE_FRAME.kinds.videoSample, payload: "k0", timestampUs: 1559500 },
        { durationUs: 20000, key: false, kind: SAMPLE_FRAME.kinds.videoSample, payload: "d1", timestampUs: 1579500 }
      ], "the clock frame with the latency, then the held chunks in order on the recording worker's clock, the description stamped the same");

      writer.placeVideoClock({ latencyUs: 99000, method: "arrival", offsetUs: 0 });
      writer.sendVideo(chunkOf(1423153037900, "delta", "d2"));
      writer.sendAudio(chunkOf(1583000, "key", "a1"));

      assert.deepEqual(sent(), [

        { durationUs: 20000, key: false, kind: SAMPLE_FRAME.kinds.videoSample, payload: "d2", timestampUs: 1599500 },
        { durationUs: 20000, key: false, kind: SAMPLE_FRAME.kinds.audioSample, payload: "a1", timestampUs: 1583000 }
      ], "a second placement is ignored, the next video chunk goes out at once at the first offset, and the audio as stamped");
    });

  test("sends a video rate frame at once, its timestamp the configured rate and its duration the delivered rate, read back through the host's reader", () => {

    // The report goes out with the clock undecided, as a gap does, because it is no video chunk and carries no time the clock places.
    const frames: SampleFrame[] = [];
    const socket = { readyState: WebSocket.OPEN, send: (message: Uint8Array): void => { frames.push(readSampleFrame(Buffer.from(message))); } };
    const writer = createSampleFrameWriter(socket as unknown as WebSocket);

    writer.sendVideoRate(30, 29);

    assert.deepEqual(frames.map(plainFrame), [{ durationUs: 29, key: false, kind: SAMPLE_FRAME.kinds.videoRate, payload: "", timestampUs: 30 }]);
  });
});
