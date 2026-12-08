/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * audio.ts: The recording worker's audio encoding: the stream of the tab's audio track processor, which the offscreen document built and transferred, read
 * into the sink the recording's audio plan names, every frame it produces written to the recording's socket. Where Chrome's AudioEncoder accepts AAC at the
 * rate asked, or at the nearest rate Chrome's Windows encoder takes, the sink is that encoder, producing AAC-LC; where it accepts none, as on Linux, the sink
 * sends each buffer uncompressed for the host's FFmpeg to encode.
 *
 * The encoder runs at 48 kHz in stereo at the plan's bitrate, in the raw AAC format, so the AudioSpecificConfig travels in the description the host's init
 * carries rather than in a header on every frame. The uncompressed sink sends each buffer's samples as interleaved little-endian 32-bit floats with the
 * buffer's own rate and channel count, which the host's encoder resamples to the same 48 kHz in stereo. Every audio buffer, silence included, is closed once
 * it is handed to the sink.
 *
 * The encoder stamps its chunks by the frames it has encoded since the first buffer's capture time, as the host's encoder stamps its frames, so a buffer the track
 * processor discards would shorten the audio timeline for good and pull the sound out of step with the picture. The pump holds the frames it feeds to capture time
 * itself: each buffer's capture timestamp is read against the one expected from its predecessor's timestamp and frame count, a buffer arriving past that expectation has
 * the gap filled with silence ahead of it, and every gap of either sign is reported to the host as an audio gap frame. A difference within half a buffer is the
 * platform's rounding rather than a gap, and the expectation is taken afresh from every real buffer, so no rounding carries forward. The pump runs on the recording
 * worker's own thread, and the queue the document built the track processor with absorbs this thread's pauses, deep enough that an ordinary stall loses no audio at all.
 */

import type { ResolvedEncoder } from "../../../protocol.ts";
import type { SampleFrameWriter } from "./frames.ts";

// The codec string of AAC-LC, the one audio codec a capture encodes.
const AUDIO_CODEC = "mp4a.40.2";

// The audio the encoder produces: 48 kHz in stereo, the rate and layout the host's audio track declares.
const AUDIO_SAMPLE_RATE = 48000;
const AUDIO_CHANNELS = 2;

// The bytes one sample takes in each sample format, planar and interleaved alike, so a buffer of silence is sized for the format it copies.
export const BYTES_PER_SAMPLE: Readonly<Record<AudioSampleFormat, number>> = { f32: 4, "f32-planar": 4, s16: 2, "s16-planar": 2, s32: 4, "s32-planar": 4,
  u8: 1, "u8-planar": 1 };

// The longest silence one AudioData carries, in seconds, so a long gap is filled in bounded pieces rather than one allocation spanning it.
export const SILENCE_SLICE_SECONDS = 1;

// Microseconds in a second, which turns frames at a sample rate into the microseconds every capture timestamp reads in.
const MICROSECONDS_PER_SECOND = 1000000;

// The byte an unsigned 8-bit sample holds at silence, the midpoint of its range.
const U8_SILENCE = 0x80;

/* The AAC rates Chrome's Windows encoder takes, the operating system's own AAC encoder accepting these alone, so a configured rate it refuses is encoded in
 * Chrome at the nearest of them rather than handed to the host.
 */
const WINDOWS_AAC_RATES: readonly number[] = [ 192000, 160000, 128000, 96000 ];

/**
 * The timing of one audio buffer: its frame count, its sample rate and its capture timestamp in microseconds. An AudioData carries each member, and so does a
 * plain object, so the timeline's functions run with no AudioData at all.
 */
export interface AudioBufferTiming {

  readonly numberOfFrames: number;
  readonly sampleRate: number;
  readonly timestamp: number;
}

/**
 * The layout of one audio buffer: its sample format, its channel count and its sample rate, the members a buffer of silence copies from the buffer it precedes.
 */
export interface AudioBufferLayout {

  readonly format: AudioSampleFormat;
  readonly numberOfChannels: number;
  readonly sampleRate: number;
}

/**
 * One running audio encoding.
 */
export interface AudioEncoding {

  // Stops the track processor and closes the sink. Safe to call more than once.
  stop(): void;
}

/**
 * A recording's audio plan: the bits per second its AAC is encoded at, and whether Chrome's AudioEncoder encodes it or the host does, the answer the start's
 * reply carries.
 */
export type AudioPlan = ResolvedEncoder["audio"];

/**
 * Where the pump hands each buffer it takes, silence included: Chrome's AudioEncoder, or the uncompressed sink that sends the samples for the host to encode.
 */
interface AudioSink {

  // Whether the sink takes a buffer now.
  readonly accepting: () => boolean;

  // Closes the sink. Safe to call more than once.
  readonly close: () => void;

  // Takes one buffer, which the pump closes once the sink returns.
  readonly take: (data: AudioData) => void;
}

/**
 * Builds the audio encoder's configuration at a bitrate.
 * @param bitrate - The bitrate, in bits per second.
 * @returns The configuration.
 */
export function audioEncoderConfig(bitrate: number): AudioEncoderConfig {

  return { aac: { format: "aac" }, bitrate, codec: AUDIO_CODEC, numberOfChannels: AUDIO_CHANNELS, sampleRate: AUDIO_SAMPLE_RATE };
}

/**
 * Asks whether the platform encodes AAC at a bitrate.
 * @param bitrate - The bitrate, in bits per second.
 * @returns True when AudioEncoder.isConfigSupported accepts the configuration.
 */
async function isAudioEncodingSupported(bitrate: number): Promise<boolean> {

  return (await AudioEncoder.isConfigSupported(audioEncoderConfig(bitrate))).supported === true;
}

/**
 * Orders the rates Chrome's Windows encoder takes by their distance from a refused rate, the lower first where two lie equally far, leaving out the refused rate
 * itself, which has already been asked.
 * @param bitsPerSecond - The refused rate, in bits per second.
 * @returns The rates to ask in turn.
 */
export function nearestAacRates(bitsPerSecond: number): number[] {

  const distance = (rate: number): number => Math.abs(rate - bitsPerSecond);

  return WINDOWS_AAC_RATES.filter((rate) => rate !== bitsPerSecond).toSorted((left, right) => (distance(left) - distance(right)) || (left - right));
}

/**
 * Answers a recording's audio plan: Chrome's AudioEncoder at the configured rate where it accepts AAC at that rate, at the nearest rate it accepts where it
 * refuses that one, as Chrome on Windows accepts only the rates of its own encoder, and the host at the configured rate where it accepts none, as on a system
 * whose Chrome has no AAC encoder.
 * @param bitsPerSecond - The configured rate, in bits per second.
 * @returns The plan.
 */
export async function resolveAudioPlan(bitsPerSecond: number): Promise<AudioPlan> {

  for(const rate of [ bitsPerSecond, ...nearestAacRates(bitsPerSecond) ]) {

    // eslint-disable-next-line no-await-in-loop -- each rate is asked only once the one before it was refused.
    if(await isAudioEncodingSupported(rate)) {

      return { bitsPerSecond: rate, encoder: "chrome" };
    }
  }

  return { bitsPerSecond, encoder: "host" };
}

/**
 * Returns the capture timestamp the buffer after this one is expected at: this buffer's timestamp plus its frames at its sample rate.
 * @param timing - The buffer.
 * @returns The expected timestamp in microseconds, rounded to the nearest.
 */
export function expectedNextUs(timing: AudioBufferTiming): number {

  return Math.round(timing.timestamp + ((timing.numberOfFrames * MICROSECONDS_PER_SECOND) / timing.sampleRate));
}

/**
 * Returns the gap between a buffer's capture timestamp and the one expected from its predecessor. A difference within half the buffer's own duration is no
 * gap, the tolerance that admits the platform's rounding of each timestamp and never a whole buffer lost or repeated. The expectation is taken afresh from every
 * real buffer, so a slow drift between the buffers' timestamps and their frame counts, under half a buffer at each step, would never read as a gap, and none is
 * looked for: the tab capture generates its audio and stamps each buffer from one clock, the recording worker's own, the clock the video's timestamps are carried
 * onto before they cross the socket, so the frames a buffer holds and the time its timestamp advances come from one source.
 * @param expectedUs - The timestamp expected from the predecessor, or null for a recording's first buffer, which has none.
 * @param timing - The buffer.
 * @returns The signed gap in microseconds, positive when the buffer's timestamp lies past the expectation, or 0 when no expectation stands or the difference lies
 * within the tolerance.
 */
export function audioGapUs(expectedUs: number | null, timing: AudioBufferTiming): number {

  if(expectedUs === null) {

    return 0;
  }

  const gapUs = timing.timestamp - expectedUs;
  const toleranceUs = (timing.numberOfFrames * MICROSECONDS_PER_SECOND) / (2 * timing.sampleRate);

  return (Math.abs(gapUs) <= toleranceUs) ? 0 : gapUs;
}

/**
 * Plans the silence that fills a gap: the gap's frames at the buffer's sample rate, rounded to the nearest, in slices of at most SILENCE_SLICE_SECONDS of
 * frames, each stamped onward from the expectation the gap was read against.
 * @param gapUs - The gap, as audioGapUs read it for the buffer.
 * @param timing - The buffer the gap precedes.
 * @returns The slices in order, each its frame count and its timestamp in microseconds, and none for a gap that is not positive.
 */
export function silenceSlices(gapUs: number, timing: AudioBufferTiming): readonly { readonly frames: number; readonly timestampUs: number }[] {

  const expectedUs = timing.timestamp - gapUs;
  const sliceFrames = SILENCE_SLICE_SECONDS * timing.sampleRate;
  const totalFrames = Math.round((gapUs * timing.sampleRate) / MICROSECONDS_PER_SECOND);
  const slices: { frames: number; timestampUs: number }[] = [];

  for(let offset = 0; offset < totalFrames; offset += sliceFrames) {

    slices.push({ frames: Math.min(sliceFrames, totalFrames - offset), timestampUs: expectedUs + Math.round((offset * MICROSECONDS_PER_SECOND) / timing.sampleRate) });
  }

  return slices;
}

/**
 * Builds the init of a buffer of silence in a layout: the layout's format, channel count and sample rate, with data of the frames' samples in every channel at
 * the format's width. Silence is zero in every format but the unsigned 8-bit ones, whose zero sits at the midpoint of their range, and every sample holds the
 * same bytes, so planar and interleaved layouts fill alike.
 * @param layout - The layout the silence takes, that of the buffer it precedes.
 * @param frames - The frames of silence.
 * @param timestampUs - Its capture timestamp in microseconds.
 * @returns The init.
 */
export function silenceInit(layout: AudioBufferLayout, frames: number, timestampUs: number): AudioDataInit {

  const { format, numberOfChannels, sampleRate } = layout;
  const data = new Uint8Array(frames * numberOfChannels * BYTES_PER_SAMPLE[format]).fill(format.startsWith("u8") ? U8_SILENCE : 0);

  return { data, format, numberOfChannels, numberOfFrames: frames, sampleRate, timestamp: timestampUs };
}

/**
 * What an audio encoding runs with.
 */
export interface StartAudioEncodingOptions {

  // Called with the encoder's or the track processor's failure, or a buffer the uncompressed sink refuses.
  readonly onError: (error: unknown) => void;

  // Called once, when the pump reads its first audio buffer, with that buffer's capture timestamp in microseconds on this worker's clock, the realm the
  // transferred stream's buffers are stamped against.
  readonly onFirstData: (timestampUs: number) => void;

  // The recording's audio plan, which names the sink and the rate Chrome's encoder is configured at.
  readonly plan: AudioPlan;

  // The audio track processor's stream, which the offscreen document built and transferred to this worker.
  readonly readable: ReadableStream<AudioData>;

  // The recording's frame writer.
  readonly writer: SampleFrameWriter;
}

/**
 * Builds the sink that hands each buffer to Chrome's AudioEncoder, configured for AAC at a rate, every chunk it outputs written to the recording's socket. The
 * encoder takes a buffer only while it reads configured, so an encoder the platform closed with an error is handed nothing more.
 * @param options - What the sink runs with.
 * @param options.bitsPerSecond - The rate the encoder is configured at.
 * @param options.onError - Called with the encoder's failure.
 * @param options.writer - The recording's frame writer.
 * @returns The sink.
 */
function chromeSink({ bitsPerSecond, onError, writer }: { bitsPerSecond: number; onError: (error: unknown) => void; writer: SampleFrameWriter }): AudioSink {

  const encoder = new AudioEncoder({

    error: (error: DOMException): void => {

      onError(error);
    },
    output: (chunk: EncodedAudioChunk, metadata?: EncodedAudioChunkMetadata): void => {

      writer.sendAudio(chunk, metadata);
    }
  });

  encoder.configure(audioEncoderConfig(bitsPerSecond));

  return {

    accepting: (): boolean => encoder.state === "configured",
    close: (): void => {

      if(encoder.state !== "closed") {

        encoder.close();
      }
    },
    take: (data: AudioData): void => {

      encoder.encode(data);
    }
  };
}

/**
 * Reads a buffer's samples in the order FFmpeg's f32le reads them: each channel's plane copied out as 32-bit floats, the planar form WebCodecs converts every
 * sample format to, and the planes interleaved frame by frame as little-endian floats whatever the platform's own byte order.
 * @param data - The buffer.
 * @returns The interleaved samples' bytes.
 */
function interleavedSamples(data: AudioData): Uint8Array {

  const { numberOfChannels: channels, numberOfFrames: frames } = data;
  const samples = new Uint8Array(frames * channels * BYTES_PER_SAMPLE.f32);
  const view = new DataView(samples.buffer);

  for(let planeIndex = 0; planeIndex < channels; planeIndex++) {

    const plane = new Float32Array(frames);

    data.copyTo(plane, { format: "f32-planar", planeIndex });

    for(const [ frame, sample ] of plane.entries()) {

      view.setFloat32(((frame * channels) + planeIndex) * BYTES_PER_SAMPLE.f32, sample, true);
    }
  }

  return samples;
}

/**
 * Builds the sink that sends each buffer uncompressed for the host to encode, as an uncompressed audio frame carrying the buffer's rate and channel count. The
 * host's encoder reads every buffer at the rate and channel count of the recording's first, so a buffer whose rate or channel count differs from the first is
 * refused, a failure the pump reports.
 * @param writer - The recording's frame writer.
 * @returns The sink.
 */
function uncompressedSink(writer: SampleFrameWriter): AudioSink {

  let first: { channels: number; sampleRate: number } | null = null;

  return {

    accepting: (): boolean => true,

    // The sink holds nothing to close.
    close: (): void => undefined,
    take: (data: AudioData): void => {

      first ??= { channels: data.numberOfChannels, sampleRate: data.sampleRate };

      if((data.numberOfChannels !== first.channels) || (data.sampleRate !== first.sampleRate)) {

        throw new Error("The capture extension's tab audio changed from " + String(first.sampleRate) + " Hz in " + String(first.channels) + " channels to " +
          String(data.sampleRate) + " Hz in " + String(data.numberOfChannels) + " channels.");
      }

      writer.sendAudioPcm({ channels: data.numberOfChannels, sampleRate: data.sampleRate, samples: interleavedSamples(data), timestampUs: data.timestamp });
    }
  };
}

/**
 * Starts encoding an audio track from its track processor's stream, through the sink the recording's plan names.
 * @param options - What the encoding runs with.
 * @returns The running encoding.
 */
export function startAudioEncoding(options: StartAudioEncodingOptions): AudioEncoding {

  const { onError, onFirstData, plan, readable, writer } = options;

  // The capture timestamp the next buffer is expected at, taken from the last buffer encoded, and null until the first, so every recording starts afresh.
  let expectedUs: number | null = null;
  let seenFirstData = false;
  let stopped = false;

  const sink = (plan.encoder === "chrome") ? chromeSink({ bitsPerSecond: plan.bitsPerSecond, onError, writer }) : uncompressedSink(writer);
  const reader = readable.getReader();

  /* Hands the silence that fills a gap ahead of the buffer it precedes to the sink, slice by slice, each slice closed once the sink has taken it, and answers the
   * microseconds filled. The silence takes the buffer's own layout, so a buffer whose format the platform leaves unstated has no layout to give it, and its gap
   * goes unfilled and is reported with none.
   */
  const fill = (gapUs: number, data: AudioData): number => {

    const { format } = data;
    const slices = silenceSlices(gapUs, data);

    if((format === null) || (slices.length === 0)) {

      return 0;
    }

    const layout: AudioBufferLayout = { format, numberOfChannels: data.numberOfChannels, sampleRate: data.sampleRate };

    for(const slice of slices) {

      const silence = new AudioData(silenceInit(layout, slice.frames, slice.timestampUs));

      try {

        sink.take(silence);
      } finally {

        silence.close();
      }
    }

    return Math.round((slices.reduce((total, slice) => total + slice.frames, 0) * MICROSECONDS_PER_SECOND) / data.sampleRate);
  };

  // Hands one buffer to the sink, or drops it when the sink cannot take it, after the silence that fills any gap ahead of it, reporting each gap to the host
  // and taking the next buffer's expectation from this one.
  const take = (data: AudioData): void => {

    if(!seenFirstData) {

      seenFirstData = true;
      onFirstData(data.timestamp);
    }

    if(stopped || !sink.accepting()) {

      return;
    }

    const gapUs = audioGapUs(expectedUs, data);

    if(gapUs !== 0) {

      writer.sendAudioGap(gapUs, fill(gapUs, data));
    }

    expectedUs = expectedNextUs(data);
    sink.take(data);
  };

  // Reads the track until the processor's stream ends or is cancelled, closing every buffer once it is taken.
  const pump = async (): Promise<void> => {

    for(;;) {

      // eslint-disable-next-line no-await-in-loop -- sequential single-reader stream consumption.
      const { done, value } = await reader.read();

      if(done) {

        return;
      }

      try {

        take(value);
      } finally {

        value.close();
      }
    }
  };

  void pump().catch((error: unknown) => {

    if(!stopped) {

      onError(error);
    }
  });

  return {

    stop: (): void => {

      if(stopped) {

        return;
      }

      stopped = true;
      void reader.cancel().catch(() => { /* A reader whose stream already ended has nothing left to cancel. */ });
      sink.close();
    }
  };
}
