/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * audio.ts: The offscreen document's audio encoding: the tab's audio track read through a track processor into a WebCodecs AudioEncoder producing AAC-LC, every
 * output chunk written to the recording's socket.
 *
 * The encoder runs at 48 kHz in stereo at the bitrate the host asked for, in the raw AAC format, so the AudioSpecificConfig travels in the description the host's
 * init carries rather than in a header on every frame. Every audio buffer, silence included, is closed once it is handed to the encoder.
 *
 * The encoder stamps its chunks by the frames it has encoded since the first buffer's capture time, so a buffer the track processor discards would shorten the
 * audio timeline for good and pull the sound out of step with the picture. The pump holds the frames it feeds to capture time itself: each buffer's capture
 * timestamp is read against the one expected from its predecessor's timestamp and frame count, a buffer arriving past that expectation has the gap filled with
 * silence ahead of it, and every gap of either sign is reported to the host as an audio gap frame. A difference within half a buffer is the platform's rounding
 * rather than a gap, and the expectation is taken afresh from every real buffer, so no rounding carries forward. The track processor's queue is explicit rather
 * than Chrome's own, deep enough that an ordinary stall of the document's main thread loses no audio at all.
 */
import type { SampleFrameWriter } from "./frames.ts";

// The codec string of AAC-LC, the one audio codec a capture encodes.
export const AUDIO_CODEC = "mp4a.40.2";

// The audio the encoder produces: 48 kHz in stereo, the rate and layout the host's audio track declares.
const AUDIO_SAMPLE_RATE = 48000;
const AUDIO_CHANNELS = 2;

/* The track processor's queue, in audio buffers. Chrome discards the oldest buffer once the queue is full, and the tab capture delivers its audio in buffers of
 * roughly ten milliseconds, so a queue this deep holds several seconds of it: deep enough for a main-thread stall of a few seconds to lose nothing, while a
 * longer one loses audio the fill replaces with silence.
 */
export const AUDIO_QUEUE_BUFFERS = 500;

// The bytes one sample takes in each sample format, planar and interleaved alike, so a buffer of silence is sized for the format it copies.
export const BYTES_PER_SAMPLE: Readonly<Record<AudioSampleFormat, number>> = { f32: 4, "f32-planar": 4, s16: 2, "s16-planar": 2, s32: 4, "s32-planar": 4,
  u8: 1, "u8-planar": 1 };

// The longest silence one AudioData carries, in seconds, so a long gap is filled in bounded pieces rather than one allocation spanning it.
export const SILENCE_SLICE_SECONDS = 1;

// Microseconds in a second, which turns frames at a sample rate into the microseconds every capture timestamp reads in.
const MICROSECONDS_PER_SECOND = 1000000;

// The byte an unsigned 8-bit sample holds at silence, the midpoint of its range.
const U8_SILENCE = 0x80;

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

  // Stops the track processor and closes the encoder. Safe to call more than once.
  stop(): void;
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
export async function isAudioEncodingSupported(bitrate: number): Promise<boolean> {

  return (await AudioEncoder.isConfigSupported(audioEncoderConfig(bitrate))).supported === true;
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
 * looked for: the tab capture generates its audio and stamps each buffer from one clock, the document's own, the clock the video's timestamps are carried onto
 * before they cross the socket, so the frames a buffer holds and the time its timestamp advances come from one source.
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

  // The bitrate, in bits per second.
  readonly bitrate: number;

  // Called with the encoder's or the track processor's failure.
  readonly onError: (error: unknown) => void;

  // Called once, when the track processor delivers its first audio buffer, with that buffer's capture timestamp in microseconds on the document's clock.
  readonly onFirstData: (timestampUs: number) => void;

  // The audio track.
  readonly track: MediaStreamTrack;

  // The recording's frame writer.
  readonly writer: SampleFrameWriter;
}

/**
 * Starts encoding an audio track.
 * @param options - What the encoding runs with.
 * @returns The running encoding.
 */
export function startAudioEncoding(options: StartAudioEncodingOptions): AudioEncoding {

  const { bitrate, onError, onFirstData, track, writer } = options;

  // The capture timestamp the next buffer is expected at, taken from the last buffer encoded, and null until the first, so every recording starts afresh.
  let expectedUs: number | null = null;
  let seenFirstData = false;
  let stopped = false;

  const encoder = new AudioEncoder({

    error: (error: DOMException): void => {

      onError(error);
    },
    output: (chunk: EncodedAudioChunk, metadata?: EncodedAudioChunkMetadata): void => {

      writer.sendAudio(chunk, metadata);
    }
  });

  encoder.configure(audioEncoderConfig(bitrate));

  const reader = new MediaStreamTrackProcessor<AudioData>({ maxBufferSize: AUDIO_QUEUE_BUFFERS, track }).readable.getReader();

  /* Encodes the silence that fills a gap ahead of the buffer it precedes, slice by slice, each slice closed once it is handed to the encoder, and answers the
   * microseconds encoded. The silence takes the buffer's own layout, so a buffer whose format the platform leaves unstated has no layout to give it, and its gap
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

        encoder.encode(silence);
      } finally {

        silence.close();
      }
    }

    return Math.round((slices.reduce((total, slice) => total + slice.frames, 0) * MICROSECONDS_PER_SECOND) / data.sampleRate);
  };

  // Encodes one buffer, or drops it when the encoder cannot take it, after the silence that fills any gap ahead of it, reporting each gap to the host and taking
  // the next buffer's expectation from this one.
  const take = (data: AudioData): void => {

    if(!seenFirstData) {

      seenFirstData = true;
      onFirstData(data.timestamp);
    }

    if(stopped || (encoder.state !== "configured")) {

      return;
    }

    const gapUs = audioGapUs(expectedUs, data);

    if(gapUs !== 0) {

      writer.sendAudioGap(gapUs, fill(gapUs, data));
    }

    expectedUs = expectedNextUs(data);
    encoder.encode(data);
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

      if(encoder.state !== "closed") {

        encoder.close();
      }
    }
  };
}
