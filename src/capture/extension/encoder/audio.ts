/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * audio.ts: The offscreen document's audio encoding: the tab's audio track read through a track processor into a WebCodecs AudioEncoder producing AAC-LC, every
 * output chunk written to the recording's socket.
 *
 * The encoder runs at 48 kHz in stereo at the bitrate the host asked for, in the raw AAC format, so the AudioSpecificConfig travels in the description the host's
 * init carries rather than in a header on every frame. Every audio buffer is closed once it is handed to the encoder.
 */
import type { SampleFrameWriter } from "./frames.ts";

// The codec string of AAC-LC, the one audio codec a capture encodes.
export const AUDIO_CODEC = "mp4a.40.2";

// The audio the encoder produces: 48 kHz in stereo, the rate and layout the host's audio track declares.
const AUDIO_SAMPLE_RATE = 48000;
const AUDIO_CHANNELS = 2;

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
 * What an audio encoding runs with.
 */
export interface StartAudioEncodingOptions {

  // The bitrate, in bits per second.
  readonly bitrate: number;

  // Called with the encoder's or the track processor's failure.
  readonly onError: (error: unknown) => void;

  // Called once, when the track processor delivers its first audio buffer.
  readonly onFirstData: () => void;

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

  const reader = new MediaStreamTrackProcessor<AudioData>({ track }).readable.getReader();

  // Reads the track until the processor's stream ends or is cancelled, closing every buffer once it is taken.
  const pump = async (): Promise<void> => {

    for(;;) {

      // eslint-disable-next-line no-await-in-loop -- sequential single-reader stream consumption.
      const { done, value } = await reader.read();

      if(done) {

        return;
      }

      try {

        if(!seenFirstData) {

          seenFirstData = true;
          onFirstData();
        }

        if(!stopped && (encoder.state === "configured")) {

          encoder.encode(value);
        }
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
