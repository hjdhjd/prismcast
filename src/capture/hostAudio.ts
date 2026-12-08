/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hostAudio.ts: The host's encoder of one recording's uncompressed audio. Where Chrome's AudioEncoder refuses AAC, the recording worker sends the tab's audio as
 * uncompressed audio frames, an FFmpeg child the caller's spawn function starts encodes it as AAC, and the frames it encodes go to the muxer as the audio
 * description and the audio samples Chrome's encoder would have sent, so the muxer stays the one writer of the recording's fragmented MP4.
 *
 * The child is spawned at the recording's first buffer, with that buffer's sample rate and channel count, and the buffers that arrive while the spawn runs are
 * queued and written in order once the child is in hand, so no audio is lost to the spawn. The child's stdout is read as it arrives, whatever the muxer's
 * backpressure, the way the recording socket is, so a recording nobody reads never holds FFmpeg behind a full pipe. The ADTS stream it writes is split into
 * frames across chunk boundaries, each header's length read from its protection bit, with the CRC or without it. Ahead of the first frame goes the audio
 * description, the AudioSpecificConfig read from that frame's header with the bits per second in its duration field, as the recording worker's own writer sends
 * Chrome's, and each frame goes out as an audio sample without its header.
 *
 * The recording worker's pump keeps the audio timeline, filling every gap in the tab's buffers with silence before it sends them, so the samples FFmpeg reads are
 * continuous from the first buffer. Each frame is therefore stamped by its count from that buffer's capture timestamp, as Chrome's encoder stamps its chunks,
 * each stamp computed from the frame's index alone and rounded once, so no rounding accumulates over a recording's hours.
 *
 * The encoder holds one state: idle until the first buffer, starting while the spawn runs, running once the child is in hand, and ended. end(), kill() and a
 * failure are terminal: no buffer after them spawns a child or is written, and a child delivered after them is killed at once. A killed child's stdin is
 * closed with its kill, so no FFmpeg outlives its recording waiting on its input. end() on a running child ends its stdin and waits for its stdout to end, so
 * the audio FFmpeg still holds reaches the muxer ahead of the recording's end, its frames emitted until then, and at a bound on the recording's clock it kills
 * the child instead. No frame is emitted once the state has ended. A failure - a frame it cannot read, the child's own failure, a stdin or stdout error,
 * stdout ending before end(), or output that does not read as the audio track's AAC - is reported once, and only while the encoder still asks for audio, so a
 * dead child's pipes raise nothing at the process.
 */

import type { Readable, Writable } from "node:stream";
import { SAMPLE_FRAME, readSampleFrame, writeSampleFrame } from "./mux/frames.ts";
import { armDeadline, waitWithSignal } from "homebridge-plugin-utils";
import { AUDIO_TRACK } from "./mux/init.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { SampleFrame } from "./mux/frames.ts";

// The bound on the drain end() waits for: the child's stdout ending after its stdin did. FFmpeg holds a few frames of audio at most, which it writes as soon as
// its input ends, so a child still writing a second later is hung, and the bound keeps a recording's stop inside the stop's own ceiling.
const DRAIN_BOUND_MS = 1000;

// The samples in one AAC frame.
const AAC_FRAME_SAMPLES = 1024;

/* The samples FFmpeg's own AAC encoder delays its output by: its first frame holds the 1024 samples of priming ahead of the first sample it read, so frame index
 * i starts at sample (i x 1024) - 1024 of the input, and the first frame sits 1024 samples before the first buffer's capture timestamp.
 */
const AAC_ENCODER_DELAY_SAMPLES = 1024;

// Microseconds in a second, which turns samples at the AAC rate into the microseconds every timestamp reads in.
const MICROSECONDS_PER_SECOND = 1000000;

// The duration every audio sample frame carries, one AAC frame's samples at the AAC rate, rounded to the microsecond.
const FRAME_DURATION_US = Math.round((AAC_FRAME_SAMPLES * MICROSECONDS_PER_SECOND) / AUDIO_TRACK.timescale);

// An ADTS header's length without its CRC and with it.
const ADTS_HEADER_LENGTH = 7;
const ADTS_CRC_HEADER_LENGTH = 9;

// The audio the track reads: AAC-LC, object type 2, at the sampling frequency index of 48 kHz in the channel configuration of stereo, one raw block a frame.
const AAC_LC_OBJECT_TYPE = 2;
const FREQUENCY_INDEX_48000 = 3;
const CHANNELS_STEREO = 2;

// The failures the encoder reads from FFmpeg's output. None carries the phrase "capture extension", so recovery reads each as the stream's own failure.
const OUTPUT_ENDED_MESSAGE = "The host's AAC encoder stopped writing audio before the recording ended.";
const SYNC_LOST_MESSAGE = "The host's AAC encoder wrote output that lost its ADTS framing.";
const WRONG_HEADER_MESSAGE = "The host's AAC encoder wrote a frame that does not read as one AAC-LC frame at 48 kHz in stereo.";

/**
 * The child the spawn function hands back: its stdin, which reads the uncompressed samples, its stdout, which writes ADTS, and the kill that ends it.
 */
export interface HostAudioChild {

  readonly kill: () => void;
  readonly stdin: Writable;
  readonly stdout: Readable;
}

/**
 * What the spawn function is asked for: the bits per second of the AAC, the channel count and sample rate in hertz of the samples it reads, and the callback
 * the child's own failure, an exit or a spawn error, reaches.
 */
export interface HostAudioSpawnOptions {

  readonly bitsPerSecond: number;
  readonly channels: number;
  readonly onError: (error: Error) => void;
  readonly sampleRate: number;
}

/**
 * Starts the child that encodes one recording's audio. The capture module imports nothing of PrismCast's, so the FFmpeg spawn reaches it as this function, which
 * its caller passes.
 */
export type HostAudioSpawn = (options: HostAudioSpawnOptions) => Promise<HostAudioChild>;

/**
 * What a host audio encoder runs with.
 */
export interface HostAudioEncoderOptions {

  // The bits per second the AAC is encoded at, the rate the recording asked for.
  readonly bitsPerSecond: number;

  // The recording's clock, which the drain's bound runs on.
  readonly clock: Clock;

  // Called once with the encoder's failure.
  readonly onError: (error: Error) => void;

  // Called with each sample frame the encoder writes, the audio description first.
  readonly onFrame: (frame: Buffer) => void;

  // Starts the child.
  readonly spawn: HostAudioSpawn;
}

/**
 * One recording's host audio encoder.
 */
export interface HostAudioEncoder {

  // Ends the encoder: drains a running child and resolves once its stdout has closed, or once the bound has killed it, and at once when no child runs. It never
  // rejects, and every call answers the one drain.
  end(): Promise<void>;

  // Ends the encoder at once, killing a running child and any child its spawn delivers later. Safe to call more than once.
  kill(): void;

  // Takes one uncompressed audio frame as the recording socket delivered it.
  write(message: Buffer): void;
}

/**
 * The fields of an ADTS header the encoder reads.
 */
interface AdtsHeader {

  readonly channelConfiguration: number;
  readonly frameLength: number;
  readonly frequencyIndex: number;
  readonly headerLength: number;
  readonly objectType: number;
  readonly rawBlocks: number;
}

// The running child, its drain once end() has started one, and its stdout's close.
interface RunningState {

  readonly child: HostAudioChild;
  draining: Promise<void> | null;
  readonly kind: "running";
  readonly outputClosed: Promise<void>;
}

// The encoder's one state.
type HostAudioState = { readonly kind: "ended" } | { readonly kind: "idle" } | { readonly kind: "starting"; readonly queued: Buffer[] } | RunningState;

/**
 * Reads the ADTS header a run of bytes opens with: its object type, which the header carries less one as its profile, its sampling frequency index, its channel
 * configuration, its raw blocks, its frame's length and its own length, seven bytes when its protection bit says no CRC follows and nine when one does.
 * @param bytes - The bytes, at least an ADTS header's seven.
 * @returns The header, or null when the bytes do not open with an ADTS sync word and layer.
 */
function readAdtsHeader(bytes: Buffer): AdtsHeader | null {

  if((bytes.readUInt8(0) !== 0xff) || ((bytes.readUInt8(1) & 0xf6) !== 0xf0)) {

    return null;
  }

  return {

    channelConfiguration: ((bytes.readUInt8(2) & 0x01) << 2) | (bytes.readUInt8(3) >> 6),
    frameLength: ((bytes.readUInt8(3) & 0x03) << 11) | (bytes.readUInt8(4) << 3) | (bytes.readUInt8(5) >> 5),
    frequencyIndex: (bytes.readUInt8(2) >> 2) & 0x0f,
    headerLength: ((bytes.readUInt8(1) & 0x01) === 1) ? ADTS_HEADER_LENGTH : ADTS_CRC_HEADER_LENGTH,
    objectType: (bytes.readUInt8(2) >> 6) + 1,
    rawBlocks: (bytes.readUInt8(6) & 0x03) + 1
  };
}

/**
 * Reads a thrown value as an Error.
 * @param error - The value.
 * @returns The value when it is an Error, or an Error carrying its text.
 */
function asError(error: unknown): Error {

  return (error instanceof Error) ? error : new Error(String(error));
}

/**
 * Creates the host's encoder of one recording's uncompressed audio.
 * @param options - What the encoder runs with.
 * @returns The encoder.
 */
export function createHostAudioEncoder(options: HostAudioEncoderOptions): HostAudioEncoder {

  const { bitsPerSecond, clock, onError, onFrame, spawn } = options;

  // The first buffer's capture timestamp, the origin every frame is stamped from, the frames emitted so far, and the bytes of stdout not yet split into a frame.
  let firstTimestampUs = 0;
  let index = 0;
  let pending: Buffer = Buffer.alloc(0);
  let state: HostAudioState = { kind: "idle" };

  // Ends a child: its stdin closed, then the kill. An FFmpeg blocked reading its input does not act on the kill's signal until that input closes, so the
  // signal alone leaves the child running after its recording.
  const release = (child: HostAudioChild): void => {

    child.stdin.destroy();
    child.kill();
  };

  // Ends the encoder for good, killing the child when one runs.
  const stop = (): void => {

    if(state.kind === "running") {

      release(state.child);
    }

    state = { kind: "ended" };
  };

  // Whether the encoder still asks for audio: it has not ended and no drain has begun. A buffer is taken and a failure reported only then, because a child the
  // encoder ended or is draining owes it nothing more.
  const asking = (): boolean => (state.kind !== "ended") && ((state.kind !== "running") || (state.draining === null));

  // Reports a failure once and ends the encoder.
  const fail = (error: Error): void => {

    if(!asking()) {

      return;
    }

    stop();
    onError(error);
  };

  // Stamps a frame by its index alone, rounded once: the first buffer's timestamp plus the frame's start, its samples less the encoder's delay, at the AAC rate.
  const stamp = (frameIndex: number): number => {

    return Math.round(firstTimestampUs + ((((frameIndex * AAC_FRAME_SAMPLES) - AAC_ENCODER_DELAY_SAMPLES) * MICROSECONDS_PER_SECOND) / AUDIO_TRACK.timescale));
  };

  /* Splits the bytes in hand into ADTS frames and emits each, the description ahead of the first. A frame whose bytes have not all arrived waits for the next
   * chunk. The state is read afresh before each frame, because a frame emitted reaches the muxer, whose failure kills this encoder.
   */
  const split = (): void => {

    while((state.kind === "running") && (pending.length >= ADTS_HEADER_LENGTH)) {

      const header = readAdtsHeader(pending);

      if(!header || (header.frameLength <= header.headerLength)) {

        fail(new Error(SYNC_LOST_MESSAGE));

        return;
      }

      if(pending.length < header.frameLength) {

        return;
      }

      if((header.objectType !== AAC_LC_OBJECT_TYPE) || (header.frequencyIndex !== FREQUENCY_INDEX_48000) || (header.channelConfiguration !== CHANNELS_STEREO) ||
        (header.rawBlocks !== 1)) {

        fail(new Error(WRONG_HEADER_MESSAGE));

        return;
      }

      // The AudioSpecificConfig the first frame's header states: five bits of object type, four of frequency index and four of channel configuration.
      if(index === 0) {

        const config = Buffer.from([ (header.objectType << 3) | (header.frequencyIndex >> 1), ((header.frequencyIndex & 0x01) << 7) |
          (header.channelConfiguration << 3) ]);

        onFrame(writeSampleFrame({ durationUs: bitsPerSecond, key: false, kind: SAMPLE_FRAME.kinds.audioDescription, payload: config, timestampUs: stamp(0) }));
      }

      const payload = pending.subarray(header.headerLength, header.frameLength);

      pending = pending.subarray(header.frameLength);
      onFrame(writeSampleFrame({ durationUs: FRAME_DURATION_US, key: false, kind: SAMPLE_FRAME.kinds.audioSample, payload, timestampUs: stamp(index++) }));
    }
  };

  // Drains a running child: ends its stdin and waits for its stdout to close, killing it at the bound. The state ends either way, and the drain never rejects.
  const drain = async (running: RunningState): Promise<void> => {

    running.child.stdin.end();

    using deadline = armDeadline(DRAIN_BOUND_MS, { clock });

    try {

      await waitWithSignal(running.outputClosed, deadline.signal);
      state = { kind: "ended" };
    } catch {

      // The bound passed with the child's output still open, so the child is hung, and what it still held is lost with it.
      stop();
    }
  };

  // Takes the child the spawn delivered: its pipes' listeners, and the buffers queued while it started, written in order. A child delivered after the encoder
  // ended is killed at once, its pipes' error listeners on first so nothing they raise reaches the process.
  const adopt = (child: HostAudioChild): void => {

    child.stdin.on("error", (error: Error) => { fail(error); });
    child.stdout.on("error", (error: Error) => { fail(error); });

    if(state.kind !== "starting") {

      release(child);

      return;
    }

    const { queued } = state;
    const outputClosed = Promise.withResolvers<undefined>();

    state = { child, draining: null, kind: "running", outputClosed: outputClosed.promise };

    child.stdout.on("data", (chunk: Buffer) => {

      if(state.kind !== "running") {

        return;
      }

      pending = (pending.length === 0) ? chunk : Buffer.concat([ pending, chunk ]);
      split();
    });

    // A close while the encoder still asks for audio is the child ending early, which would leave the recording silent, and a close during a drain is its end.
    child.stdout.on("close", () => {

      outputClosed.resolve(undefined);
      fail(new Error(OUTPUT_ENDED_MESSAGE));
    });

    for(const samples of queued) {

      child.stdin.write(samples);
    }
  };

  return {

    end: async (): Promise<void> => {

      if(state.kind !== "running") {

        stop();

        return;
      }

      state.draining ??= drain(state);

      return state.draining;
    },

    kill: stop,

    write: (message: Buffer): void => {

      if(!asking()) {

        return;
      }

      let frame: SampleFrame;

      // A frame that cannot be read is the encoder's failure, reported here, so a malformed frame never throws into the socket's listener.
      try {

        frame = readSampleFrame(message);
      } catch(error) {

        fail(asError(error));

        return;
      }

      // The socket writes whatever the child's stdin buffers, because nothing pushes back on the recording socket.
      switch(state.kind) {

        case "idle": {

          firstTimestampUs = frame.timestampUs;
          state = { kind: "starting", queued: [frame.payload] };

          void spawn({ bitsPerSecond, channels: message.readUInt8(SAMPLE_FRAME.keyOffset), onError: fail, sampleRate: frame.durationUs }).then(adopt,
            (error: unknown) => { fail(asError(error)); });

          break;
        }

        case "starting": {

          state.queued.push(frame.payload);

          break;
        }

        case "running": {

          state.child.stdin.write(frame.payload);

          break;
        }

        // The check above turns an ended encoder away before its frame is read, so this case completes the switch and takes nothing.
        case "ended": {

          break;
        }
      }
    }
  };
}
