/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * mux.helpers.ts: Test helpers for the capture muxer's suites: a writer of the sample frames the recording worker sends, and a small box walker that reads the
 * muxer's output.
 *
 * The walker is the suites' own rather than PrismCast's parser, because the parser lives outside the capture module and the module's suites read only inward. It
 * reads what the muxer's contract rows assert and nothing more: each box's exact size and type, a container's children, and the few full-box fields a fragment's
 * consumer reads - the tfhd's track id, the tfdt's version and decode time, and the trun's flags, data offset and per-sample entries.
 */

import { SAMPLE_FRAME, writeSampleFrame } from "./frames.ts";
import type { SampleFrameKind } from "./frames.ts";
import type { SampleFrameLayout } from "../protocol.ts";

// The frame kinds, the protocol's table as the suites spell it, held to the protocol's literals by satisfies as the recording worker's and the host's own tables are.
export const FRAME_KIND = { audioDescription: 4, audioGap: 6, audioPcm: 11, audioSample: 2, startSkew: 5, videoClockArrival: 9, videoClockBridge: 8,
  videoDescription: 3, videoGap: 7, videoRate: 10, videoSample: 1 } as const satisfies SampleFrameLayout["kinds"];

// A stand-in AVC decoder configuration record and AudioSpecificConfig. The muxer writes descriptions verbatim and reads nothing inside them, so their bytes need
// only be recognizable in the output.
export const VIDEO_DESCRIPTION = Buffer.from([ 0x01, 0x64, 0x00, 0x2a, 0xff, 0xe1, 0x00, 0x04, 0x67, 0x64, 0x00, 0x2a, 0x01, 0x00, 0x02, 0x68, 0xee ]);
export const AUDIO_DESCRIPTION = Buffer.from([ 0x11, 0x90 ]);

// The bits per second the audio description carries unless a suite states its own, which the muxer's esds declares.
export const AUDIO_BITS_PER_SECOND = 128000;

/**
 * One frame as a suite describes it. The times are in microseconds.
 */
export interface FrameSpec {

  readonly durationUs?: number;
  readonly key?: boolean;
  readonly kind: number;
  readonly payload?: Buffer;
  readonly timestampUs?: number;
}

/**
 * Writes one sample frame through the host's own writer: the 20-byte header, then the payload. A suite's kind is any byte, a refused one included, so it is
 * handed to the writer as the kind it writes.
 * @param spec - The frame.
 * @returns The frame's bytes.
 */
export function makeSampleFrame(spec: FrameSpec): Buffer {

  return writeSampleFrame({ durationUs: spec.durationUs ?? 0, key: spec.key ?? false, kind: spec.kind as SampleFrameKind, payload: spec.payload ?? Buffer.alloc(0),
    timestampUs: spec.timestampUs ?? 0 });
}

/**
 * Writes an uncompressed audio frame as the recording worker sends one: its samples, its sample rate in the duration field and its channel count in the key byte.
 * @param options - The frame.
 * @param options.channels - The buffer's channel count.
 * @param options.sampleRate - The buffer's sample rate in hertz.
 * @param options.samples - The buffer's samples, interleaved little-endian 32-bit floats.
 * @param options.timestampUs - The buffer's capture timestamp.
 * @returns The frame.
 */
export function pcmFrame({ channels, sampleRate, samples, timestampUs }: { channels: number; sampleRate: number; samples: Buffer; timestampUs: number }): Buffer {

  const frame = makeSampleFrame({ durationUs: sampleRate, kind: FRAME_KIND.audioPcm, payload: samples, timestampUs });

  frame.writeUInt8(channels, SAMPLE_FRAME.keyOffset);

  return frame;
}

/**
 * Writes a video sample frame whose payload names it, so a suite can find its bytes in an mdat.
 * @param timestampUs - The sample's timestamp.
 * @param key - Whether it is a key chunk.
 * @param durationUs - Its duration field.
 * @returns The frame.
 */
export function videoFrame(timestampUs: number, key = false, durationUs = 0): Buffer {

  return makeSampleFrame({ durationUs, key, kind: FRAME_KIND.videoSample, payload: Buffer.from("v" + String(timestampUs)), timestampUs });
}

/**
 * Writes an audio sample frame whose payload names it.
 * @param timestampUs - The sample's timestamp.
 * @param durationUs - Its duration field.
 * @returns The frame.
 */
export function audioFrame(timestampUs: number, durationUs = 0): Buffer {

  return makeSampleFrame({ durationUs, kind: FRAME_KIND.audioSample, payload: Buffer.from("a" + String(timestampUs)), timestampUs });
}

/**
 * The video and audio description frames, video first, the audio description carrying its encoder's bits per second in its duration field.
 * @param audioBitsPerSecond - The bits per second the audio description carries. AUDIO_BITS_PER_SECOND by default.
 * @returns The frames.
 */
export function descriptionFrames(audioBitsPerSecond = AUDIO_BITS_PER_SECOND): Buffer[] {

  return [ makeSampleFrame({ kind: FRAME_KIND.videoDescription, payload: VIDEO_DESCRIPTION }), makeSampleFrame({ durationUs: audioBitsPerSecond,
    kind: FRAME_KIND.audioDescription, payload: AUDIO_DESCRIPTION }) ];
}

/**
 * One box the walker read: its type, its declared size, and its bytes past the header.
 */
export interface WalkedBox {

  readonly body: Buffer;
  readonly size: number;
  readonly type: string;
}

/**
 * Reads a run of boxes back to back, each by its exact 32-bit size.
 * @param data - The bytes.
 * @returns The boxes, in order.
 * @throws When a box's size is under its header or runs past the bytes, or the bytes end inside a header.
 */
export function walkBoxes(data: Buffer): WalkedBox[] {

  const boxes: WalkedBox[] = [];

  for(let offset = 0; offset < data.length;) {

    if((offset + 8) > data.length) {

      throw new Error("The bytes end inside a box header at " + String(offset) + ".");
    }

    const size = data.readUInt32BE(offset);

    if((size < 8) || ((offset + size) > data.length)) {

      throw new Error("The box at " + String(offset) + " declares " + String(size) + " bytes, which the data cannot hold.");
    }

    boxes.push({ body: data.subarray(offset + 8, offset + size), size, type: data.toString("latin1", offset + 4, offset + 8) });
    offset += size;
  }

  return boxes;
}

/**
 * Finds the first child of a container by type.
 * @param container - The container's body, or a run of boxes.
 * @param type - The child's type.
 * @param skip - Bytes to skip at the body's start before the children, a sample entry's or a full box's own fields.
 * @returns The child.
 * @throws When the container holds no such child.
 */
export function childBox(container: Buffer, type: string, skip = 0): WalkedBox {

  const found = walkBoxes(container.subarray(skip)).find((candidate) => candidate.type === type);

  if(!found) {

    throw new Error("No " + type + " box was found.");
  }

  return found;
}

/**
 * Follows a path of box types from the output's top level.
 * @param data - The bytes.
 * @param path - The types, outermost first.
 * @returns The innermost box.
 */
export function boxAt(data: Buffer, path: readonly string[]): WalkedBox {

  let current: WalkedBox = { body: data, size: data.length, type: "" };

  for(const type of path) {

    current = childBox(current.body, type);
  }

  return current;
}

/**
 * One traf read: its tfhd's flags and track id, its tfdt's version and decode time, the boxes' order, and its trun's flags, data offset and entries.
 */
export interface WalkedTraf {

  readonly baseTime: bigint;
  readonly dataOffset: number;
  readonly order: string[];
  readonly samples: { duration: number; flags: number; size: number }[];
  readonly tfdtVersion: number;
  readonly tfhdFlags: number;
  readonly trackId: number;
  readonly trunFlags: number;
}

/**
 * Reads a traf's fields.
 * @param traf - The traf.
 * @returns Its fields.
 */
export function readTraf(traf: WalkedBox): WalkedTraf {

  const children = walkBoxes(traf.body);
  const tfhd = childBox(traf.body, "tfhd");
  const tfdt = childBox(traf.body, "tfdt");
  const trun = childBox(traf.body, "trun");
  const tfdtVersion = tfdt.body.readUInt8(0);
  const count = trun.body.readUInt32BE(4);
  const samples: { duration: number; flags: number; size: number }[] = [];

  for(let index = 0; index < count; index++) {

    const at = 12 + (index * 12);

    samples.push({ duration: trun.body.readUInt32BE(at), flags: trun.body.readUInt32BE(at + 8), size: trun.body.readUInt32BE(at + 4) });
  }

  return {

    baseTime: (tfdtVersion === 1) ? tfdt.body.readBigUInt64BE(4) : BigInt(tfdt.body.readUInt32BE(4)),
    dataOffset: trun.body.readInt32BE(8),
    order: children.map((child) => child.type),
    samples,
    tfdtVersion,
    tfhdFlags: tfhd.body.readUInt32BE(0) & 0xffffff,
    trackId: tfhd.body.readUInt32BE(4),
    trunFlags: trun.body.readUInt32BE(0) & 0xffffff
  };
}
