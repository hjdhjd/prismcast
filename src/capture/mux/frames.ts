/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * frames.ts: The host's reading of a sample frame, the binary message the recording worker sends on a recording socket for each encoded chunk, each decoder
 * description, the start skew, the video clock whichever its method, each audio gap, each video gap, each video rate report and each buffer of uncompressed
 * audio, and the host's writing of one, which the host's audio encoder writes the audio it encoded in.
 *
 * The layout is the protocol's SampleFrameLayout, spelled here for this program and held to the protocol's literals by satisfies, so the reading cannot drift
 * from the recording worker's writing without failing this program's compile. A message that does not read as a frame - shorter than its header, carrying a payload
 * whose length differs from the one its header declares, or naming a kind outside the table - is refused with an Error naming the fault, because a recording
 * whose framing is lost has no byte left that can be trusted. The writing is the reading's mirror, so a frame the host writes reads back as the one it wrote.
 */

import type { SampleFrameLayout } from "../protocol.ts";

// The layout the recording worker writes, as this program spells it.
export const SAMPLE_FRAME = {

  durationOffset: 12,
  headerLength: 20,
  keyOffset: 1,
  kindOffset: 0,
  kinds: { audioDescription: 4, audioGap: 6, audioPcm: 11, audioSample: 2, startSkew: 5, videoClockArrival: 9, videoClockBridge: 8, videoDescription: 3,
    videoGap: 7, videoRate: 10, videoSample: 1 },
  payloadLengthOffset: 16,
  timestampOffset: 4
} as const satisfies SampleFrameLayout;

// A frame's kind, one of the values the layout's table names.
export type SampleFrameKind = SampleFrameLayout["kinds"][keyof SampleFrameLayout["kinds"]];

/**
 * One sample frame, read. The times are in microseconds, the timestamp signed and the duration 0 when the encoder gave none.
 */
export interface SampleFrame {

  readonly durationUs: number;
  readonly key: boolean;
  readonly kind: SampleFrameKind;
  readonly payload: Buffer;
  readonly timestampUs: number;
}

// The kinds the table names, for the membership test a frame's kind byte is read through.
const KNOWN_KINDS: ReadonlySet<number> = new Set(Object.values(SAMPLE_FRAME.kinds));

/**
 * Reports whether a byte is one of the kinds the table names.
 * @param kind - The byte.
 * @returns True when the byte names a kind.
 */
function isSampleFrameKind(kind: number): kind is SampleFrameKind {

  return KNOWN_KINDS.has(kind);
}

/**
 * Reads one binary message as a sample frame.
 * @param message - The message as the recording socket delivered it.
 * @returns The frame, its payload a view onto the message.
 * @throws When the message is not a byte buffer, is shorter than the header, carries a payload whose length differs from the declared one, or names a kind
 * outside the table.
 */
export function readSampleFrame(message: unknown): SampleFrame {

  if(!Buffer.isBuffer(message)) {

    throw new Error("The recording sent a message that is not a byte buffer, so it cannot be read as a sample frame.");
  }

  if(message.length < SAMPLE_FRAME.headerLength) {

    throw new Error("The recording sent a sample frame of " + String(message.length) + " bytes, shorter than its " + String(SAMPLE_FRAME.headerLength) +
      "-byte header.");
  }

  const declared = message.readUInt32BE(SAMPLE_FRAME.payloadLengthOffset);
  const carried = message.length - SAMPLE_FRAME.headerLength;

  if(declared !== carried) {

    throw new Error("The recording sent a sample frame declaring a " + String(declared) + "-byte payload that carries " + String(carried) + " bytes.");
  }

  const kind = message.readUInt8(SAMPLE_FRAME.kindOffset);

  if(!isSampleFrameKind(kind)) {

    throw new Error("The recording sent a sample frame of kind " + String(kind) + ", outside the frame table.");
  }

  return {

    durationUs: message.readUInt32BE(SAMPLE_FRAME.durationOffset),
    key: message.readUInt8(SAMPLE_FRAME.keyOffset) === 1,
    kind,
    payload: message.subarray(SAMPLE_FRAME.headerLength),
    timestampUs: Number(message.readBigInt64BE(SAMPLE_FRAME.timestampOffset))
  };
}

/**
 * Writes one sample frame: the header, its unused bytes zero, then the payload.
 * @param frame - The frame.
 * @returns The frame's bytes.
 */
export function writeSampleFrame(frame: SampleFrame): Buffer {

  const message = Buffer.alloc(SAMPLE_FRAME.headerLength + frame.payload.length);

  message.writeUInt8(frame.kind, SAMPLE_FRAME.kindOffset);
  message.writeUInt8(frame.key ? 1 : 0, SAMPLE_FRAME.keyOffset);
  message.writeBigInt64BE(BigInt(frame.timestampUs), SAMPLE_FRAME.timestampOffset);
  message.writeUInt32BE(frame.durationUs, SAMPLE_FRAME.durationOffset);
  message.writeUInt32BE(frame.payload.length, SAMPLE_FRAME.payloadLengthOffset);
  frame.payload.copy(message, SAMPLE_FRAME.headerLength);

  return message;
}
