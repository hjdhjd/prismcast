/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * boxes.ts: The byte writers the capture muxer builds its MP4 boxes from: big-endian integers, the box and full box of ISO 14496-12, and the MPEG-4 descriptor of
 * ISO 14496-1 that the audio sample entry's esds carries.
 *
 * Every box is written whole, its 32-bit size computed from the bytes it holds, because the segmenter's box parser reads a declared size of zero or one past its
 * bound as lost framing. The writers take their payloads as buffers already built, so a box's size is known the moment it is written and no box is ever patched
 * after the fact.
 */

// The number of bytes in a box header: its 32-bit size and its four-character type.
export const BOX_HEADER_LENGTH = 8;

// The largest body a descriptor's one-byte size can state. Every descriptor the muxer writes fits it, and the writer refuses one that does not rather than
// spelling the size in the multi-byte form no reader of these files has been tested against.
const DESCRIPTOR_BODY_LIMIT = 0x7f;

/**
 * Writes an unsigned 8-bit integer.
 * @param value - The value.
 * @returns Its byte.
 */
export function u8(value: number): Buffer {

  return Buffer.from([value & 0xff]);
}

/**
 * Writes an unsigned 16-bit big-endian integer.
 * @param value - The value.
 * @returns Its bytes.
 */
export function u16(value: number): Buffer {

  const buffer = Buffer.alloc(2);

  buffer.writeUInt16BE(value);

  return buffer;
}

/**
 * Writes an unsigned 24-bit big-endian integer, the width of a full box's flags.
 * @param value - The value.
 * @returns Its bytes.
 */
export function u24(value: number): Buffer {

  return Buffer.from([ (value >>> 16) & 0xff, (value >>> 8) & 0xff, value & 0xff ]);
}

/**
 * Writes an unsigned 32-bit big-endian integer.
 * @param value - The value.
 * @returns Its bytes.
 */
export function u32(value: number): Buffer {

  const buffer = Buffer.alloc(4);

  buffer.writeUInt32BE(value);

  return buffer;
}

/**
 * Writes a signed 32-bit big-endian integer, the type of a track run's data offset.
 * @param value - The value.
 * @returns Its bytes.
 */
export function i32(value: number): Buffer {

  const buffer = Buffer.alloc(4);

  buffer.writeInt32BE(value);

  return buffer;
}

/**
 * Writes an unsigned 64-bit big-endian integer, the width of a version 1 decode time.
 * @param value - The value, a whole number.
 * @returns Its bytes.
 */
export function u64(value: number): Buffer {

  const buffer = Buffer.alloc(8);

  buffer.writeBigUInt64BE(BigInt(value));

  return buffer;
}

/**
 * Writes a run of zero bytes, the reserved and predefined fields every box layout carries.
 * @param length - The number of bytes.
 * @returns The bytes.
 */
export function zeros(length: number): Buffer {

  return Buffer.alloc(length);
}

/**
 * Writes text as its single-byte characters, the form of a box type, a brand and a handler name.
 * @param text - The text.
 * @returns Its bytes.
 */
export function ascii(text: string): Buffer {

  return Buffer.from(text, "latin1");
}

/**
 * Writes a box: its exact 32-bit size, its four-character type and its payload.
 * @param type - The box's type.
 * @param payloads - The payload's parts, in order.
 * @returns The box.
 */
export function box(type: string, ...payloads: Buffer[]): Buffer {

  const body = Buffer.concat(payloads);

  return Buffer.concat([ u32(BOX_HEADER_LENGTH + body.length), ascii(type), body ]);
}

/**
 * Writes a full box: a box whose payload opens with its version byte and its 24-bit flags.
 * @param type - The box's type.
 * @param version - The box's version.
 * @param flags - The box's flags.
 * @param payloads - The payload's parts after the version and flags, in order.
 * @returns The box.
 */
export function fullBox(type: string, version: number, flags: number, ...payloads: Buffer[]): Buffer {

  return box(type, u8(version), u24(flags), ...payloads);
}

/**
 * Writes an MPEG-4 descriptor with a one-byte size.
 * @param tag - The descriptor's tag.
 * @param payloads - The descriptor's body parts, in order.
 * @returns The descriptor.
 * @throws When the body is longer than a one-byte size can state.
 */
export function descriptor(tag: number, ...payloads: Buffer[]): Buffer {

  const body = Buffer.concat(payloads);

  if(body.length > DESCRIPTOR_BODY_LIMIT) {

    throw new Error("The descriptor with tag " + String(tag) + " holds " + String(body.length) + " bytes, more than its one-byte size can state.");
  }

  return Buffer.concat([ u8(tag), u8(body.length), body ]);
}
