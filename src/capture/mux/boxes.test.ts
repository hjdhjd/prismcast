/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * boxes.test.ts: Unit tests for the capture muxer's byte writers: the big-endian integers, the box and full box with their exact sizes, and the one-byte-size
 * descriptor that refuses a body its size cannot state.
 */

import { box, descriptor, fullBox, i32, u16, u24, u32, u64 } from "./boxes.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

describe("the capture muxer's byte writers", () => {

  test("write big-endian integers at their widths", () => {

    assert.deepEqual([...u16(0x0102)], [ 0x01, 0x02 ], "16 bits");
    assert.deepEqual([...u24(0x020000)], [ 0x02, 0x00, 0x00 ], "24 bits");
    assert.deepEqual([...u32(0x01020304)], [ 0x01, 0x02, 0x03, 0x04 ], "32 bits");
    assert.deepEqual([...i32(-1)], [ 0xff, 0xff, 0xff, 0xff ], "a signed 32-bit value");
    assert.deepEqual([...u64(0x0102030405)], [ 0, 0, 0, 0x01, 0x02, 0x03, 0x04, 0x05 ], "64 bits");
  });

  test("write a box as its exact size, its type and its payload, and a full box with its version and flags ahead of its payload", () => {

    const written = box("free", Buffer.from([ 1, 2, 3 ]));
    const full = fullBox("tfdt", 1, 0x000701, u32(7));

    assert.equal(written.readUInt32BE(0), written.length, "the size counts the header and the payload");
    assert.equal(written.toString("latin1", 4, 8), "free", "the type follows the size");
    assert.deepEqual([...written.subarray(8)], [ 1, 2, 3 ], "the payload follows the type");
    assert.equal(full.readUInt32BE(0), 16, "a full box's size counts its version and flags");
    assert.deepEqual([...full.subarray(8, 12)], [ 1, 0x00, 0x07, 0x01 ], "the version and the 24-bit flags open its payload");
  });

  test("write a descriptor with a one-byte size, and refuse a body that size cannot state", () => {

    assert.deepEqual([...descriptor(0x05, Buffer.from([ 0x11, 0x90 ]))], [ 0x05, 0x02, 0x11, 0x90 ], "the tag, the size and the body");
    assert.throws(() => descriptor(0x05, Buffer.alloc(0x80)), /holds 128 bytes, more than its one-byte size can state/, "a 128-byte body is refused");
  });
});
