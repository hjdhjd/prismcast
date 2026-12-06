/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * mp4.helpers.test.ts: Tests for the test suites' MP4 box writer (makeBox). Coverage: the size field counting the header, the type, the payload copied after the
 * header, and the empty default payload.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { makeBox } from "./mp4.helpers.ts";

describe("makeBox", () => {

  test("writes the box's size as a 32-bit big-endian count that includes the 8-byte header", () => {

    const box = makeBox("free", Buffer.from([ 1, 2, 3 ]));

    assert.equal(box.length, 11, "the box should be its 8-byte header and its 3-byte payload");
    assert.equal(box.readUInt32BE(0), 11, "the size field should count the header and the payload");
  });

  test("writes the four-character type after the size", () => {

    assert.equal(makeBox("moof").toString("ascii", 4, 8), "moof", "the type should sit in bytes 4 to 8");
  });

  test("copies the payload after the header unchanged", () => {

    const payload = Buffer.from([ 0xde, 0xad, 0xbe, 0xef ]);
    const box = makeBox("mdat", payload);

    assert.deepEqual(box.subarray(8), payload, "the bytes after the header should be the payload's");
  });

  test("defaults to an empty payload, a box that is its header alone", () => {

    const box = makeBox("mvex");

    assert.equal(box.length, 8, "a box with no payload should be its header alone");
    assert.equal(box.readUInt32BE(0), 8, "its size field should count the header");
  });
});
