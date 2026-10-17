/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * mp4.helpers.ts: The test suites' one writer of an MP4 box. The suites that drive the box parser, the segmenter, the resume store and the preroll build their
 * synthetic inputs box by box over this writer, so every box a suite hands the code under test is framed the same way.
 */

/**
 * Builds one MP4 box: its exact 32-bit size, which counts the 8-byte header, then its four-character type, then its payload.
 * @param type - The four-character box type.
 * @param payload - The box's contents. Defaults to empty, for a box that is its header alone.
 * @returns The box.
 */
export function makeBox(type: string, payload: Buffer = Buffer.alloc(0)): Buffer {

  const box = Buffer.alloc(8 + payload.length);

  box.writeUInt32BE(box.length, 0);
  box.write(type, 4, 4, "ascii");
  payload.copy(box, 8);

  return box;
}
