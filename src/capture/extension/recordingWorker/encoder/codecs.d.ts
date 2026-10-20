/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * codecs.d.ts: The encoder configuration members the recording worker's encoders use that TypeScript's libraries do not declare.
 *
 * The encoder configurations' HEVC and AAC members, the bitstream format blocks beside the avc and opus members the libraries do declare, are merged into the
 * libraries' own interfaces here, because both the DOM library and the worker library declare the encoder configurations without these members. The file is a
 * global declaration the worker program holds through its tsconfig's include, and encoder.test.ts brings it into the host's program through its reference
 * directive.
 */

/**
 * The HEVC bitstream format of an encoder's output. The hevc format carries the parameter sets in the decoder configuration's description, an hvcC record, rather
 * than in the bitstream.
 */
interface HevcEncoderConfig {

  format?: "annexb" | "hevc";
}

/**
 * The AAC bitstream format of an encoder's output. The aac format carries raw AAC frames with the AudioSpecificConfig in the decoder configuration's description.
 */
interface AacEncoderConfig {

  format?: "aac" | "adts";
}

interface VideoEncoderConfig {

  hevc?: HevcEncoderConfig;
}

interface AudioEncoderConfig {

  aac?: AacEncoderConfig;
}
